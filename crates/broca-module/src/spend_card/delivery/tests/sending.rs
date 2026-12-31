use super::*;

const REJECT_ACK: &str = "CREATE TRIGGER reject_ack BEFORE DELETE ON spending_withdrawals
                         BEGIN SELECT RAISE(FAIL, 'test rejects acknowledgement'); END;";

#[tokio::test(start_paused = true)]
async fn ready_work_continues_while_another_send_is_held_and_stop_cancels_the_call() {
    let clock = Clock::manual().await;
    let mut rig = Rig::new("independent-send", &clock);
    let held = identity("first");
    let ready = identity("second");
    rig.ready(&held).await;
    let running = rig.start();
    let pending = rig.sent(&held).await;
    rig.ready(&ready).await;
    rig.controller.wake();
    rig.sent(&ready).await.answer(SendOutcome::Answered);
    rig.finished(&ready).await;
    assert!(!pending.answer.is_closed());
    running.stop(&clock).await;
    assert!(pending.answer.is_closed());
    assert_eq!(rig.calls(Kind::Send, &held), 1);
    assert_eq!(rig.calls(Kind::Send, &ready), 1);
    assert!(
        matches!(rig.rows(State::Ready).await.as_slice(), [ListedWithdrawal::Ready(row)] if row.withdrawal() == &held)
    );
}

#[tokio::test(start_paused = true)]
async fn send_deadlines_drop_attempts_and_stop_interrupts_retry_delay() {
    let clock = Clock::manual().await;
    let mut rig = Rig::new("send-deadline", &clock);
    let id = identity("unanswered");
    rig.ready(&id).await;
    let running = rig.start();
    let first = rig.sent(&id).await;
    advance(Duration::from_millis(1999)).await;
    assert!(!first.answer.is_closed());
    clock.reach(first.started + Duration::from_secs(2)).await;
    let due = rig.retry(&id).await;
    assert!(first.answer.is_closed());
    assert_eq!(due - Instant::now(), Duration::from_millis(100));
    advance(Duration::from_millis(99)).await;
    assert_eq!(rig.calls(Kind::Send, &id), 1);
    clock.reach(due).await;
    let second = rig.sent(&id).await;
    assert!(second.started >= due);
    second.answer(SendOutcome::Unanswered);
    assert_eq!(
        rig.retry(&id).await - Instant::now(),
        Duration::from_millis(200)
    );
    let stopped_at = Instant::now();
    running.stop(&clock).await;
    assert_eq!(stopped_at, Instant::now());
    assert_eq!(rig.calls(Kind::Send, &id), 2);
    assert_eq!(rig.rows(State::Ready).await.len(), 1);
}

#[tokio::test(start_paused = true)]
async fn unanswered_delivery_retries_beyond_eight_seconds_and_at_the_minute_cap() {
    let clock = Clock::manual().await;
    let mut rig = Rig::new("long-outage", &clock);
    let id = identity("unanswered");
    rig.ready(&id).await;
    let running = rig.start();
    let start = Instant::now();
    let intervals = [
        100, 200, 400, 800, 1600, 3200, 6400, 12800, 25600, 51200, 60000, 60000,
    ];
    for (index, interval) in intervals.into_iter().enumerate() {
        rig.sent(&id).await.answer(SendOutcome::Unanswered);
        let next = rig.retry(&id).await;
        assert_eq!(next - Instant::now(), Duration::from_millis(interval));
        assert_eq!(rig.calls(Kind::Send, &id), index + 1);
        clock.reach(next).await;
    }
    let call = rig.sent(&id).await;
    assert!(call.started - start > Duration::from_secs(8));
    call.answer(SendOutcome::Answered);
    rig.finished(&id).await;
    running.stop(&clock).await;
    assert_eq!(rig.calls(Kind::Send, &id), intervals.len() + 1);
    assert!(rig.rows(State::Ready).await.is_empty());
}

#[tokio::test(start_paused = true)]
async fn failed_acknowledgements_are_only_local_retries_even_with_wakes() {
    let clock = Clock::manual().await;
    let mut rig = Rig::new("ack-retry", &clock);
    let id = identity("ready");
    rig.ready(&id).await;
    rig.sql(REJECT_ACK);
    let running = rig.start();
    rig.sent(&id).await.answer(SendOutcome::Answered);
    rig.scanned().await;
    for interval in [100, 200] {
        let due = rig.retry(&id).await;
        assert_eq!(due - Instant::now(), Duration::from_millis(interval));
        rig.controller.wake();
        rig.scanned().await;
        assert_eq!(rig.calls(Kind::Send, &id), 1);
        assert_eq!(rig.rows(State::Ready).await.len(), 1);
        if interval == 200 {
            rig.sql("DROP TRIGGER reject_ack;");
        }
        clock.reach(due).await;
    }
    rig.finished(&id).await;
    running.stop(&clock).await;
    assert_eq!(rig.calls(Kind::Send, &id), 1);
    assert!(rig.rows(State::Ready).await.is_empty());
}

#[tokio::test(start_paused = true)]
async fn prepared_survives_restart_and_a_lost_answer_repeats_the_exact_id() {
    let clock = Clock::manual().await;
    let id = identity(" admission/EXACT ");
    let mut before_end = Rig::new("restart-lost-answer", &clock);
    before_end.prepare(&id).await;
    let running = before_end.start();
    before_end.scanned().await;
    running.stop(&clock).await;
    assert_eq!(before_end.calls(Kind::Send, &id), 0);
    let db = before_end.db.clone();
    drop(before_end);

    let mut ending = Rig::open(&db, &clock);
    ending.controller.startup_barrier().await.unwrap();
    let running = ending.start();
    ending
        .reconciled(&id)
        .await
        .answer(ReconcileOutcome::Unknown);
    ending.retry(&id).await;
    assert_eq!(ending.calls(Kind::Send, &id), 0);
    assert_eq!(
        ending.rows(State::Prepared).await,
        [ListedWithdrawal::Prepared(id.clone())]
    );
    ending.ready(&id).await;
    ending.controller.wake();
    let lost = ending.sent(&id).await;
    assert_eq!(lost.identity.request_id(), " admission/EXACT ");
    running.stop(&clock).await;
    assert!(lost.answer.is_closed());
    assert_eq!(ending.calls(Kind::Send, &id), 1);
    drop(ending);

    let mut replay = Rig::open(&db, &clock);
    replay.controller.startup_barrier().await.unwrap();
    let running = replay.start();
    let repeated = replay.sent(&id).await;
    assert_eq!(repeated.identity, lost.identity);
    repeated.answer(SendOutcome::Unanswered);
    let due = replay.retry(&id).await;
    assert_eq!(due - Instant::now(), Duration::from_millis(100));
    clock.reach(due).await;
    replay.sent(&id).await.answer(SendOutcome::Answered);
    replay.finished(&id).await;
    running.stop(&clock).await;
    assert_eq!(replay.calls(Kind::Send, &id), 2);
    assert_eq!(replay.calls(Kind::Reconcile, &id), 0);
    assert!(replay.rows(State::Ready).await.is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_restart_while_acknowledgement_is_owed_may_send_again() {
    let clock = Clock::manual().await;
    let id = identity("ready");
    let mut first = Rig::new("restart-owed-ack", &clock);
    first.ready(&id).await;
    first.sql(REJECT_ACK);
    let running = first.start();
    first.sent(&id).await.answer(SendOutcome::Answered);
    first.retry(&id).await;
    running.stop(&clock).await;
    assert_eq!(first.calls(Kind::Send, &id), 1);
    first.sql("DROP TRIGGER reject_ack;");
    let db = first.db.clone();
    drop(first);

    let mut replay = Rig::open(&db, &clock);
    let running = replay.start();
    replay.sent(&id).await.answer(SendOutcome::Answered);
    replay.finished(&id).await;
    running.stop(&clock).await;
    assert_eq!(replay.calls(Kind::Send, &id), 1);
    assert!(replay.rows(State::Ready).await.is_empty());
}

#[tokio::test(start_paused = true)]
async fn invalid_and_refused_acknowledgements_are_counted_without_rearming() {
    let clock = Clock::manual().await;
    for (name, state, invalid) in [
        ("ack-invalid", "unknown", true),
        ("ack-prepared", "prepared", false),
    ] {
        let id = identity("ready");
        let mut rig = Rig::new(name, &clock);
        rig.ready(&id).await;
        let running = rig.start();
        let in_flight = rig.sent(&id).await;
        rig.scanned().await;
        rig.sql(&format!(
            "PRAGMA ignore_check_constraints=ON;
                          UPDATE spending_withdrawals SET state='{state}';"
        ));
        in_flight.answer(SendOutcome::Answered);
        rig.finished(&id).await;
        rig.controller.wake();
        rig.scanned().await;
        advance(Duration::from_secs(2)).await;
        running.stop(&clock).await;
        assert_eq!(
            rig.controller.counts(),
            Counts {
                invalid_writes: usize::from(invalid),
                last_scan_invalid_rows: usize::from(invalid),
                refused_acknowledgements: usize::from(!invalid),
                ..Counts::default()
            }
        );
        assert_eq!(rig.calls(Kind::Send, &id), 1);
        let expected = if invalid {
            ListedWithdrawal::Invalid
        } else {
            ListedWithdrawal::Prepared(id)
        };
        assert_eq!(rig.rows(State::Prepared).await, [expected]);
    }
}

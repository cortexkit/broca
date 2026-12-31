use super::scanning::{BREAK_READS, RESTORE_READS};
use super::*;

#[tokio::test(start_paused = true)]
async fn local_confirmations_deliver_before_first_wait_and_during_a_held_page() {
    let clock = Clock::manual().await;
    let mut rig = Rig::new("confirm-held-page", &clock);
    let first = identity("before-start");
    let live = identity("during-page");
    let needs_rescan = identity("only-visible-on-rescan");
    rig.controller.startup_barrier().await.unwrap();
    rig.local_prepare(&first).await.confirm();
    // Leave the confirmation queued without a wake permit. The initial loop turn must drain it.
    clock
        .wait(
            "initial confirmation's wake",
            rig.controller.wake.notified(),
        )
        .await;
    let (page, release) = rig.controller.hooks.hold_page(true);
    let running = rig.start();
    clock.wait("decoded first page", page).await.unwrap();
    rig.sent(&first).await.answer(SendOutcome::Answered);
    rig.finished(&first).await;

    rig.local_prepare(&live).await.confirm();
    rig.sent(&live).await.answer(SendOutcome::Answered);
    rig.finished(&live).await;
    assert!(!rig.controller.dirty.load(Ordering::Acquire));
    rig.ready(&needs_rescan).await;
    rig.controller.wake();
    assert!(rig.controller.dirty.load(Ordering::Acquire));
    release.send(()).unwrap();
    rig.scanned().await;
    rig.scanned().await;
    rig.sent(&needs_rescan).await.answer(SendOutcome::Answered);
    rig.finished(&needs_rescan).await;
    running.stop(&clock).await;
    assert_eq!(rig.calls(Kind::Send, &first), 1);
    assert_eq!(rig.calls(Kind::Send, &live), 1);
    assert_eq!(rig.calls(Kind::Send, &needs_rescan), 1);
    assert!(rig.rows(State::Ready).await.is_empty());
}

#[tokio::test(start_paused = true)]
async fn confirmation_during_scan_backoff_does_not_consume_or_accelerate_the_scan() {
    let clock = Clock::manual().await;
    let mut rig = Rig::new("confirm-in-scan-backoff", &clock);
    let live = identity("local");
    let ready = identity("only-via-scan");
    rig.controller.startup_barrier().await.unwrap();
    let token = rig.local_prepare(&live).await;
    rig.ready(&ready).await;
    rig.sql(BREAK_READS);
    let running = rig.start();
    let due = rig.scan_retry().await;
    rig.sql(RESTORE_READS);
    rig.controller.wake();
    token.confirm();
    let send = rig.sent(&live).await;
    assert!(send.started < due);
    send.answer(SendOutcome::Answered);
    rig.finished(&live).await;
    assert!(rig.controller.dirty.load(Ordering::Acquire));
    assert_eq!(rig.calls(Kind::Send, &ready), 0);
    clock.reach(due).await;
    let send = rig.sent(&ready).await;
    assert!(send.started >= due);
    send.answer(SendOutcome::Answered);
    rig.finished(&ready).await;
    rig.scanned().await;
    running.stop(&clock).await;
    assert_eq!(rig.calls(Kind::Send, &live), 1);
    assert!(rig.rows(State::Ready).await.is_empty());
}

#[tokio::test(start_paused = true)]
async fn local_promotion_aborts_reconciliation_and_retries_without_another_actor_wake() {
    let clock = Clock::manual().await;
    let mut rig = Rig::new("local-promotion-retry", &clock);
    let id = identity("captured");
    rig.prepare(&id).await;
    rig.controller.startup_barrier().await.unwrap();
    let running = rig.start();
    let pending = rig.reconciled(&id).await;
    rig.scanned().await;
    rig.sql(
        "CREATE TRIGGER reject_promotion BEFORE UPDATE ON spending_withdrawals
             BEGIN SELECT RAISE(FAIL, 'test rejects promotion'); END;",
    );
    rig.local_prepare(&id).await.confirm();
    let due = rig.retry(&id).await;
    assert_eq!(due - Instant::now(), Duration::from_millis(100));
    assert!(pending.answer.is_closed());
    assert_eq!(
        rig.rows(State::Prepared).await,
        [ListedWithdrawal::Prepared(id.clone())]
    );
    clock.reach(due).await;
    let due = rig.retry(&id).await;
    assert_eq!(due - Instant::now(), Duration::from_millis(200));

    // A second confirmation must not replace the first promotion or reset its retry delay.
    rig.local_prepare(&id).await.confirm();
    rig.drained(&id).await;
    rig.drained(&id).await;
    rig.sql("DROP TRIGGER reject_promotion;");
    clock.reach(due).await;
    let send = rig.sent(&id).await;
    assert!(send.started >= due);
    send.answer(SendOutcome::Answered);
    rig.finished(&id).await;
    rig.finished(&id).await; // The retained confirmation finds no row after acknowledgement.
    assert_eq!(rig.controller.counts().missing_at_promotion, 1);
    running.stop(&clock).await;
    assert_eq!(rig.calls(Kind::Reconcile, &id), 1);
    assert_eq!(rig.calls(Kind::Send, &id), 1);
    assert!(rig.rows(State::Ready).await.is_empty());
}

#[tokio::test(start_paused = true)]
async fn local_confirmation_supersedes_a_running_forget_without_losing_its_completion() {
    let clock = Clock::manual().await;
    let mut rig = Rig::new("confirm-replaces-forget", &clock);
    let id = identity("captured");
    rig.prepare(&id).await;
    rig.controller.startup_barrier().await.unwrap();
    let (forget, release) = rig.controller.hooks.hold_write(WritePoint::BeforeForget);
    let running = rig.start();
    rig.scanned().await;
    rig.reconciled(&id)
        .await
        .answer(ReconcileOutcome::NotCommitted);
    clock
        .wait("forget past its claim precheck", forget)
        .await
        .unwrap();
    rig.local_prepare(&id).await.confirm();
    rig.drained(&id).await;
    assert_eq!(rig.calls(Kind::Send, &id), 0);
    // The old work still calls the store. Its claim cannot touch the new row, and its late
    // completion (which would normally request a scan) cannot erase the queued promotion.
    release.send(()).unwrap();
    rig.sent(&id).await.answer(SendOutcome::Answered);
    rig.finished(&id).await;
    running.stop(&clock).await;
    assert_eq!(rig.calls(Kind::Send, &id), 1);
    assert!(rig.rows(State::Prepared).await.is_empty());
    assert!(rig.rows(State::Ready).await.is_empty());
}

#[tokio::test(start_paused = true)]
async fn confirmations_behind_send_and_ack_deliver_only_a_new_preparation() {
    let clock = Clock::manual().await;
    for (name, reprepare) in [("confirm-acked", false), ("confirm-reprepared", true)] {
        let mut rig = Rig::new(name, &clock);
        let id = identity("same-identity");
        rig.ready(&id).await;
        rig.controller.startup_barrier().await.unwrap();
        let running = rig.start();
        let send = rig.sent(&id).await;
        drop(rig.local_prepare(&id).await);
        assert!(rig.rows(State::Prepared).await.is_empty());
        assert_eq!(rig.rows(State::Ready).await.len(), 1);

        rig.local_prepare(&id).await.confirm();
        rig.drained(&id).await;
        assert!(!send.answer.is_closed());
        let late = rig.local_prepare(&id).await;
        let another = rig.local_prepare(&id).await;
        let (ack, release) = rig
            .controller
            .hooks
            .hold_write(WritePoint::AfterAcknowledge);
        send.answer(SendOutcome::Answered);
        clock
            .wait("acknowledgement written but not reported", ack)
            .await
            .unwrap();
        assert!(rig.rows(State::Ready).await.is_empty());
        if reprepare {
            // Both the earlier Ready token and the new token name the exact same identity.
            rig.local_prepare(&id).await.confirm();
            // Consume this notification separately. Otherwise the wait below can pick it
            // up instead of the two late confirmations and release the acknowledgement early.
            rig.drained(&id).await;
            assert_eq!(
                rig.rows(State::Prepared).await,
                [ListedWithdrawal::Prepared(id.clone())]
            );
        }
        late.confirm();
        another.confirm();
        rig.drained(&id).await;
        assert!(!rig.controller.has_local_confirmation(&id));
        assert_eq!(rig.calls(Kind::Send, &id), 1);
        release.send(()).unwrap();
        rig.finished(&id).await;
        if reprepare {
            rig.sent(&id).await.answer(SendOutcome::Answered);
        }
        rig.finished(&id).await;
        assert_eq!(
            rig.controller.counts().missing_at_promotion,
            usize::from(!reprepare)
        );
        running.stop(&clock).await;
        assert_eq!(rig.calls(Kind::Send, &id), if reprepare { 2 } else { 1 });
        assert!(rig.rows(State::Ready).await.is_empty());
        assert!(rig.rows(State::Prepared).await.is_empty());
    }
}

#[tokio::test(start_paused = true)]
async fn a_confirmation_after_the_first_ack_cannot_send_a_third_time() {
    let clock = Clock::manual().await;
    let mut rig = Rig::new("confirm-during-replacement", &clock);
    let id = identity("repeated-confirmation");
    rig.ready(&id).await;
    rig.controller.startup_barrier().await.unwrap();
    let running = rig.start();
    let first = rig.sent(&id).await;
    let late = rig.local_prepare(&id).await;
    let (ack, release) = rig
        .controller
        .hooks
        .hold_write(WritePoint::AfterAcknowledge);
    first.answer(SendOutcome::Answered);
    clock
        .wait("first acknowledgement written", ack)
        .await
        .unwrap();
    rig.local_prepare(&id).await.confirm();
    rig.drained(&id).await;
    release.send(()).unwrap();
    rig.finished(&id).await;

    // This is the other ordering: the next send has already started when the
    // old confirmation arrives. Its final lookup must find the row gone.
    let second = rig.sent(&id).await;
    late.confirm();
    rig.drained(&id).await;
    assert_eq!(rig.controller.counts().missing_at_promotion, 0);
    second.answer(SendOutcome::Answered);
    rig.finished(&id).await;
    rig.finished(&id).await;
    running.stop(&clock).await;
    assert_eq!(rig.controller.counts().missing_at_promotion, 1);
    assert_eq!(rig.calls(Kind::Send, &id), 2);
    assert!(rig.rows(State::Prepared).await.is_empty());
    assert!(rig.rows(State::Ready).await.is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_dropped_local_preparation_is_recovered_but_not_delivered_on_unknown_evidence() {
    let clock = Clock::manual().await;
    let id = identity("no-positive-evidence");
    let mut rig = Rig::new("drop-before-terminal", &clock);
    rig.controller.startup_barrier().await.unwrap();
    let running = rig.start();
    drop(rig.local_prepare(&id).await);
    rig.scanned().await;
    running.stop(&clock).await;
    assert_eq!(rig.calls(Kind::Send, &id), 0);
    assert_eq!(rig.calls(Kind::Reconcile, &id), 0);
    let db = rig.db.clone();
    drop(rig);

    let mut reopened = Rig::open(&db, &clock);
    reopened.controller.startup_barrier().await.unwrap();
    let running = reopened.start();
    reopened
        .reconciled(&id)
        .await
        .answer(ReconcileOutcome::Unknown);
    reopened.retry(&id).await;
    running.stop(&clock).await;
    assert_eq!(reopened.calls(Kind::Send, &id), 0);
    assert_eq!(
        reopened.rows(State::Prepared).await,
        [ListedWithdrawal::Prepared(id)]
    );
}

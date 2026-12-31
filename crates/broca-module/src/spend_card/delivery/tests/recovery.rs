use super::*;

#[tokio::test(start_paused = true)]
async fn unresolved_stays_prepared_without_retry_until_reopen() {
    let clock = Clock::manual().await;
    let mut rig = Rig::new("unresolved-reopen", &clock);
    let id = identity("unresolved");
    rig.prepare(&id).await;
    rig.controller.startup_barrier().await.unwrap();
    let claim = rig
        .controller
        .snapshot
        .lock()
        .unwrap()
        .as_ref()
        .unwrap()
        .claims[0]
        .clone();
    let running = rig.start();
    rig.reconciled(&id)
        .await
        .answer(ReconcileOutcome::Unresolved);
    rig.finished(&id).await;
    rig.scanned().await;
    assert_eq!(rig.controller.counts().unresolved_reconciliations, 1);
    assert!(rig.store.claim_is_current(claim).await.unwrap());

    advance(Duration::from_secs(60)).await;
    rig.controller.wake();
    rig.scanned().await;
    running.stop(&clock).await;
    assert_eq!(rig.calls(Kind::Reconcile, &id), 1);
    assert_eq!(rig.calls(Kind::Send, &id), 0);
    let db = rig.db.clone();
    drop(rig);

    let mut reopened = Rig::open(&db, &clock);
    assert_eq!(
        reopened.rows(State::Prepared).await,
        [ListedWithdrawal::Prepared(id.clone())]
    );
    reopened.controller.startup_barrier().await.unwrap();
    let running = reopened.start();
    reopened
        .reconciled(&id)
        .await
        .answer(ReconcileOutcome::Unresolved);
    reopened.finished(&id).await;
    assert_eq!(reopened.controller.counts().unresolved_reconciliations, 1);
    running.stop(&clock).await;
}

#[tokio::test(start_paused = true)]
async fn unresolved_yields_to_a_local_confirmation_or_a_ready_scan() {
    let clock = Clock::manual().await;
    for (name, local) in [("unresolved-local", true), ("unresolved-ready", false)] {
        let mut rig = Rig::new(name, &clock);
        let id = identity("unresolved-then-confirmed");
        rig.prepare(&id).await;
        rig.controller.startup_barrier().await.unwrap();
        let running = rig.start();
        rig.reconciled(&id)
            .await
            .answer(ReconcileOutcome::Unresolved);
        rig.finished(&id).await;
        rig.scanned().await;

        if local {
            rig.local_prepare(&id).await.confirm();
        } else {
            rig.store.confirm(id.clone()).await.unwrap();
            rig.controller.wake();
        }
        rig.sent(&id).await.answer(SendOutcome::Answered);
        rig.finished(&id).await;
        running.stop(&clock).await;
        assert_eq!(rig.calls(Kind::Reconcile, &id), 1);
        assert_eq!(rig.calls(Kind::Send, &id), 1);
        assert!(rig.fake.discarded.lock().unwrap().contains(&id));
        assert!(rig.rows(State::Prepared).await.is_empty());
        assert!(rig.rows(State::Ready).await.is_empty());
    }
}

#[tokio::test(start_paused = true)]
async fn barrier_is_store_wide_and_only_captures_rows_before_live_work() {
    let clock = Clock::manual().await;
    let mut rig = Rig::new("barrier", &clock);
    let captured = identity("captured");
    rig.prepare(&captured).await;
    rig.controller.startup_barrier().await.unwrap();
    let live = identity("live");
    rig.prepare(&live).await;

    let other = Controller::new(rig.store.clone(), rig.fake.clone(), rig.fake.clone())
        .with_prepare_deadline_for_test(EVENT_HANG_GUARD);
    assert_eq!(other.startup_barrier().await, Err(Error::AlreadyCaptured));
    assert_eq!(
        rig.controller.startup_barrier().await,
        Err(Error::AlreadyCaptured)
    );
    let running = rig.start();
    let repair = rig.reconciled(&captured).await;
    assert_eq!(
        other.run(CancellationToken::new()).await,
        Err(Error::DriverStarted)
    );
    assert_eq!(
        rig.controller.run(CancellationToken::new()).await,
        Err(Error::DriverStarted)
    );
    rig.scanned().await;
    assert!(rig.controller.counts().recovery_ran);
    assert_eq!(rig.calls(Kind::Reconcile, &live), 0);
    assert_eq!(rig.calls(Kind::Send, &live), 0);
    repair.answer(ReconcileOutcome::NotCommitted);
    rig.finished(&captured).await;
    assert_eq!(
        rig.rows(State::Prepared).await,
        [ListedWithdrawal::Prepared(live.clone())]
    );

    rig.store.confirm(live.clone()).await.unwrap();
    rig.controller.wake();
    rig.sent(&live).await.answer(SendOutcome::Answered);
    rig.finished(&live).await;
    running.stop(&clock).await;
    assert_eq!(rig.calls(Kind::Reconcile, &captured), 1);
    assert_eq!(rig.calls(Kind::Send, &live), 1);
    assert_eq!(
        other.run(CancellationToken::new()).await,
        Err(Error::DriverStarted)
    );
    assert_eq!(other.startup_barrier().await, Err(Error::DriverStarted));
}

#[tokio::test(start_paused = true)]
async fn not_committed_answer_cannot_forget_a_later_live_preparation() {
    let clock = Clock::manual().await;
    let mut rig = Rig::new("stale-answer", &clock);
    let id = identity("repeat");
    rig.prepare(&id).await;
    rig.controller.startup_barrier().await.unwrap();
    let running = rig.start();
    let attempt = rig.reconciled(&id).await;
    rig.scanned().await;
    let live = rig.prepare(&id).await;
    attempt.answer(ReconcileOutcome::NotCommitted);
    rig.finished(&id).await;
    rig.scanned().await; // The stale result requested another scan without an actor wake.
    assert!(rig.store.claim_is_current(live).await.unwrap());
    assert_eq!(rig.calls(Kind::Send, &id), 0);

    rig.store.confirm(id.clone()).await.unwrap();
    rig.controller.wake();
    rig.sent(&id).await.answer(SendOutcome::Answered);
    rig.finished(&id).await;
    running.stop(&clock).await;
    assert_eq!(rig.calls(Kind::Reconcile, &id), 1);
    assert_eq!(rig.calls(Kind::Send, &id), 1);
}

#[tokio::test(start_paused = true)]
async fn listed_ready_replaces_running_or_delayed_recovery_without_another_wake() {
    let clock = Clock::manual().await;
    for (name, answer, waiting) in [
        (
            "ready-over-not-committed",
            ReconcileOutcome::NotCommitted,
            false,
        ),
        ("ready-over-unknown", ReconcileOutcome::Unknown, false),
        ("ready-over-delay", ReconcileOutcome::Unknown, true),
    ] {
        let mut rig = Rig::new(name, &clock);
        let id = identity("repeat");
        rig.prepare(&id).await;
        rig.controller.startup_barrier().await.unwrap();
        let running = rig.start();
        let mut attempt = Some(rig.reconciled(&id).await);
        rig.scanned().await;
        let old_due = if waiting {
            attempt.take().unwrap().answer(answer);
            Some(rig.retry(&id).await)
        } else {
            None
        };
        rig.ready(&id).await;
        rig.controller.wake();
        rig.scanned().await;
        if let Some(attempt) = attempt {
            // The late answer may arrive before the cancellation is polled, but is ignored.
            let _ = attempt.answer.send(answer);
        }
        rig.sent(&id).await.answer(SendOutcome::Answered);
        rig.finished(&id).await;
        if let Some(old_due) = old_due {
            clock.reach(old_due).await;
        }
        running.stop(&clock).await;
        assert_eq!(rig.calls(Kind::Reconcile, &id), 1);
        assert_eq!(rig.calls(Kind::Send, &id), 1);
        assert!(rig.rows(State::Ready).await.is_empty());
    }
}

#[tokio::test(start_paused = true)]
async fn exact_confirmation_survives_failed_promotions_and_a_superseding_prepare() {
    let clock = Clock::manual().await;
    let mut rig = Rig::new("promotion-retries", &clock);
    let id = identity("repeat");
    rig.prepare(&id).await;
    rig.controller.startup_barrier().await.unwrap();
    rig.sql(
        "CREATE TRIGGER reject_promotion BEFORE UPDATE ON spending_withdrawals
             BEGIN SELECT RAISE(FAIL, 'test rejects promotion'); END;",
    );
    let running = rig.start();
    let attempt = rig.reconciled(&id).await;
    rig.scanned().await;
    attempt.answer(ReconcileOutcome::Confirmed);
    let first = rig.retry(&id).await;
    assert_eq!(first - Instant::now(), Duration::from_millis(100));
    let reopened = Arc::new(LateResultsStore::open(&rig.db).unwrap());
    assert_eq!(
        reopened
            .list(State::Prepared, None, PAGE_SIZE)
            .await
            .unwrap()
            .rows,
        [ListedWithdrawal::Prepared(id.clone())]
    );
    drop(reopened);
    assert_eq!(rig.calls(Kind::Send, &id), 0);
    let live = rig.prepare(&id).await;
    clock.reach(first).await;
    let second = rig.retry(&id).await;
    assert_eq!(second - Instant::now(), Duration::from_millis(200));
    assert!(rig.store.claim_is_current(live.clone()).await.unwrap());
    assert_eq!(rig.calls(Kind::Send, &id), 0);

    rig.sql("DROP TRIGGER reject_promotion;");
    clock.reach(second).await;
    let send = rig.sent(&id).await;
    assert!(matches!(
        rig.rows(State::Ready).await.as_slice(),
        [ListedWithdrawal::Ready(_)]
    ));
    assert_eq!(
        rig.store.forget_uncommitted(live).await.unwrap(),
        ForgetOutcome::AlreadyReady
    );
    send.answer(SendOutcome::Answered);
    rig.finished(&id).await;
    running.stop(&clock).await;
    assert_eq!(rig.calls(Kind::Reconcile, &id), 1);
    assert_eq!(rig.calls(Kind::Send, &id), 1);
}

#[tokio::test(start_paused = true)]
async fn confirmed_answer_can_arrive_after_its_claim_was_superseded() {
    let clock = Clock::manual().await;
    let mut rig = Rig::new("confirmed-stale-claim", &clock);
    let id = identity("repeat");
    rig.prepare(&id).await;
    rig.controller.startup_barrier().await.unwrap();
    let running = rig.start();
    let reconcile = rig.reconciled(&id).await;
    let live = rig.prepare(&id).await;
    reconcile.answer(ReconcileOutcome::Confirmed);
    let send = rig.sent(&id).await;
    assert_eq!(
        rig.store.forget_uncommitted(live).await.unwrap(),
        ForgetOutcome::AlreadyReady
    );
    send.answer(SendOutcome::Answered);
    rig.finished(&id).await;
    running.stop(&clock).await;
    assert_eq!(rig.calls(Kind::Send, &id), 1);
}

#[tokio::test(start_paused = true)]
async fn forget_retries_with_the_original_claim_without_a_new_reconciliation() {
    let clock = Clock::manual().await;
    for (name, supersede) in [("forget-retries", false), ("forget-superseded", true)] {
        let mut rig = Rig::new(name, &clock);
        let id = identity("repeat");
        rig.prepare(&id).await;
        rig.controller.startup_barrier().await.unwrap();
        rig.sql(
            "CREATE TRIGGER reject_forget BEFORE DELETE ON spending_withdrawals
                 BEGIN SELECT RAISE(FAIL, 'test rejects forget'); END;",
        );
        let running = rig.start();
        rig.reconciled(&id)
            .await
            .answer(ReconcileOutcome::NotCommitted);
        let due = rig.retry(&id).await;
        let live = if supersede {
            Some(rig.prepare(&id).await)
        } else {
            None
        };
        // Keep the rejection in place when superseded: touching SQLite would retry rather
        // than finish if the driver forgot to recheck the original claim.
        if !supersede {
            rig.sql("DROP TRIGGER reject_forget;");
        }
        clock.reach(due).await;
        rig.finished(&id).await;
        if let Some(live) = live {
            assert!(rig.store.claim_is_current(live).await.unwrap());
            assert_eq!(
                rig.rows(State::Prepared).await,
                [ListedWithdrawal::Prepared(id.clone())]
            );
        } else {
            assert!(rig.rows(State::Prepared).await.is_empty());
        }
        running.stop(&clock).await;
        assert_eq!(rig.calls(Kind::Reconcile, &id), 1);
        assert_eq!(rig.calls(Kind::Send, &id), 0);
    }
}

#[tokio::test(start_paused = true)]
async fn four_timed_out_reconciliations_make_room_for_ready_work() {
    let clock = Clock::manual().await;
    let mut rig = Rig::new("shared-attempt-limit", &clock);
    let prepared = ["one", "two", "three", "four"].map(identity);
    for id in &prepared {
        rig.prepare(id).await;
    }
    rig.controller.startup_barrier().await.unwrap();
    let running = rig.start();
    let mut held = Vec::new();
    for _ in 0..4 {
        held.push(
            clock
                .wait("four reconciliation calls", rig.reconciliations.recv())
                .await
                .unwrap(),
        );
    }
    rig.scanned().await;
    let ready = identity("new-ready");
    rig.ready(&ready).await;
    rig.controller.wake();
    rig.scanned().await;
    let start = Instant::now();
    advance(Duration::from_millis(1999)).await;
    assert_eq!(rig.calls(Kind::Send, &ready), 0);
    assert!(held.iter().all(|call| !call.answer.is_closed()));
    clock.reach(start + Duration::from_secs(2)).await;
    rig.sent(&ready).await.answer(SendOutcome::Answered);
    rig.finished(&ready).await;
    let mut retry_at = None;
    for id in &prepared {
        let due = rig.retry(id).await;
        assert_eq!(due - Instant::now(), Duration::from_millis(100));
        retry_at = Some(due);
    }
    assert!(held.iter().all(|call| call.answer.is_closed()));
    assert_eq!(rig.rows(State::Prepared).await.len(), 4);
    clock.reach(retry_at.unwrap()).await;
    for _ in 0..4 {
        let call = clock
            .wait("retried reconciliation", rig.reconciliations.recv())
            .await
            .unwrap();
        let id = call.identity.clone();
        call.answer(ReconcileOutcome::Unknown);
        assert_eq!(
            rig.retry(&id).await - Instant::now(),
            Duration::from_millis(200)
        );
    }
    running.stop(&clock).await;
    assert_eq!(rig.fake.history.lock().unwrap().peak, 4);
    for id in &prepared {
        assert_eq!(rig.calls(Kind::Reconcile, id), 2);
    }
    assert_eq!(rig.calls(Kind::Send, &ready), 1);
    assert_eq!(rig.rows(State::Prepared).await.len(), 4);
}

#[tokio::test(start_paused = true)]
async fn missing_promotion_counts_only_that_row_and_another_identity_still_delivers() {
    let clock = Clock::manual().await;
    let mut rig = Rig::new("missing-promotion", &clock);
    let lost = identity("missing");
    rig.prepare(&lost).await;
    rig.controller.startup_barrier().await.unwrap();
    let running = rig.start();
    let attempt = rig.reconciled(&lost).await;
    rig.sql("DELETE FROM spending_withdrawals;");
    attempt.answer(ReconcileOutcome::Confirmed);
    rig.finished(&lost).await;
    assert_eq!(rig.controller.counts().missing_at_promotion, 1);

    let ready = identity("ready");
    rig.ready(&ready).await;
    rig.controller.wake();
    rig.sent(&ready).await.answer(SendOutcome::Answered);
    rig.finished(&ready).await;
    running.stop(&clock).await;
    assert_eq!(rig.calls(Kind::Reconcile, &lost), 1);
    assert_eq!(rig.calls(Kind::Send, &lost), 0);
    assert_eq!(rig.calls(Kind::Send, &ready), 1);
}

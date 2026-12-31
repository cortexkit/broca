use super::*;

pub(super) const BREAK_READS: &str = "ALTER TABLE spending_withdrawals RENAME TO saved_withdrawals;
                          CREATE TABLE spending_withdrawals (unreadable BLOB);";
pub(super) const RESTORE_READS: &str = "DROP TABLE spending_withdrawals;
                            ALTER TABLE saved_withdrawals RENAME TO spending_withdrawals;";

#[tokio::test(start_paused = true)]
async fn failed_barrier_can_retry_before_actors_start() {
    let clock = Clock::manual().await;
    let mut rig = Rig::new("failed-barrier", &clock);
    let id = identity("startup");
    let previous = rig.prepare(&id).await;
    assert!(matches!(
        rig.controller.prepare(id.clone()).await,
        Err(PrepareError::Unavailable)
    ));
    assert!(rig.store.claim_is_current(previous.clone()).await.unwrap());
    rig.sql(BREAK_READS);
    assert_eq!(
        rig.controller.startup_barrier().await,
        Err(Error::Unavailable)
    );
    assert!(matches!(
        rig.controller.prepare(id.clone()).await,
        Err(PrepareError::Unavailable)
    ));
    assert!(rig.store.claim_is_current(previous.clone()).await.unwrap());
    rig.sql(RESTORE_READS);
    rig.controller.startup_barrier().await.unwrap();
    assert!(!rig.store.claim_is_current(previous).await.unwrap());
    let before_driver = identity("before-driver");
    drop(rig.local_prepare(&before_driver).await);
    let running = rig.start();
    rig.reconciled(&id)
        .await
        .answer(ReconcileOutcome::NotCommitted);
    rig.finished(&id).await;
    assert!(rig.controller.snapshot.lock().unwrap().is_none());
    let after_start = identity("after-driver-start");
    drop(rig.local_prepare(&after_start).await);
    assert_eq!(rig.rows(State::Prepared).await.len(), 2);
    assert_eq!(
        rig.controller.startup_barrier().await,
        Err(Error::DriverStarted)
    );
    running.stop(&clock).await;
    assert!(rig.controller.counts().recovery_ran);
    assert_eq!(rig.calls(Kind::Reconcile, &id), 1);
    assert_eq!(rig.calls(Kind::Send, &id), 0);
}

#[tokio::test(start_paused = true)]
async fn initial_scan_failure_retries_without_a_wake_and_wakes_do_not_shorten_backoff() {
    let clock = Clock::manual().await;
    for (name, wake) in [("scan-unwoken", false), ("scan-wake-backoff", true)] {
        let mut rig = Rig::new(name, &clock);
        let id = identity("ready");
        let prepared = identity("prepared");
        rig.ready(&id).await;
        rig.prepare(&prepared).await;
        rig.sql(BREAK_READS);
        let running = rig.start();
        let first = rig.scan_retry().await;
        assert_eq!(first - Instant::now(), Duration::from_millis(100));
        clock.reach(first).await;
        let second = rig.scan_retry().await;
        assert_eq!(second - Instant::now(), Duration::from_millis(200));
        rig.sql(RESTORE_READS);
        if wake {
            rig.controller.wake();
            rig.controller.wake();
        }
        advance(Duration::from_millis(199)).await;
        clock.reach(second).await;
        let send = rig.sent(&id).await;
        assert!(send.started >= second);
        send.answer(SendOutcome::Answered);
        rig.finished(&id).await;
        rig.scanned().await;
        assert!(!rig.controller.counts().recovery_ran);

        rig.sql(BREAK_READS);
        rig.controller.wake();
        let after_success = rig.scan_retry().await;
        assert_eq!(after_success - Instant::now(), Duration::from_millis(100));
        running.stop(&clock).await;
        rig.sql(RESTORE_READS);
        assert_eq!(rig.calls(Kind::Send, &id), 1);
        assert_eq!(rig.calls(Kind::Reconcile, &prepared), 0);
        assert_eq!(
            rig.rows(State::Prepared).await,
            [ListedWithdrawal::Prepared(prepared)]
        );
    }
}

#[tokio::test(start_paused = true)]
async fn wakes_during_paging_find_a_ready_key_behind_the_cursor_without_flushing_backoff() {
    let clock = Clock::manual().await;
    let mut rig = Rig::new("behind-cursor", &clock);
    let behind = identity("id00");
    let neighbor = identity("id01");
    rig.prepare(&behind).await;
    rig.ready(&neighbor).await;
    for index in 2..34 {
        rig.prepare(&identity(&format!("id{index:02}"))).await;
    }
    let (page, release) = rig.controller.hooks.hold_page(false);
    rig.controller.wake();
    let running = rig.start();
    clock.wait("second raw-key page", page).await.unwrap();
    rig.sent(&neighbor).await.answer(SendOutcome::Unanswered);
    let due = rig.retry(&neighbor).await;
    rig.store.confirm(behind.clone()).await.unwrap();
    for _ in 0..5 {
        rig.controller.wake();
    }
    release.send(()).unwrap();
    rig.scanned().await;
    rig.scanned().await;
    rig.sent(&behind).await.answer(SendOutcome::Answered);
    rig.finished(&behind).await;
    assert_eq!(rig.calls(Kind::Send, &neighbor), 1);

    clock.reach(due).await;
    let retry = rig.sent(&neighbor).await;
    assert!(retry.started >= due);
    retry.answer(SendOutcome::Answered);
    rig.finished(&neighbor).await;
    running.stop(&clock).await;
    assert_eq!(
        rig.controller.hooks.completed_scans.load(Ordering::Relaxed),
        2
    );
    assert_eq!(rig.calls(Kind::Send, &behind), 1);
    assert_eq!(rig.calls(Kind::Send, &neighbor), 2);
    assert_eq!(rig.rows(State::Prepared).await.len(), 32);
}

#[tokio::test(start_paused = true)]
async fn a_page_read_before_acknowledgement_cannot_requeue_the_acknowledged_row() {
    let clock = Clock::manual().await;
    let mut rig = Rig::new("stale-page", &clock);
    let id = identity("ready");
    rig.ready(&id).await;
    let running = rig.start();
    let call = rig.sent(&id).await;
    rig.scanned().await;
    let (page, release) = rig.controller.hooks.hold_page(true);
    rig.controller.wake();
    clock
        .wait("page holding the still-Ready row", page)
        .await
        .unwrap();
    call.answer(SendOutcome::Answered);
    rig.finished(&id).await;
    assert!(rig.rows(State::Ready).await.is_empty());
    rig.controller.wake();
    rig.controller.wake();
    release.send(()).unwrap();
    rig.scanned().await;
    rig.scanned().await;
    running.stop(&clock).await;
    assert_eq!(
        rig.controller.hooks.completed_scans.load(Ordering::Relaxed),
        3
    );
    assert_eq!(rig.calls(Kind::Send, &id), 1);
}

#[tokio::test(start_paused = true)]
async fn invalid_capture_and_scan_rows_are_counted_through_empty_valid_pages() {
    let clock = Clock::manual().await;
    let mut rig = Rig::new("invalid-pages", &clock);
    let id = identity("ready");
    rig.ready(&id).await;
    // The zero prefix sorts every malformed key ahead of the canonical key's format byte.
    rig.sql(
        "WITH RECURSIVE n(v) AS (VALUES (1) UNION ALL SELECT v+1 FROM n WHERE v < 33)
             INSERT INTO spending_withdrawals (key,state)
             SELECT CAST(char(0) || printf('%02d',v) AS BLOB), 'ready' FROM n;",
    );
    rig.controller.startup_barrier().await.unwrap();
    let running = rig.start();
    rig.sent(&id).await.answer(SendOutcome::Answered);
    rig.finished(&id).await;
    rig.scanned().await;
    let counts = rig.controller.counts();
    assert_eq!(
        counts,
        Counts {
            recovery_ran: true,
            capture_invalid_rows: 33,
            last_scan_invalid_rows: 33,
            ..Counts::default()
        }
    );
    running.stop(&clock).await;
    assert_eq!(rig.calls(Kind::Send, &id), 1);
    assert!(rig
        .rows(State::Ready)
        .await
        .into_iter()
        .eq((0..33).map(|_| ListedWithdrawal::Invalid)));
}

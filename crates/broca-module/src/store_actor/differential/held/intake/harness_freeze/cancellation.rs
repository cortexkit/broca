use super::*;
use crate::store_actor::differential::held::harness_freeze::thaw_parked;
use broca_records::record::RunCancelAt;
use broca_session_store::record::{CallOutcome, CancelPoint};

async fn assert_cancelled_once(side: &Side, expected: CallOutcome) {
    cancelled(side).await;
    side.idle().await;
    let records = ledger(side).await;
    let outcomes: Vec<_> = records
        .iter()
        .filter_map(|(_, r)| match r {
            Record::ToolOutcome(outcome) => Some(outcome.outcome),
            _ => None,
        })
        .collect();
    assert_eq!(outcomes, [expected]);
    let ends: Vec<_> = records
        .iter()
        .filter_map(|(_, r)| match r {
            Record::RunEnd(end) => Some(end.reason),
            _ => None,
        })
        .collect();
    assert_eq!(ends, [broca_protocol::RunFinishReason::Cancelled]);
    assert!(side.executor.slots.is_empty());
}

#[tokio::test]
async fn frozen_cancel_intent_with_and_without_a_prior_save_survives_restart_before_its_terminal() {
    for saved_first in [false, true] {
        let source = parked().await;
        let frozen = frozen_from(&source).await;
        let rig = Intake::new(&frozen).await;
        rig.feed.entries.lock().unwrap().truncate(1);
        if saved_first {
            rig.tick().await;
            assert_eq!(rig.feed.acks.lock().unwrap().len(), 1);
            assert_saved_winner(&frozen).await;
            rig.store.forget_cursor("tools").unwrap();
            rig.feed.acks.lock().unwrap().clear();
        }
        let cut = RunCut::default();
        *frozen.executor.before_resume.lock().unwrap() = Some(cut.clone());
        assert_eq!(
            frozen
                .registry
                .route_cancel_at(&frozen.key, RunId("r1".into()), RunCancelAt::Now)
                .await
                .unwrap(),
            CancelOutcome::Ack
        );
        cut.wait("recorded frozen cancel intent before finishing the held batch")
            .await;
        let records = ledger(&frozen).await;
        assert!(records.iter().any(
            |(_, r)| matches!(r, Record::CancelRequest(cancel) if cancel.at == CancelPoint::Now)
        ));
        assert!(records
            .iter()
            .all(|(_, r)| !matches!(r, Record::RunEnd(_) | Record::ToolOutcome(_))));
        rig.feed.refuse_ack.store(saved_first, Ordering::SeqCst);
        assert_eq!(
            rig.intake.tick_for_test("tools").await.is_err(),
            saved_first
        );
        assert_replay_receipts(&rig, &[saved_first.then_some(Disposition::Delivered)]);
        assert_unacked(&rig);
        assert!(frozen.executor.slots.is_empty());

        let cold = frozen.restarted().await;
        let cold_cut = RunCut::default();
        *cold.executor.before_resume.lock().unwrap() = Some(cold_cut.clone());
        let actor = cold.registry.actor_for(&cold.key).await.unwrap();
        cold_cut
            .wait("restart honored the durable cancel intent")
            .await;
        let replay = Intake::for_key(&cold, rig.key.clone()).await;
        replay.feed.entries.lock().unwrap().truncate(1);
        // Frozen startup finishes its pending cancellation before serving commands. Read the
        // copied durable state directly while the recovering actor still owns the writer.
        replay.intake.forget_registry();
        replay.feed.refuse_ack.store(saved_first, Ordering::SeqCst);
        assert_eq!(
            replay.intake.tick_for_test("tools").await.is_err(),
            saved_first
        );
        assert_replay_receipts(&replay, &[saved_first.then_some(Disposition::Delivered)]);
        assert_unacked(&replay);
        replay.feed.refuse_ack.store(false, Ordering::SeqCst);
        if saved_first {
            replay.tick().await;
            assert_eq!(replay.feed.acks.lock().unwrap().len(), 1);
        }
        cut.proceed.notify_one();
        cold_cut.proceed.notify_one();
        assert_cancelled_once(&cold, CallOutcome::Interrupted).await;
        let before = cold.executor.saved_resume_attempts.load(Ordering::SeqCst);
        thaw_parked(&cold, &actor).await;
        replay.store.forget_cursor("tools").unwrap();
        replay.feed.acks.lock().unwrap().clear();
        replay.tick().await;
        assert_eq!(replay.feed.acks.lock().unwrap().len(), 1);
        assert_cancelled_once(&cold, CallOutcome::Interrupted).await;
        assert!(cold.executor.provider.inner.calls().is_empty());
        assert_eq!(
            cold.executor.saved_resume_attempts.load(Ordering::SeqCst),
            before
        );
        assert_eq!(cold.executor.tools.0.load(Ordering::SeqCst), 1);
        assert!(cold.registry.stop_and_seal().await);
        assert!(frozen.registry.stop_and_seal().await);
        assert!(source.registry.stop_and_seal().await);
    }
}

#[cfg(feature = "test-clock")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn deposit_before_now_keeps_ordinary_cancel_close_out_but_never_acks_the_intent() {
    let side = parked().await;
    let rig = Arc::new(Intake::new(&side).await);
    rig.feed.entries.lock().unwrap().truncate(1);
    let cut = RunCut::default();
    *side.executor.before_resume.lock().unwrap() = Some(cut.clone());
    let delivery = tokio::spawn({
        let rig = rig.clone();
        async move { rig.tick().await }
    });
    cut.wait("live deposit started a resume without taking the result yet")
        .await;
    assert_eq!(side.executor.slots.len(), 1);
    assert_eq!(
        side.registry
            .route_cancel_at(&side.key, RunId("r1".into()), RunCancelAt::Now)
            .await
            .unwrap(),
        CancelOutcome::Ack
    );
    assert_unacked(&rig);
    assert_replay_receipts(&rig, &[None]);
    assert!(!delivery.is_finished());
    let retry = Intake::with_store(&side, rig.key.clone(), rig.store.clone());
    retry.feed.entries.lock().unwrap().truncate(1);
    retry.tick().await;
    assert_unacked(&retry);
    assert_replay_receipts(&retry, &[None]);

    let cold = side.restarted().await;
    cold.registry.actor_for(&cold.key).await.unwrap();
    assert_cancelled_once(&cold, CallOutcome::Interrupted).await;
    assert!(cold.executor.provider.inner.calls().is_empty());
    assert!(cold.registry.stop_and_seal().await);

    let (at_sync, sync_reached) = tokio::sync::oneshot::channel();
    let (release, released) = std::sync::mpsc::channel();
    broca_session_store::backend::before_next_log_sync_for_test(store_root(&side), move || {
        at_sync
            .send(())
            .map_err(|_| std::io::Error::other("test left the sync cut"))?;
        released
            .recv_timeout(broca_test_support::EVENT_HANG_GUARD)
            .map_err(std::io::Error::other)
    });
    cut.proceed.notify_one();
    broca_test_support::wait_for(
        "cancel close-out reaches the result sync",
        sync_reached,
        || "no barrier after unblocking the cancelling task".into(),
    )
    .await
    .unwrap();
    assert_unacked(&rig);
    assert_replay_receipts(&rig, &[None]);
    release.send(()).unwrap();
    broca_test_support::wait_for(
        "live intake returns after the cancellation barrier",
        delivery,
        || "the result's waiter did not settle".into(),
    )
    .await
    .unwrap();
    // The ordinary unfrozen close-out takes an answer already in the slot. The run is still
    // cancelled, and intake must reclassify from the terminal rather than credit the intent.
    assert_cancelled_once(&side, CallOutcome::Completed).await;
    assert!(ledger(&side)
        .await
        .iter()
        .all(|(_, r)| !matches!(r, Record::HarnessHeldResult(_))));
    assert_unacked(&rig);
    retry.feed.refuse_ack.store(true, Ordering::SeqCst);
    assert!(retry.intake.tick_for_test("tools").await.is_err());
    assert_replay_receipts(&retry, &[Some(Disposition::NoOp)]);
    retry.feed.refuse_ack.store(false, Ordering::SeqCst);
    retry.tick().await;
    assert_eq!(retry.feed.acks.lock().unwrap().len(), 1);
    assert_cancelled_once(&side, CallOutcome::Completed).await;
    assert_eq!(side.executor.provider.inner.calls().len(), 1);
    assert_eq!(side.executor.tools.0.load(Ordering::SeqCst), 1);
    assert!(side.registry.stop_and_seal().await);
}

#[cfg(feature = "test-clock")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn step_boundary_cancel_allows_an_unpaused_live_waiter_to_sync_its_answer() {
    use super::interleavings::{live_held_key, live_sibling};

    let side = Side::new(true, Cipher::None, vec![release::two_reads("m1")]).await;
    let sibling = live_sibling(&side);
    side.send().await;
    sibling
        .wait("the second tool keeps the live batch unpaused")
        .await;
    let key = live_held_key(&side).await;
    let rig = Arc::new(Intake::for_key(&side, key).await);
    rig.feed.entries.lock().unwrap().truncate(1);
    assert_eq!(
        side.registry
            .route_cancel_at(&side.key, RunId("r1".into()), RunCancelAt::StepBoundary)
            .await
            .unwrap(),
        CancelOutcome::Ack
    );
    let before = ledger(&side).await;
    assert!(before.iter().any(|(_, r)| matches!(r, Record::CancelRequest(cancel) if cancel.at == CancelPoint::StepBoundary)));
    assert!(before
        .iter()
        .all(|(_, r)| !matches!(r, Record::Pause(_) | Record::ToolOutcome(_))));
    let (at_sync, sync_reached) = tokio::sync::oneshot::channel();
    let (release, released) = std::sync::mpsc::channel();
    broca_session_store::backend::before_next_log_sync_for_test(store_root(&side), move || {
        at_sync
            .send(())
            .map_err(|_| std::io::Error::other("test left the sync cut"))?;
        released
            .recv_timeout(broca_test_support::EVENT_HANG_GUARD)
            .map_err(std::io::Error::other)
    });
    let delivery = tokio::spawn({
        let rig = rig.clone();
        async move { rig.tick().await }
    });
    broca_test_support::wait_for(
        "live held result reaches its terminal sync despite boundary cancel",
        sync_reached,
        || "no held terminal barrier while the other tool was still active".into(),
    )
    .await
    .unwrap();
    assert_unacked(&rig);
    assert_replay_receipts(&rig, &[None]);
    release.send(()).unwrap();
    broca_test_support::wait_for("live result acks after its own sync", delivery, || {
        "feed still waiting after the call terminal synced".into()
    })
    .await
    .unwrap();
    assert_eq!(rig.feed.acks.lock().unwrap().len(), 1);
    assert_eq!(rig.delivery.calls.load(Ordering::SeqCst), 1);
    let after = ledger(&side).await;
    assert!(after.iter().any(|(_, r)| matches!(r, Record::ToolOutcome(outcome) if outcome.tool_call_id.0 == "c1" && outcome.outcome == CallOutcome::Completed)));
    assert!(after
        .iter()
        .all(|(_, r)| !matches!(r, Record::HarnessHeldResult(_) | Record::RunEnd(_))));
    sibling.proceed.notify_one();
    cancelled(&side).await;
    let (end, calls) = terminal(&side).await;
    assert_eq!(end, "cancelled");
    assert_eq!(calls.len(), 2);
    assert_eq!(side.executor.provider.inner.calls().len(), 1);
    assert!(side.registry.stop_and_seal().await);
}

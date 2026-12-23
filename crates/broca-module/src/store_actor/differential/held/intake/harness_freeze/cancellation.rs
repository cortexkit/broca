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
async fn deposit_before_now_keeps_ordinary_cancel_close_out_and_settles_the_feed() {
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
    assert!(!delivery.is_finished());
    let retry = Intake::with_store(&side, rig.key.clone(), rig.store.clone());
    retry.feed.entries.lock().unwrap().truncate(1);
    // Without a freeze the cancel request alone settles the feed, though the run's end isn't
    // written yet.
    retry.tick().await;
    assert_eq!(retry.feed.acks.lock().unwrap().len(), 1);
    assert_replay_receipts(&retry, &[Some(Disposition::NoOp)]);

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
    release.send(()).unwrap();
    broca_test_support::wait_for(
        "live intake returns after the cancellation barrier",
        delivery,
        || "the result's waiter did not settle".into(),
    )
    .await
    .unwrap();
    // The ordinary unfrozen close-out takes an answer already in the slot. The run is still
    // cancelled, and the entry that brought the answer stays settled as undelivered.
    assert_cancelled_once(&side, CallOutcome::Completed).await;
    assert!(ledger(&side)
        .await
        .iter()
        .all(|(_, r)| !matches!(r, Record::HarnessHeldResult(_))));
    assert_replay_receipts(&rig, &[Some(Disposition::NoOp)]);
    assert_eq!(side.executor.provider.inner.calls().len(), 1);
    assert_eq!(side.executor.tools.0.load(Ordering::SeqCst), 1);
    assert!(side.registry.stop_and_seal().await);
}

#[tokio::test]
async fn step_boundary_cancel_settles_the_feed_while_a_live_waiter_is_open() {
    use super::interleavings::{live_held_key, live_sibling};

    let side = Side::new(true, Cipher::None, vec![release::two_reads("m1")]).await;
    let sibling = live_sibling(&side);
    side.send().await;
    sibling
        .wait("the second tool keeps the live batch unpaused")
        .await;
    let key = live_held_key(&side).await;
    let rig = Intake::for_key(&side, key).await;
    rig.feed.entries.lock().unwrap().truncate(1);
    assert_eq!(
        side.registry
            .route_cancel_at(&side.key, RunId("r1".into()), RunCancelAt::StepBoundary)
            .await
            .unwrap(),
        CancelOutcome::Ack
    );
    assert!(ledger(&side).await.iter().all(|(_, r)| !matches!(
        r,
        Record::Pause(_) | Record::ToolOutcome(_) | Record::RunEnd(_)
    )));
    rig.tick().await;
    assert_eq!(rig.feed.acks.lock().unwrap().len(), 1);
    assert_replay_receipts(&rig, &[Some(Disposition::NoOp)]);
    assert_eq!(rig.delivery.calls.load(Ordering::SeqCst), 0);

    sibling.proceed.notify_one();
    cancelled(&side).await;
    side.idle().await;
    let after = ledger(&side).await;
    assert!(after
        .iter()
        .any(|(_, r)| matches!(r, Record::ToolOutcome(outcome)
        if outcome.tool_call_id.0 == "c1" && outcome.outcome == CallOutcome::Interrupted)));
    assert_eq!(side.executor.provider.inner.calls().len(), 1);
    assert!(side.registry.stop_and_seal().await);
}

/// A frozen chat can hold a provider's feed when its run was asked to stop and the end was never
/// written, as after a crash or on a full disk. The next start writes the end, since it opens
/// every session with a registered call, and a thaw settles the result without it.
#[tokio::test]
async fn a_frozen_cancel_without_its_end_holds_the_feed_until_a_start_or_the_thaw() {
    let source = parked().await;
    for at in [CancelPoint::Now, CancelPoint::StepBoundary] {
        for thawed in [false, true] {
            let side = source.restarted().await;
            let cancel = Record::CancelRequest(broca_session_store::record::CancelRequest {
                run_id: "r1".into(),
                at,
            });
            seed(&side, &[freeze(), cancel]).await;
            let rig = Intake::new(&side).await;
            rig.feed.entries.lock().unwrap().truncate(1);
            for _ in 0..2 {
                rig.tick().await;
                assert_unacked(&rig);
                assert_replay_receipts(&rig, &[None]);
            }
            assert_eq!(
                side.registry.slot_state(&side.key),
                None,
                "nothing opened it"
            );
            if thawed {
                seed(
                    &side,
                    &[crate::store_actor::differential::held::harness_freeze::thaw()],
                )
                .await;
                rig.tick().await;
                assert_eq!(side.registry.slot_state(&side.key), None);
            } else {
                let (opened, failed) = side
                    .registry
                    .open_registered_sessions(vec![side.key.clone()], 1)
                    .await;
                assert_eq!((opened, failed.len()), (1, 0));
                assert_cancelled_once(&side, CallOutcome::Interrupted).await;
                rig.tick().await;
            }
            assert_eq!(rig.feed.acks.lock().unwrap().len(), 1);
            assert_replay_receipts(&rig, &[Some(Disposition::NoOp)]);
            assert_eq!(rig.delivery.calls.load(Ordering::SeqCst), 0);
            assert!(side.executor.provider.inner.calls().is_empty());
            assert!(side.registry.stop_and_seal().await);
        }
    }
    assert!(source.registry.stop_and_seal().await);
}

/// The same with a run that was still working on another call when the process ended: it isn't
/// paused, so the actor is asked, and opening the session writes the end.
#[tokio::test]
async fn a_frozen_cancel_of_an_unpaused_run_is_ended_by_the_open_that_intake_asks_for() {
    use super::interleavings::{live_held_key, live_sibling};

    let live = Side::new(true, Cipher::None, vec![release::two_reads("m1")]).await;
    let sibling = live_sibling(&live);
    live.send().await;
    sibling
        .wait("the second tool keeps the live batch unpaused")
        .await;
    let key = live_held_key(&live).await;
    let side = live.restarted().await;
    let cancel = Record::CancelRequest(broca_session_store::record::CancelRequest {
        run_id: "r1".into(),
        at: CancelPoint::StepBoundary,
    });
    seed(&side, &[freeze(), cancel]).await;
    let rig = Intake::for_key(&side, key).await;
    rig.feed.entries.lock().unwrap().truncate(1);
    rig.tick().await;
    side.idle().await;
    let ends = ledger(&side)
        .await
        .iter()
        .filter(|(_, r)| matches!(r, Record::RunEnd(_)))
        .count();
    assert_eq!(ends, 1);
    assert_eq!(rig.feed.acks.lock().unwrap().len(), 1);
    assert_replay_receipts(&rig, &[Some(Disposition::NoOp)]);
    assert!(side.executor.provider.inner.calls().is_empty());
    assert!(side.registry.stop_and_seal().await);
    sibling.proceed.notify_one();
    live.idle().await;
    assert!(live.registry.stop_and_seal().await);
}

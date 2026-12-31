use super::*;
use crate::store_actor::ordered::QueueRunStarts;
use crate::store_actor::selected_turn_tests::admission::backend::{Disk, IoProbe};
use broca_session_store::record::Retraction;
use std::path::PathBuf;
use std::sync::atomic::AtomicU64;

struct Root(PathBuf);

impl Drop for Root {
    fn drop(&mut self) {
        broca_test_support::remove_rig_dir(&self.0);
    }
}

struct Fixture {
    root: Root,
    io: Arc<IoProbe>,
    rig: Rig,
    actor: StoreActor<Disk>,
    object: String,
}

impl Fixture {
    async fn new(
        mode_reader: bool,
        pause: Option<PauseReason>,
        marked_interrupt: bool,
        routed: bool,
    ) -> Self {
        let (rig, mut seed, mut start) = ordinary_start(Cipher::None).await;
        start.refuse_spend_limit = pause.is_none().then_some(true);
        start.auth_selection = routed.then(cold::routed);
        let feature = "sub-floor-seed";
        let mut records = if mode_reader {
            queued(&mut seed, feature, true, None)
        } else {
            mixed::selected(&mut seed, feature, false, "earlier")
        };
        records.push(Record::Retraction(Retraction {
            submission_id: feature.into(),
            failure: None,
            ended: None,
        }));
        let input = interrupt(&mut seed, "marked", marked_interrupt);
        seed.session.close().await.unwrap();

        let root = Root(broca_test_support::scratch_root().join(format!(
            "interrupt-read-{}",
            broca_session_store::codec::hex(&broca_session_store::keys::random_id().0)
        )));
        let io = Arc::new(IoProbe::default());
        let backend = Disk::new(&root.0, io.clone());
        let address = SessionAddr(ADDR.into());
        let mut session = Session::create(
            backend.clone(),
            address.clone(),
            triple(),
            &deployment(),
            false,
        )
        .await
        .unwrap();
        session.append(&records, true).await.unwrap();
        session.append(&[input], true).await.unwrap();
        let sealed = session.seal(None, 2).await.unwrap();
        let object = format!("{}/l", broca_session_store::codec::hex(&sealed.change.0));
        let mut records = vec![Record::RunStart(start)];
        records.extend(pause.map(cold::pause));
        session.append(&records, true).await.unwrap();
        session.close().await.unwrap();
        let session = Session::load(backend, address, &triple(), &deployment())
            .await
            .unwrap();
        let actor = StoreActor::new(
            bind(),
            session,
            rig.executor.clone(),
            Box::new(rig.parts.clone()),
        );
        assert_eq!(actor.reads_refusal_mode(), mode_reader);
        assert_eq!(actor.reads_selected_turns(), !mode_reader);
        Self {
            root,
            io,
            rig,
            actor,
            object,
        }
    }

    fn hide_folded_mode(&mut self) {
        self.actor.session.operations.queue[0].refuse_spend_limit = None;
        self.actor.session.operations.marked_send_count = 0;
    }

    async fn reopen(self) -> Self {
        let Self {
            root,
            io,
            rig,
            actor,
            object,
        } = self;
        let backend = actor.session.backend().clone();
        let address = actor.session.address().clone();
        actor.session.close().await.unwrap();
        let session = Session::load(backend, address, &triple(), &deployment())
            .await
            .unwrap();
        let actor = StoreActor::new(
            bind(),
            session,
            rig.executor.clone(),
            Box::new(rig.parts.clone()),
        );
        Self {
            root,
            io,
            rig,
            actor,
            object,
        }
    }

    async fn close(self) {
        self.actor.session.close().await.unwrap();
        drop(self.root);
    }
}

#[tokio::test]
async fn refusal_order_interrupt_original_retries_only_with_the_mode_reader() {
    for (mode_reader, pause, marked_interrupt) in [
        (true, Some(PauseReason::AuthRequired), false),
        (true, Some(PauseReason::AuthRequired), true),
        (true, None, false),
        (true, None, true),
        (false, Some(PauseReason::AuthRequired), false),
    ] {
        let mut f = Fixture::new(mode_reader, pause, marked_interrupt, false).await;
        if marked_interrupt {
            f.hide_folded_mode();
        }
        let now = Arc::new(AtomicU64::new(broca_core::clock::epoch_millis().unwrap()));
        let clock = now.clone();
        f.actor = f
            .actor
            .with_clock(Arc::new(move || clock.load(Ordering::Relaxed)));
        let reads = f.io.fail_reads_after(f.object.clone(), 0);
        let before = f.actor.session.position();
        f.actor.recover().await;
        assert!(reads.load(Ordering::Relaxed) > 0);
        assert_eq!(f.actor.session.position(), before);
        assert!(
            f.actor.run.is_none(),
            "{mode_reader} {pause:?} {marked_interrupt}"
        );
        assert_eq!(f.rig.calls(), 0);
        let deadline = f.actor.queued_send_deadline();
        f.io.clear_faults();
        if mode_reader {
            let deadline = deadline.expect("a transient interrupt-original read has an alarm");
            assert!(deadline > now.load(Ordering::Relaxed));
            now.store(deadline, Ordering::Relaxed);
            f.actor.wake_queued_send().await;
            if !marked_interrupt {
                tokio::time::timeout(EVENT_HANG_GUARD, f.actor.run_to_end())
                    .await
                    .unwrap();
                let records = f.actor.session.open_log_records().await.unwrap();
                assert_eq!(records.iter().filter(|(_, record)| matches!(record,
                    Record::RunEnd(end) if end.run_id == "original" && end.reason == RunFinishReason::Cancelled
                )).count(), 1);
                assert_eq!(
                    f.actor.session.operations.run.as_ref().unwrap().run_id,
                    "marked"
                );
                assert_eq!(f.rig.calls(), 1);
                assert!(f.actor.session.operations.queue.is_empty());
            }
        } else {
            assert_eq!(
                deadline, None,
                "v32 alone does not retry interrupt classification"
            );
        }
        assert_eq!(f.actor.queued_send_deadline(), None);
        if marked_interrupt || !mode_reader {
            assert_eq!(f.actor.session.position(), before);
            assert_eq!(f.actor.unfinished_run().unwrap().paused, pause);
            assert!(f.actor.unfinished_run().unwrap().cancel.is_none());
            assert!(f.actor.run.is_none());
            assert_eq!(f.rig.calls(), 0);
            assert_eq!(f.actor.session.operations.queue[0].submission_id, MARKED);
        }
        f.close().await;
    }
}

#[tokio::test]
async fn refusal_order_repeated_interrupt_must_verify_then_read_its_current_original() {
    for (marked_interrupt, succeeds) in [
        (true, Some(0)),
        (true, Some(1)),
        (true, None),
        (false, None),
    ] {
        let mut f = Fixture::new(
            true,
            Some(PauseReason::AuthRequired),
            marked_interrupt,
            true,
        )
        .await;
        // With the spending-refusal marker on the in-memory queue entry, the repeat verifies its
        // identity but has no reason to reread the original to authorize cancellation. Otherwise,
        // admission also reads the original once when it checks which queued send starts first.
        // Count that extra read separately, with the original's segment layout already warm.
        let verified_reads = if succeeds == Some(1) {
            let _probe = CloseOutProbe::attach(&mut f.actor);
            assert!(f.actor.queued(MARKED).await.unwrap().is_some());
            let reads = f.io.fail_reads_after(f.object.clone(), usize::MAX);
            assert_pending(
                live(&mut f.actor, "marked", Delivery::Interrupt, None).await,
                "marked",
            );
            let folded_reads = reads.load(Ordering::Relaxed);
            f.hide_folded_mode();
            assert!(matches!(
                f.actor
                    .queued_run_starts(Some(&RunId("marked".into())))
                    .await,
                Ok(QueueRunStarts::OnlyThisSend)
            ));
            let verified_reads = reads.load(Ordering::Relaxed);
            assert!(folded_reads > 0 && verified_reads > folded_reads);
            f.io.clear_faults();
            f = f.reopen().await;
            assert!(f.actor.queued(MARKED).await.unwrap().is_some());
            verified_reads
        } else {
            0
        };
        if marked_interrupt {
            f.hide_folded_mode();
        }
        let reads = succeeds.map(|_| f.io.fail_reads_after(f.object.clone(), verified_reads));
        let before = f.actor.session.position();
        let ends = Arc::new(cold::Ends::default());
        f.actor = f.actor.with_run_events(ends.clone());
        let probe = marked_interrupt.then(|| CloseOutProbe::attach(&mut f.actor));
        let answer = live(&mut f.actor, "marked", Delivery::Interrupt, None).await;
        if succeeds == Some(0) {
            assert!(
                matches!(answer, SendOutcome::Transient(ref message)
                if message == "broca could not read the record of this send. Try again."),
                "{answer:?}"
            );
            assert_eq!(f.actor.queued_send_deadline(), None);
        } else {
            assert!(
                matches!(answer, SendOutcome::Pending { .. }),
                "{succeeds:?}: {answer:?} (after {verified_reads} successful reads)"
            );
            assert_pending(answer, "marked");
        }
        if let Some(reads) = reads {
            let attempts = reads.load(Ordering::Relaxed);
            assert!(
                attempts > verified_reads,
                "read attempts {attempts}, verified reads {verified_reads}"
            );
            f.io.clear_faults();
        }
        if succeeds == Some(1) {
            assert!(
                f.actor.queued_send_deadline().is_some(),
                "the failed read was the guard's, not the repeat's"
            );
        }
        if marked_interrupt {
            assert_eq!(f.actor.session.position(), before);
            assert!(f.actor.unfinished_run().unwrap().cancel.is_none());
            assert_eq!(
                f.actor.paused(),
                Some((RunId("original".into()), PauseReason::AuthRequired))
            );
            assert!(f.actor.run.is_none());
            assert_eq!(f.actor.session.operations.queue[0].submission_id, MARKED);
            assert!(ends.0.lock().unwrap().is_empty());
            let (probe, budget) = probe.unwrap();
            probe.assert_quiet(&budget);
            assert_eq!(f.rig.calls(), 0);
        } else {
            tokio::time::timeout(EVENT_HANG_GUARD, f.actor.run_to_end())
                .await
                .unwrap();
            assert!(f.actor.session.open_log_records().await.unwrap().iter().any(|(_, record)| matches!(record,
                Record::RunEnd(end) if end.run_id == "original" && end.reason == RunFinishReason::Cancelled
            )));
            assert_eq!(f.rig.calls(), 1);
            assert!(f.actor.session.operations.queue.is_empty());
            assert_eq!(ends.0.lock().unwrap().len(), 1);
        }
        f.close().await;
    }
}

#[tokio::test]
async fn refusal_order_recorded_cancel_predicts_marked_run_end_without_reading_interrupt() {
    use broca_session_store::record::{CancelPoint, CancelRequest};

    let mut f = Fixture::new(true, None, true, true).await;
    f.hide_folded_mode();
    f.actor
        .session
        .append(
            &[Record::CancelRequest(CancelRequest {
                run_id: "original".into(),
                at: CancelPoint::Now,
                reason: None,
            })],
            true,
        )
        .await
        .unwrap();
    let reads = f.io.fail_reads_after(f.object.clone(), 0);
    let facts =
        crate::store_status::run_facts(&f.actor.session, &f.actor.parts, "original", false, None)
            .await
            .unwrap();
    let reply = crate::store_status::status_response(facts, "original", None).unwrap();
    assert_eq!(serde_json::to_value(reply).unwrap()["state"], "cancelled");
    assert_eq!(reads.load(Ordering::Relaxed), 0);

    f.io.clear_faults();
    f.actor.recover().await;
    finish(&mut f.actor, "original", RunFinishReason::Cancelled).await;
    assert_eq!(f.rig.calls(), 0);
    f.close().await;
}

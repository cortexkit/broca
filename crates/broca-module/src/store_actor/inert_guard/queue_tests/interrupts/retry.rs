use super::*;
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
        start.auth_selection = routed.then(cold::routed);
        if pause.is_none() {
            endings::paid_start(&mut start);
        }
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
        if pause.is_none() {
            records.extend([endings::step_start(), endings::refusal()]);
        }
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
            finish(&mut f.actor, "original", RunFinishReason::Cancelled).await;
            let run = f.actor.session.operations.run.as_ref().unwrap();
            assert_eq!(run.run_id, "marked");
            assert_eq!(
                run.start.as_ref().unwrap().refuse_spend_limit,
                marked_interrupt.then_some(true)
            );
            assert_eq!(f.rig.calls(), 1);
            assert!(f.actor.session.operations.queue.is_empty());
        } else {
            assert_eq!(
                deadline, None,
                "v32 alone does not retry interrupt classification"
            );
        }
        assert_eq!(f.actor.queued_send_deadline(), None);
        if !mode_reader {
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
    for marked in [false, true] {
        let mut f = Fixture::new(true, Some(PauseReason::AuthRequired), marked, true).await;
        let reads = f.io.fail_reads_after(f.object.clone(), 0);
        let before = f.actor.session.position();
        let answer = if marked {
            retry_marked_interrupt(&mut f.actor).await
        } else {
            live(&mut f.actor, "marked", Delivery::Interrupt, None).await
        };
        assert!(
            matches!(answer, SendOutcome::Transient(ref message)
            if message == "broca could not read the record of this send. Try again."),
            "{answer:?}"
        );
        assert!(reads.load(Ordering::Relaxed) > 0);
        assert_eq!(f.actor.queued_send_deadline(), None);
        assert_eq!(f.actor.session.position(), before);
        assert_eq!(
            f.actor.paused(),
            Some((RunId("original".into()), PauseReason::AuthRequired))
        );
        assert!(f.actor.unfinished_run().unwrap().cancel.is_none());
        assert_eq!(f.rig.calls(), 0);

        f.io.clear_faults();
        let answer = if marked {
            retry_marked_interrupt(&mut f.actor).await
        } else {
            live(&mut f.actor, "marked", Delivery::Interrupt, None).await
        };
        assert_pending(answer, "marked");
        finish(&mut f.actor, "original", RunFinishReason::Cancelled).await;
        assert_eq!(f.rig.calls(), 1);
        assert!(f.actor.session.operations.queue.is_empty());
        f.close().await;
    }
}

#[tokio::test]
async fn refusal_order_recorded_cancel_predicts_marked_run_end_without_reading_interrupt() {
    use broca_session_store::record::{CancelPoint, CancelRequest};

    let mut f = Fixture::new(true, None, true, true).await;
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
    assert_eq!(f.rig.calls(), 1);
    f.close().await;
}

use broca_core::{
    hooks::{HookAnswer, HookCall},
    HookPlane, HookUnavailable,
};
use broca_protocol::SessionScope;
use tokio::sync::Notify;

use super::*;

cipher_tests!(
    linked_send_queues_from_one_staging_after_transforms,
    queued_staging_owns_its_bytes_after_expiry
);

#[derive(Default)]
struct TransformGate {
    slow: AtomicBool,
    reached: Notify,
    resume: Notify,
}

#[async_trait]
impl HookPlane for TransformGate {
    async fn hook(
        &self,
        _: &str,
        _: &BindIdentity,
        _: Option<&SessionScope>,
        _: HookCall,
    ) -> Result<HookAnswer, HookUnavailable> {
        if self.slow.load(Ordering::Relaxed) {
            self.reached.notify_one();
            self.resume.notified().await;
        }
        Ok(serde_json::from_value(json!({"answer": "ops", "ops": []})).unwrap())
    }
}

async fn linked_send_queues_from_one_staging_after_transforms(cipher: Cipher) {
    for delivery in [Delivery::Queue, Delivery::Steer] {
        let mut store = Rendered::new(true, three_texts(), true, cipher).await;
        let gate = Arc::new(TransformGate::default());
        let script = Arc::new(crate::store_actor::tests::Gated {
            inner: broca_core::provider::StubProvider::new(three_texts()),
            gate: store.side.gate.clone(),
            render_config: Some(image_render_config()),
            notes_sends: false,
            hold: None,
            attempt_digest: None,
            draft_shape: None,
        });
        store.side.registry = registry_with_executor(
            &store.side.dir,
            Arc::new(RenderExecutor {
                script,
                sent: Arc::clone(&store.sent),
                compactor: None,
                fork_sent: None,
                hooks: Some(gate.clone()),
            }),
            None,
            cipher,
        )
        .await;
        let png = bytes_of(PNG);
        let reference = inspect_media(&png, "image/png").unwrap();
        let [_intact, damaged] = plant_two_copies(&store.side, &reference, &png).await;
        std::fs::remove_file(&damaged).unwrap();

        let manifest = super::super::super::controls::noting_plan("pass");
        let first = send_planned(&store, "first", text("start"), &manifest).await;
        assert!(matches!(first, SendOutcome::Active { .. }), "{first:?}");
        if delivery == Delivery::Queue {
            store.side.release_to_idle().await;
        }
        let runtime = store.side.registry.store_runtime().unwrap();
        let first = runtime
            .current_view(&store.side.key)
            .await
            .unwrap()
            .unwrap()
            .next_seq();
        let attempts = || crate::person_media::STAGING_ATTEMPTS.with(std::cell::Cell::get);
        let before = attempts();
        gate.slow.store(true, Ordering::Relaxed);
        let mut pending = std::pin::pin!(store.side.deliver(
            "linked",
            photo("restored during transforms", &[ID]),
            delivery
        ));
        broca_test_support::wait_for("the linked send's transform starts", async {
            tokio::select! {
                _ = gate.reached.notified() => {},
                answer = &mut pending => panic!("the send did not reach its transform: {answer:?}"),
            }
        }, || "the media should have staged before the hook".into()).await;
        if delivery == Delivery::Steer {
            store.side.gate.as_ref().unwrap().notify_one();
            broca_test_support::wait_until("the run ends while the steer transforms", || async {
                let view = runtime
                    .current_view(&store.side.key)
                    .await
                    .unwrap()
                    .unwrap();
                view.operations
                    .run
                    .as_ref()
                    .unwrap()
                    .finished
                    .is_some()
                    .then_some(())
                    .ok_or_else(|| "the run is still executing".into())
            })
            .await;
        }
        store.side.registry.begin_accepting_drain(u64::MAX);
        std::fs::remove_file(links::origin(&store.side)).unwrap();
        gate.resume.notify_one();
        let outcome = pending.await;
        assert!(
            matches!(outcome, SendOutcome::Pending { .. }),
            "{outcome:?}"
        );
        assert_eq!(attempts(), before + 1);
        let view = runtime
            .current_view(&store.side.key)
            .await
            .unwrap()
            .unwrap();
        let records = view.ledger_records_from(first).await.unwrap();
        let (seq, queued) = records
            .iter()
            .find(|(_, record)| matches!(record, Record::QueuedSend(_)))
            .expect("the accepting queue record");
        let pointers = stored_media(queued);
        assert_eq!(pointers.len(), 1);
        let object = pointers[0].1.clone();
        assert_eq!(object.seq, *seq);
        assert_eq!(
            view.read_stored_media_copy(&StoredMediaCopy {
                record_seq: *seq,
                reference,
                object
            })
            .await
            .unwrap(),
            png
        );
        assert!(!damaged.exists());
    }
}

async fn queued_staging_owns_its_bytes_after_expiry(cipher: Cipher) {
    let store = both(three_texts(), true, cipher).await;
    let png = bytes_of(PNG);
    let id = store.side.uploaded(&png).await;
    let outcome = store
        .side
        .send("queued", photo("queued upload", &[&id]))
        .await;
    assert!(
        matches!(outcome, SendOutcome::Pending { .. }),
        "{outcome:?}"
    );
    let staging = store.side.dir.join("media-uploads");
    std::fs::remove_file(staging.join("refs").join(&id)).unwrap();
    std::fs::remove_file(staging.join("objects").join(&id)).unwrap();
    // Neither staging nor a link lookup can rescue this upload as the queue drains.
    std::fs::remove_file(staging.join("uploads.lock")).unwrap();
    let origin = links::origin(&store.side);
    assert_eq!(std::fs::read(&origin).unwrap().len(), 16);
    std::fs::remove_file(&origin).unwrap();
    std::fs::create_dir(origin).unwrap();
    store.side.release_to_idle().await;
    let sent = store.sent();
    let body = String::from_utf8_lossy(sent.last().unwrap().as_ref().unwrap());
    assert!(
        body.contains("queued upload") && body.contains(&base64(&png)),
        "{body}"
    );
}

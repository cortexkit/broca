use broca_records::session_storage::StorageClass;
use broca_session_store::{backend::SessionAddr, session::Session};

use super::*;

cipher_tests!(
    upload_acceptance_replay_and_fresh_resend_after_seal,
    upload_acceptance_outlives_queued_admission_refusal,
);

pub(super) async fn sealed(mut store: Rendered) -> Rendered {
    assert!(store.side.registry.stop_and_seal().await);
    let runtime = store.side.registry.store_runtime().unwrap();
    let mut writer = Session::load(
        runtime.backend(StorageClass::Ordinary),
        SessionAddr(broca_core::session_addr(&store.side.key)),
        &crate::store_open::triple(&store.side.key),
        runtime.deployment(),
    )
    .await
    .unwrap();
    let before = writer.position();
    writer.seal(None, 1_000).await.unwrap();
    assert_ne!(before, writer.position());
    writer.close().await.unwrap();
    store.side.registry = registry(
        &store.side.dir,
        None,
        three_texts(),
        None,
        &store.sent,
        None,
        store.side.cipher,
    )
    .await;
    assert!(store.side.registry.open_handle(&store.side.key).is_none());
    store
}

async fn upload_acceptance_replay_and_fresh_resend_after_seal(cipher: Cipher) {
    let store = Rendered::new(true, three_texts(), false, cipher).await;
    let upload = Upload::staged(&store.side, PNG, "image/gif");
    let first = || photo("the first upload", &[&upload.id]);
    let active = serve_send(
        &store.side,
        "first",
        Some("key"),
        first(),
        Delivery::Queue,
        None,
    )
    .await;
    let Ok(SendResponse::Active { run_id, .. }) = active else {
        panic!("expected a direct start: {active:?}");
    };
    store.side.idle().await;
    assert_rendered(&store, "the first upload", &[&upload]);
    upload.remove_staging(&store.side);
    let expected = json!([upload.expected_link(&store.side)]);
    let store = sealed(store).await;
    upload.assert_reader_replies(&store.side).await;
    let before = receipts(&records(&store.side).await);
    assert!(matches!(before.as_slice(), [(_, Owner::Start, list)] if list == &expected));

    let replay = serve_send(
        &store.side,
        "first",
        Some("key"),
        first(),
        Delivery::Queue,
        None,
    )
    .await;
    assert!(
        matches!(replay, Ok(SendResponse::Finished {run_id: replayed, ..}) if replayed == run_id)
    );
    assert_eq!(receipts(&records(&store.side).await), before);
    assert_eq!(
        store.sent().len(),
        1,
        "replay returns a receipt without calling the model"
    );

    let fresh = serve_send(
        &store.side,
        "resend",
        Some("new-key"),
        photo("the fresh resend", &[&upload.id]),
        Delivery::Queue,
        None,
    )
    .await;
    assert!(
        matches!(fresh, Ok(SendResponse::Active { .. })),
        "{fresh:?}"
    );
    store.side.idle().await;
    assert_eq!(store.sent().len(), 2);
    assert_rendered(&store, "the fresh resend", &[&upload]);
    let after = receipts(&records(&store.side).await);
    assert_eq!(&after[..1], before.as_slice());
    assert!(matches!(&after[1..], [(_, Owner::Start, list)] if list == &expected));
}

pub(super) fn render_executor(
    store: &Rendered,
    steps: Vec<Vec<NormalizedEvent>>,
) -> RenderExecutor {
    RenderExecutor {
        script: Arc::new(crate::store_actor::tests::Gated {
            inner: broca_core::provider::StubProvider::new(steps),
            gate: store.side.gate.clone(),
            render_config: Some(image_render_config()),
            notes_sends: false,
            hold: None,
            attempt_digest: None,
            draft_shape: None,
        }),
        sent: store.sent.clone(),
        compactor: None,
        fork_sent: None,
        hooks: None,
    }
}

pub(super) struct RefuseAdmission(pub(super) RenderExecutor);

#[async_trait]
impl RunExecutor for RefuseAdmission {
    async fn media_profile(
        &self,
        request: &SubmissionRequest,
    ) -> Result<Option<Box<broca_provider::media_profile::MediaProfile>>, RunError> {
        self.0.media_profile(request).await
    }

    async fn execute_on_store(
        &self,
        job: StoreRunJob,
        out: mpsc::Sender<OutputEvent>,
    ) -> StoreRunEnd {
        if job.req.run_id.0.starts_with("refuse-admission") {
            return StoreRunEnd {
                parts: job.parts,
                result: Err(StoreRunError::Admission(RunError::WaitingCantHelp(
                    "synthetic admission refusal".into(),
                ))),
            };
        }
        self.0.execute_on_store(job, out).await
    }
}

async fn upload_acceptance_outlives_queued_admission_refusal(cipher: Cipher) {
    let mut store = Rendered::new(true, three_texts(), true, cipher).await;
    store.side.registry = registry_with_executor(
        &store.side.dir,
        Arc::new(RefuseAdmission(render_executor(&store, three_texts()))),
        None,
        cipher,
    )
    .await;
    assert!(matches!(
        store.side.send("busy", text("wait here")).await,
        SendOutcome::Active { .. }
    ));
    let accepted = Upload::staged(&store.side, PNG, "image/jpeg");
    let rejected = Upload::staged(&store.side, PNG, "image/png");
    let before = receipts(&records(&store.side).await);
    let refused = serve_send(
        &store.side,
        "bad-carrier",
        None,
        photo("must not accept", &[&rejected.id]),
        Delivery::Queue,
        Some(serde_json::from_value(json!({"modes":["tool_result"]})).unwrap()),
    )
    .await;
    assert!(
        matches!(
            refused,
            Err(crate::serve::ServeError::DeliveryRefused {
                code: "media_unsupported",
                ..
            })
        ),
        "{refused:?}"
    );
    assert_eq!(receipts(&records(&store.side).await), before);

    let outcome = store
        .side
        .send(
            "refuse-admission",
            photo("accepted but not placed", &[&accepted.id]),
        )
        .await;
    let SendOutcome::Pending { submission_id, .. } = outcome else {
        panic!("expected durable queue acceptance: {outcome:?}");
    };
    let pending = receipts(&records(&store.side).await);
    assert!(matches!(pending.as_slice(), [(_, Owner::Queue, _)]));
    store.side.release_to_idle().await;
    assert_eq!(store.sent().len(), 1);
    accepted.remove_staging(&store.side);
    rejected.remove_staging(&store.side);
    let store = store.restarted(true, three_texts()).await;
    let after = records(&store.side).await;
    assert_eq!(receipts(&after), pending);
    assert_eq!(pending[0].2, json!([accepted.expected_link(&store.side)]));
    assert!(after
        .iter()
        .any(|(_, row)| matches!(row, Record::Retraction(end)
        if end.submission_id == submission_id.0 && end.failure.is_some())));
    assert!(!after.iter().any(|(_, row)| matches!(row, Record::RunStart(start)
        if start.submission_id.as_deref() == Some(submission_id.0.as_str()) || start.run_id == "refuse-admission")));
    accepted.assert_reader_replies(&store.side).await;
    assert_unknown(&store.side.registry, &store.side.key, &rejected.id).await;

    // Both uploads had the same bytes. Only the one accepted into the queue
    // can supply the image for a new send after the refused turn.
    let caption = "accepted but not placed";
    let resend = |id: &str| {
        serve_send(
            &store.side,
            "after-refusal",
            Some("after-refusal"),
            photo(caption, &[id]),
            Delivery::Queue,
            None,
        )
    };
    let rejected_send = resend(&rejected.id).await;
    assert!(
        matches!(rejected_send, Err(crate::serve::ServeError::Upload(ref error))
        if error.code == "unknown_upload" && error.subject == rejected.id),
        "{rejected_send:?}"
    );
    assert_eq!(store.sent().len(), 1, "never send just the caption");
    assert_eq!(receipts(&records(&store.side).await), pending);

    let fresh = resend(&accepted.id).await;
    let Ok(SendResponse::Active { run_id, .. }) = fresh else {
        panic!("expected a fresh start: {fresh:?}");
    };
    store.side.idle().await;
    assert_eq!(store.sent().len(), 2);
    assert_rendered(&store, caption, &[&accepted]);
    let repeated = resend(&accepted.id).await;
    assert!(matches!(repeated, Ok(SendResponse::Finished { run_id: id, .. }) if id == run_id));
    assert_eq!(store.sent().len(), 2, "the repeat must return the receipt");
    let saved = receipts(&records(&store.side).await);
    assert_eq!(&saved[..1], pending.as_slice());
    assert!(matches!(&saved[1..], [(_, Owner::Start, links)] if *links == pending[0].2));
}

pub(super) async fn assert_unknown(registry: &LineageRegistry, key: &BindIdentity, id: &str) {
    let rejected = links::Operation::Commit.call(registry, key, id).await;
    assert!(
        matches!(rejected, Err(crate::serve::ServeError::Upload(ref error)) if error.code == "unknown_upload" && error.subject == id),
        "{rejected:?}"
    );
    assert_eq!(
        links::Operation::Status
            .call(registry, key, id)
            .await
            .unwrap(),
        json!({"state":"gone", "received":0}),
    );
}

use super::*;
use crate::executor::{RunExecutor, StoreRunEnd, StoreRunError, StoreRunJob};
use crate::store_actor::saved_reset_wait_tests::{Fixture, START};
use broca_protocol::request::{StagedUpload, StagedUploads};
use broca_session_store::keys::Cipher;

struct RefuseFirst {
    inner: Arc<LoopExecutor>,
    refused: AtomicBool,
}

#[async_trait]
impl RunExecutor for RefuseFirst {
    fn hook_plane(&self) -> Option<Arc<dyn HookPlane>> {
        self.inner.hook_plane()
    }

    async fn media_profile(
        &self,
        _: &SubmissionRequest,
    ) -> Result<Option<Box<broca_provider::media_profile::MediaProfile>>, broca_core::RunError>
    {
        Ok(Some(Box::new(super::super::media::image_profile())))
    }

    async fn execute_on_store(
        &self,
        job: StoreRunJob,
        out: mpsc::Sender<broca_core::OutputEvent>,
    ) -> StoreRunEnd {
        if !self.refused.swap(true, Ordering::SeqCst) {
            return StoreRunEnd {
                parts: job.parts,
                result: Err(StoreRunError::Admission(
                    crate::store_actor::saved_reset_wait_tests::refused(
                        "spend_check_unavailable",
                        json!({}),
                    ),
                )),
            };
        }
        self.inner.execute_on_store(job, out).await
    }
}

#[tokio::test]
async fn immediate_spending_wait_reuses_the_hook_result_and_keeps_staged_media() {
    for (name, cipher) in [
        ("plain", Cipher::None),
        ("encrypted", Cipher::XChaCha20Poly1305),
    ] {
        let fixture = Fixture::new(name);
        let noter = Arc::new(Noter::default());
        let mut executor = store::executor(super::super::hello(), None);
        executor.planes = noting(&noter);
        let executor = Arc::new(executor);
        let routed = Arc::new(RefuseFirst {
            inner: executor.clone(),
            refused: false.into(),
        });
        let backend = fixture.backend;
        let parts = fixture.parts.clone();
        let session = Session::create(
            backend,
            SessionAddr(store::ADDR.into()),
            store::triple(),
            &store::deployment().creating(cipher),
            false,
        )
        .await
        .unwrap();
        let mut actor = crate::store_actor::StoreActor::new(
            store::bind(),
            session,
            routed,
            Box::new(parts.clone()),
        )
        .with_readers(Arc::new(move || backend))
        .with_retention_clock(fixture.clock.clone());
        actor.test_waits_for_spending_checks = true;
        let (commands, receiver) = mpsc::unbounded_channel();
        let pair = Pair {
            backend,
            commands,
            served: tokio::spawn(actor.serve(receiver)),
            store: executor,
            parts,
            gate: None,
        };

        use base64::{engine::general_purpose::STANDARD, Engine as _};
        let bytes = STANDARD.decode("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNkYPhfDwAChwGA60e6kgAAAABJRU5ErkJggg==").unwrap();
        let reference = broca_core::media_validation::inspect_media(&bytes, "image/png").unwrap();
        let mut request = untooled("look at the picture");
        request.content =
            serde_json::from_value(json!([{"type":"upload", "upload_id":"pixel"}])).unwrap();
        request.staged_uploads = Some(Arc::new(StagedUploads {
            identity: store::bind(),
            profile: None,
            items: vec![StagedUpload::from_verified(
                reference.clone(),
                bytes.clone(),
                "pixel".into(),
                "a".repeat(64),
                "image/png".into(),
            )],
        }));
        let pending = pair
            .send(
                "first",
                request,
                Some(&noting_plan("refuse")),
                Delivery::Queue,
            )
            .await;
        assert!(
            matches!(
                pending,
                SendOutcome::Pending {
                    send_awaits: Some(_),
                    ..
                }
            ),
            "{pending:?}"
        );
        assert_eq!(noter.calls(), 1);
        fixture.time(START + 2000);
        broca_test_support::wait_until("the queued send reaches the model", || async {
            if pair.store.provider.inner.calls().is_empty() {
                Err("no model call yet".to_owned())
            } else {
                Ok(())
            }
        })
        .await;
        pair.idle().await;
        drop(pair.commands);
        let ended = Ended {
            session: pair.served.await.unwrap(),
            store: pair.store,
            parts: pair.parts,
        };
        assert_eq!(noter.calls(), 1);
        assert!(ended.prompts()[0].contains(&"[noted] look at the picture".to_owned()));
        assert_eq!(ended.session.window_media(&reference).await.unwrap(), bytes);
    }
}

use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use super::{bytes_of, digest, image_render_config, photo, Executor, PNG};
use super::{Arc, BindIdentity, Cipher, FileLeaseStore, LineageRegistry, LineageStatus, RunError};
use super::{RunExecutor, RunKind, ServeHandler, SubmissionRequest};
use crate::executor::SendListCheck;
use crate::serve::{SendRequest, ServeError};
use crate::store_open::{triple, StoreRuntime, StoreSlot};
use crate::store_status::outgoing::{tests::verified_batch, Snapshot};

mod preliminary;

#[derive(Default)]
struct PermittedList(AtomicUsize);

#[async_trait::async_trait]
impl SendListCheck for PermittedList {
    fn permitted_for(&self) -> Option<Duration> {
        self.0.fetch_add(1, Ordering::Relaxed);
        Some(Duration::from_secs(60))
    }

    fn list_id(&self) -> Option<String> {
        Some("test-list".into())
    }

    async fn may_admit(&self, _: Duration) -> Result<(), RunError> {
        Ok(())
    }
}

fn send(key: &BindIdentity, id: &str, request: SubmissionRequest) -> SendRequest {
    SendRequest {
        opening_agent_id: None,
        session: key.clone(),
        list_wait: Default::default(),
        session_class: None,
        retention: None,
        conversation_key: None,
        run_id: None,
        send_id: Some(id.into()),
        title: None,
        request: Box::new(request),
        skip_materialization: false,
        kind: RunKind::FreshOrResume,
        delivery: broca_protocol::Delivery::Queue,
        stop_sequences_named: false,
        plan: None,
        order: None,
    }
}

async fn precheck(registry: &LineageRegistry, req: &SendRequest) {
    let already_sent = crate::send_list::check_before_plan(
        registry,
        &req.session,
        req.send_id.as_deref(),
        req.request.principal.as_ref(),
        &req.request.scope,
        &req.list_wait,
    )
    .await
    .unwrap();
    assert!(
        !already_sent,
        "the internal precheck must see only live receipts"
    );
}

async fn idle(registry: &LineageRegistry, key: &BindIdentity) {
    broca_test_support::wait_until("the live send to finish", || async {
        match registry.route_status(key).await {
            Ok(LineageStatus::Idle) => Ok(()),
            other => Err(format!("{other:?}")),
        }
    })
    .await;
}

#[tokio::test]
async fn displaced_send_has_no_cost_on_unrelated_live_actors_and_leaves_uploads_unspent() {
    use broca_core::media_uploads::Uploads;
    use broca_session_store::keys::DeploymentKey;
    use cortexkit_role_llm_runner::attachments::UploadBeginRequest;

    for with_list in [false, true] {
        let dir = super::super::scratch_dir();
        std::fs::create_dir_all(&dir).unwrap();
        broca_core::media_uploads::create_upload_directories(&dir).unwrap();
        let project = dir.join("project");
        let guarded = BindIdentity::new(&project, "store-actor", "replaced");
        let unrelated = BindIdentity::new(&project, "store-actor", "unrelated");
        let snapshot =
            Snapshot::new([
                verified_batch(&triple(&guarded), &[("displaced", "prefrontal-core")]).await,
            ]);
        let script = (1..=4)
            .map(|i| super::super::text_step(&format!("a{i}"), "done"))
            .collect();
        let mut executor = super::super::executor(script, None);
        executor.provider.render_config = Some(image_render_config());
        let list = Arc::new(PermittedList::default());
        executor.planes.send_list = with_list.then(|| list.clone() as Arc<dyn SendListCheck>);
        let executor: Arc<dyn RunExecutor> = Arc::new(Executor { store: executor });
        let idle_ttl = Duration::from_secs(60);
        let runtime = Arc::new(
            StoreRuntime::open(
                &dir,
                DeploymentKey::new(1, &[7; 32]).creating(Cipher::None),
                Arc::clone(&executor),
                idle_ttl,
            )
            .await
            .unwrap()
            .with_outgoing_receipts(snapshot),
        );
        let registry = LineageRegistry::new(Arc::new(
            crate::opener::DefaultOpener::new(
                Arc::new(FileLeaseStore::new(dir.join("leases"))),
                executor,
                Arc::new(StoreSlot::loaded(Arc::clone(&runtime))),
            )
            .with_idle_ttl(idle_ttl),
        ));

        // Let normal sends create each actor and finish before measuring live sends.
        for key in [&guarded, &unrelated] {
            let mut first = photo("first", &[]);
            first.tools = None;
            ServeHandler::send(&registry, send(key, "first", first))
                .await
                .unwrap();
            idle(&registry, key).await;
        }
        assert!(registry.slot_state(&guarded).is_some());
        assert!(registry.slot_state(&unrelated).is_some());
        let counts = runtime.outgoing_receipt_counts();
        assert_eq!(
            counts,
            (4, 2),
            "both first sends selected once before creation and once at actor attachment"
        );
        let list_before = list.0.load(Ordering::Relaxed);
        let mut fresh = photo("new work", &[]);
        fresh.tools = None;
        let req = send(&unrelated, "displaced", fresh);
        precheck(&registry, &req).await;
        assert_eq!(runtime.outgoing_receipt_counts(), counts);
        ServeHandler::send(&registry, req).await.unwrap();
        idle(&registry, &unrelated).await;
        assert_eq!(
            runtime.outgoing_receipt_counts(),
            counts,
            "no extra selection or fingerprint"
        );
        assert_eq!(list.0.load(Ordering::Relaxed) > list_before, with_list);

        let uploads = Uploads::at(&dir);
        let png = bytes_of(PNG);
        let now = crate::person_media::now_seconds();
        let upload = uploads
            .begin(
                &guarded,
                &UploadBeginRequest::new("image/png", png.len() as u64, digest(&png)),
                now,
            )
            .unwrap();
        let id = upload.upload_id;
        uploads.append(&guarded, &id, 0, &png, now).unwrap();
        uploads.commit(&guarded, &id, now).unwrap();
        let sent = dir.join("media-uploads/sent").join(&id);
        let mut retry = photo("same message", &[&id]);
        retry.tools = None;
        if with_list {
            // Keep the sender and ID matching; only the scope changes. The list precheck
            // cannot answer the displaced send or preempt the actor's access refusal.
            let mut denied = retry.clone();
            let broca_protocol::SendScope::Stamped(bind) = &mut denied.scope else {
                panic!("expected a stamped scope");
            };
            bind.scope.scope_ref = "different-scope".into();
            let req = send(&guarded, "displaced", denied);
            let list_before = list.0.load(Ordering::Relaxed);
            precheck(&registry, &req).await;
            assert!(list.0.load(Ordering::Relaxed) > list_before);
            assert_eq!(runtime.outgoing_receipt_counts(), counts);
            let result = ServeHandler::send(&registry, req).await;
            assert!(
                matches!(
                    result,
                    Err(ServeError::ScopeRefused(broca_core::ScopeRefusal::OwnerMismatch(ref mismatch)))
                        if matches!(**mismatch, broca_core::scope_admission::OwnerMismatch::Scoped { .. })
                ),
                "{result:?}"
            );
            assert_eq!(runtime.outgoing_receipt_counts(), counts);
            assert!(!sent.exists());
        }
        let req = send(&guarded, "displaced", retry.clone());
        precheck(&registry, &req).await;
        assert_eq!(runtime.outgoing_receipt_counts(), counts);
        assert!(matches!(
            ServeHandler::send(&registry, req).await,
            Err(ServeError::ReplacedChatOutcomeUnknown)
        ));
        assert!(
            !sent.exists(),
            "a refused send does not mark its named upload as sent"
        );
        assert_eq!(runtime.outgoing_receipt_counts(), (counts.0, counts.1 + 1));

        let (sink, _deliveries) = tokio::sync::mpsc::channel(16);
        registry.route_subscribe_live(&guarded, sink).await.unwrap();
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(5 * 60) + idle_ttl).await;
        tokio::time::advance(idle_ttl).await;
        tokio::time::resume();
        broca_test_support::wait_until("the watched actor to park", || async {
            match registry.slot_state(&guarded) {
                None => Ok(()),
                state => Err(format!("{state:?}")),
            }
        })
        .await;
        assert!(matches!(
            ServeHandler::send(&registry, send(&guarded, "displaced", retry.clone())).await,
            Err(ServeError::ReplacedChatOutcomeUnknown)
        ));
        assert_eq!(
            runtime.outgoing_receipt_counts(),
            (counts.0 + 1, counts.1 + 2)
        );
        assert!(!sent.exists());

        ServeHandler::send(&registry, send(&guarded, "fresh", retry))
            .await
            .unwrap();
        idle(&registry, &guarded).await;
        assert!(
            sent.is_file(),
            "an accepted send of the same upload marks it as sent"
        );
        assert!(registry.stop_and_seal().await);
        drop(registry);
        drop(runtime);
        broca_test_support::remove_rig_dir(&dir);
    }
}

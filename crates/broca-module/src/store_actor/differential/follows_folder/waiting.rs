use super::*;
use broca_records::record::SendEndReason;
use broca_session_store::{
    backend::{LocalBackend, SessionAddr},
    head::SessionTriple,
    keys::DeploymentKey,
    record::Record,
};
use std::path::PathBuf;

struct Waiting {
    store: Module,
    owner: Arc<Owner>,
    probes: Arc<AtomicUsize>,
    model: Arc<Notify>,
    next: PathBuf,
    queued: broca_protocol::SubmissionId,
}

impl Waiting {
    async fn new(expires_at_ms: Option<u64>) -> Self {
        use broca_protocol::{DeliveryMode, DeliveryOrder};

        let probes = Arc::new(AtomicUsize::new(0));
        let model = Arc::new(Notify::new());
        let store = module_over_with(
            executor(
                vec![
                    text_step("a1", "first answer"),
                    text_step("a2", "later answer"),
                ],
                Some(model.clone()),
            ),
            Some(Cipher::None),
            None,
            IDLE,
            |runtime| runtime.with_folder_observation_for_test(probes.clone()),
        )
        .await;
        let original = store.dir.join("original");
        let next = store.dir.join("next");
        std::fs::create_dir(&original).unwrap();
        std::fs::create_dir(&next).unwrap();
        let owner = Arc::new(Owner {
            observation: Mutex::new(live(&original, 1)),
            questions: AtomicUsize::new(0),
        });
        store.registry.set_plan_admitter(owner.clone());
        assert!(matches!(
            store.send_request("first", sender("first", 1), None).await,
            SendOutcome::Active { .. }
        ));
        let request = store.caller.shape(
            "queued",
            &SendKey::Minted,
            sender("only once when a folder is usable", 1),
        );
        let queued = store
            .registry
            .route_submission(
                &store.key,
                crate::session_cmd::ActorSend {
                    opening_agent_id: None,
                    list_wait: Default::default(),
                    session_class: None,
                    retention: None,
                    stop_sequences_named: false,
                    conversation_key: None,
                    title: None,
                    run_id: Some(RunId("queued".into())),
                    request: Box::new(request),
                    kind: RunKind::FreshOrResume,
                    key: SendKey::Minted,
                    skip_materialization: false,
                    delivery: broca_protocol::Delivery::Queue,
                    plan: None,
                    order: expires_at_ms.map(|at| {
                        Box::new(DeliveryOrder {
                            modes: vec![DeliveryMode::IdleStart],
                            expires_at_ms: Some(at),
                            dedupe_key: None,
                            template: None,
                        })
                    }),
                },
            )
            .await
            .unwrap();
        let SendOutcome::Pending {
            submission_id: queued,
            ..
        } = queued
        else {
            panic!("expected a pending send: {queued:?}")
        };
        *owner.observation.lock().unwrap() = FolderObservation::Live(FolderStamp {
            epoch: 2,
            head: true,
            workdir: None,
        });
        model.notify_one();
        let waiting = Self {
            store,
            owner,
            probes,
            model,
            next,
            queued,
        };
        waiting.wait_for_question(2).await;
        assert_eq!(waiting.probes.load(Ordering::Relaxed), 1);
        assert_eq!(waiting.starts().await, ["first"]);
        waiting
    }

    async fn wait_for_question(&self, n: usize) {
        broca_test_support::wait_until("the pending send checks its folder", || async {
            let count = self.owner.questions.load(Ordering::Relaxed);
            (count >= n)
                .then_some(())
                .ok_or_else(|| format!("asked {count} times; expected at least {n}"))
        })
        .await;
    }

    fn publish_folder(&self) {
        *self.owner.observation.lock().unwrap() = live(&self.next, 3);
    }

    async fn records(&self) -> Vec<Record> {
        let key = &self.store.key;
        let backend = LocalBackend::new(self.store.dir.join(broca_records::SESSION_STORAGE_DIR));
        let triple = SessionTriple {
            project_root: key.project_root.display().to_string(),
            harness: key.harness.clone(),
            session: key.session.clone(),
        };
        let view = Session::view(
            backend,
            SessionAddr(broca_core::session_addr(key)),
            &triple,
            &DeploymentKey::new(1, &[7; 32]),
        )
        .await
        .unwrap();
        view.open_log_records()
            .await
            .unwrap()
            .into_iter()
            .map(|(_, record)| record)
            .collect()
    }

    async fn starts(&self) -> Vec<String> {
        self.records()
            .await
            .into_iter()
            .filter_map(|record| match record {
                Record::RunStart(start) => Some(start.run_id),
                _ => None,
            })
            .collect()
    }

    async fn end(&self, reason: SendEndReason) {
        let expected = Some(serde_json::to_value(&reason).unwrap());
        broca_test_support::wait_until("the waiting send durably ends", || async {
            self.records()
                .await
                .into_iter()
                .find_map(|record| match record {
                    Record::SendEnded(end) if end.submission_id == self.queued.0 => {
                        Some(end.reason)
                    }
                    _ => None,
                })
                .filter(|seen| seen == &expected)
                .map(|_| ())
                .ok_or_else(|| format!("queued send has not ended with {reason:?}"))
        })
        .await;
    }

    async fn restart(&mut self) {
        assert!(self.store.registry.stop_and_seal().await);
        let dir = &self.store.dir;
        let executor: Arc<dyn RunExecutor> =
            Arc::new(executor(vec![text_step("a2", "later answer")], None));
        let runtime = crate::store_open::StoreRuntime::open(
            dir,
            DeploymentKey::new(1, &[7; 32]).creating(Cipher::None),
            executor.clone(),
            IDLE,
        )
        .await
        .unwrap()
        .with_folder_observation_for_test(self.probes.clone());
        let opener = crate::opener::DefaultOpener::new(
            Arc::new(FileLeaseStore::new(dir.join("leases"))),
            executor,
            Arc::new(crate::store_open::StoreSlot::loaded(Arc::new(runtime))),
        )
        .with_idle_ttl(IDLE);
        self.store.registry = LineageRegistry::new(Arc::new(opener));
        self.store.registry.set_plan_admitter(self.owner.clone());
        assert!(self.store.registry.actor_for(&self.store.key).await.is_ok());
    }
}

#[tokio::test]
async fn follows_folder_retract_during_the_folder_wait() {
    let waiting = Waiting::new(None).await;
    let retracted = waiting
        .store
        .registry
        .route_retract(&waiting.store.key, waiting.queued.clone())
        .await
        .unwrap();
    assert_eq!(retracted, crate::actor::RetractOutcome::Retracted);
    waiting.publish_folder();
    waiting.store.closed().await;
    assert_eq!(waiting.starts().await, ["first"]);
}

#[tokio::test]
async fn follows_folder_expiry_during_the_folder_wait() {
    let deadline = broca_core::clock::epoch_millis().unwrap() + 2_000;
    let waiting = Waiting::new(Some(deadline)).await;
    waiting.end(SendEndReason::Expired).await;
    waiting.publish_folder();
    waiting.store.closed().await;
    assert_eq!(waiting.starts().await, ["first"]);
}

#[tokio::test]
async fn follows_folder_stop_holds_the_pending_fresh_start() {
    let waiting = Waiting::new(None).await;
    let held = crate::store_actor::stop_all_tests::hold(
        &waiting.store.registry,
        &waiting.store.key,
        "first",
    )
    .await;
    waiting.publish_folder();
    let during_stop = waiting
        .store
        .send_request("during-stop", sender("not while stopped", 3), None)
        .await;
    match during_stop {
        SendOutcome::Pending { submission_id, .. } => assert_eq!(
            waiting
                .store
                .registry
                .route_retract(&waiting.store.key, submission_id)
                .await
                .unwrap(),
            crate::actor::RetractOutcome::Retracted
        ),
        SendOutcome::ScopeFreezeBusy {
            reason: crate::actor::ScopeFreezeBusyReason::QueueNonempty,
            run_id: None,
        } => (),
        other => panic!("a new send may not start while Stop is held: {other:?}"),
    }
    assert_eq!(waiting.starts().await, ["first"]);
    assert_eq!(waiting.probes.load(Ordering::Relaxed), 1);
    drop(held);
    waiting.model.notify_one();
    assert_started_once(&waiting).await;
}

#[tokio::test]
async fn follows_folder_restart_retains_the_original_pending_send() {
    let mut waiting = Waiting::new(None).await;
    let questions = waiting.owner.questions.load(Ordering::Relaxed);
    waiting.restart().await;
    waiting.wait_for_question(questions + 1).await;
    assert_eq!(waiting.starts().await, ["first"]);
    assert_eq!(waiting.probes.load(Ordering::Relaxed), 1);
    waiting.publish_folder();
    assert_started_once(&waiting).await;
}

async fn assert_started_once(waiting: &Waiting) {
    let run = crate::actor::run_id_of_queued(&waiting.queued).0;
    broca_test_support::wait_until(
        "the original queued send starts after its folder appears",
        || async {
            let starts = waiting.starts().await;
            (starts == ["first".to_owned(), run.clone()])
                .then_some(())
                .ok_or_else(|| format!("runs: {starts:?}"))
        },
    )
    .await;
    waiting.store.closed().await;
    assert_eq!(waiting.probes.load(Ordering::Relaxed), 2);
}

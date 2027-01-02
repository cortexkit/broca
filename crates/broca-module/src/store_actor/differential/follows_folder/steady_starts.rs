use super::*;
use std::sync::atomic::AtomicBool;

fn worker(text: &str) -> SubmissionRequest {
    let mut request = sender(text, 1);
    let SendScope::Stamped(stamp) = &mut request.scope else {
        unreachable!()
    };
    stamp.kind = broca_protocol::ScopeKind::Worker;
    request
}

#[tokio::test]
async fn follows_folder_known_folderless_worker_starts_during_owner_outage() {
    let store = module_over_with(
        executor(
            vec![text_step("a1", "first"), text_step("a2", "during outage")],
            None,
        ),
        Some(Cipher::None),
        None,
        IDLE,
        |runtime| runtime.with_folder_observation_for_test(Arc::default()),
    )
    .await;
    let owner = Arc::new(Owner {
        observation: Mutex::new(FolderObservation::Live(FolderStamp {
            epoch: 1,
            head: false,
            workdir: None,
        })),
        questions: AtomicUsize::new(0),
    });
    store.registry.set_plan_admitter(owner.clone());

    assert!(matches!(
        store.send_request("first", worker("first"), None).await,
        SendOutcome::Active { .. }
    ));
    store.closed().await;
    assert_eq!(owner.questions.load(Ordering::Relaxed), 1);
    *owner.observation.lock().unwrap() = FolderObservation::Unavailable { ended_epoch: None };
    let outcome = store.send_request("offline", worker("offline"), None).await;
    assert!(matches!(outcome, SendOutcome::Active { .. }), "{outcome:?}");
    store.closed().await;
    assert_eq!(owner.questions.load(Ordering::Relaxed), 2);
}

struct AttachedOwner {
    live: FolderObservation,
    silent: AtomicBool,
    entered: Notify,
    answer: Notify,
}

#[async_trait::async_trait]
impl PlanAdmitter for AttachedOwner {
    async fn admit(
        &self,
        _: &broca_fetch_plan::Plan,
        _: &BindIdentity,
        _: Option<&broca_protocol::SessionScope>,
    ) -> Result<broca_fetch_plan::Admitted, broca_fetch_plan::Refusal> {
        unreachable!("the send has no fetch plan")
    }

    async fn observe_folder(&self, _: &broca_protocol::SessionScope) -> FolderObservation {
        if self.silent.load(Ordering::Relaxed) {
            self.entered.notify_one();
            self.answer.notified().await;
        }
        self.live.clone()
    }
}

#[tokio::test(start_paused = true)]
async fn follows_folder_only_a_known_folderless_start_limits_silent_owner_to_one_second() {
    for folderless in [true, false] {
        let store = module_over_with(
            executor(
                vec![text_step("a1", "first"), text_step("a2", "later")],
                None,
            ),
            Some(Cipher::None),
            None,
            IDLE,
            |runtime| runtime.with_folder_observation_for_test(Arc::default()),
        )
        .await;
        let folder = store.dir.join("project");
        std::fs::create_dir_all(&folder).unwrap();
        let owner = Arc::new(AttachedOwner {
            live: FolderObservation::Live(FolderStamp {
                epoch: 1,
                head: false,
                workdir: (!folderless).then_some(folder),
            }),
            silent: AtomicBool::new(false),
            entered: Notify::new(),
            answer: Notify::new(),
        });
        store.registry.set_plan_admitter(owner.clone());
        assert!(matches!(
            store.send_request("first", worker("first"), None).await,
            SendOutcome::Active { .. }
        ));
        store.closed().await;

        owner.silent.store(true, Ordering::Relaxed);
        let mut send = std::pin::pin!(store.send_request("later", worker("later"), None));
        tokio::select! {
            () = owner.entered.notified() => (),
            outcome = &mut send => panic!("the attached owner was not asked: {outcome:?}"),
        }
        let start = tokio::time::Instant::now();
        tokio::select! {
            outcome = &mut send => {
                assert!(folderless, "a chat that had a folder must wait: {outcome:?}");
                assert!(matches!(outcome, SendOutcome::Active { .. }), "{outcome:?}");
                assert!(start.elapsed() >= Duration::from_secs(1));
            }
            () = tokio::time::sleep(Duration::from_millis(1100)) => {
                assert!(!folderless, "a known folderless chat was still waiting after one second");
                owner.answer.notify_one();
                let outcome = send.await;
                assert!(matches!(outcome, SendOutcome::Active { .. }), "{outcome:?}");
            }
        }
        store.closed().await;
    }
}

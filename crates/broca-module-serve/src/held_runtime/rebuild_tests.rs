//! Boot recovery over a lost late-results store, beside chats that can't be read or aren't here.

use super::*;
use broca_core::tool_plane::LateResultRegistration;
use broca_module::executor::RunExecutor;
use broca_module::late_results_puller::{HeldDeliveryOutcome, LateAnswer};
use broca_module::late_results_store::REBUILD_REQUIRED_MARKER;
use broca_module::registry::{
    ActorHandle, LineageOpener, LineageRegistry, OpenError, RegistryHandle,
};
use broca_module::store_open::{StoreRuntime, StoreSlot};
use broca_protocol::{PauseReason, ToolCallId};
use broca_records::session_storage::{session_storage_head, StorageClass};
use broca_session_store::backend::{LocalBackend, SessionAddr, SessionBackend};
use broca_session_store::codec::Digest;
use broca_session_store::head::{self, Residence, SessionTriple};
use broca_session_store::keys::DeploymentKey;
use broca_session_store::record::{BatchStart, Pause, Record, RunStart, ToolHeld, ToolIntent};
use broca_session_store::session::{moves, Session};
use cortexkit_role_tool_provider::late_results::LateEntry;
use serde_json::json;

const PROVIDER: &str = "tools";

/// A provider that keeps each answer until it is acknowledged, and the chats that take them.
#[derive(Default)]
struct Provider {
    answers: Mutex<Vec<(u64, LateEntry)>>,
    delivered: Mutex<Vec<String>>,
}

impl Provider {
    fn answering(call_keys: &[&str]) -> Arc<Self> {
        let provider = Self::default();
        let answers = call_keys.iter().zip(1u64..).map(|(key, seq)| {
            let custodian = "reserved:broca";
            let entry = LateEntry::new("result", custodian, "ref", 1, custodian, *key, "event", 1);
            let answer = json!({"content": [{"type": "text", "text": "late"}]});
            (seq, entry.with_result(answer))
        });
        provider.answers.lock().unwrap().extend(answers);
        Arc::new(provider)
    }

    fn delivered(&self) -> Vec<String> {
        self.delivered.lock().unwrap().clone()
    }

    /// The calls whose answer isn't acknowledged yet.
    fn keeps(&self) -> Vec<String> {
        let answers = self.answers.lock().unwrap();
        answers.iter().map(|(_, e)| e.call_key.clone()).collect()
    }
}

#[async_trait::async_trait]
impl LateResultsFeed for Provider {
    async fn pull(
        &self,
        _: &str,
        since: Option<&Cursor>,
        limit: Option<u32>,
    ) -> Result<FeedReply, FeedError> {
        let since = since.map_or(0, |cursor| cursor.seq);
        let answers = self.answers.lock().unwrap();
        let page: Vec<_> = answers
            .iter()
            .filter(|(seq, _)| *seq > since)
            .take(limit.unwrap_or(u32::MAX) as usize)
            .cloned()
            .collect();
        Ok(FeedReply {
            cursor: Cursor {
                provider_incarnation: "inc".into(),
                seq: page.last().map_or(since, |(seq, _)| *seq),
            },
            entries: page.into_iter().map(|(_, entry)| entry).collect(),
            more: false,
        })
    }

    async fn ack(&self, _: &str, through: &Cursor) -> Result<(), FeedError> {
        let mut answers = self.answers.lock().unwrap();
        answers.retain(|(seq, _)| *seq > through.seq);
        Ok(())
    }
}

#[async_trait::async_trait]
impl HeldDelivery for Provider {
    async fn deliver_outcome(
        &self,
        call: &LateResultRegistration,
        _: &ToolCallId,
        _: LateAnswer<'_>,
    ) -> Result<HeldDeliveryOutcome, String> {
        self.delivered.lock().unwrap().push(call.call_key.clone());
        Ok(HeldDeliveryOutcome::Delivered)
    }
}

struct NoWithdraw;

#[async_trait::async_trait]
impl WithdrawTransport for NoWithdraw {
    async fn withdraw(&self, _: &LateResultRegistration, _: bool) -> Withdrawal {
        panic!("no call of these chats was cancelled")
    }
}

struct NoRuns;

#[async_trait::async_trait]
impl RunExecutor for NoRuns {}

/// Opens no chat, so that each is read as it is stored.
struct OpensNothing(Arc<StoreSlot>);

#[async_trait::async_trait]
impl LineageOpener for OpensNothing {
    fn store_slot(&self) -> &Arc<StoreSlot> {
        &self.0
    }

    async fn open(
        &self,
        _: &BindIdentity,
        _: u64,
        _: RegistryHandle,
    ) -> Result<ActorHandle, OpenError> {
        Err(OpenError::Open("this fixture opens nothing".into()))
    }
}

/// A run that is paused on its one call, `call_key`, which its provider holds.
fn held_records(call_key: &str) -> Vec<Record> {
    let id = ToolCallId("a".into());
    vec![
        Record::RunStart(Box::new(RunStart {
            run_id: "run".into(),
            model: broca_protocol::ModelHandle::new("stub", "model"),
            setup: vec![],
            renderer_version: 1,
            submission_id: None,
            send_id: None,
            request_identity_digest: None,
            ts_ms: None,
            written_at_ms: None,
            session_class: None,
            retention_secs: None,
            title: None,
            context_limit: None,
            service_tier: None,
            route_decision_id: None,
            compaction_plan_version: None,
            auth_selection: None,
            run_choices: None,
            origin: None,
            principal: None,
            scope: None,
            hooks: None,
            keep_warm: None,
            on_restart: None,
            seeded: None,
            refusal_schedule: None,
            imported_ids: None,
            render_identity: None,
            model_follow: None,
            refuse_spend_limit: None,
            message_marks: None,
            named_speaker: None,
            kept_notice: None,
        })),
        Record::BatchStart(BatchStart {
            run_id: "run".into(),
            batch_id: "batch".into(),
            step_id: 1,
            planned: vec![id.clone()],
            mid: None,
            shown_tags: vec![],
        }),
        Record::ToolIntent(ToolIntent {
            run_id: "run".into(),
            batch_id: "batch".into(),
            tool_call_id: id.clone(),
            tool_name: Some("ask".into()),
            module_id: Some(PROVIDER.into()),
            args_digest: Digest([0; 32]),
            args: None,
            call_key: Some(call_key.into()),
            approval_digest: None,
            dispatched_at_ms: None,
            schema_pin: None,
            hooks: None,
            key_derived: None,
            tool_route: None,
            wake_at_ms: None,
        }),
        Record::ToolHeld(ToolHeld {
            batch_id: "batch".into(),
            tool_call_id: id,
            call_key: call_key.into(),
            module: PROVIDER.into(),
            reason: "running".into(),
            detail_digest: None,
            held_at_ms: 1,
            sequential: false,
        }),
        Record::Pause(Pause {
            run_id: "run".into(),
            reason: PauseReason::ToolHeld,
            ts_ms: None,
            error: None,
            account_limit: None,
            spend_limit: None,
            unsettled: None,
            routing_admission: None,
        }),
    ]
}

/// The chats of one state root whose late-results store was lost.
struct Chats {
    root: PathBuf,
    backend: LocalBackend,
    key: DeploymentKey,
}

impl Chats {
    fn new(name: &str) -> Self {
        let root = broca_test_support::scratch_root()
            .join(format!("held-rebuild-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        std::fs::write(root.join(REBUILD_REQUIRED_MARKER), b"").unwrap();
        let store = StorageClass::Ordinary.store_root(&root);
        Self {
            backend: LocalBackend::for_state_root(store, &root),
            key: DeploymentKey::new(1, &[7; 32]),
            root,
        }
    }

    /// A chat that waits for the answer to its call `<name>:4`.
    async fn waiting(&self, name: &str) -> SessionAddr {
        let bind = BindIdentity::new(self.root.join("project"), "runner", name);
        let addr = SessionAddr(broca_core::session_addr(&bind));
        let triple = SessionTriple {
            project_root: bind.project_root.display().to_string(),
            harness: bind.harness.clone(),
            session: bind.session.clone(),
        };
        let mut session = Session::create(&self.backend, addr.clone(), triple, &self.key, false)
            .await
            .unwrap();
        let records = held_records(&format!("{name}:4"));
        session.append(&records, true).await.unwrap();
        session.close().await.unwrap();
        addr
    }

    async fn freeze(&self, addr: &SessionAddr) {
        let (_, version) = self.backend.read_stored_head(addr).unwrap().unwrap();
        moves::freeze(&self.backend, addr, version, "cut", &self.key)
            .await
            .unwrap();
    }

    /// Makes the chat one whose creation stopped before its first record.
    async fn uncreate(&self, addr: &SessionAddr) {
        let (stored, version) = self.backend.read_stored_head(addr).unwrap().unwrap();
        let (mut head, key) = head::open(&stored, &self.key).unwrap();
        let log = head.open_log.take().unwrap().change;
        head.residence = Residence::Creating(log);
        let sealed = head::seal(&head, &key);
        self.backend
            .write_head(addr, &sealed, Some(version), version + 1)
            .await
            .unwrap();
    }

    fn marked(&self) -> bool {
        self.root.join(REBUILD_REQUIRED_MARKER).exists()
    }
}

/// Runs the boot recovery over `chats`, whose answers `provider` has.
async fn recover(
    chats: &Chats,
    provider: &Arc<Provider>,
) -> (
    Arc<HeldRuntime>,
    Arc<LineageRegistry>,
    tokio::task::JoinHandle<()>,
) {
    let runtime = StoreRuntime::open(
        &chats.root,
        DeploymentKey::new(1, &[7; 32]),
        Arc::new(NoRuns),
        Duration::from_secs(600),
    )
    .await
    .unwrap();
    let slot = Arc::new(StoreSlot::loaded(Arc::new(runtime)));
    let registry = Arc::new(LineageRegistry::new(Arc::new(OpensNothing(slot))));
    let store = Arc::new(LateResultsStore::open(&chats.root.join(LATE_RESULTS_DB)).unwrap());
    let intake = LateResultsIntake::new(store.clone(), "broca", provider.clone(), provider.clone());
    intake.set_rebuilding(true);
    let held = Arc::new(HeldRuntime {
        slots: HeldSlots::new(),
        intake,
        withdrawals: HeldWithdrawals::new(store.clone(), Arc::new(NoWithdraw)),
        store,
        state_root: chats.root.clone(),
        needs_rebuild: true,
        progress: Arc::default(),
    });
    let recovery = tokio::spawn(held.clone().recover(registry.clone()));
    (held, registry, recovery)
}

/// A chat waits for an answer after the late-results store was lost. Beside it are chats that went
/// to another computer or into an archive, and one whose creation never finished: their files are
/// here, and none of them waits for anything here. The rebuild passes over them and ends, and the
/// answer arrives.
#[tokio::test(start_paused = true)]
async fn chats_that_are_not_here_do_not_keep_a_rebuild_from_ending() {
    let chats = Chats::new("not-here");
    chats.waiting("held").await;
    let moved = chats.waiting("moved").await;
    chats.freeze(&moved).await;
    moves::release(&chats.backend, &moved, "cut", "holder", None, &chats.key)
        .await
        .unwrap();
    let archived = chats.waiting("archived").await;
    chats.freeze(&archived).await;
    moves::release_to_archive(&chats.backend, &archived, "cut", "archive", &chats.key)
        .await
        .unwrap();
    let creating = chats.waiting("creating").await;
    chats.uncreate(&creating).await;

    let provider = Provider::answering(&["held:4"]);
    let (held, registry, recovery) = recover(&chats, &provider).await;
    broca_test_support::wait_until("the answer is acknowledged", || async {
        match provider.keeps() {
            kept if kept.is_empty() => Ok(()),
            kept => Err(format!("{kept:?}, {:?}", held.progress.lock().unwrap())),
        }
    })
    .await;
    assert_eq!(provider.delivered(), ["held:4"]);
    assert!(!held.intake.is_rebuilding() && !chats.marked());
    let report = held.progress.lock().unwrap().clone();
    assert_eq!((report.sessions, report.registered), (4, 1), "{report:?}");
    assert!(registry.stop_and_seal().await);
    recovery.await.unwrap();
}

/// One chat can't be read while the lost store is rebuilt. The other chat gets its answer
/// meanwhile, but the provider keeps the answer to the call nobody knows and everything after it.
/// The chat is read again by itself, and once that works it gets its answer too, and the rebuild
/// is over.
#[tokio::test(start_paused = true)]
async fn a_chat_that_cannot_be_read_holds_back_only_its_own_answer() {
    let chats = Chats::new("unread");
    chats.waiting("held").await;
    let unread = chats.waiting("unread").await;
    let head = session_storage_head(&chats.root, StorageClass::Ordinary, &unread.0);
    let aside = head.with_extension("aside");
    std::fs::rename(&head, &aside).unwrap();
    std::fs::create_dir(&head).unwrap();

    let provider = Provider::answering(&["unread:4", "held:4"]);
    let (held, registry, recovery) = recover(&chats, &provider).await;
    broca_test_support::wait_until("the readable chat gets its answer", || async {
        match provider.delivered() {
            none if none.is_empty() => Err(format!("{:?}", held.progress.lock().unwrap())),
            _ => Ok(()),
        }
    })
    .await;
    assert_eq!(provider.delivered(), ["held:4"]);
    assert_eq!(provider.keeps(), ["unread:4", "held:4"]);
    assert_eq!(
        held.progress.lock().unwrap().unreadable,
        std::slice::from_ref(&head)
    );
    assert!(held.intake.is_rebuilding() && chats.marked());

    std::fs::remove_dir(&head).unwrap();
    std::fs::rename(&aside, &head).unwrap();
    broca_test_support::wait_until("both answers are acknowledged", || async {
        match provider.keeps() {
            kept if kept.is_empty() => Ok(()),
            kept => Err(format!("{kept:?}, {:?}", held.progress.lock().unwrap())),
        }
    })
    .await;
    assert_eq!(provider.delivered(), ["held:4", "unread:4"]);
    assert!(!held.intake.is_rebuilding() && !chats.marked());
    let report = held.progress.lock().unwrap().clone();
    assert_eq!(report.registered, 2, "{report:?}");
    assert!(report.unreadable.is_empty(), "{report:?}");
    assert!(registry.stop_and_seal().await);
    recovery.await.unwrap();
}

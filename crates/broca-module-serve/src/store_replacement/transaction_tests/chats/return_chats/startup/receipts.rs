use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use broca_module::executor::{RunExecutor, RunKind, StoreRunEnd, StoreRunError, StoreRunJob};
use broca_module::serve::{SendRequest, SendResponse, ServeError, ServeHandler};
use broca_module::store_open::{StoreRuntimeSetup, StoreSlot};
use broca_module::{DefaultOpener, LineageRegistry};
use broca_protocol::spend_budget::VerdictRequest;
use broca_protocol::{BindIdentity, SessionScope};
use broca_provider::spec::CostSchedule;
use broca_records::record::AuthSelection;
use broca_session_loop::spend_limit::{BudgetOwner, BudgetReply, Question};
use broca_session_loop::Writer;

use super::*;
use crate::state_root_lock::StateRootLock;
use crate::store_replacement::evidence::load_send_checkpoint;

#[derive(Default)]
struct Calls {
    model: AtomicUsize,
    tools: AtomicUsize,
    cards: AtomicUsize,
    spending: AtomicUsize,
}

struct Executor {
    calls: Arc<Calls>,
    accept_send: bool,
}

const NEW_SEND: &str = "accepted-after-restore";

#[async_trait::async_trait]
impl RunExecutor for Executor {
    fn spend_budget(&self) -> Option<Arc<dyn BudgetOwner>> {
        Some(self.calls.clone())
    }

    fn spending_cards(&self) -> Option<Arc<broca_module::spend_card::delivery::Controller>> {
        self.calls.cards.fetch_add(1, Ordering::Relaxed);
        None
    }

    async fn output_saver(
        &self,
        _: &BindIdentity,
        _: &broca_core::capability::ToolManifest,
    ) -> Option<broca_core::saved_output::OutputSaver> {
        self.calls.tools.fetch_add(1, Ordering::Relaxed);
        None
    }

    async fn execute_on_store(
        &self,
        mut job: StoreRunJob,
        _: tokio::sync::mpsc::Sender<broca_core::OutputEvent>,
    ) -> StoreRunEnd {
        self.calls.model.fetch_add(1, Ordering::Relaxed);
        if self.accept_send {
            assert_eq!(job.req.send_id.as_deref(), Some(NEW_SEND));
            let [Record::RunStart(mut start), Record::Input(mut input), Record::RunEnd(mut end)] =
                delivered(NEW_SEND)
            else {
                unreachable!()
            };
            start.run_id.clone_from(&job.req.run_id.0);
            start.model = job.req.model.clone();
            start.request_identity_digest = job.req.request_identity_digest.clone();
            start.principal = job.req.principal.as_ref().map(|principal| json!(principal));
            input.run_id.clone_from(&job.req.run_id.0);
            input.message = Arc::new(job.req.input[0].clone());
            end.run_id.clone_from(&job.req.run_id.0);
            // Write the same durable acceptance boundary the real executor uses.
            job.writer
                .append(&[Record::RunStart(start), Record::Input(input)], true)
                .await
                .unwrap();
            job.writer
                .append(&[Record::RunEnd(end)], true)
                .await
                .unwrap();
            return StoreRunEnd {
                parts: job.parts,
                result: Ok(broca_session_loop::run::Finished {
                    reason: RunFinishReason::Completed,
                    usage: None,
                    retries_used: 0,
                    paused: None,
                    sign_in: None,
                }),
            };
        }
        StoreRunEnd {
            parts: job.parts,
            result: Err(StoreRunError::Admission(broca_core::RunError::Config(
                "the retry must not start a run".into(),
            ))),
        }
    }
}

#[async_trait::async_trait]
impl BudgetOwner for Calls {
    fn needs_check(&self, _: &AuthSelection) -> bool {
        true
    }

    fn rates(&self, _: &str, _: &str) -> Option<CostSchedule> {
        None
    }

    async fn verdict(
        &self,
        _: &BindIdentity,
        _: Option<&SessionScope>,
        _: VerdictRequest,
        _: Question,
        _: tokio::time::Instant,
    ) -> BudgetReply {
        self.spending.fetch_add(1, Ordering::Relaxed);
        BudgetReply::Unavailable
    }

    async fn release(&self, _: broca_session_loop::spend_limit::HoldRelease<'_>) -> bool {
        self.spending.fetch_add(1, Ordering::Relaxed);
        false
    }
}

pub(super) fn send(chat: &Chat, id: &str) -> SendRequest {
    let triple = chat.triple();
    let mut request: broca_protocol::request::SubmissionRequest = serde_json::from_value(json!({
        "model": {"provider_module_id": "fixture", "model_id": "fixture"},
        "input": [{"role": "user", "content": [{"type": "text", "text": "keep this turn"}]}],
        "stop_when": [{"type": "step_count", "n": 1}],
    }))
    .unwrap();
    request.principal = Some(sender("fixture-sender"));
    SendRequest {
        opening_agent_id: None,
        session: BindIdentity::new(&triple.project_root, &triple.harness, &triple.session),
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

async fn cold_start(
    rig: &Rig,
    key: &DeploymentKey,
    cipher: Cipher,
    calls: &Arc<Calls>,
    returning: bool,
) -> (StateRootLock, LineageRegistry) {
    let forward_exchange = returning.then(|| pointer(rig).exchange());
    if returning {
        let run = Attempt {
            keys: Some(&|| Ok(keys(key))),
            ..Attempt::default()
        };
        rig.start_return(&run, AT + 1).await.unwrap();
    } else {
        rig.start(&Attempt {
            keys: Some(&|| Ok(keys(key))),
            ..Attempt::default()
        })
        .await
        .unwrap();
    }
    let lock = acquire(&rig.state).unwrap();
    let outgoing = load_send_checkpoint(&lock).unwrap();
    if let Some(forward) = forward_exchange {
        assert_ne!(outgoing.as_ref().unwrap().exchange_id(), forward);
    }
    let executor = Arc::new(Executor {
        calls: calls.clone(),
        accept_send: !returning,
    });
    let setup = StoreRuntimeSetup {
        run_index: None,
        state_root: rig.state.clone(),
        outgoing_receipts: outgoing.map(Arc::new),
        executor: executor.clone(),
        idle_ttl: Duration::from_secs(60),
        import_roots: None,
        omp_agent_folders: Default::default(),
        billing: None,
        run_events: None,
        send_states: None,
        part_folders: vec![],
    };
    let runtime = match cipher {
        Cipher::None => setup.open_without_key(None, cipher).await,
        _ => setup.open(key.duplicate_for_worker()).await,
    }
    .unwrap();
    let registry = LineageRegistry::new(Arc::new(DefaultOpener::new(
        Arc::new(broca_core::FileLeaseStore::new(rig.state.join("leases"))),
        executor,
        Arc::new(StoreSlot::loaded(Arc::new(runtime))),
    )));
    (lock, registry)
}

#[tokio::test]
async fn cold_undo_start_blocks_retries_in_returned_and_removed_chats_before_any_work() {
    for cipher in CIPHERS {
        let store = EditedStore::new(cipher, true).await;
        let rig = &store.rig;
        let before_undo = Arc::new(Calls::default());
        {
            let (_lock, registry) = cold_start(rig, &store.key, cipher, &before_undo, false).await;
            // Place kept the original receipt. Its synthetic legacy record has no request
            // digest, so the live receipt refuses reuse before the displaced list is consulted.
            let result = registry.send(send(&store.local, "before")).await;
            assert!(
                matches!(result, Err(ServeError::SendIdReuse { .. })),
                "{result:?}"
            );
            let accepted = tokio::time::timeout(
                broca_test_support::EVENT_HANG_GUARD,
                registry.send(send(&store.incoming, NEW_SEND)),
            )
            .await
            .unwrap();
            assert!(
                matches!(accepted, Ok(SendResponse::Active { .. })),
                "{accepted:?}"
            );
            assert!(registry.stop_and_seal().await);
        }
        assert_eq!(before_undo.model.load(Ordering::Relaxed), 1);
        assert_eq!(repeat(rig).await, Ok(UndoOutcome::Staged));

        let calls = Arc::new(Calls::default());
        let (_lock, registry) = cold_start(rig, &store.key, cipher, &calls, true).await;
        for (chat, id) in [
            (&store.local, "open"),
            (&store.later, "new"),
            (&store.incoming, NEW_SEND),
        ] {
            let result = registry.send(send(chat, id)).await;
            assert!(
                matches!(result, Err(ServeError::ReplacedChatOutcomeUnknown)),
                "{result:?}"
            );
        }
        assert!(registry.stop_and_seal().await);
        assert_eq!(calls.model.load(Ordering::Relaxed), 0);
        assert_eq!(calls.tools.load(Ordering::Relaxed), 0);
        assert_eq!(calls.cards.load(Ordering::Relaxed), 0);
        assert_eq!(calls.spending.load(Ordering::Relaxed), 0);
    }
}

#[tokio::test]
async fn own_backup_replaces_live_chat_and_preserves_displaced_send_outcomes_through_undo() {
    for cipher in CIPHERS {
        let mut rig = Rig::new(false);
        rig.this_computer = true;
        let key = deployment(cipher);
        let chat = Chat::create(&rig.entry(), "same-chat", &key, &delivered("saved")).await;
        fs::create_dir_all(&rig.state).unwrap();
        crate::store_replacement::tree::copy_tree(
            &rig.entry(),
            &rig.live(),
            TreeKind::Entry,
            |_| Ok(()),
        )
        .unwrap();
        let mut writer = Session::load(
            LocalBackend::new(rig.live()),
            chat.addr.clone(),
            chat.triple(),
            &key,
        )
        .await
        .unwrap();
        writer
            .append(&delivered("after-backup"), true)
            .await
            .unwrap();
        writer.close().await.unwrap();
        let original = snapshot(&rig.live());
        let head = chat.head(&rig.live(), &key);
        rig.seal();
        rig.place().await.unwrap();
        rig.place().await.unwrap();
        assert_eq!(
            rig.receipt().binding.replaced,
            std::slice::from_ref(&chat.addr)
        );

        let calls = Arc::new(Calls::default());
        {
            let (_lock, registry) = cold_start(&rig, &key, cipher, &calls, false).await;
            assert_eq!(snapshot(&rig.previous()), original);
            let installed = chat.head(&rig.live(), &key);
            assert_eq!(installed.incarnation, head.incarnation);
            assert_ne!(installed.history_identity, head.history_identity);
            assert!(installed.history_version > head.history_version);
            assert_eq!(inputs(&chat, &rig, &key).await, ["saved"]);
            assert!(matches!(
                registry.send(send(&chat, "after-backup")).await,
                Err(ServeError::ReplacedChatOutcomeUnknown)
            ));
            assert_eq!(calls.model.load(Ordering::Relaxed), 0);
            assert!(matches!(
                registry.send(send(&chat, NEW_SEND)).await,
                Ok(SendResponse::Active { .. })
            ));
            assert!(registry.stop_and_seal().await);
        }
        assert_eq!(calls.model.load(Ordering::Relaxed), 1);
        assert_eq!(rig.undo(&Attempt::default()).await, Ok(UndoOutcome::Staged));
        let calls = Arc::new(Calls::default());
        let (_lock, registry) = cold_start(&rig, &key, cipher, &calls, true).await;
        assert_eq!(inputs(&chat, &rig, &key).await, ["saved", "after-backup"]);
        assert!(matches!(
            registry.send(send(&chat, NEW_SEND)).await,
            Err(ServeError::ReplacedChatOutcomeUnknown)
        ));
        assert!(registry.stop_and_seal().await);
        assert_eq!(calls.model.load(Ordering::Relaxed), 0);
    }
}

async fn inputs(chat: &Chat, rig: &Rig, key: &DeploymentKey) -> Vec<String> {
    chat.view(&rig.live(), key)
        .await
        .records_from(0)
        .await
        .unwrap()
        .into_iter()
        .filter_map(|(_, record)| match record {
            Record::Input(input) => Some(input.run_id),
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn a_matching_headless_scope_reservation_survives_without_granting_its_owner_the_chat() {
    use broca_module::reader_admission::ReadAccess;
    use broca_protocol::{BindScope, RunId, ScopeKind, SendScope};
    use broca_session_store::{record::PartKind, setup::SetupStore};
    use broca_store::session_address::ScopeReservation;
    use sha2::{Digest, Sha256};

    for cipher in CIPHERS {
        let rig = Rig::new(false);
        let key = deployment(cipher);
        let owner = sender("fixture-sender");
        let stranger = sender("address-reserver");
        let scope = |owner, scope_ref: &str| SessionScope {
            owner,
            scope_ref: scope_ref.into(),
            scope_epoch: 1,
            flow_id: None,
            sender: None,
            agent_id: None,
            run_id: None,
            agent_id_frozen: false,
        };
        let ours = scope(owner.clone(), "11111111111111111111111111111111");
        let theirs = scope(stranger.clone(), "22222222222222222222222222222222");
        let stamp = |scope| {
            SendScope::Stamped(BindScope {
                scope,
                owner_authorized: true,
                kind: ScopeKind::Head,
                parent: None,
                parent_state: None,
            })
        };
        let mut records = delivered("saved");
        let Record::RunStart(first) = &mut records[0] else {
            unreachable!()
        };
        first.scope = Some(json!(ours));
        // A plan without a readers list allows ordinary unscoped reads. Freeze a plan that
        // admits its recorded owner but hasn't shared the history with the reserving caller.
        let plan = json!({"readers": ["fixture-sender"]}).to_string();
        let setup_key = key.setup_key_for(cipher).unwrap();
        let backend = LocalBackend::new(rig.entry());
        let (part, _) = SetupStore::new(&backend, &setup_key)
            .put(PartKind::Plan, &serde_json::to_vec(&plan).unwrap())
            .await
            .unwrap();
        first.setup.push(part);
        first.run_choices.as_mut().unwrap()["manifest"] = json!({
            "plan_identity": format!("{:x}", Sha256::digest(plan.as_bytes())),
            "composition_digest": "fixture", "tools": [], "system_text": "",
            "system_digest": "fixture", "join_version": 1, "role_versions": {}
        });
        let chat = Chat::create(&rig.entry(), "scoped", &key, &records).await;
        let bind = super::history::bind(&chat);
        fs::create_dir_all(&rig.state).unwrap();
        let index = rig.state.join(INDEX);
        let db = SqliteStore::open(&index).unwrap();
        broca_core::SessionInventory::rebuild_inventory(&db, &rig.state).unwrap();
        db.resolve_session_address(
            &bind,
            Some(&bind.project_root),
            Some(&ScopeReservation {
                owner: stranger.clone(),
                scope_ref: theirs.scope_ref.clone(),
            }),
        )
        .unwrap();
        drop(db);
        // A stopped index must not depend on rebuilding missing write-ahead log sidecars.
        let mode = rusqlite::Connection::open(&index)
            .unwrap()
            .query_row("PRAGMA journal_mode=DELETE", [], |row| {
                row.get::<_, String>(0)
            })
            .unwrap();
        assert_eq!(mode, "delete");
        let reserved_rows = || {
            let connection = rusqlite::Connection::open(&index).unwrap();
            let addr = &chat.addr.0;
            let select = |query| {
                connection
                    .query_row(query, [addr], |row| row.get::<_, String>(0))
                    .unwrap()
            };
            [select("SELECT quote(owner) || ':' || quote(scope_ref) FROM session_scope_reservation WHERE address=?1"),
             select("SELECT quote(session_ref) || ':' || quote(project_root) || ':' || quote(harness) || ':' || quote(session) FROM agent_data_session_ref WHERE address=?1"),
             select("SELECT quote(session_ref) FROM agent_data_session_ref_v2 WHERE address=?1")]
        };
        let reserved = reserved_rows();
        rig.seal();
        rig.place().await.unwrap();
        assert_eq!(
            rig.receipt().binding.reserved,
            std::slice::from_ref(&chat.addr)
        );
        let calls = Arc::new(Calls::default());
        {
            let (_lock, registry) = cold_start(&rig, &key, cipher, &calls, false).await;
            assert_eq!(reserved_rows(), reserved);
            let mut denied = send(&chat, "stranger-try");
            denied.request.principal = Some(stranger.clone());
            denied.request.scope = stamp(theirs.clone());
            assert!(matches!(
                registry.send(denied).await,
                Err(ServeError::ScopeRefused(_))
            ));
            let access = |principal, op: &str| ReadAccess {
                principal: Some(principal),
                op: op.into(),
                ..ReadAccess::default()
            };
            for op in ["session.read", "session.head"] {
                let denied = registry
                    .authorize_session_read(&bind, &access(stranger.clone(), op))
                    .await;
                assert!(
                    matches!(denied, Err(ServeError::ReadAccessRefused)),
                    "{op}: {denied:?}"
                );
                registry
                    .authorize_session_read(&bind, &access(owner.clone(), op))
                    .await
                    .unwrap();
            }
            assert!(matches!(
                registry
                    .cancel_from(
                        &bind,
                        RunId("saved".into()),
                        broca_records::record::RunCancelAt::Now,
                        None,
                        Some(&stranger),
                        &stamp(theirs)
                    )
                    .await,
                Err(ServeError::ScopeRefused(_))
            ));
            let mut allowed = send(&chat, NEW_SEND);
            allowed.request.scope = stamp(ours);
            let admitted = registry.send(allowed).await;
            assert!(
                matches!(admitted, Ok(SendResponse::Active { .. })),
                "the recorded owner may continue: {admitted:?}"
            );
            assert!(registry.stop_and_seal().await);
        }
        assert_eq!(calls.model.load(Ordering::Relaxed), 1);
        assert_eq!(rig.undo(&Attempt::default()).await, Ok(UndoOutcome::Staged));
        rig.start_return(
            &Attempt {
                keys: Some(&|| Ok(keys(&key))),
                ..Attempt::default()
            },
            AT + 1,
        )
        .await
        .unwrap();
        assert_eq!(reserved_rows(), reserved);
    }
}

#[tokio::test]
async fn sends_repeated_to_returned_closed_chats_get_their_final_residence() {
    use super::matches::{close_local, Fate};
    for cipher in CIPHERS {
        let mut rig = Rig::new(false);
        rig.this_computer = true;
        let key = deployment(cipher);
        let replaced = Chat::create(&rig.entry(), "moved-chat", &key, &delivered("saved")).await;
        fs::create_dir_all(&rig.state).unwrap();
        crate::store_replacement::tree::copy_tree(
            &rig.entry(),
            &rig.live(),
            TreeKind::Entry,
            |_| Ok(()),
        )
        .unwrap();
        let unrelated = Chat::create(&rig.live(), "archived-chat", &key, &delivered("saved")).await;
        close_local(&rig, &replaced, &key, Fate::Moved).await;
        close_local(&rig, &unrelated, &key, Fate::Archived).await;
        let before = snapshot(&rig.live());
        rig.seal();
        rig.place().await.unwrap();
        rig.start(&Attempt {
            keys: Some(&|| Ok(keys(&key))),
            ..Attempt::default()
        })
        .await
        .unwrap();
        let installed = snapshot(&rig.live());
        let is_unrelated = |path: &str| path.split('/').nth(1) == Some(unrelated.addr.0.as_str());
        assert!(installed
            .iter()
            .filter(|(path, _)| is_unrelated(path))
            .eq(before.iter().filter(|(path, _)| is_unrelated(path))));
        assert_eq!(rig.undo(&Attempt::default()).await, Ok(UndoOutcome::Staged));
        let calls = Arc::new(Calls::default());
        let (_lock, registry) = cold_start(&rig, &key, cipher, &calls, true).await;
        assert!(matches!(
            registry.send(send(&replaced, "saved")).await,
            Err(ServeError::SessionMoved { .. })
        ));
        assert!(matches!(
            registry.send(send(&unrelated, "saved")).await,
            Err(ServeError::SessionArchived { .. })
        ));
        assert!(registry.stop_and_seal().await);
        assert_eq!(calls.model.load(Ordering::Relaxed), 0);
    }
}

#[tokio::test]
async fn cold_start_refuses_the_forward_list_in_place_of_the_undo_list() {
    let store = EditedStore::new(Cipher::None, true).await;
    let rig = &store.rig;
    let path = rig.state.join(POINTER);
    let forward = read_json(&path);
    let checkpoint = |id: &Value| {
        rig.state
            .join(format!("restore-sends/{}.bin", id.as_str().unwrap()))
    };
    let old_list = fs::read(checkpoint(&forward["seal"]["exchange"])).unwrap();
    assert_eq!(repeat(rig).await, Ok(UndoOutcome::Staged));
    rig.start_return(&Attempt::default(), AT + 1).await.unwrap();
    let mut returned = read_json(&path);
    assert_ne!(returned["seal"]["exchange"], forward["seal"]["exchange"]);
    let lock = acquire(&rig.state).unwrap();
    assert_eq!(
        format!(
            "{:032x}",
            load_send_checkpoint(&lock).unwrap().unwrap().exchange_id()
        ),
        returned["seal"]["exchange"].as_str().unwrap(),
    );

    // Keep Undo's exchange id but make the seal match the earlier list in all
    // the fields the loader can compare against its bytes.
    fs::write(checkpoint(&returned["seal"]["exchange"]), old_list).unwrap();
    for field in ["binding", "addresses", "length", "sha256"] {
        returned["seal"][field] = forward["seal"][field].clone();
    }
    fs::write(path, serde_json::to_vec(&returned).unwrap()).unwrap();
    let before = snapshot(&rig.state);
    assert_eq!(load_send_checkpoint(&lock).err(), Some(DAMAGED));
    assert_eq!(snapshot(&rig.state), before);
}

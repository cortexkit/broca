use super::*;

use broca_module::{
    executor::RunExecutor,
    late_results_store::{
        spending::{self, ConfirmedWithdrawal, End, SessionIdentity, State, Target, Withdrawal},
        LateResultsStore,
    },
    store_open::{StoreRuntime, StoreSlot},
    DefaultOpener, LineageRegistry, ServeHandler,
};
use broca_module_serve::account_routing::{RoutingClient, RoutingReply, RoutingTransport};
use broca_records::session_storage::StorageClass;
use broca_session_store::{
    backend::{LocalBackend, SessionAddr},
    head::SessionTriple,
    keys::{Cipher, DeploymentKey},
    record::{Pause, RunEnd, RunStart},
    session::Session,
};
use broca_subc::{ModuleScopeDescriber, SubcToolPlane};
use cortexkit_role_routing::account_release::AccountReleaseAnswer;
use std::{future::pending, num::NonZeroU32, path::PathBuf};
use tokio::task::JoinHandle;

use crate::executor::{
    ended_cards::{install, install_enabled, Services},
    LiveLoopExecutor,
};
use broca_module::spend_card::delivery::{SendOutcome, Transport};

const RUNNER: &str = "fixture-runner";
const CARD_WAIT: &[&str] = &[broca_protocol::spend_budget::BUDGET_CARD_WAIT_CAPABILITY];

struct Rig {
    root: PathBuf,
    store: Arc<LateResultsStore>,
    executor: Arc<LiveLoopExecutor>,
    registry: LineageRegistry,
    budget: Arc<Client>,
    ready: Arc<ModuleScopeDescriber>,
    budget_calls: Exchanges,
    socket: JoinHandle<()>,
}

impl Rig {
    async fn new(name: &str, budget_calls: usize, replies: BudgetSocketReplies) -> Self {
        Self::with_provider(name, budget_calls, replies, None).await
    }

    async fn with_provider(
        name: &str,
        budget_calls: usize,
        replies: BudgetSocketReplies,
        provider_url: Option<String>,
    ) -> Self {
        let root = fresh_vault_root(name);
        let (connection, calls, socket) = budget_socket_with_replies(
            &root,
            budget_calls,
            CARD_WAIT,
            Arc::default(),
            Arc::default(),
            replies,
        )
        .await;
        let budget = Arc::new(
            Client::new(
                connection.clone(),
                BindIdentity::new(&root, RUNNER, "budget"),
                Arc::new(DaemonScopes(vec![])),
                Arc::default(),
            )
            .patient(),
        );
        let executor = Arc::new(LiveLoopExecutor::new(
            &root,
            Arc::new(SubcToolPlane::new(connection, "unused-tools")),
            provider_url,
        ));
        let runtime = StoreRuntime::open_without_key(
            &root,
            1,
            Cipher::None,
            executor.clone(),
            Duration::from_secs(60),
        )
        .await
        .unwrap();
        let opener = DefaultOpener::new(
            Arc::new(broca_core::FileLeaseStore::new(root.join("leases"))),
            executor.clone(),
            Arc::new(StoreSlot::loaded(Arc::new(runtime))),
        );
        let registry = LineageRegistry::new(Arc::new(opener));
        let store = LateResultsStore::open(root.join("late-results.db").as_path()).unwrap();
        Self {
            root,
            store: Arc::new(store),
            executor,
            registry,
            budget,
            ready: Arc::default(),
            budget_calls: calls,
            socket,
        }
    }

    async fn chat(&self, n: u64) -> Session<LocalBackend> {
        Session::create(
            LocalBackend::for_state_root(
                StorageClass::Ephemeral.store_root(&self.root),
                &self.root,
            ),
            SessionAddr(format!("{n:016x}")),
            SessionTriple {
                project_root: "fixture-project".into(),
                harness: "fixture-harness".into(),
                session: format!("fixture-chat-{n}"),
            },
            &DeploymentKey::new(1, &[7; 32]).creating(Cipher::None),
            false,
        )
        .await
        .unwrap()
    }

    async fn activate(&self, routing: Option<Arc<RoutingClient>>) -> Option<JoinHandle<()>> {
        install_enabled(
            &self.registry,
            &self.executor,
            &self.store,
            Arc::new(Services {
                budget: self.budget.clone(),
                routing,
            }),
            &self.ready,
        )
        .await
    }

    fn register(&self) {
        self.ready.attach(mpsc::channel(1).0);
    }

    async fn teardown(self) {
        self.socket.abort();
        let _ = self.socket.await;
        let root = self.root.clone();
        let store = Arc::downgrade(&self.store);
        drop(self.registry);
        drop(self.executor);
        drop(self.budget);
        drop(self.store);
        assert!(
            store.upgrade().is_none(),
            "shutdown must release the outbox"
        );
        broca_test_support::remove_rig_dir(&root);
    }
}

fn identity(chat: &Session<LocalBackend>, end: u64, target: Target, request: &str) -> Withdrawal {
    let run = chat
        .operations
        .run
        .as_ref()
        .map_or("fixture-run", |run| run.run_id.as_str());
    Withdrawal::new(
        SessionIdentity {
            storage_class: StorageClass::Ephemeral,
            address: chat.address().clone(),
            session_id: chat.head().session_id,
            incarnation: chat.head().incarnation,
        },
        broca_protocol::RunId(run.into()),
        End::Run {
            terminal_sequence: end,
        },
        target,
        request.into(),
    )
    .unwrap()
}

fn owner(module: &str) -> Target {
    Target::BudgetOwner {
        module: module.into(),
    }
}

async fn ready_row(store: &Arc<LateResultsStore>, row: Withdrawal) -> ConfirmedWithdrawal {
    store.prepare(row.clone()).await.unwrap();
    store.confirm(row).await.unwrap()
}

async fn rows(store: &Arc<LateResultsStore>, state: State) -> usize {
    store
        .list(state, None, NonZeroU32::new(10).unwrap())
        .await
        .unwrap()
        .rows
        .len()
}

async fn pause_chat(chat: &mut Session<LocalBackend>, request: &str) {
    let start = RunStart {
        run_id: request.into(),
        model: broca_protocol::ModelHandle::new("stub", "example"),
        setup: vec![],
        renderer_version: 1,
        submission_id: None,
        send_id: None,
        request_identity_digest: None,
        ts_ms: Some(10),
        written_at_ms: Some(10),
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
    };
    let pause = Pause {
        run_id: request.into(), reason: broca_protocol::PauseReason::SpendLimit,
        ts_ms: Some(11), error: None, account_limit: None, routing_admission: None,
        spend_limit: Some(serde_json::from_value(json!({
            "detail": {"limit": {"scope": "project", "id": "fixture", "period": "day",
                "limit_nanos": 20, "spent_nanos": 19, "resets_at_ms": 80}, "card_id": "fixture-card"},
            "request_id": request, "question": {"kind": "routing_admission"},
        })).unwrap()),
    };
    chat.append(
        &[Record::RunStart(Box::new(start)), Record::Pause(pause)],
        true,
    )
    .await
    .unwrap();
}

async fn save_end(chat: &mut Session<LocalBackend>, run: &str) {
    chat.append(
        &[Record::RunEnd(RunEnd {
            run_id: run.into(),
            reason: broca_protocol::RunFinishReason::Cancelled,
            usage: None,
            ts_ms: Some(12),
            retries_used: 0,
            interrupt_reason: None,
            error: None,
        })],
        true,
    )
    .await
    .unwrap();
}

#[derive(Default)]
struct Router {
    seen: Mutex<Vec<Value>>,
    replies: Mutex<std::collections::VecDeque<RoutingReply>>,
    hang: Mutex<Option<oneshot::Sender<oneshot::Receiver<()>>>>,
}

impl Router {
    fn client(self: &Arc<Self>) -> Arc<RoutingClient> {
        Arc::new(RoutingClient::new(self.clone(), Default::default()))
    }
}

#[async_trait::async_trait]
impl RoutingTransport for Router {
    async fn capability(
        &self,
        name: &str,
    ) -> broca_module_serve::routing_capabilities::CapabilitySupport {
        assert_eq!(name, cortexkit_role_routing::capabilities::ACCOUNT_RELEASE);
        broca_module_serve::routing_capabilities::CapabilitySupport::Declared
    }

    async fn request(&self, body: Vec<u8>) -> RoutingReply {
        let body: Value = serde_json::from_slice(&body).unwrap();
        let id = body["params"]["admission_id"].as_str().unwrap().to_owned();
        assert_eq!(body, release(&id));
        self.seen.lock().unwrap().push(body);
        let hang = self.hang.lock().unwrap().take();
        if let Some(hang) = hang {
            let (keep, dropped) = oneshot::channel();
            hang.send(dropped).unwrap();
            pending::<()>().await;
            drop(keep);
        }
        self.replies.lock().unwrap().pop_front().unwrap_or_else(|| {
            Ok(Ok(serde_json::to_vec(
                &json!({"result":AccountReleaseAnswer::new(&id)}),
            )
            .unwrap()))
        })
    }
}

fn release(id: &str) -> Value {
    json!({"method": "route.account_release", "params": {"admission_id": id}})
}

#[tokio::test]
async fn ended_cards_switch_off_leaves_no_controller_or_spending_table() {
    let rig = Rig::new("ended-cards-off", 0, Default::default()).await;
    assert!(install(
        &rig.registry,
        &rig.executor,
        &rig.store,
        &rig.budget,
        &rig.ready,
    )
    .await
    .is_none());
    assert!(rig.executor.spending_cards().is_none());
    assert!(!rig.registry.card_withdrawal_supported());
    assert!(rig.registry.spending_card_startup().is_none());
    let connection = rusqlite::Connection::open(rig.root.join("late-results.db")).unwrap();
    assert!(!connection
        .query_row(
            "SELECT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'spending_withdrawals')",
            [],
            |row| row.get::<_, bool>(0),
        )
        .unwrap());
    drop(connection);
    rig.teardown().await;
}

#[cfg(feature = "test-hooks")]
#[tokio::test]
async fn ended_cards_switch_hook_installs_in_the_service() {
    use broca_module::{SendRequest, SendResponse};
    use broca_protocol::{Delivery, SendScope, SubmissionRequest};

    if !super::super::run_catalog_drift_child_with(
        "budget_request_samples::ended_cards_tests::ended_cards_switch_hook_installs_in_the_service",
        |child| { child.env("BROCA_TEST_HOOKS_ENDED_CARDS_V1", "1"); },
    ) {
        return;
    }
    let _catalog = install_test_catalog();
    let model = super::super::resume_http_fixture().await;
    let rig = Rig::with_provider(
        "ended-cards-hook",
        0,
        Default::default(),
        Some(model.url.clone()),
    )
    .await;
    let driver = install(
        &rig.registry,
        &rig.executor,
        &rig.store,
        &rig.budget,
        &rig.ready,
    )
    .await
    .unwrap();
    assert!(rig.executor.spending_cards().is_some());
    let mut order = vec![];
    assert!(matches!(
        rig.store.capture_prepared().await,
        Err(spending::Error::AlreadyCaptured)
    ));
    order.push("prepared rows captured");
    rig.register();
    rig.registry.enable_restart_resumes();
    order.push("restart admission enabled");
    let mut request: SubmissionRequest = serde_json::from_value(json!({
        "model": {"provider_module_id": "openai", "model_id": "gpt-4o"},
        "input": [{"role": "user", "content": [{"type": "text", "text": "hello"}]}],
    }))
    .unwrap();
    request.scope = SendScope::Internal;
    let admitted = rig
        .registry
        .send(SendRequest {
            list_wait: Default::default(),
            opening_agent_id: None,
            session_class: None,
            retention: None,
            conversation_key: None,
            session: BindIdentity::new(&rig.root, "fixture-harness", "first-admission"),
            run_id: Some(broca_protocol::RunId("first-admission".into())),
            send_id: None,
            title: None,
            request: Box::new(request),
            skip_materialization: false,
            kind: broca_module::executor::RunKind::FreshOrResume,
            delivery: Delivery::Queue,
            stop_sequences_named: false,
            plan: None,
            order: None,
        })
        .await
        .unwrap();
    assert!(
        matches!(
            admitted,
            SendResponse::Active { .. }
                | SendResponse::Finished {
                    reason: broca_protocol::RunFinishReason::Completed,
                    ..
                }
        ),
        "{admitted:?}"
    );
    order.push("first run admitted");
    assert_eq!(
        order,
        [
            "prepared rows captured",
            "restart admission enabled",
            "first run admitted"
        ]
    );
    assert!(rig.registry.stop_and_seal().await);
    driver.await.unwrap();
    rig.teardown().await;
}

#[tokio::test]
async fn ended_cards_recover_confirmed_and_committed_rows_only_after_registration() {
    let rig = Rig::new("ended-cards-restore", 0, Default::default()).await;
    let chat = rig.chat(1).await;
    ready_row(
        &rig.store,
        identity(&chat, 3, Target::Routing, "already-confirmed"),
    )
    .await;
    for (number, name, committed) in [(2, "committed", true), (3, "unwritten", false)] {
        let mut chat = rig.chat(number).await;
        pause_chat(&mut chat, name).await;
        rig.store
            .prepare(identity(&chat, chat.next_seq(), Target::Routing, name))
            .await
            .unwrap();
        if committed {
            save_end(&mut chat, name).await;
        }
    }
    drop(chat);
    let router = Arc::new(Router::default());
    let driver = rig.activate(Some(router.client())).await.unwrap();
    let controller = rig.executor.spending_cards().unwrap();
    assert!(rig.registry.card_withdrawal_supported());
    assert!(Arc::ptr_eq(
        &controller,
        &rig.registry
            .spending_card_startup()
            .unwrap()
            .controller()
            .unwrap()
    ));
    // The store has captured the prepared rows, but the driver cannot scan or send until registration.
    assert!(matches!(
        rig.store.capture_prepared().await,
        Err(spending::Error::AlreadyCaptured)
    ));
    assert!(!controller.counts().recovery_ran);
    assert!(router.seen.lock().unwrap().is_empty());
    rig.register();
    broca_test_support::wait_until(
        "both withdrawals acknowledged and the absent end forgotten",
        || async {
            let prepared = rows(&rig.store, State::Prepared).await;
            let ready = rows(&rig.store, State::Ready).await;
            (prepared == 0 && ready == 0)
                .then_some(())
                .ok_or_else(|| format!("prepared={prepared}, ready={ready}"))
        },
    )
    .await;
    rig.registry.begin_stop();
    driver.await.unwrap();
    {
        let seen = router.seen.lock().unwrap();
        assert_eq!(seen.len(), 2);
        assert!(seen.contains(&release("already-confirmed")));
        assert!(seen.contains(&release("committed")));
    }
    drop(controller);
    rig.teardown().await;
}

#[tokio::test]
async fn ended_cards_failed_barrier_keeps_obligation_and_leaves_service_available() {
    let rig = Rig::new("ended-cards-failed-barrier", 0, Default::default()).await;
    let chat = rig.chat(1).await;
    rig.store
        .prepare(identity(&chat, 3, Target::Routing, "kept-after-failure"))
        .await
        .unwrap();
    drop(chat);
    // A previous capture makes this launch's barrier refuse without destroying the prepared row.
    rig.store.capture_prepared().await.unwrap();
    let router = Arc::new(Router::default());
    assert!(rig.activate(Some(router.client())).await.is_none());
    rig.register();
    rig.registry.enable_restart_resumes();
    assert!(rig.executor.spending_cards().is_none());
    assert!(!rig.registry.card_withdrawal_supported());
    assert_eq!(
        rig.registry.spending_card_startup().unwrap().health(),
        Some(json!({"reason":"startup_barrier_failed"}))
    );
    assert_eq!(rows(&rig.store, State::Prepared).await, 1);
    assert!(router.seen.lock().unwrap().is_empty());
    rig.teardown().await;
}

#[tokio::test]
async fn ended_cards_transport_checks_both_peers_and_exact_targets() {
    let rig = Rig::new(
        "ended-cards-peers",
        1,
        BudgetSocketReplies {
            withdrawals: [json!(false)].into(),
            ..Default::default()
        },
    )
    .await;
    let chat = rig.chat(1).await;
    let router = Arc::new(Router::default());
    router.replies.lock().unwrap().extend([
        Err("peer disconnected".into()),
        Ok(Err(
            json!({"code":"account_not_authorized","message":"fixture refused"})
                .to_string()
                .into_bytes(),
        )),
    ]);
    let mut transport = Services {
        budget: rig.budget.clone(),
        routing: None,
    };
    let wrong = ready_row(
        &rig.store,
        identity(&chat, 3, owner("other-owner"), "not-mine"),
    )
    .await;
    let right = ready_row(
        &rig.store,
        identity(&chat, 3, owner(OWNER_MODULE), FIRST_EXTENSION),
    )
    .await;
    let route = ready_row(
        &rig.store,
        identity(&chat, 3, Target::Routing, "routing-question"),
    )
    .await;
    assert_eq!(transport.send(&wrong).await, SendOutcome::Unanswered);
    assert!(rig.budget_calls.lock().unwrap().is_empty());
    assert_eq!(transport.send(&right).await, SendOutcome::Answered);
    assert_eq!(transport.send(&route).await, SendOutcome::Unanswered);
    transport.routing = Some(router.client());
    for answer in [
        SendOutcome::Unanswered,
        SendOutcome::Unanswered,
        SendOutcome::Answered,
    ] {
        assert_eq!(transport.send(&route).await, answer);
    }
    assert_eq!(
        *router.seen.lock().unwrap(),
        vec![release("routing-question"); 3]
    );
    let budget: Vec<Value> = rig
        .budget_calls
        .lock()
        .unwrap()
        .iter()
        .map(|exchange| serde_json::from_slice(&exchange.request).unwrap())
        .collect();
    assert_eq!(
        budget,
        [json!({"method":"budget.withdraw","params":{"request_id":FIRST_EXTENSION}})]
    );
    drop(chat);
    drop(transport);
    rig.teardown().await;
}

#[tokio::test]
async fn ended_cards_registry_stop_drops_an_in_flight_delivery_without_acknowledging() {
    let rig = Rig::new("ended-cards-stop", 0, Default::default()).await;
    let chat = rig.chat(1).await;
    ready_row(
        &rig.store,
        identity(&chat, 3, Target::Routing, "unanswered"),
    )
    .await;
    drop(chat);
    let router = Arc::new(Router::default());
    let (arrive, arrived) = oneshot::channel();
    *router.hang.lock().unwrap() = Some(arrive);
    let driver = rig.activate(Some(router.client())).await.unwrap();
    rig.register();
    let dropped = broca_test_support::wait_for("driver sent the request", arrived, || {
        "no routing call".into()
    })
    .await
    .unwrap();
    rig.registry.begin_stop();
    driver.await.unwrap();
    assert!(dropped.await.is_err());
    assert_eq!(rows(&rig.store, State::Ready).await, 1);
    assert_eq!(*router.seen.lock().unwrap(), [release("unanswered")]);
    rig.teardown().await;
}

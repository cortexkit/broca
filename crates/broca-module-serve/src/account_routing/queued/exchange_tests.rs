use super::answer_tests::{approval, listing, set_pairs, A, B, C};
use super::*;
use crate::account_routing::{
    ChoiceRefusal, RoutingReply, RoutingTransport, TierRefusal, ACCOUNT_FOR_OP, ADMISSION_BUDGET,
    LISTING_MAX_AGE,
};
use crate::routing_capabilities::CapabilitySupport;
use broca_core::RoutingUnavailable;
use broca_session_loop::shared::{ActorWriter, Request, RunLink};
use broca_session_store::{
    backend::{MemoryBackend, SessionAddr},
    head::SessionTriple,
    keys::{Cipher, DeploymentKey},
    session::{Session, SessionView},
};
use cortexkit_role_routing::{
    account_release::AccountReleaseAnswer,
    capabilities::{ACCOUNT_FOR_CARD, ACCOUNT_HEAD_TURN, ACCOUNT_RELEASE},
    ops::ROUTE_ACCOUNT_RELEASE,
};
use std::{
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Mutex,
    },
    time::Duration,
};
use tokio::{
    sync::{oneshot, Notify},
    task::JoinHandle,
    time::Instant,
};

#[path = "exchange_tests/barriers.rs"]
mod barriers;
#[path = "exchange_tests/cross_layer.rs"]
mod cross_layer;
#[path = "exchange_tests/proof.rs"]
mod proof;
#[path = "exchange_tests/spending.rs"]
mod spending;

struct Store {
    backend: MemoryBackend,
    addr: SessionAddr,
    triple: SessionTriple,
    key: DeploymentKey,
}

impl Store {
    async fn create(&self) -> Session<&MemoryBackend> {
        let mut session = Session::create(
            &self.backend,
            self.addr.clone(),
            self.triple.clone(),
            &self.key,
            false,
        )
        .await
        .unwrap();
        session.append(&[queued(SUBMISSION)], true).await.unwrap();
        session
    }

    async fn reopen(&self) -> Session<&MemoryBackend> {
        Session::load(&self.backend, self.addr.clone(), &self.triple, &self.key)
            .await
            .unwrap()
    }

    async fn view<'a>(&self, backend: &'a MemoryBackend) -> SessionView<&'a MemoryBackend> {
        Session::view(backend, self.addr.clone(), &self.triple, &self.key)
            .await
            .unwrap()
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum TierRead {
    Declared,
    NotDeclared,
    Failed,
    EndedScope,
    Blocked,
}

enum AskReply {
    Grant,
    SpendingRefused,
    Refusal(Value),
    Lost,
}

struct HeldReply<T> {
    arrived: oneshot::Sender<()>,
    reply: oneshot::Receiver<T>,
}

struct ReplyGate<T>(Mutex<Option<HeldReply<T>>>);

impl<T> ReplyGate<T> {
    fn new() -> Self {
        Self(Mutex::new(None))
    }

    fn hold_next(&self) -> (oneshot::Receiver<()>, oneshot::Sender<T>) {
        let (arrived, seen) = oneshot::channel();
        let (send, reply) = oneshot::channel();
        assert!(self
            .0
            .lock()
            .unwrap()
            .replace(HeldReply { arrived, reply })
            .is_none());
        (seen, send)
    }

    async fn receive(&self) -> Option<T> {
        let held = self.0.lock().unwrap().take()?;
        held.arrived.send(()).unwrap();
        Some(held.reply.await.expect("fixture dropped a held reply"))
    }
}

struct ScopedRoute {
    bind: BindIdentity,
    scope: Mutex<SessionScope>,
    router: Arc<Router>,
}

#[derive(Clone, Copy)]
struct GrantEnds {
    admission_ms: u64,
    hold_ms: Option<u64>,
}

enum DurableView {
    Memory(Arc<Store>),
    Local(Arc<cross_layer::LocalStore>),
}

impl DurableView {
    async fn with_operations<T>(&self, inspect: impl FnOnce(&Operations) -> T) -> T {
        match self {
            Self::Memory(store) => {
                inspect(store.view(&store.backend.power_loss()).await.operations())
            }
            Self::Local(store) => inspect(store.view().await.operations()),
        }
    }
}

struct Router {
    store: DurableView,
    submission: String,
    asks: Mutex<Vec<Vec<u8>>>,
    releases: Mutex<Vec<(String, Instant)>>,
    released: Notify,
    ask_reply: ReplyGate<AskReply>,
    release_reply: ReplyGate<()>,
    tier_reply: ReplyGate<bool>,
    pair: Mutex<(&'static str, &'static str)>,
    grant_ends: Mutex<GrantEnds>,
    card_declared: AtomicBool,
    head_turn_declared: AtomicBool,
    tier_read: Mutex<TierRead>,
    tier_calls: AtomicUsize,
    card_calls: AtomicUsize,
    request_calls: AtomicUsize,
    scoped: Option<ScopedRoute>,
}

impl Router {
    fn new(store: Arc<Store>, scoped: Option<ScopedRoute>) -> Self {
        Self::with_view(DurableView::Memory(store), SUBMISSION.into(), scoped)
    }

    fn with_view(store: DurableView, submission: String, scoped: Option<ScopedRoute>) -> Self {
        Self {
            store,
            submission,
            asks: Mutex::default(),
            releases: Mutex::default(),
            released: Notify::new(),
            ask_reply: ReplyGate::new(),
            release_reply: ReplyGate::new(),
            tier_reply: ReplyGate::new(),
            pair: Mutex::new(A),
            grant_ends: Mutex::new(GrantEnds {
                admission_ms: 100,
                hold_ms: None,
            }),
            card_declared: AtomicBool::new(true),
            head_turn_declared: AtomicBool::new(true),
            tier_read: Mutex::new(TierRead::Declared),
            tier_calls: AtomicUsize::new(0),
            card_calls: AtomicUsize::new(0),
            request_calls: AtomicUsize::new(0),
            scoped,
        }
    }

    fn pending_question<'a>(&self, operations: &'a Operations) -> &'a AccountQuestion {
        operations
            .queue
            .iter()
            .find(|entry| entry.submission_id == self.submission)
            .and_then(|entry| entry.account_question.as_deref())
            .expect("the account question must be durable before routing is asked")
    }

    fn ask_bodies(&self) -> Vec<Vec<u8>> {
        self.asks.lock().unwrap().clone()
    }

    fn released_ids(&self) -> Vec<String> {
        self.releases
            .lock()
            .unwrap()
            .iter()
            .map(|(id, _)| id.clone())
            .collect()
    }

    async fn wait_for_releases(&self, count: usize) {
        broca_test_support::wait_for(
            "routing release rounds",
            async {
                while self.releases.lock().unwrap().len() < count {
                    self.released.notified().await;
                }
            },
            || format!("expected {count}, received {:?}", self.released_ids()),
        )
        .await;
    }
}

#[async_trait::async_trait]
impl RoutingTransport for Router {
    fn for_scope(
        &self,
        _plane: &Arc<SubcToolPlane>,
        bind: &BindIdentity,
        scope: &SessionScope,
        existing_pool_only: bool,
    ) -> Option<Arc<dyn RoutingTransport>> {
        assert!(!existing_pool_only);
        let route = self.scoped.as_ref()?;
        assert_eq!(&route.bind, bind);
        assert_eq!(&*route.scope.lock().unwrap(), scope);
        Some(route.router.clone())
    }

    async fn capability(&self, name: &str) -> CapabilitySupport {
        match name {
            ACCOUNT_RELEASE => CapabilitySupport::Declared,
            ACCOUNT_HEAD_TURN if self.head_turn_declared.load(Ordering::SeqCst) => {
                CapabilitySupport::Declared
            }
            ACCOUNT_FOR_CARD => {
                self.card_calls.fetch_add(1, Ordering::SeqCst);
                if self.card_declared.load(Ordering::SeqCst) {
                    CapabilitySupport::Declared
                } else {
                    CapabilitySupport::NotDeclared
                }
            }
            _ => CapabilitySupport::NotDeclared,
        }
    }

    async fn service_tier_supported(&self) -> Result<bool, String> {
        self.tier_calls.fetch_add(1, Ordering::SeqCst);
        self.store
            .with_operations(|operations| {
                assert!(self
                    .pending_question(operations)
                    .validated(&self.submission, true)
                    .unwrap()
                    .admission
                    .params
                    .service_tier
                    .is_some());
            })
            .await;
        if let Some(declared) = self.tier_reply.receive().await {
            return Ok(declared);
        }
        let mode = *self.tier_read.lock().unwrap();
        match mode {
            TierRead::Declared => Ok(true),
            TierRead::NotDeclared => Ok(false),
            TierRead::Failed | TierRead::EndedScope => Err("unreadable route declaration".into()),
            TierRead::Blocked => std::future::pending().await,
        }
    }

    fn ended_scope(&self) -> Option<String> {
        (*self.tier_read.lock().unwrap() == TierRead::EndedScope)
            .then(|| "scope_parent_ended".into())
    }

    async fn request(&self, body: Vec<u8>) -> RoutingReply {
        self.request_calls.fetch_add(1, Ordering::SeqCst);
        let rpc: Value = serde_json::from_slice(&body).unwrap();
        let id = rpc["params"]["admission_id"].as_str().unwrap();
        let result = match rpc["method"].as_str().unwrap() {
            ACCOUNT_FOR_OP => {
                // Open a separate read view when the request arrives, rather than looking at
                // the test actor's state after the exchange has already returned.
                self.store
                    .with_operations(|operations| {
                        let saved = self
                            .pending_question(operations)
                            .validated(&self.submission, true)
                            .unwrap();
                        assert_eq!(id, saved.admission.params.admission_id);
                        assert_eq!(rpc["params"], saved.admission.params_json());
                    })
                    .await;
                self.asks.lock().unwrap().push(body);
                match self.ask_reply.receive().await {
                    Some(AskReply::Lost) => return Err("fixture lost the routing reply".into()),
                    Some(AskReply::SpendingRefused) => {
                        return Ok(Err(serde_json::to_vec(&json!({
                            "code": "spend_limit_reached",
                            "message": "fixture spending limit",
                            "detail": {"limit": {
                                "scope": "overall", "period": "day", "limit_nanos": 20,
                                "spent_nanos": 20, "resets_at_ms": 30
                            }}
                        }))
                        .unwrap()));
                    }
                    Some(AskReply::Refusal(body)) => {
                        return Ok(Err(serde_json::to_vec(&body).unwrap()))
                    }
                    Some(AskReply::Grant) | None => (),
                }
                let mut answer = approval(*self.pair.lock().unwrap(), AuthMethod::Oauth);
                answer["admission"]["id"] = json!(id);
                let ends = *self.grant_ends.lock().unwrap();
                answer["pin"]["admission_valid_until_ms"] = json!(ends.admission_ms);
                if let Some(end) = ends.hold_ms {
                    answer["budget_hold"] =
                        json!({"hold_id": "fixture-hold", "expires_at_ms": end});
                }
                if let Some(decision) = rpc["params"].get("decision_id") {
                    answer["reason"]["decision_id"] = decision.clone();
                }
                if let Some(level) = rpc["params"].get("service_tier") {
                    answer["service_tier_chosen"] = level.clone();
                }
                answer
            }
            ROUTE_ACCOUNT_RELEASE => {
                self.store
                    .with_operations(|operations| {
                        for entry in &operations.queue {
                            if let Some(question) = entry.account_question.as_deref() {
                                let current =
                                    question.validated(&entry.submission_id, true).unwrap();
                                assert_ne!(id, current.admission.params.admission_id);
                            }
                        }
                    })
                    .await;
                self.releases
                    .lock()
                    .unwrap()
                    .push((id.into(), Instant::now()));
                self.released.notify_one();
                let _ = self.release_reply.receive().await;
                json!(AccountReleaseAnswer::new(id).with_released())
            }
            op => panic!("unexpected routing operation {op}"),
        };
        Ok(Ok(serde_json::to_vec(&json!({"result": result})).unwrap()))
    }
}

struct Harness {
    store: Arc<Store>,
    bind: BindIdentity,
    plane: Arc<SubcToolPlane>,
    stand_in: JoinHandle<()>,
    router: Arc<Router>,
    client: RoutingClient,
    listing: ListingCache,
}

impl Harness {
    async fn new(cipher: Cipher, scope: Option<&SessionScope>) -> Self {
        Self::for_bind(cipher, bind(), scope).await
    }

    async fn for_bind(cipher: Cipher, bind: BindIdentity, scope: Option<&SessionScope>) -> Self {
        let triple = SessionTriple {
            project_root: bind.project_root.to_str().unwrap().into(),
            harness: bind.harness.clone(),
            session: bind.session.clone(),
        };
        let store = Arc::new(Store {
            backend: MemoryBackend::default(),
            addr: SessionAddr("queued-exchange-fixture".into()),
            triple,
            key: DeploymentKey::new(1, &[7; 32]).creating(cipher),
        });
        let scoped = scope.map(|scope| ScopedRoute {
            bind: bind.clone(),
            scope: Mutex::new(scope.clone()),
            router: Arc::new(Router::new(store.clone(), None)),
        });
        let router = Arc::new(Router::new(store.clone(), scoped));
        let client = RoutingClient::new(router.clone(), Default::default());
        let (plane, stand_in) = stand_in_plane().await;
        let cache = ListingCache::default();
        cache.store(listing(AuthMethod::Oauth, &[A, B, C]));
        Self {
            store,
            bind,
            plane,
            stand_in,
            router,
            client,
            listing: cache,
        }
    }

    async fn invoke(
        &self,
        writer: &mut ActorWriter,
        question: QueuedQuestionInput<'_>,
        deadline: Instant,
    ) -> QueuedExchangeResult {
        exchange_queued_account(QueuedExchangeContext {
            client: &self.client,
            plane: &self.plane,
            writer,
            question,
            listing: &self.listing,
            catalog_serves: &|_| false,
            deadline,
        })
        .await
    }

    async fn run(
        &self,
        session: &mut Session<&MemoryBackend>,
        input: QueuedQuestionInput<'_>,
        budget: Duration,
    ) -> QueuedExchangeResult {
        let (mut writer, mut link) = ActorWriter::new(session, None);
        let actor = async {
            while let Some(request) = link.next().await {
                serve(session, &mut link, request).await;
            }
        };
        tokio::select! {
            result = self.invoke(&mut writer, input, Instant::now() + budget) => result,
            () = actor => unreachable!("the writer should still be attached"),
        }
    }
}

impl Drop for Harness {
    fn drop(&mut self) {
        self.stand_in.abort();
    }
}

async fn serve(session: &mut Session<&MemoryBackend>, link: &mut RunLink, request: Request) {
    match &request {
        Request::CaughtUp { .. } => (),
        Request::Append {
            records, barrier, ..
        } => {
            assert!(*barrier);
            assert!(matches!(records.as_slice(), [Record::QueuedAdmission(_)]));
        }
        _ => panic!("the exchange should only catch up or append a queued question"),
    }
    link.serve(session, request).await;
}

async fn stand_in_plane() -> (Arc<SubcToolPlane>, JoinHandle<()>) {
    use subc_transport::connection_file::{ConnectionInfo, Endpoint, SCHEMA_VERSION};
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let path = broca_test_support::scratch_root().join(format!(
        "queued-exchange-connection-{}.json",
        NEXT.fetch_add(1, Ordering::SeqCst)
    ));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let key = vec![0x5d; 32];
    let daemon_id = [0xd5; 16];
    subc_transport::connection_file::write_atomic(
        &path,
        &ConnectionInfo {
            schema: SCHEMA_VERSION,
            wire_version: None,
            endpoints: vec![Endpoint {
                host: "127.0.0.1".into(),
                port: listener.local_addr().unwrap().port(),
            }],
            key: key.clone(),
            daemon_id,
            pid: std::process::id(),
            daemon_ver: "fixture".into(),
        },
    )
    .unwrap();
    let stand_in = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        subc_transport::authenticate_server(
            &mut stream,
            &key,
            &daemon_id,
            "fixture",
            broca_test_support::STAND_IN_AUTH_DEADLINE,
        )
        .await
        .unwrap();
        std::future::pending::<()>().await;
    });
    let connection = broca_subc::SubcConnection::connect(&path).await.unwrap();
    (
        Arc::new(SubcToolPlane::new(connection, "fixture")),
        stand_in,
    )
}

fn assert_routed(answer: QueuedExchangeResult) -> AccountQuestion {
    assert!(
        matches!(
            answer.outcome,
            QueuedExchangeOutcome::Routed {
                admission_valid_until_ms: 100,
                ..
            }
        ),
        "{answer:?}"
    );
    answer.question.unwrap()
}

fn id(question: &AccountQuestion) -> String {
    question
        .validated(SUBMISSION, true)
        .unwrap()
        .admission
        .params
        .admission_id
}

fn assert_refusal(answer: &QueuedExchangeResult, expected: ChoiceRefusal) {
    assert!(
        matches!(&answer.outcome, QueuedExchangeOutcome::Refused(actual) if actual == &expected),
        "{answer:?}"
    );
}

#[tokio::test]
async fn durable_install_and_exact_repeat_survive_a_seal_in_each_cipher() {
    for cipher in Cipher::ALL {
        let h = Harness::new(cipher, None).await;
        let mut session = h.store.create().await;
        let initial_seq = session.next_seq();
        let mut foreign = unedited();
        foreign.params.admission_id = "foreign-run".into();
        let refused = h
            .run(&mut session, inputs(&h.bind, foreign), ADMISSION_BUDGET)
            .await;
        assert!(matches!(
            refused.outcome,
            QueuedExchangeOutcome::QuestionRefused(QuestionRefusal::InvalidQuestion)
        ));
        assert!(h.router.ask_bodies().is_empty());
        assert_eq!(session.next_seq(), initial_seq);

        let original = proposal(|p| {
            p["admission_id"] = json!(SECOND);
            p["head_turn"] = json!(true);
            p["warm_credential"] = json!(A.1);
        });
        let saved = assert_routed(
            h.run(&mut session, inputs(&h.bind, original), ADMISSION_BUDGET)
                .await,
        );
        assert_eq!(id(&saved), SECOND);
        assert_eq!(session.next_seq(), initial_seq + 1);
        assert_eq!(&saved, stored(&session.operations));
        assert_eq!(h.router.ask_bodies().len(), 1);

        let repeat = || {
            proposal(|p| {
                p["initial_input_bytes"] = json!(1_024);
                p["hold_wait_max_s"] = json!(3);
                p["candidates"]["view_digest"] = json!("refreshed-view");
                set_pairs(p, &[B, A]);
                p.as_object_mut().unwrap().remove("card");
            })
        };
        let echoed = assert_routed(
            h.run(
                &mut session,
                inputs(&h.bind, repeat()),
                Duration::from_secs(1),
            )
            .await,
        );
        assert_eq!(echoed, saved);
        assert_eq!(session.next_seq(), initial_seq + 1);

        session.seal(None, 100).await.unwrap();
        session.close().await.unwrap();
        let mut session = h.store.reopen().await;
        assert_eq!(&saved, stored(&session.operations));
        let sealed_seq = session.next_seq();
        h.router.head_turn_declared.store(false, Ordering::SeqCst);
        let echoed = assert_routed(
            h.run(
                &mut session,
                inputs(&h.bind, repeat()),
                Duration::from_millis(500),
            )
            .await,
        );
        assert_eq!(echoed, saved);
        assert_eq!(session.next_seq(), sealed_seq);
        let asked = h.router.ask_bodies();
        assert_eq!(asked.len(), 3);
        assert_eq!(asked[0], asked[1]);
        assert_eq!(asked[0], asked[2]);
        assert_eq!(h.router.tier_calls.load(Ordering::SeqCst), 0);
        assert!(h.router.released_ids().is_empty());
        assert_eq!(h.client.counters().get("routed"), 3);
    }
}

#[tokio::test]
async fn changed_targets_use_a_fresh_second_id_each_time() {
    let h = Harness::new(Cipher::None, None).await;
    let mut session = h.store.create().await;
    let first = assert_routed(
        h.run(&mut session, inputs(&h.bind, unedited()), ADMISSION_BUDGET)
            .await,
    );
    let mut ids = vec![id(&first)];
    for (model, account) in [
        ("model-b", None),
        ("fixture-catalog-model", None),
        ("fixture-catalog-model", Some(A.1)),
    ] {
        let mut fresh = proposal(|p| {
            p["admission_id"] = json!(SECOND);
            if let Some(account) = account {
                p["requested_account"] = json!({"credential_id": account});
            }
        });
        fresh.model = model.into();
        let mut input = inputs(&h.bind, fresh);
        input.indications.person_changed_choice = true;
        input.indications.spending_decision = SpendingDecision::Uncertain;
        let records = session.next_seq();
        let saved = assert_routed(h.run(&mut session, input, ADMISSION_BUDGET).await);
        let next = id(&saved);
        assert!(broca_records::admission_id::is_of_run(&next, RUN));
        assert_ne!(next, SECOND);
        assert!(!ids.contains(&next));
        assert_eq!(session.next_seq(), records + 1);
        let ledger = session.open_log_records().await.unwrap();
        assert!(
            matches!(&ledger.last().unwrap().1, Record::QueuedAdmission(record)
            if record.previous_id.as_ref() == ids.last() && *record.question == saved)
        );
        ids.push(next);
    }
    assert_eq!(h.router.ask_bodies().len(), 4);
    h.router.wait_for_releases(3).await;
    let releases = h.router.released_ids();
    assert!(ids[..3].iter().all(|id| releases.contains(id)));
    assert!(!releases.contains(&ids[3]));
}

fn scoped_input<'a>(
    h: &'a Harness,
    scope: &'a SessionScope,
    mut fresh: AccountQuestionInput,
) -> QueuedQuestionInput<'a> {
    fresh.scope = Some(scope.clone());
    let mut input = inputs(&h.bind, fresh);
    input.authorized_scope = Some(scope);
    input
}

#[tokio::test]
async fn scoped_transport_never_falls_back_to_the_general_route() {
    let authorized = scope();
    let unscoped = Harness::new(Cipher::None, None).await;
    let mut session = unscoped.store.create().await;
    let seq = session.next_seq();
    let refused = unscoped
        .run(
            &mut session,
            scoped_input(&unscoped, &authorized, unedited()),
            ADMISSION_BUDGET,
        )
        .await;
    assert!(matches!(
        refused.outcome,
        QueuedExchangeOutcome::ScopedTransportUnavailable
    ));
    assert!(unscoped.router.ask_bodies().is_empty());
    assert_eq!(unscoped.router.card_calls.load(Ordering::SeqCst), 0);
    assert_eq!(session.next_seq(), seq);
    assert!(session.operations.queue[0].account_question.is_none());

    assert_routed(
        unscoped
            .run(
                &mut session,
                inputs(&unscoped.bind, unedited()),
                ADMISSION_BUDGET,
            )
            .await,
    );
    assert_eq!(unscoped.router.ask_bodies().len(), 1);

    let scoped = Harness::new(Cipher::XChaCha20Poly1305, Some(&authorized)).await;
    let mut session = scoped.store.create().await;
    let first = assert_routed(
        scoped
            .run(
                &mut session,
                scoped_input(&scoped, &authorized, unedited()),
                ADMISSION_BUDGET,
            )
            .await,
    );
    assert_eq!(
        first.validated(SUBMISSION, true).unwrap().scope,
        Some(authorized)
    );
    assert!(scoped.router.ask_bodies().is_empty());
    assert_eq!(
        scoped
            .router
            .scoped
            .as_ref()
            .unwrap()
            .router
            .ask_bodies()
            .len(),
        1
    );
}

#[tokio::test]
async fn standard_gate_precedes_card_policy_and_keeps_the_saved_question() {
    let authorized = scope();
    let h = Harness::new(Cipher::None, Some(&authorized)).await;
    let mut session = h.store.create().await;
    tokio::time::pause();
    let router = &h.router.scoped.as_ref().unwrap().router;
    let first = proposal(|p| p["service_tier"] = json!("standard"));
    let saved = assert_routed(
        h.run(
            &mut session,
            scoped_input(&h, &authorized, first),
            ADMISSION_BUDGET,
        )
        .await,
    );
    let seq = session.next_seq();
    assert_eq!(router.tier_calls.load(Ordering::SeqCst), 1);
    assert_eq!(router.card_calls.load(Ordering::SeqCst), 1);
    router.card_declared.store(false, Ordering::SeqCst);
    let budget = Duration::from_millis(125);
    for (mode, expected) in [
        (
            TierRead::NotDeclared,
            ChoiceRefusal::ServiceTier(TierRefusal::Unsupported {
                asked: "standard".into(),
            }),
        ),
        (
            TierRead::Failed,
            ChoiceRefusal::Unavailable(RoutingUnavailable::unreachable()),
        ),
        (
            TierRead::EndedScope,
            ChoiceRefusal::ScopeEnded {
                code: "scope_parent_ended".into(),
            },
        ),
        (
            TierRead::Blocked,
            ChoiceRefusal::Unavailable(RoutingUnavailable::no_decision_within_budget(125)),
        ),
        (
            TierRead::Declared,
            ChoiceRefusal::Unavailable(RoutingUnavailable::unreachable()),
        ),
    ] {
        *router.tier_read.lock().unwrap() = mode;
        // The fresh proposal omits the service level and card policy; the repeat keeps both.
        let fresh = proposal(|p| {
            p.as_object_mut().unwrap().remove("card");
        });
        let refused = h
            .run(&mut session, scoped_input(&h, &authorized, fresh), budget)
            .await;
        assert_refusal(&refused, expected);
        assert_eq!(refused.question.as_ref(), Some(&saved));
        assert_eq!(stored(&session.operations), &saved);
        assert_eq!(session.next_seq(), seq);
        assert_eq!(router.ask_bodies().len(), 1);
        let card_calls = if mode == TierRead::Declared { 2 } else { 1 };
        assert_eq!(router.card_calls.load(Ordering::SeqCst), card_calls);
    }
    assert_eq!(router.tier_calls.load(Ordering::SeqCst), 6);
    assert_eq!(h.client.counters().get("tier_refused"), 1);
    assert_eq!(h.client.counters().get("routed"), 1);
    assert!(h.router.ask_bodies().is_empty());
    assert!(h.router.released_ids().is_empty());
    assert!(router.released_ids().is_empty());
}

#[tokio::test]
async fn pending_card_keeps_request_bytes_while_grants_check_all_offers() {
    let h = Harness::new(Cipher::None, None).await;
    let mut session = h.store.create().await;
    tokio::time::pause();
    let saved = assert_routed(
        h.run(&mut session, inputs(&h.bind, unedited()), ADMISSION_BUDGET)
            .await,
    );
    let seq = session.next_seq();
    let repeat = || {
        let fresh = proposal(|p| set_pairs(p, &[A, C]));
        let mut input = inputs(&h.bind, fresh);
        input.indications.spending_decision = SpendingDecision::Outstanding;
        input
    };
    for pair in [B, C, A] {
        *h.router.pair.lock().unwrap() = pair;
        let answer = h.run(&mut session, repeat(), ADMISSION_BUDGET).await;
        assert_eq!(answer.question.as_ref(), Some(&saved));
        match pair {
            B => assert!(matches!(
                answer.outcome,
                QueuedExchangeOutcome::Unusable(UnusableGrant::NoLongerOffered)
            )),
            C => assert_refusal(
                &answer,
                ChoiceRefusal::Unavailable(RoutingUnavailable::invalid_pick()),
            ),
            _ => {
                assert_routed(answer);
            }
        }
    }
    tokio::time::advance(LISTING_MAX_AGE + Duration::from_millis(1)).await;
    let answer = h.run(&mut session, repeat(), ADMISSION_BUDGET).await;
    assert!(
        matches!(
            answer.outcome,
            QueuedExchangeOutcome::Unusable(UnusableGrant::Temporary)
        ),
        "{answer:?}"
    );
    assert_eq!(answer.question.as_ref(), Some(&saved));
    assert_eq!(session.next_seq(), seq);
    assert!(h.router.released_ids().is_empty());
    let asked = h.router.ask_bodies();
    assert_eq!(asked.len(), 5);
    assert!(asked.iter().all(|body| body == &asked[0]));
    assert_eq!(h.client.counters().get("routed"), 2);
    assert_eq!(h.client.counters().get("invalid_pick"), 1);
}

#[tokio::test]
async fn no_longer_offered_repeats_until_an_account_wait_allows_the_changed_set() {
    let h = Harness::new(Cipher::None, None).await;
    let mut session = h.store.create().await;
    tokio::time::pause();
    let can_file_card = |pairs: &[(&str, &str)]| {
        proposal(|p| {
            set_pairs(p, pairs);
            p.as_object_mut().unwrap().remove("card");
        })
    };
    let saved = assert_routed(
        h.run(
            &mut session,
            inputs(&h.bind, can_file_card(&[A, B])),
            ADMISSION_BUDGET,
        )
        .await,
    );
    let seq = session.next_seq();
    let fresh = || inputs(&h.bind, can_file_card(&[A, C]));
    *h.router.pair.lock().unwrap() = B;
    for (waiting_for_account, spending_decision) in [
        (true, SpendingDecision::Uncertain),
        (false, SpendingDecision::NoneOutstanding),
    ] {
        let mut input = fresh();
        input.indications.waiting_for_account = waiting_for_account;
        input.indications.spending_decision = spending_decision;
        input.now_ms = &|| 100;
        let result = h.run(&mut session, input, ADMISSION_BUDGET).await;
        assert!(matches!(
            result.outcome,
            QueuedExchangeOutcome::Unusable(UnusableGrant::NoLongerOffered)
        ));
        assert_eq!(result.question.as_ref(), Some(&saved));
        assert_eq!(session.next_seq(), seq);
        assert_eq!(stored(&session.operations), &saved);
        tokio::task::yield_now().await;
        assert!(h.router.released_ids().is_empty());
    }
    let asks = h.router.ask_bodies();
    assert_eq!(asks.len(), 3);
    assert!(asks.iter().all(|body| body == &asks[0]));
    assert_eq!(h.client.counters().get("routed"), 1);

    *h.router.pair.lock().unwrap() = A;
    h.router.grant_ends.lock().unwrap().admission_ms = 200;
    let mut input = fresh();
    input.now_ms = &|| 100;
    let result = h.run(&mut session, input, ADMISSION_BUDGET).await;
    assert!(matches!(
        result.outcome,
        QueuedExchangeOutcome::Routed {
            admission_valid_until_ms: 200,
            ..
        }
    ));
    let new = result.question.unwrap();
    assert_ne!(id(&saved), id(&new));
    assert_eq!(stored(&session.operations), &new);
    assert_eq!(session.next_seq(), seq + 1);
    assert_eq!(h.router.ask_bodies().len(), 4);
    h.router.wait_for_releases(1).await;
    assert_eq!(h.router.released_ids(), [id(&saved)]);
}

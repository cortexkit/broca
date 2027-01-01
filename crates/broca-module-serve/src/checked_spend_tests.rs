//! Spend one verified payer decision at a time against the simulated Tracker socket.

#[path = "checked_spend_lock_tests.rs"]
mod checked_spend_lock_tests;
#[path = "checked_spend_tests/linked_socket.rs"]
mod linked_socket;

use super::{
    budget_socket, budget_socket_scripted, budget_socket_with_open_refusal, fresh_vault_root,
    scope_answer, scope_stamp, Client, Exchanges, ScopeReply, CREDENTIAL, HOLD, OWNER, PROJECT,
    RUN,
};
use broca_core::scope_admission::{decide_owner_access, ScopeRefusal};
use broca_protocol::spend_budget::{
    CardPolicy, Kind, UnpricedVerdictRequest, Verdict, VerdictRequest, BUDGET_UNPRICED_CAPABILITY,
    BUDGET_UNPRICED_EXTEND_CAPABILITY,
};
use broca_protocol::{BindIdentity, BindPrincipal, ModelHandle, SendScope, SessionScope};
use broca_session_loop::entries::Placed;
use broca_session_loop::payer_confirmation::PayerPermit;
use broca_session_loop::session_payer::{decide_payer, PayerDecision};
use broca_session_loop::shared::{ActorWriter, Request, RunLink};
use broca_session_loop::spend_limit::{
    BudgetOwner, BudgetReply, CheckedNonpayment, CheckedQuestion, CheckedStep,
    CheckedUnpricedReply, Question, RunBudget,
};
use broca_session_loop::Writer;
use broca_session_store::backend::{BackendError, MemoryBackend, SessionAddr};
use broca_session_store::head::SessionTriple;
use broca_session_store::keys::DeploymentKey;
use broca_session_store::record::{Record, RunStart};
use broca_session_store::session::{Session, SessionError};
use broca_subc::{subc_plane::describe_payer, ScopeDescriber, SubcConnection};
use serde_json::{json, Value};
use std::collections::VecDeque;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use subc_protocol::scope::{ParentState, ScopeKind, ScopeParent, ScopeStamp};
use tokio::time::Instant;

const AGENT: &str = "agent-a";
const OTHER_AGENT: &str = "agent-b";
const WRONG_AGENT: &str = "wrong-request-agent";
const WRONG_PROJECT: &str = "wrong-request-project";
const WINDOW: Duration = Duration::from_secs(30);

type Store<'a> = Session<&'a MemoryBackend>;

fn linked_stamp(agent: Option<&str>, project: Option<&str>) -> ScopeStamp {
    let attributes = agent.map_or_else(|| json!({}), |id| json!({"on_behalf_of_agent": id}));
    let mut stamp = scope_stamp("child", ScopeKind::Ephemeral, attributes)
        .with_owner_authorized(false)
        .with_billed_to_parent(true)
        .with_parent_state(Some(ParentState::Linked));
    stamp.parent = Some(ScopeParent::new(stamp.owner.clone(), "parent", 7));
    stamp.project_id = project.map(str::to_owned);
    stamp
}

fn scope(stamp: &ScopeStamp) -> SessionScope {
    SessionScope {
        owner: BindPrincipal::Reserved {
            module_id: OWNER.into(),
        },
        scope_ref: stamp.scope_ref.clone(),
        scope_epoch: stamp.scope_epoch,
        flow_id: None,
        sender: None,
        agent_id: None,
        run_id: None,
        agent_id_frozen: false,
    }
}

struct Describes {
    calls: AtomicUsize,
    replies: Mutex<VecDeque<Option<ScopeReply>>>,
    delay: Duration,
}

impl Describes {
    fn new(replies: impl IntoIterator<Item = Option<ScopeReply>>) -> Arc<Self> {
        Arc::new(Self {
            calls: AtomicUsize::new(0),
            replies: Mutex::new(replies.into_iter().collect()),
            delay: Duration::ZERO,
        })
    }

    fn stamps(stamps: impl IntoIterator<Item = ScopeStamp>) -> Arc<Self> {
        Self::new(
            stamps
                .into_iter()
                .map(|stamp| Some(scope_answer(Some(stamp)).0)),
        )
    }

    fn count(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }

    fn slow(stamp: ScopeStamp) -> Arc<Self> {
        Arc::new(Self {
            calls: AtomicUsize::new(0),
            replies: Mutex::new(VecDeque::from([Some(scope_answer(Some(stamp)).0)])),
            delay: WINDOW / 3,
        })
    }
}

#[async_trait::async_trait]
impl ScopeDescriber for Describes {
    async fn describe(&self, owner: &subc_protocol::Principal, scope_ref: &str) -> ScopeReply {
        assert_eq!(
            owner,
            &subc_protocol::Principal::Reserved {
                module_id: OWNER.into()
            }
        );
        assert_eq!(scope_ref, "child");
        self.calls.fetch_add(1, Ordering::SeqCst);
        let response = self
            .replies
            .lock()
            .unwrap()
            .pop_front()
            .expect("an independent reply for each describe");
        if !self.delay.is_zero() {
            tokio::time::sleep(self.delay).await;
        }
        match response {
            Some(response) => response,
            None => std::future::pending().await,
        }
    }
}

fn identity(root: &Path) -> BindIdentity {
    BindIdentity::new(root, "broca", "linked-session")
}

fn triple(identity: &BindIdentity) -> SessionTriple {
    SessionTriple {
        project_root: identity.project_root.display().to_string(),
        harness: identity.harness.clone(),
        session: identity.session.clone(),
    }
}

fn addr() -> SessionAddr {
    SessionAddr("checked-spending".into())
}

fn key() -> DeploymentKey {
    DeploymentKey::new(1, &[7; 32])
}

async fn create<'a>(store: &'a MemoryBackend, identity: &BindIdentity) -> Store<'a> {
    Session::create(store, addr(), triple(identity), &key(), false)
        .await
        .unwrap()
}

fn client(
    conn: Arc<SubcConnection>,
    identity: &BindIdentity,
    scopes: Arc<dyn ScopeDescriber>,
) -> Arc<Client> {
    Arc::new(Client::new(conn, identity.clone(), scopes, Arc::default()).patient())
}

fn placed(writer: &mut ActorWriter) -> Placed<'_, ActorWriter> {
    Placed {
        inner: writer,
        facts: Default::default(),
        calls: Default::default(),
        rich_ui: None,
        reply: Default::default(),
        runner: None,
        floor_mid: Default::default(),
    }
}

#[derive(Debug, Default, PartialEq, Eq)]
struct WriterCalls {
    decisions: usize,
    confirmations: usize,
}

async fn serve(session: &mut Store<'_>, mut link: RunLink) -> WriterCalls {
    let mut calls = WriterCalls::default();
    while let Some(request) = link.next().await {
        match request {
            Request::Hold { .. } => calls.decisions += 1,
            Request::WriterSnapshot { held: Some(_), .. } => calls.confirmations += 1,
            _ => {}
        }
        link.serve(session, request).await;
    }
    calls
}

async fn observe(
    writer: &mut impl Writer,
    describer: &dyn ScopeDescriber,
    scope: &SessionScope,
    deadline: Instant,
) -> Result<PayerDecision, SessionError> {
    let observation = describe_payer(describer, scope, true, deadline).await;
    decide_payer(writer, scope, Some(observation)).await
}

fn linked(decision: PayerDecision) -> PayerPermit {
    match decision {
        PayerDecision::Linked(permit) => permit,
        _ => panic!("the verified parent must issue a permit"),
    }
}

fn allowed(reply: Result<BudgetReply, CheckedNonpayment>) {
    assert!(
        matches!(reply.expect("checked question was submitted"), BudgetReply::Answer(answer)
        if matches!(*answer, Verdict::Allow { .. }))
    );
}

fn hold(reply: Result<BudgetReply, CheckedNonpayment>) -> String {
    let BudgetReply::Answer(answer) = reply.expect("checked question was submitted") else {
        panic!("the Tracker must answer the question");
    };
    let Verdict::Allow {
        hold_id: Some(id), ..
    } = *answer
    else {
        panic!("the Tracker must reply with a hold");
    };
    id
}

fn priced(id: &str, nanos: u64) -> VerdictRequest {
    let mut request = VerdictRequest::new(id, Kind::Model, nanos);
    request.agent_id = Some(WRONG_AGENT.into());
    request.project_id = Some(WRONG_PROJECT.into());
    request
}

fn exchanges_on_socket(exchanges: &Exchanges) -> Vec<Value> {
    exchanges
        .lock()
        .unwrap()
        .iter()
        .map(|exchange| serde_json::from_slice(&exchange.request).unwrap())
        .collect()
}

fn serialized_verdict(request: impl serde::Serialize) -> Value {
    json!({"method": "budget.verdict", "params": request})
}

fn release() -> Value {
    json!({"method": "budget.release", "params": {"hold_id": HOLD}})
}

fn start(scope: &SessionScope) -> Record {
    Record::RunStart(Box::new(RunStart {
        run_id: RUN.into(),
        model: ModelHandle::new("fixture", "model"),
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
        principal: Some(json!(scope.owner)),
        scope: Some(json!(scope)),
        hooks: None,
        keep_warm: None,
        on_restart: None,
        seeded: None,
        refusal_schedule: None,
        imported_ids: None,
        message_marks: None,
        named_speaker: None,
        kept_notice: None,
        render_identity: None,
        model_follow: None,
        refuse_spend_limit: None,
    }))
}

#[tokio::test]
async fn seven_observations_submit_only_first_and_renewal_and_lock_survives_reload() {
    let root = fresh_vault_root("checked-seven-observations");
    let (conn, exchanges, owner) = budget_socket(&root).await;
    let identity = identity(&root);
    let original = linked_stamp(Some(AGENT), Some(PROJECT));
    let scope = scope(&original);
    let mut renewal = original.clone();
    renewal.scope_epoch += 1;
    let pending = linked_stamp(None, None).with_parent_state(Some(ParentState::Pending));
    let ended = pending.clone().with_parent_state(Some(ParentState::Ended));
    let mut changed = renewal.clone();
    changed.attributes.on_behalf_of_agent = Some(OTHER_AGENT.into());
    let describes = Describes::new([
        Some(scope_answer(Some(original.clone())).0),
        Some(scope_answer(Some(renewal)).0),
        None,
        Some(scope_answer(Some(pending)).0),
        Some(scope_answer(Some(ended)).0),
        Some(scope_answer(Some(changed)).0),
        Some(scope_answer(Some(original.clone())).0),
        Some(scope_answer(Some(original)).0),
    ]);
    let client = client(conn, &identity, describes.clone());
    let budget = RunBudget::new(client.clone(), identity.clone());
    let store = MemoryBackend::default();
    let mut session = create(&store, &identity).await;
    let (mut writer, link) = ActorWriter::new(&session, None);
    let log = broca_test_support::LogCapture::new();
    let replay = async {
        let mut placed = placed(&mut writer);
        let mut original_hold = None;
        for (index, id) in [
            "first", "renewal", "missing", "pending", "ended", "changed", "returned",
        ]
        .into_iter()
        .enumerate()
        {
            let deadline = Instant::now() + WINDOW;
            if id == "missing" {
                // A durable binding is not evidence for a new question. Let Tokio's test clock
                // expire the describe at its lookup deadline without waiting on the wall clock.
                tokio::time::pause();
            }
            let decision = observe(&mut placed, describes.as_ref(), &scope, deadline)
                .await
                .unwrap();
            if id == "missing" {
                tokio::time::resume();
                assert!(Instant::now() < deadline);
            }
            match (id, decision) {
                ("first" | "renewal", PayerDecision::Linked(permit)) => {
                    let returned_hold = hold(
                        budget
                            .checked_verdict(
                                permit,
                                placed.payer_confirmation(),
                                priced(id, 0),
                                CheckedQuestion::Dispatch,
                                deadline,
                            )
                            .await,
                    );
                    let original = original_hold.get_or_insert_with(|| returned_hold.clone());
                    assert_eq!(*original, returned_hold);
                }
                ("missing", PayerDecision::Uncertain)
                | ("pending", PayerDecision::ParentPending)
                | ("ended", PayerDecision::ParentEnded)
                | ("changed" | "returned", PayerDecision::Changed) => {}
                _ => panic!("wrong decision for {id}"),
            }
            assert_eq!(describes.count(), index + 1, "one fresh describe for {id}");
            assert_eq!(
                exchanges_on_socket(&exchanges).len(),
                (index + 1).min(2),
                "socket count after {id}"
            );
            if id == "first" {
                // This synthetic RunStart is not a payer decision. Append it without using the
                // placing writer's hold so the hold count reflects only the seven decisions.
                placed.inner.append(&[start(&scope)], true).await.unwrap();
            }
        }
        drop(writer);
        original_hold.expect("the first question returned a hold")
    };
    let (original_hold, calls) = log
        .scope_future(async { tokio::join!(replay, serve(&mut session, link),) })
        .await;
    assert_eq!(
        calls,
        WriterCalls {
            decisions: 7,
            confirmations: 2
        }
    );
    let binding = session.operations.owner.billing_binding().unwrap().clone();
    assert!(binding.changed());
    assert!(binding.billed_to_parent());
    assert_eq!(binding.agent_id(), Some(AGENT));
    assert_eq!(binding.project_id(), Some(PROJECT));

    // The spending identity is not written into the frozen scope used by tool routes and
    // authorization. Neither payer can take over owner operations.
    assert_eq!(session.operations.owner.scope.as_ref(), Some(&json!(scope)));
    let ownership = broca_session_loop::owner::ownership(&session.operations.owner).unwrap();
    assert!(decide_owner_access(&ownership, Some(&scope.owner), &SendScope::Unstamped).is_ok());
    for agent in [AGENT, OTHER_AGENT] {
        let payer = BindPrincipal::Reserved {
            module_id: agent.into(),
        };
        assert!(matches!(
            decide_owner_access(&ownership, Some(&payer), &SendScope::Unstamped),
            Err(ScopeRefusal::OwnerMismatch(_))
        ));
    }
    drop(session);

    let durable = store.power_loss();
    let mut session = Session::load(&durable, addr(), &triple(&identity), &key())
        .await
        .unwrap();
    assert_eq!(session.operations.owner.billing_binding(), Some(&binding));
    let original_next_seq = session.next_seq();
    let (mut writer, link) = ActorWriter::new(&session, None);
    let (_, calls) = log
        .scope_future(async {
            tokio::join!(
                async {
                    let decision = observe(
                        &mut placed(&mut writer),
                        describes.as_ref(),
                        &scope,
                        Instant::now() + WINDOW,
                    )
                    .await
                    .unwrap();
                    assert!(matches!(decision, PayerDecision::Changed));
                    drop(writer);
                },
                serve(&mut session, link),
            )
        })
        .await;
    assert_eq!(
        calls,
        WriterCalls {
            decisions: 1,
            confirmations: 0
        }
    );
    assert_eq!(describes.count(), 8);
    assert_eq!(session.operations.owner.billing_binding(), Some(&binding));
    assert_eq!(session.next_seq(), original_next_seq);

    assert_eq!(original_hold, HOLD);
    assert!(
        log.scope_future(
            client.release(broca_session_loop::spend_limit::HoldRelease::ordinary(
                RUN,
                &original_hold
            ))
        )
        .await
    );
    owner.await.unwrap();
    let expected = ["first", "renewal"].map(|id| {
        let mut request = VerdictRequest::new(id, Kind::Model, 0);
        request.agent_id = Some(AGENT.into());
        request.project_id = Some(PROJECT.into());
        serialized_verdict(request)
    });
    assert_eq!(
        exchanges_on_socket(&exchanges),
        [expected[0].clone(), expected[1].clone(), release()]
    );
    let events = log.events();
    assert!(events
        .iter()
        .any(|event| event.message() == "budget release answered"));
    for event in events {
        for field in event.fields.values() {
            for id in [AGENT, OTHER_AGENT, PROJECT, WRONG_AGENT, WRONG_PROJECT] {
                assert!(
                    !field.contains(id),
                    "payer identity leaked into a log field"
                );
            }
        }
    }
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn priced_unpriced_and_paused_payloads_replace_only_billing_fields() {
    for (agent, project) in [(None, None), (Some(AGENT), None), (None, Some(PROJECT))] {
        let root = fresh_vault_root("checked-budget-forms");
        let (conn, exchanges, owner) = budget_socket_scripted(
            &root,
            1,
            Some("running"),
            &[
                BUDGET_UNPRICED_CAPABILITY,
                BUDGET_UNPRICED_EXTEND_CAPABILITY,
            ],
            Arc::default(),
            Arc::default(),
        )
        .await;
        let identity = identity(&root);
        let stamp = linked_stamp(agent, project);
        let scope = scope(&stamp);
        let describes = Describes::stamps([stamp.clone(), stamp.clone(), stamp]);
        let client = client(conn, &identity, describes.clone());
        let owner_api: &dyn BudgetOwner = client.as_ref();
        let budget = RunBudget::new(client.clone(), identity.clone());
        let store = MemoryBackend::default();
        let mut session = create(&store, &identity).await;
        let (mut writer, link) = ActorWriter::new(&session, None);

        let zero = priced(RUN, 0).with_credential_id(CREDENTIAL);
        let mut extension = priced(super::EXTENSION, 674)
            .with_credential_id(CREDENTIAL)
            .with_hold_id(HOLD);
        extension.card = Some(CardPolicy::Never);
        let mut unpriced =
            UnpricedVerdictRequest::new("example-budget-run:step-3:unpriced", Kind::Model)
                .with_credential_id(CREDENTIAL)
                .with_hold_id(HOLD);
        unpriced.agent_id = Some(WRONG_AGENT.into());
        unpriced.project_id = Some(WRONG_PROJECT.into());
        unpriced.card = Some(CardPolicy::Never);

        let (_, calls) = tokio::join!(
            async {
                let mut placed = placed(&mut writer);
                for (request, question) in [
                    (&zero, CheckedQuestion::Dispatch),
                    (&extension, CheckedQuestion::Paused),
                ] {
                    let deadline = Instant::now() + WINDOW;
                    let permit = linked(
                        observe(&mut placed, describes.as_ref(), &scope, deadline)
                            .await
                            .unwrap(),
                    );
                    allowed(
                        budget
                            .checked_verdict(
                                permit,
                                placed.payer_confirmation(),
                                request.clone(),
                                question,
                                deadline,
                            )
                            .await,
                    );
                }
                let deadline = Instant::now() + WINDOW;
                let permit = linked(
                    observe(&mut placed, describes.as_ref(), &scope, deadline)
                        .await
                        .unwrap(),
                );
                let reply = owner_api
                    .checked_unpriced_verdict(
                        permit,
                        placed.payer_confirmation().unwrap(),
                        unpriced.clone(),
                        CheckedQuestion::Dispatch,
                        deadline,
                    )
                    .await;
                match reply {
                    Ok(CheckedUnpricedReply::Reply(reply)) => allowed(Ok(reply)),
                    _ => panic!("the owner declared support for unpriced extensions"),
                }
                drop(writer);
            },
            serve(&mut session, link)
        );

        assert_eq!(describes.count(), 3);
        assert_eq!(
            calls,
            WriterCalls {
                decisions: 3,
                confirmations: 3
            }
        );
        let set_fields = |agent_field: &mut Option<String>, project_field: &mut Option<String>| {
            *agent_field = agent.map(str::to_owned);
            *project_field = project.map(str::to_owned);
        };
        let [zero, extension] = [zero, extension].map(|mut request| {
            set_fields(&mut request.agent_id, &mut request.project_id);
            serialized_verdict(request)
        });
        set_fields(&mut unpriced.agent_id, &mut unpriced.project_id);
        let sent = exchanges_on_socket(&exchanges);
        for request in &sent {
            let params = &request["params"];
            for (name, id) in [("agent_id", agent), ("project_id", project)] {
                assert_eq!(
                    params.get(name),
                    id.map(|id| json!(id)).as_ref(),
                    "absent IDs must not be null"
                );
            }
            assert!(params.get("billed_to_parent").is_none());
        }
        assert_eq!(sent, [zero, extension, serialized_verdict(unpriced)]);
        assert!(
            client
                .release(broca_session_loop::spend_limit::HoldRelease::ordinary(
                    RUN, HOLD
                ))
                .await
        );
        owner.await.unwrap();
        std::fs::remove_dir_all(root).unwrap();
    }
}

#[tokio::test]
async fn missing_unpriced_capability_reuses_one_decision_for_one_priced_request() {
    for (capabilities, hold) in [
        (&[][..], None),
        (&[BUDGET_UNPRICED_CAPABILITY][..], Some(HOLD)),
    ] {
        let root = fresh_vault_root("checked-priced-fallback");
        let (conn, exchanges, owner) = budget_socket_scripted(
            &root,
            1,
            Some("running"),
            capabilities,
            Arc::default(),
            Arc::default(),
        )
        .await;
        let identity = identity(&root);
        let stamp = linked_stamp(Some(AGENT), Some(PROJECT));
        let scope = scope(&stamp);
        let describes = Describes::stamps([stamp]);
        let client = client(conn, &identity, describes.clone());
        let budget = RunBudget::new(client.clone(), identity.clone());
        let store = MemoryBackend::default();
        let mut session = create(&store, &identity).await;
        let (mut writer, link) = ActorWriter::new(&session, None);
        let mut input = priced("not-the-step-id", 44).with_credential_id(CREDENTIAL);
        input.hold_id = hold.map(str::to_owned);
        let (_, calls) = tokio::join!(
            async {
                let mut placed = placed(&mut writer);
                let deadline = Instant::now() + WINDOW;
                let permit = linked(
                    observe(&mut placed, describes.as_ref(), &scope, deadline)
                        .await
                        .unwrap(),
                );
                let mut step = CheckedStep {
                    run_id: RUN,
                    step: 2,
                    request: input.clone(),
                    unpriced: true,
                };
                allowed(
                    budget
                        .checked_step(
                            permit,
                            placed.payer_confirmation(),
                            &mut step,
                            CheckedQuestion::Dispatch,
                            deadline,
                        )
                        .await,
                );
                assert_eq!(step.request.request_id, super::EXTENSION);
                assert!(!step.unpriced);
                drop(writer);
            },
            serve(&mut session, link)
        );

        assert_eq!(describes.count(), 1);
        assert_eq!(
            calls,
            WriterCalls {
                decisions: 1,
                confirmations: 2
            }
        );
        input.request_id = super::EXTENSION.into();
        input.agent_id = Some(AGENT.into());
        input.project_id = Some(PROJECT.into());
        assert_eq!(exchanges_on_socket(&exchanges), [serialized_verdict(input)]);
        assert!(
            client
                .release(broca_session_loop::spend_limit::HoldRelease::ordinary(
                    RUN, HOLD
                ))
                .await
        );
        owner.await.unwrap();
        std::fs::remove_dir_all(root).unwrap();
    }
}

#[tokio::test]
async fn ordinary_scope_cache_does_not_authorize_a_checked_question_after_timeout() {
    let root = fresh_vault_root("checked-budget-ordinary-controls");
    let (conn, exchanges, owner) = budget_socket(&root).await;
    let identity = identity(&root);
    let mut stamp = scope_stamp("child", ScopeKind::Head, json!({"agent_id": AGENT}));
    stamp.project_id = Some(PROJECT.into());
    let scope = scope(&stamp);
    let describes = Describes::new([
        Some(scope_answer(Some(stamp)).0),
        Some(Err("fixture cannot refresh the ordinary scope".into())),
        None,
    ]);
    let client = client(conn, &identity, describes.clone());
    let api: &dyn BudgetOwner = client.as_ref();
    for (id, question) in [
        ("ordinary-live", Question::Dispatch),
        ("ordinary-cached", Question::Paused),
    ] {
        let answer = api
            .verdict(
                &identity,
                Some(&scope),
                priced(id, 0),
                question,
                Instant::now() + WINDOW,
            )
            .await;
        allowed(Ok(answer));
    }
    assert_eq!(describes.count(), 2);

    let store = MemoryBackend::default();
    let mut session = create(&store, &identity).await;
    let (mut writer, link) = ActorWriter::new(&session, None);
    let (_, calls) = tokio::join!(
        async {
            tokio::time::pause();
            let decision = observe(
                &mut placed(&mut writer),
                describes.as_ref(),
                &scope,
                Instant::now() + WINDOW,
            )
            .await
            .unwrap();
            tokio::time::resume();
            assert!(matches!(decision, PayerDecision::Uncertain));
            drop(writer);
        },
        serve(&mut session, link)
    );
    assert_eq!(
        calls,
        WriterCalls {
            decisions: 1,
            confirmations: 0
        }
    );
    assert!(session.operations.owner.billing_binding().is_none());
    assert_eq!(describes.count(), 3);
    assert!(
        client
            .release(broca_session_loop::spend_limit::HoldRelease::ordinary(
                RUN, HOLD
            ))
            .await
    );
    owner.await.unwrap();
    let mut expected = ["ordinary-live", "ordinary-cached"]
        .map(|id| {
            let mut request = VerdictRequest::new(id, Kind::Model, 0);
            request.agent_id = Some(AGENT.into());
            request.project_id = Some(PROJECT.into());
            serialized_verdict(request)
        })
        .to_vec();
    expected.push(release());
    assert_eq!(exchanges_on_socket(&exchanges), expected);
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn describe_that_uses_most_of_its_half_still_leaves_time_to_submit() {
    let root = fresh_vault_root("checked-budget-slow-describe");
    let (conn, exchanges, owner) = budget_socket(&root).await;
    let identity = identity(&root);
    let stamp = linked_stamp(Some(AGENT), Some(PROJECT));
    let scope = scope(&stamp);
    let describes = Describes::slow(stamp);
    let client = client(conn, &identity, describes.clone());
    let budget = RunBudget::new(client.clone(), identity.clone());
    let store = MemoryBackend::default();
    let mut session = create(&store, &identity).await;
    let (mut writer, link) = ActorWriter::new(&session, None);
    let (_, calls) = tokio::join!(
        async {
            let mut placed = placed(&mut writer);
            tokio::time::pause();
            let now = Instant::now();
            let deadline = now + WINDOW;
            let permit = linked(
                observe(&mut placed, describes.as_ref(), &scope, deadline)
                    .await
                    .unwrap(),
            );
            assert!((WINDOW / 3..WINDOW / 2).contains(&now.elapsed()));
            tokio::time::resume();
            allowed(
                budget
                    .checked_verdict(
                        permit,
                        placed.payer_confirmation(),
                        priced(RUN, 0),
                        CheckedQuestion::Dispatch,
                        deadline,
                    )
                    .await,
            );
            drop(writer);
        },
        serve(&mut session, link)
    );
    assert_eq!(
        calls,
        WriterCalls {
            decisions: 1,
            confirmations: 1
        }
    );
    assert_eq!(describes.count(), 1);
    let mut expected = VerdictRequest::new(RUN, Kind::Model, 0);
    expected.agent_id = Some(AGENT.into());
    expected.project_id = Some(PROJECT.into());
    assert_eq!(
        exchanges_on_socket(&exchanges),
        [serialized_verdict(expected)]
    );
    assert!(
        client
            .release(broca_session_loop::spend_limit::HoldRelease::ordinary(
                RUN, HOLD
            ))
            .await
    );
    owner.await.unwrap();
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn wrong_session_components_and_lapsed_permits_never_reach_the_socket() {
    let root = fresh_vault_root("checked-budget-refused-permits");
    let (conn, exchanges, owner) = budget_socket(&root).await;
    let identity = identity(&root);
    let stamp = linked_stamp(Some(AGENT), Some(PROJECT));
    let scope = scope(&stamp);
    let describes = Describes::stamps(std::iter::repeat_n(stamp, 4));
    let client = client(conn, &identity, describes.clone());
    let store = MemoryBackend::default();
    let mut session = create(&store, &identity).await;
    let (mut writer, link) = ActorWriter::new(&session, None);

    let (_, calls) = tokio::join!(
        async {
            let mut writer_view = placed(&mut writer);
            for (different, address) in [
                (
                    "project root",
                    BindIdentity::new(root.join("other"), &identity.harness, &identity.session),
                ),
                (
                    "harness",
                    BindIdentity::new(&root, "other-harness", &identity.session),
                ),
                (
                    "session",
                    BindIdentity::new(&root, &identity.harness, "other-session"),
                ),
            ] {
                let deadline = Instant::now() + WINDOW;
                let permit = linked(
                    observe(&mut writer_view, describes.as_ref(), &scope, deadline)
                        .await
                        .unwrap(),
                );
                let budget = RunBudget::new(client.clone(), address);
                let reply = budget
                    .checked_verdict(
                        permit,
                        writer_view.payer_confirmation(),
                        priced(RUN, 0),
                        CheckedQuestion::Dispatch,
                        deadline,
                    )
                    .await;
                assert!(
                    matches!(reply, Err(CheckedNonpayment::WrongSession)),
                    "different {different}"
                );
            }

            let deadline = Instant::now() + WINDOW;
            let permit = linked(
                observe(&mut writer_view, describes.as_ref(), &scope, deadline)
                    .await
                    .unwrap(),
            );
            tokio::time::pause();
            tokio::time::advance(WINDOW).await;
            tokio::time::resume();
            let budget = RunBudget::new(client.clone(), identity.clone());
            let reply = budget
                .checked_verdict(
                    permit,
                    writer_view.payer_confirmation(),
                    priced(RUN, 0),
                    CheckedQuestion::Dispatch,
                    Instant::now() + WINDOW,
                )
                .await;
            assert!(matches!(reply, Err(CheckedNonpayment::Expired)));
            drop(writer);
        },
        serve(&mut session, link)
    );

    assert_eq!(
        calls,
        WriterCalls {
            decisions: 4,
            confirmations: 0
        }
    );
    assert_eq!(describes.count(), 4);
    assert!(
        client
            .release(broca_session_loop::spend_limit::HoldRelease::ordinary(
                RUN, HOLD
            ))
            .await
    );
    owner.await.unwrap();
    assert_eq!(exchanges_on_socket(&exchanges), [release()]);
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn failed_binding_write_cannot_send_a_checked_question() {
    let root = fresh_vault_root("checked-budget-failed-binding");
    let (conn, exchanges, owner) = budget_socket(&root).await;
    let identity = identity(&root);
    let stamp = linked_stamp(Some(AGENT), Some(PROJECT));
    let scope = scope(&stamp);
    let describes = Describes::stamps([stamp]);
    let client = client(conn, &identity, describes.clone());
    let store = MemoryBackend::default();
    let mut session = create(&store, &identity).await;
    let (mut writer, link) = ActorWriter::new(&session, None);
    // Let the store update its metadata so older readers will refuse the ledger. Fail the next
    // write, which would publish the billing binding.
    store.fail_once(1);
    let (_, calls) = tokio::join!(
        async {
            let result = observe(
                &mut placed(&mut writer),
                describes.as_ref(),
                &scope,
                Instant::now() + WINDOW,
            )
            .await;
            assert!(matches!(
                result,
                Err(SessionError::Backend(BackendError::Io(_)))
            ));
            drop(writer);
        },
        serve(&mut session, link)
    );
    assert!(session.poisoned());
    assert_eq!(
        calls,
        WriterCalls {
            decisions: 1,
            confirmations: 0
        }
    );
    assert_eq!(describes.count(), 1);
    assert!(
        client
            .release(broca_session_loop::spend_limit::HoldRelease::ordinary(
                RUN, HOLD
            ))
            .await
    );
    owner.await.unwrap();
    assert_eq!(exchanges_on_socket(&exchanges), [release()]);
    std::fs::remove_dir_all(root).unwrap();
}

struct OrdinaryOnly(Arc<Client>);

#[async_trait::async_trait]
impl BudgetOwner for OrdinaryOnly {
    fn needs_check(&self, _: &broca_records::record::AuthSelection) -> bool {
        true
    }

    fn rates(&self, _: &str, _: &str) -> Option<broca_provider::spec::CostSchedule> {
        None
    }

    async fn release(&self, release: broca_session_loop::spend_limit::HoldRelease<'_>) -> bool {
        self.0.release(release).await
    }

    async fn verdict(
        &self,
        identity: &BindIdentity,
        scope: Option<&SessionScope>,
        request: VerdictRequest,
        question: Question,
        deadline: Instant,
    ) -> BudgetReply {
        self.0
            .verdict(identity, scope, request, question, deadline)
            .await
    }

    async fn unpriced_verdict(
        &self,
        identity: &BindIdentity,
        scope: Option<&SessionScope>,
        request: UnpricedVerdictRequest,
        question: Question,
        deadline: Instant,
    ) -> Option<BudgetReply> {
        self.0
            .unpriced_verdict(identity, scope, request, question, deadline)
            .await
    }
}

#[tokio::test]
async fn ordinary_only_budget_implementation_cannot_fall_back_to_an_ordinary_call() {
    let root = fresh_vault_root("checked-budget-ordinary-only");
    let (conn, exchanges, owner) = budget_socket_scripted(
        &root,
        1,
        Some("running"),
        &[BUDGET_UNPRICED_CAPABILITY],
        Arc::default(),
        Arc::default(),
    )
    .await;
    let identity = identity(&root);
    let stamp = linked_stamp(Some(AGENT), Some(PROJECT));
    let scope = scope(&stamp);
    let describes = Describes::stamps([stamp.clone(), stamp]);
    let client = client(conn, &identity, describes.clone());
    let only = OrdinaryOnly(client.clone());
    let api: &dyn BudgetOwner = &only;
    let store = MemoryBackend::default();
    let mut session = create(&store, &identity).await;
    let (mut writer, link) = ActorWriter::new(&session, None);
    let (_, calls) = tokio::join!(
        async {
            let mut placed = placed(&mut writer);
            let deadline = Instant::now() + WINDOW;
            let permit = linked(
                observe(&mut placed, describes.as_ref(), &scope, deadline)
                    .await
                    .unwrap(),
            );
            let reply = api
                .checked_verdict(
                    permit.into(),
                    placed.payer_confirmation().unwrap(),
                    priced(RUN, 0),
                    CheckedQuestion::Dispatch,
                    deadline,
                )
                .await;
            assert!(matches!(reply, Err(CheckedNonpayment::Unsupported)));

            let deadline = Instant::now() + WINDOW;
            let permit = linked(
                observe(&mut placed, describes.as_ref(), &scope, deadline)
                    .await
                    .unwrap(),
            );
            let request = UnpricedVerdictRequest::new("ordinary-only-unpriced", Kind::Model);
            let reply = api
                .checked_unpriced_verdict(
                    permit,
                    placed.payer_confirmation().unwrap(),
                    request,
                    CheckedQuestion::Dispatch,
                    deadline,
                )
                .await;
            assert!(matches!(reply, Err(CheckedNonpayment::Unsupported)));
            drop(writer);
        },
        serve(&mut session, link)
    );
    assert_eq!(
        calls,
        WriterCalls {
            decisions: 2,
            confirmations: 0
        }
    );
    assert_eq!(describes.count(), 2);
    assert!(
        client
            .release(broca_session_loop::spend_limit::HoldRelease::ordinary(
                RUN, HOLD
            ))
            .await
    );
    owner.await.unwrap();
    assert_eq!(exchanges_on_socket(&exchanges), [release()]);
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn unchanged_session_keeps_removed_or_unavailable_owner_result() {
    for (state, refuse_open) in [(None, false), (Some("running"), true)] {
        let root = fresh_vault_root("checked-budget-no-route");
        let (conn, exchanges, owner) = budget_socket_with_open_refusal(
            &root,
            0,
            state,
            &[],
            Arc::default(),
            Arc::default(),
            refuse_open,
        )
        .await;
        let identity = identity(&root);
        let stamp = linked_stamp(Some(AGENT), Some(PROJECT));
        let scope = scope(&stamp);
        let describes = Describes::stamps([stamp]);
        let client = client(conn, &identity, describes.clone());
        let budget = RunBudget::new(client, identity.clone());
        let store = MemoryBackend::default();
        let mut session = create(&store, &identity).await;
        let (mut writer, link) = ActorWriter::new(&session, None);
        let (_, calls) = tokio::join!(
            async {
                let mut placed = placed(&mut writer);
                let deadline = Instant::now() + WINDOW;
                let permit = linked(
                    observe(&mut placed, describes.as_ref(), &scope, deadline)
                        .await
                        .unwrap(),
                );
                let reply = budget
                    .checked_verdict(
                        permit,
                        placed.payer_confirmation(),
                        priced(RUN, 0),
                        CheckedQuestion::Dispatch,
                        deadline,
                    )
                    .await;
                assert!(matches!(
                    (refuse_open, reply),
                    (false, Ok(BudgetReply::Removed)) | (true, Ok(BudgetReply::Unavailable))
                ));
                drop(writer);
            },
            serve(&mut session, link)
        );
        assert_eq!(
            calls,
            WriterCalls {
                decisions: 1,
                confirmations: 1
            }
        );
        assert_eq!(describes.count(), 1);
        assert!(!session
            .operations
            .owner
            .billing_binding()
            .unwrap()
            .changed());
        drop(budget);
        broca_test_support::wait_for("checked owner socket closed", owner, || {
            "the client still owns the spending connection".into()
        })
        .await
        .unwrap();
        assert!(exchanges_on_socket(&exchanges).is_empty());
        std::fs::remove_dir_all(root).unwrap();
    }
}

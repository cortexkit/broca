use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use broca_core::provider::Provider as _;
use broca_protocol::request::{AccountRoute, InheritedParam, ServiceTier, SubmissionRequest};
use broca_protocol::{BindPrincipal, Delivery, RunId};
use broca_records::floor::LOGICAL_SERVICE_TIER_FEATURE;
use broca_records::record::PlanManifest;
use broca_session_loop::parts::{MemoryParts, SharedParts};
use broca_session_loop::queue;
use broca_session_store::backend::SessionAddr;
use broca_session_store::record::Record;
use broca_session_store::session::{Session, SessionView};
use serde_json::json;
use tokio::sync::{mpsc, oneshot, Notify};

use super::super::reads_tests::Recording;
use super::super::tests::{
    bind, deployment, executor, idle, plan_manifest, send_as, send_planned, send_with, status,
    text_step, triple, untooled, Commands, Hold, LoopExecutor, ADDR,
};
use super::super::StoreActor;
use crate::actor::{CancelOutcome, LineageCmd, SendKey, SendOutcome, SessionRefreshOutcome};
use crate::executor::{RunExecutor, RunKind, StoreRunEnd, StoreRunJob, StoreRunMode};

type TestSession = Session<&'static Recording>;

/// A real store run using a scripted provider. The tier hook and render config stand in for
/// the executor's provider-specific validation and admission, respectively.
struct TierExecutor {
    loop_executor: LoopExecutor,
    started: Mutex<Vec<(String, Option<String>)>>,
    checked: Mutex<Vec<SubmissionRequest>>,
}

impl TierExecutor {
    fn new(gate: Option<Arc<Notify>>) -> Arc<Self> {
        let hold = gate.as_ref().map(|_| Arc::new(Hold::default()));
        let mut loop_executor = executor(
            (1..=4).map(|i| text_step(&format!("a{i}"), "ok")).collect(),
            gate,
        );
        loop_executor.provider.hold = hold;
        Arc::new(Self {
            loop_executor,
            started: Mutex::default(),
            checked: Mutex::default(),
        })
    }

    async fn wait_at_provider(&self) {
        let hold = self.loop_executor.provider.hold.as_ref().unwrap();
        tokio::time::timeout(
            broca_test_support::EVENT_HANG_GUARD,
            hold.reached.notified(),
        )
        .await
        .expect("the first run reached its provider gate");
    }
}

#[async_trait]
impl RunExecutor for TierExecutor {
    fn check_service_tier(&self, request: &SubmissionRequest) -> Result<(), String> {
        self.checked.lock().unwrap().push(request.clone());
        if request.model.model_id == "spot-only"
            && request.service_tier_level.as_deref() == Some("flex")
            && request.account_route.as_ref() != Some(&AccountRoute::new("stub", "flex-model"))
        {
            return Err("the queued model and account route do not serve flex".into());
        }
        Ok(())
    }

    async fn execute_on_store(
        &self,
        job: StoreRunJob,
        out: mpsc::Sender<broca_core::OutputEvent>,
    ) -> StoreRunEnd {
        let mut provider = self.loop_executor.provider.clone();
        if job.mode == StoreRunMode::Fresh {
            self.started
                .lock()
                .unwrap()
                .push((job.req.run_id.0.clone(), job.queued_service_tier.clone()));
            if job.req.service_tier.is_none() {
                let mut config = provider.render_config_blob();
                config["service_tier_applied"] =
                    json!(job.queued_service_tier.as_deref().unwrap_or("standard"));
                provider.render_config = Some(config);
            }
        }
        self.loop_executor
            .execute_with_provider(job, out, &provider, provider.render_config.as_ref())
            .await
    }
}

fn serve(
    session: TestSession,
    executor: &Arc<TierExecutor>,
    parts: &SharedParts,
) -> (Commands, tokio::task::JoinHandle<TestSession>) {
    let backend = *session.backend();
    let actor = StoreActor::new(bind(), session, executor.clone(), Box::new(parts.clone()));
    let (commands, receiver) = mpsc::unbounded_channel();
    (
        Commands::over(commands, backend),
        tokio::spawn(actor.serve(receiver)),
    )
}

async fn create() -> (&'static Recording, TestSession, SharedParts) {
    let backend: &'static Recording = Box::leak(Box::default());
    let session = Session::create(
        backend,
        SessionAddr(ADDR.into()),
        triple(),
        &deployment(),
        false,
    )
    .await
    .unwrap();
    (
        backend,
        session,
        SharedParts::new(Box::new(MemoryParts::default())),
    )
}

async fn load(backend: &'static Recording) -> TestSession {
    Session::load(backend, SessionAddr(ADDR.into()), &triple(), &deployment())
        .await
        .unwrap()
}

async fn view(backend: &'static Recording) -> SessionView<&'static Recording> {
    Session::view(backend, SessionAddr(ADDR.into()), &triple(), &deployment())
        .await
        .unwrap()
}

fn owner() -> BindPrincipal {
    BindPrincipal::Reserved {
        module_id: "prefrontal-core".into(),
    }
}

fn request(text: &str, tier: Option<&str>) -> SubmissionRequest {
    let mut request = untooled(text);
    request.principal = Some(owner());
    request.service_tier_level = tier.map(str::to_owned);
    request
}

/// A plan that passes every check a drained send makes, so only its tier matters here.
fn tier_plan(identity: &str, model: &str, tier: &str) -> PlanManifest {
    let composition = json!({"providers": [], "step_transform_items": []});
    plan_manifest(
        identity,
        json!({
            "model": {"provider": "stub", "model": model, "service_tier": tier},
            "tool_items": [], "system_text_items": [], "step_transform_items": [],
            "composition_digest":
                cortexkit_role_tool_provider::catalog::composition_digest(&composition).unwrap(),
            "composition": composition,
        }),
    )
}

async fn refresh(commands: &Commands, manifest: PlanManifest) -> SessionRefreshOutcome {
    let (reply, answer) = oneshot::channel();
    commands
        .send(LineageCmd::SessionRefresh {
            generation: 1,
            policy: "immediately".into(),
            manifest: Box::new(manifest),
            refetch: Vec::new(),
            system_note: None,
            model_change: Default::default(),
            reply,
        })
        .unwrap();
    answer.await.unwrap()
}

/// Ends the run that a crash cut. It waits for the restart, which only a registry continues, and
/// the queue waits behind it.
async fn end_cut_run(commands: &Commands, run_id: &str) {
    idle(commands).await;
    let (reply, answer) = oneshot::channel();
    commands
        .send(LineageCmd::Cancel {
            run_id: RunId(run_id.into()),
            at: broca_records::record::RunCancelAt::Now,
            reply,
        })
        .unwrap();
    assert_eq!(answer.await.unwrap(), CancelOutcome::Ack);
}

async fn ordered(
    commands: &Commands,
    send_id: &str,
    request: SubmissionRequest,
    modes: &[&str],
) -> SendOutcome {
    let (reply, answer) = oneshot::channel();
    commands
        .send(LineageCmd::Send {
            send: crate::session_cmd::ActorSend {
                opening_agent_id: None,
                list_wait: Default::default(),
                session_class: None,
                retention: None,
                stop_sequences_named: false,
                conversation_key: None,
                title: None,
                run_id: Some(RunId(send_id.into())),
                request: Box::new(request),
                kind: RunKind::FreshOrResume,
                key: SendKey::SendId(send_id.into()),
                skip_materialization: false,
                delivery: Delivery::Queue,
                plan: None,
                order: Some(Box::new(
                    serde_json::from_value(json!({"modes": modes})).unwrap(),
                )),
            },
            reply,
        })
        .unwrap();
    answer.await.unwrap()
}

fn has_tier_floor(view: &SessionView<&Recording>) -> bool {
    view.head()
        .features
        .iter()
        .any(|name| name == LOGICAL_SERVICE_TIER_FEATURE)
}

#[tokio::test]
async fn accepted_tiers_survive_plan_refresh_and_actor_restart() {
    let (backend, session, parts) = create().await;
    let gate = Arc::new(Notify::new());
    let first = TierExecutor::new(Some(gate.clone()));
    let (commands, actor) = serve(session, &first, &parts);
    let outcome = send_planned(
        &commands,
        "r1",
        request("first", Some("spot")),
        "first-plan",
        Some(tier_plan("first-plan", "m", "flex")),
    )
    .await;
    assert!(matches!(outcome, SendOutcome::Active { .. }), "{outcome:?}");
    first.wait_at_provider().await;

    let plain = send_with(&commands, "q1", request("plain", None), SendKey::Minted).await;
    assert!(matches!(plain, SendOutcome::Pending { .. }), "{plain:?}");
    let mixed = request("mixed", None);
    let modes = ["tool_result", "idle_start"];
    let outcome = ordered(&commands, "q2", mixed.clone(), &modes).await;
    let SendOutcome::Pending { submission_id, .. } = outcome else {
        panic!("{outcome:?}")
    };
    let outcome = send_with(
        &commands,
        "q3",
        request("exact Standard", Some("standard")),
        SendKey::Minted,
    )
    .await;
    assert!(
        matches!(outcome, SendOutcome::Pending { .. }),
        "{outcome:?}"
    );

    let refreshed = refresh(&commands, tier_plan("new-plan", "m", "standard")).await;
    assert!(
        matches!(refreshed, SessionRefreshOutcome::Accepted { .. }),
        "{refreshed:?}"
    );
    let checks = first.checked.lock().unwrap().len();
    let retry = ordered(&commands, "q2", mixed, &modes).await;
    assert!(matches!(retry, SendOutcome::Pending { submission_id: id, .. } if id == submission_id));
    assert_eq!(
        first.checked.lock().unwrap().len(),
        checks,
        "retry is not readmitted"
    );

    actor.abort();
    let _ = actor.await;
    drop(commands);
    gate.notify_one();
    let next = TierExecutor::new(None);
    assert!(has_tier_floor(&view(backend).await));
    let (commands, actor) = serve(load(backend).await, &next, &parts);
    end_cut_run(&commands, "r1").await;
    idle(&commands).await;
    assert_eq!(
        *next.started.lock().unwrap(),
        [
            ("q1".into(), Some("flex".into())),
            ("q2".into(), Some("flex".into())),
            ("q3".into(), Some("standard".into())),
        ]
    );
    drop(commands);
    let session = actor.await.unwrap();
    let records = session.open_log_records().await.unwrap();
    let stored = records
        .iter()
        .find_map(|(_, record)| match record {
            Record::QueuedSend(send) if send.submission_id == submission_id.0 => Some(send),
            _ => None,
        })
        .unwrap();
    assert!(queue::has_frozen_tier(stored));
    assert_eq!(
        queue::service_tier_level(stored).unwrap(),
        None,
        "joins keep the original omission"
    );
    assert_eq!(
        queue::request_of_for_idle(stored, &parts)
            .unwrap()
            .service_tier_level
            .as_deref(),
        Some("flex")
    );
}

#[tokio::test]
async fn repeating_an_inherited_send_after_a_new_selection_keeps_the_same_receipt() {
    let (backend, session, parts) = create().await;
    let gate = Arc::new(Notify::new());
    let first = TierExecutor::new(Some(gate.clone()));
    let (commands, actor) = serve(session, &first, &parts);
    let outcome = send_planned(
        &commands,
        "r1",
        request("first", None),
        "first-plan",
        Some(tier_plan("first-plan", "m", "flex")),
    )
    .await;
    assert!(matches!(outcome, SendOutcome::Active { .. }), "{outcome:?}");
    first.wait_at_provider().await;
    let follow = |text| {
        let mut req = request(text, None);
        req.model = broca_protocol::ModelHandle::new("", "");
        req.inherit_frozen.insert(InheritedParam::Model);
        req
    };
    let modes = ["steer", "idle_start"];
    let plain = |text| send_with(&commands, "q1", follow(text), SendKey::SendId("q1".into()));
    let first_receipt = plain("again").await;
    let second_receipt = ordered(&commands, "q2", follow("also"), &modes).await;
    assert!(matches!(first_receipt, SendOutcome::Pending { .. }));
    assert!(matches!(second_receipt, SendOutcome::Pending { .. }));
    let newer = refresh(&commands, tier_plan("new-plan", "m2", "spot")).await;
    assert!(matches!(newer, SessionRefreshOutcome::Accepted { .. }));
    let before = backend.log_state();
    assert_eq!(plain("again").await, first_receipt);
    assert_eq!(
        ordered(&commands, "q2", follow("also"), &modes).await,
        second_receipt
    );
    assert_eq!(
        plain("changed").await,
        SendOutcome::SendIdReuse { differing: "input" }
    );
    assert_eq!(
        ordered(&commands, "q2", follow("changed"), &modes).await,
        SendOutcome::SendIdReuse { differing: "input" }
    );
    let named = send_with(
        &commands,
        "q1",
        request("again", None),
        SendKey::SendId("q1".into()),
    )
    .await;
    assert!(
        matches!(named, SendOutcome::SendIdReuse { differing: "model" }),
        "{named:?}"
    );
    assert_eq!(backend.log_state(), before);
    actor.abort();
    let _ = actor.await;
    drop(commands);
    gate.notify_one();
    let next = TierExecutor::new(None);
    let (commands, actor) = serve(load(backend).await, &next, &parts);
    end_cut_run(&commands, "r1").await;
    idle(&commands).await;
    drop(commands);
    let session = actor.await.unwrap();
    // The second message can join the first message's turn. A run count alone
    // cannot show whether it joined, disappeared or was delivered twice.
    let mut deliveries = Vec::new();
    let mut starts = Vec::new();
    for (_, record) in session.open_log_records().await.unwrap() {
        match record {
            Record::Delivery(d) => deliveries.push((d.submission_id, d.run_id, d.mode)),
            Record::RunStart(s) => {
                let admission = broca_session_loop::run::admission_of_start(&s, &parts).unwrap();
                starts.push((s.run_id, admission.model.model_id));
            }
            Record::Retraction(r) => panic!("a message never ran: {r:?}"),
            _ => {}
        }
    }
    assert_eq!(deliveries, [("sub-q2".into(), "q1".into(), "steer".into())]);
    assert_eq!(
        starts,
        [("r1".into(), "m".into()), ("q1".into(), "m2".into())]
    );
    assert_eq!(
        *next.started.lock().unwrap(),
        [("q1".into(), Some("spot".into()))]
    );
}

/// A waiting message that left its model to the session also left it the tier: both are the ones
/// that the person chose last, not the ones of the time when it was accepted.
#[tokio::test]
async fn a_queued_send_without_a_model_takes_the_tier_chosen_meanwhile() {
    let (_, session, parts) = create().await;
    let gate = Arc::new(Notify::new());
    let executor = TierExecutor::new(Some(gate.clone()));
    let (commands, actor) = serve(session, &executor, &parts);
    let outcome = send_planned(
        &commands,
        "r1",
        request("first", None),
        "plan",
        Some(tier_plan("plan", "m", "spot")),
    )
    .await;
    assert!(matches!(outcome, SendOutcome::Active { .. }), "{outcome:?}");
    executor.wait_at_provider().await;
    let mut left = request("later", None);
    left.inherit_frozen.insert(InheritedParam::Model);
    let mixed = ordered(
        &commands,
        "q1",
        left.clone(),
        &["tool_result", "idle_start"],
    )
    .await;
    assert!(matches!(mixed, SendOutcome::Pending { .. }), "{mixed:?}");
    let plain = send_with(&commands, "q2", left, SendKey::Minted).await;
    assert!(matches!(plain, SendOutcome::Pending { .. }), "{plain:?}");
    let refreshed = refresh(&commands, tier_plan("next", "m2", "flex")).await;
    assert!(
        matches!(refreshed, SessionRefreshOutcome::Accepted { .. }),
        "{refreshed:?}"
    );
    broca_test_support::wait_until("the waiting sends have run", || async {
        gate.notify_one();
        match status(&commands).await {
            crate::actor::LineageStatus::Idle => Ok(()),
            other => Err(format!("{other:?}")),
        }
    })
    .await;
    assert_eq!(
        *executor.started.lock().unwrap(),
        [
            ("r1".into(), Some("spot".into())),
            ("q1".into(), Some("flex".into())),
            ("q2".into(), Some("flex".into())),
        ]
    );
    drop(commands);
    actor.await.unwrap();
}

/// The tier of a send that can start a run is checked on the model that the run will be on: the
/// one that the send names, or else the session's choice, never the running turn's.
#[tokio::test]
async fn mixed_order_checks_idle_tier_on_the_model_of_its_own_turn() {
    let (backend, session, parts) = create().await;
    let gate = Arc::new(Notify::new());
    let executor = TierExecutor::new(Some(gate.clone()));
    let (commands, actor) = serve(session, &executor, &parts);
    let mut first = request("first", Some("spot"));
    first.model.model_id = "spot-only".into();
    let outcome = send_planned(
        &commands,
        "r1",
        first,
        "plan",
        Some(tier_plan("plan", "flex-model", "flex")),
    )
    .await;
    assert!(matches!(outcome, SendOutcome::Active { .. }), "{outcome:?}");
    executor.wait_at_provider().await;

    let mut named = request("join or start a run", None);
    named.model.model_id = "spot-only".into();
    let before = backend.log_state();
    let refused = ordered(&commands, "named", named, &["tool_result", "idle_start"]).await;
    assert!(
        matches!(
            refused,
            SendOutcome::ServiceTierInvalid {
                reason: "unsupported_tier",
                ..
            }
        ),
        "{refused:?}"
    );
    assert_eq!(backend.log_state(), before);
    let mut inherited = request("join or start a run", None);
    inherited.model.model_id = "spot-only".into();
    inherited.inherit_frozen.insert(InheritedParam::Model);
    let mixed = ordered(
        &commands,
        "mixed",
        inherited.clone(),
        &["tool_result", "idle_start"],
    )
    .await;
    assert!(matches!(mixed, SendOutcome::Pending { .. }), "{mixed:?}");
    {
        let checked = executor.checked.lock().unwrap();
        assert_eq!(checked.last().unwrap().model.model_id, "flex-model");
    }
    let checks = executor.checked.lock().unwrap().len();
    let join_only = ordered(&commands, "join", inherited, &["tool_result"]).await;
    assert!(
        matches!(join_only, SendOutcome::Pending { .. }),
        "{join_only:?}"
    );
    assert_eq!(
        executor.checked.lock().unwrap().len(),
        checks,
        "the join has no new call to validate"
    );

    let mismatch = send_as(
        &commands,
        "steer",
        request("do not join", Some("standard")),
        SendKey::Minted,
        Delivery::Steer,
    )
    .await;
    assert!(
        matches!(
            mismatch,
            SendOutcome::ServiceTierInvalid {
                reason: "run_tier_fixed",
                ..
            }
        ),
        "{mismatch:?}"
    );
    let mut route = request("route choice", None);
    route.model.model_id = "spot-only".into();
    route.account_route = Some(AccountRoute::new("stub", "flex-model"));
    let routed = send_with(&commands, "routed", route.clone(), SendKey::Minted).await;
    assert!(matches!(routed, SendOutcome::Pending { .. }), "{routed:?}");
    {
        let checked = executor.checked.lock().unwrap();
        assert_eq!(checked.last().unwrap().account_route, route.account_route);
        assert_eq!(
            checked.last().unwrap().service_tier_level.as_deref(),
            Some("flex")
        );
    }
    actor.abort();
    let _ = actor.await;
    gate.notify_one();
}

#[tokio::test]
async fn v15_refusal_precedes_fresh_queue_interrupt_and_refresh_writes() {
    let (backend, session, parts) = create().await;
    let gate = Arc::new(Notify::new());
    let executor = TierExecutor::new(Some(gate.clone()));
    backend.refuse_logical_tier(true);
    let before_fresh = session.next_seq();
    let (commands, actor) = serve(session, &executor, &parts);
    let fresh = send_with(
        &commands,
        "fresh",
        request("implicit Standard", None),
        SendKey::Minted,
    )
    .await;
    assert!(matches!(fresh, SendOutcome::Transient(_)), "{fresh:?}");
    assert!(
        executor.started.lock().unwrap().is_empty(),
        "the executor cannot publish a start or spending pause"
    );
    assert_eq!(view(backend).await.next_seq(), before_fresh);

    let mut typed = request("legacy typed", None);
    typed.service_tier = Some(ServiceTier::Default);
    let mut mixed = typed.clone();
    mixed.service_tier_level = Some("standard".into());
    let mixed = send_with(&commands, "mixed", mixed, SendKey::Minted).await;
    assert!(
        matches!(mixed, SendOutcome::ServiceTierInvalid { .. }),
        "{mixed:?}"
    );
    let start = send_with(&commands, "legacy", typed, SendKey::Minted).await;
    assert!(matches!(start, SendOutcome::Active { .. }), "{start:?}");
    executor.wait_at_provider().await;
    let before = backend.log_state();
    assert!(!has_tier_floor(&view(backend).await));

    let checks = backend.logical_tier_checks();
    let interrupt = send_as(
        &commands,
        "interrupt",
        request("interrupt", None),
        SendKey::Minted,
        Delivery::Interrupt,
    )
    .await;
    assert!(
        matches!(interrupt, SendOutcome::Transient(_)),
        "{interrupt:?}"
    );
    let ordered = ordered(
        &commands,
        "idle",
        request("ordered start", None),
        &["idle_start"],
    )
    .await;
    assert!(matches!(ordered, SendOutcome::Transient(_)), "{ordered:?}");
    let refresh_error = refresh(&commands, tier_plan("paid-plan", "m", "flex")).await;
    assert!(
        matches!(refresh_error, SessionRefreshOutcome::Error(_)),
        "{refresh_error:?}"
    );
    assert_eq!(backend.logical_tier_checks() - checks, 3);
    assert_eq!(
        backend.log_state(),
        before,
        "no queue entry, interrupt, or plan record was appended"
    );

    backend.refuse_logical_tier(false);
    let queued = send_with(
        &commands,
        "omission",
        request("queued Standard", None),
        SendKey::Minted,
    )
    .await;
    assert!(matches!(queued, SendOutcome::Pending { .. }), "{queued:?}");
    assert!(has_tier_floor(&view(backend).await));
    let changed = refresh(&commands, tier_plan("paid-plan", "m", "flex")).await;
    assert!(
        matches!(changed, SessionRefreshOutcome::Accepted { .. }),
        "{changed:?}"
    );

    actor.abort();
    let _ = actor.await;
    drop(commands);
    gate.notify_one();
    let next = TierExecutor::new(None);
    let (commands, actor) = serve(load(backend).await, &next, &parts);
    end_cut_run(&commands, "legacy").await;
    idle(&commands).await;
    assert_eq!(
        *next.started.lock().unwrap(),
        [("omission".into(), None)],
        "a frozen omission never takes the new Flex plan"
    );
    drop(commands);
    actor.await.unwrap();
}

#[tokio::test]
async fn markerless_queue_uses_the_plan_on_drain_and_new_idle_start_keeps_saved_standard() {
    let (backend, session, mut parts) = create().await;
    let executor = TierExecutor::new(None);
    let (commands, actor) = serve(session, &executor, &parts);
    let start = send_planned(
        &commands,
        "r1",
        request("first", Some("flex")),
        "plan",
        Some(tier_plan("plan", "m", "standard")),
    )
    .await;
    assert!(matches!(start, SendOutcome::Active { .. }), "{start:?}");
    idle(&commands).await;
    drop(commands);
    let mut session = actor.await.unwrap();
    let legacy = queue::queued_send(
        "sub-legacy",
        None,
        &request("legacy", None),
        &queue::Receipt::default(),
        queue::Queued::default(),
        None,
        &mut parts,
    )
    .unwrap();
    assert!(!queue::has_frozen_tier(&legacy));
    session
        .append(&[Record::QueuedSend(legacy)], true)
        .await
        .unwrap();
    drop(session);

    let next = TierExecutor::new(None);
    let (commands, actor) = serve(load(backend).await, &next, &parts);
    idle(&commands).await;
    let reply = ordered(
        &commands,
        "idle",
        request("idle", None),
        &["steer", "idle_start"],
    )
    .await;
    assert!(matches!(reply, SendOutcome::Active { .. }), "{reply:?}");
    idle(&commands).await;
    assert_eq!(
        *next.started.lock().unwrap(),
        [
            ("legacy".into(), Some("standard".into())),
            ("idle".into(), Some("standard".into())),
        ]
    );
    drop(commands);
    actor.await.unwrap();
}

#[tokio::test]
async fn early_drain_starts_no_legacy_send_until_v15_can_be_published() {
    let (backend, mut session, mut parts) = create().await;
    let legacy = queue::queued_send(
        "sub-legacy",
        None,
        &request("legacy", None),
        &queue::Receipt::default(),
        queue::Queued::default(),
        None,
        &mut parts,
    )
    .unwrap();
    session
        .append(&[Record::QueuedSend(legacy)], true)
        .await
        .unwrap();
    backend.refuse_logical_tier(true);
    let executor = TierExecutor::new(None);
    let (commands, actor) = serve(session, &executor, &parts);
    idle(&commands).await;
    assert!(executor.started.lock().unwrap().is_empty());
    assert_eq!(backend.logical_tier_checks(), 1);
    assert!(!has_tier_floor(&view(backend).await));
    // A name that couldn't be written now may be written later, so the message waits for that.
    assert_eq!(view(backend).await.operations.queue.len(), 1);
    backend.refuse_logical_tier(false);
    broca_test_support::wait_until("the waiting send starts", || async {
        let started = executor.started.lock().unwrap().len();
        (started == 1)
            .then_some(())
            .ok_or_else(|| "no run yet".to_owned())
    })
    .await;
    idle(&commands).await;
    drop(commands);
    let session = actor.await.unwrap();
    assert!(session.operations.queue.is_empty());
    assert!(has_tier_floor(&view(backend).await));
}

#[tokio::test]
async fn v15_refusal_precedes_saving_an_adopted_plan_tier() {
    use broca_protocol::{BindScope, ScopeKind, SendScope, SessionScope};

    let (backend, session, parts) = create().await;
    let before = session.next_seq();
    let executor = TierExecutor::new(None);
    let (commands, actor) = serve(session, &executor, &parts);
    let principal = owner();
    let scope = SendScope::Stamped(BindScope {
        scope: SessionScope {
            owner: principal.clone(),
            agent_id_frozen: false,
            scope_ref: "head-scope".into(),
            scope_epoch: 1,
            flow_id: None,
            sender: None,
            agent_id: None,
            run_id: None,
        },
        owner_authorized: true,
        kind: ScopeKind::Head,
        parent: None,
        parent_state: None,
    });
    let plan: serde_json::Value =
        serde_json::from_str(tier_plan("", "m", "standard").plan.as_json_text()).unwrap();
    let request: cortexkit_role_llm_runner::adopt::AdoptRequest =
        serde_json::from_value(json!({"send_id": "adopt", "plan": plan})).unwrap();
    // The store refuses an opening whose manifest names another plan than the request.
    let identity = crate::adopt::plan_identity(&request).unwrap();
    let opening = Arc::new(tier_plan(&identity, "m", "standard"));
    let adopt = || {
        let (reply, answer) = oneshot::channel();
        commands
            .send(LineageCmd::SessionAdopt {
                request: Box::new(request.clone()),
                principal: Some(principal.clone()),
                scope: Box::new(scope.clone()),
                opening: Some(crate::adopt::Opening {
                    value: opening.clone(),
                    import_generation: None,
                }),
                output_refs: true,
                reply,
            })
            .unwrap();
        answer
    };
    backend.refuse_logical_tier(true);
    let denied = adopt().await.unwrap();
    assert!(
        matches!(
            denied,
            Err(crate::adopt::AdoptError::Serve(
                crate::serve::ServeError::Transient(_)
            ))
        ),
        "{denied:?}"
    );
    assert_eq!(backend.logical_tier_checks(), 1);
    assert_eq!(view(backend).await.next_seq(), before);

    backend.refuse_logical_tier(false);
    let adopted = adopt().await.unwrap();
    assert!(adopted.is_ok(), "{adopted:?}");
    assert!(has_tier_floor(&view(backend).await));
    assert!(executor.started.lock().unwrap().is_empty());
    drop(commands);
    actor.await.unwrap();
}

use super::*;
use broca_core::payer_observation::{ObservedPayer, PayerObservation, PayerObservationKind};
use broca_protocol::{BindPrincipal, ModelHandle};
use cortexkit_role_llm_runner::BillingOwner;
use serde_json::{json, Value};
use tokio::sync::Notify;

use crate::session_payer::{decide_payer, PayerDecision};
use crate::shared::{ActorWriter, Request};

const STEP: (&str, u64) = (RUN, 2);
const PRICED: &str = "example-run:step-2";
const UNPRICED: &str = "example-run:step-2:unpriced";
const SECOND: &str = "example-run:0123456789abcdef";

#[derive(Debug, PartialEq, Eq)]
struct Asked {
    body: Value,
    paused: bool,
    deadline: Instant,
}

enum Action {
    Sent(BudgetReply),
    NeverSent(BudgetReply),
    NeedsPriced,
    Error(CheckedNonpayment),
    Timeout,
    Hang,
}

struct Script {
    actions: Mutex<VecDeque<Action>>,
    asked: Mutex<Vec<Asked>>,
    hanging: Notify,
}

impl Script {
    fn new(actions: impl IntoIterator<Item = Action>) -> Arc<Self> {
        Arc::new(Self {
            actions: Mutex::new(actions.into_iter().collect()),
            asked: Mutex::new(Vec::new()),
            hanging: Notify::new(),
        })
    }

    fn next(&self) -> Action {
        self.actions
            .lock()
            .unwrap()
            .pop_front()
            .expect("scripted budget question")
    }

    fn ids(&self) -> Vec<String> {
        self.asked
            .lock()
            .unwrap()
            .iter()
            .map(|question| question.body["request_id"].as_str().unwrap().to_owned())
            .collect()
    }

    async fn submit(
        &self,
        action: Action,
        body: Value,
        question: CheckedQuestion<'_>,
        deadline: Instant,
        guard: crate::payer_confirmation::ConfirmationGuard,
    ) -> Result<BudgetReply, CheckedNonpayment> {
        match action {
            Action::NeverSent(reply) => return Ok(reply),
            Action::Error(error) => return Err(error),
            Action::NeedsPriced => panic!("a capability probe must not submit"),
            _ => {}
        }
        let id = body["request_id"].as_str().unwrap();
        question.handed_off(id, body.get("est_cost_nanos").is_none());
        self.asked.lock().unwrap().push(Asked {
            body,
            paused: Question::from(question) == Question::Paused,
            deadline,
        });
        drop(guard);
        match action {
            Action::Sent(reply) => Ok(reply),
            Action::Timeout => {
                tokio::time::sleep_until(deadline).await;
                Ok(BudgetReply::Unavailable)
            }
            Action::Hang => {
                self.hanging.notify_one();
                std::future::pending().await
            }
            _ => unreachable!("handled before handoff"),
        }
    }
}

#[async_trait::async_trait]
impl BudgetOwner for Script {
    fn needs_check(&self, _: &AuthSelection) -> bool {
        true
    }
    fn bound(&self) -> Duration {
        Duration::from_secs(30)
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
        _: Instant,
    ) -> BudgetReply {
        panic!("a linked reservation cannot ask an ordinary question")
    }

    async fn checked_verdict(
        &self,
        permit: PricedPermit,
        confirmation: &dyn PayerConfirmation,
        request: VerdictRequest,
        question: CheckedQuestion<'_>,
        deadline: Instant,
    ) -> Result<BudgetReply, CheckedNonpayment> {
        assert_eq!(permit.candidate().deadline(), deadline);
        let guard = confirmation
            .confirm_payer(permit.candidate())
            .await
            .map_err(CheckedNonpayment::Confirmation)?;
        self.submit(
            self.next(),
            serde_json::to_value(request).unwrap(),
            question,
            deadline,
            guard,
        )
        .await
    }

    async fn checked_unpriced_verdict(
        &self,
        permit: PayerPermit,
        confirmation: &dyn PayerConfirmation,
        request: UnpricedVerdictRequest,
        question: CheckedQuestion<'_>,
        deadline: Instant,
    ) -> Result<CheckedUnpricedReply, CheckedNonpayment> {
        assert_eq!(permit.deadline(), deadline);
        let guard = confirmation
            .confirm_payer(&permit)
            .await
            .map_err(CheckedNonpayment::Confirmation)?;
        let action = self.next();
        if matches!(action, Action::NeedsPriced) {
            return Ok(CheckedUnpricedReply::NeedsPriced(permit.into()));
        }
        self.submit(
            action,
            serde_json::to_value(request).unwrap(),
            question,
            deadline,
            guard,
        )
        .await
        .map(CheckedUnpricedReply::Reply)
    }

    async fn release(&self, _: &str, _: String) -> bool {
        panic!("the reservation context must not release a hold")
    }
}

fn scope() -> SessionScope {
    SessionScope {
        owner: BindPrincipal::Reserved {
            module_id: "fixture-owner".into(),
        },
        scope_ref: "fixture-scope".into(),
        scope_epoch: 1,
        flow_id: None,
        sender: None,
        agent_id: None,
        run_id: None,
        agent_id_frozen: false,
    }
}

fn observed(scope: &SessionScope, agent: &str) -> PayerObservationKind {
    PayerObservationKind::Live {
        epoch: scope.scope_epoch,
        payer: ObservedPayer::Linked(BillingOwner::from_stamp(
            Some(agent),
            None,
            Some("project"),
            true,
        )),
    }
}

struct Evidence<'a> {
    exact_scope: &'a SessionScope,
    reads: Mutex<Vec<Instant>>,
    kinds: Mutex<VecDeque<PayerObservationKind>>,
}

impl<'a> Evidence<'a> {
    fn new(exact_scope: &'a SessionScope) -> Self {
        Self {
            exact_scope,
            reads: Mutex::default(),
            kinds: Mutex::default(),
        }
    }

    fn count(&self) -> usize {
        self.reads.lock().unwrap().len()
    }
}

impl PayerObservationSource for Evidence<'_> {
    async fn observe(&self, scope: &SessionScope, deadline: Instant) -> PayerObservation {
        assert!(std::ptr::eq(scope, self.exact_scope));
        self.reads.lock().unwrap().push(deadline);
        PayerObservation::from_service(
            scope.clone(),
            deadline,
            self.kinds
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or_else(|| observed(scope, "payer")),
        )
    }
}

async fn bound_session<'a>(
    memory: &'a MemoryBackend,
    scope: &SessionScope,
) -> Session<&'a MemoryBackend> {
    let mut store = Session::create(
        memory,
        SessionAddr("linked-budget".into()),
        SessionTriple {
            project_root: "/example".into(),
            harness: "budget".into(),
            session: "session".into(),
        },
        &DeploymentKey::new(1, &[8; 32]).creating(Cipher::None),
        false,
    )
    .await
    .unwrap();
    let evidence = PayerObservation::from_service(
        scope.clone(),
        Instant::now() + CHECK_BOUND,
        observed(scope, "payer"),
    );
    assert!(matches!(
        decide_payer(&mut store, scope, Some(evidence))
            .await
            .unwrap(),
        PayerDecision::Linked(_)
    ));
    store
}

fn start(run_id: &str, admission: Option<&str>) -> RunStart {
    RunStart {
        run_id: run_id.into(),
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
        service_tier: Some("priority".into()),
        route_decision_id: None,
        compaction_plan_version: None,
        auth_selection: admission.map(|id| {
            json!({"credential_id": "example-key", "account_decision": {
                "path": "routed", "admission_id": id,
            }})
        }),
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
        message_marks: None,
        named_speaker: None,
        kept_notice: None,
        render_identity: None,
        model_follow: None,
        refuse_spend_limit: None,
    }
}

fn budget(script: &Arc<Script>) -> RunBudget {
    let run = RunBudget::new(script.clone(), session());
    run.started_with(&start(RUN, Some(SECOND)));
    run
}

async fn with_writer<T>(
    store: &mut Session<&MemoryBackend>,
    work: impl AsyncFnOnce(&mut ActorWriter) -> T,
) -> T {
    let (mut writer, mut link) = ActorWriter::new(store, None);
    let (result, ()) = tokio::join!(async move { work(&mut writer).await }, async {
        while let Some(request) = link.next().await {
            link.serve(store, request).await;
        }
    });
    result
}

fn usage(input: u64) -> Usage {
    Usage {
        input_tokens: Some(input),
        ..Usage::default()
    }
}

fn quote_state(run: &RunBudget) -> (String, bool, ReplyState, u64) {
    let state = run.state.lock().unwrap();
    let held = state.held_request.as_ref().unwrap();
    (
        held.quote.request.request_id.clone(),
        held.quote.unpriced,
        held.reply,
        held.quote.request.est_cost_nanos,
    )
}

#[tokio::test]
async fn linked_reservation_shares_the_ordinary_hold_sequence_and_one_deadline() {
    let memory = MemoryBackend::default();
    let scope = scope();
    let evidence = Evidence::new(&scope);
    let mut store = bound_session(&memory, &scope).await;
    let recorded = start(RUN, Some(SECOND));
    store
        .append(&[Record::RunStart(Box::new(recorded.clone()))], true)
        .await
        .unwrap();
    let script = Script::new([held(), held(), unlimited(), unlimited()].map(Action::Sent));
    let ordinary_owner = Owner::new([held(), held(), unlimited(), unlimited()]);
    let ordinary = RunBudget::new(ordinary_owner.clone(), session());
    let linked = RunBudget::new(script.clone(), session());
    ordinary.started_with(&recorded);
    linked.started_with(&recorded);
    with_writer(&mut store, async |writer| {
        let mut linked = LinkedReservation::new(&linked, writer, &scope, &evidence);
        for step in 1..=3 {
            let price = 40 + step;
            assert!(ordinary
                .check(Some(&scope), RUN, &selection(), step, cost(price), None)
                .await
                .unwrap()
                .is_none());
            assert!(matches!(
                linked
                    .check(&selection(), (RUN, step), price, false, None, None)
                    .await,
                Ok(LinkedReservationResult::Ready)
            ));
        }
    })
    .await;

    assert_eq!(script.ids(), [SECOND, "example-run:step-1", PRICED, SECOND]);
    let asked = script.asked.lock().unwrap();
    let ordinary = ordinary_owner.requests.lock().unwrap();
    assert_eq!(asked.len(), ordinary.len());
    for (linked, ordinary) in asked.iter().zip(ordinary.iter()) {
        assert_eq!(linked.body, serde_json::to_value(ordinary).unwrap());
        assert!(!linked.paused);
    }
    let deadlines = evidence.reads.lock().unwrap();
    assert_eq!(
        *deadlines,
        asked
            .iter()
            .map(|question| question.deadline)
            .collect::<Vec<_>>()
    );
    assert_eq!(deadlines[0], deadlines[1]);
    assert!(linked.is_checked(3));
    assert!(linked.has_hold());
    assert!(linked.held_request(3).is_none() && linked.latest().is_none());
}

#[tokio::test]
async fn linked_reservation_requires_recorded_start_and_exact_ids_before_observation() {
    for rechecking in [false, true] {
        let memory = MemoryBackend::default();
        let scope = scope();
        let evidence = Evidence::new(&scope);
        let mut store = bound_session(&memory, &scope).await;
        let script = Script::new([Action::Sent(held()), Action::Sent(pending())]);
        let run = RunBudget::new(script.clone(), session());
        with_writer(&mut store, async |writer| {
            let mut linked = LinkedReservation::new(&run, writer, &scope, &evidence);
            let result = if rechecking {
                linked
                    .recheck(&selection(), STEP, 10, true, None, SECOND)
                    .await
            } else {
                linked.check(&selection(), STEP, 10, true, None, None).await
            };
            assert!(matches!(
                result,
                Err(LinkedReservationError::HoldRequestIdNotNoted)
            ));
            assert!(matches!(
                linked.reserve_fallback(&selection(), RUN, 2, 1, 10).await,
                Err(LinkedReservationError::HoldRequestIdNotNoted)
            ));
            run.started_with(&start(RUN, Some(SECOND)));
            for wrong in [RUN, "example-run:step-3", "corrupt"] {
                let result = if rechecking {
                    linked
                        .recheck(&selection(), STEP, 10, true, None, wrong)
                        .await
                } else {
                    linked
                        .check(&selection(), STEP, 10, true, None, Some(wrong))
                        .await
                };
                assert!(matches!(
                    result,
                    Err(LinkedReservationError::ForeignRecordedId)
                ));
            }
            assert_eq!(evidence.count(), 0);
            assert!(!run.has_asked() && !run.has_hold() && !run.is_checked(2));
            assert!(matches!(
                linked.check(&selection(), STEP, 10, true, None, None).await,
                Ok(LinkedReservationResult::Paused(_))
            ));
            let result = if rechecking {
                linked
                    .recheck(&selection(), STEP, 10, false, None, PRICED)
                    .await
            } else {
                linked
                    .check(&selection(), STEP, 10, false, None, Some(PRICED))
                    .await
            };
            assert!(matches!(
                result,
                Err(LinkedReservationError::ConflictingRecordedId)
            ));
            assert_eq!(evidence.count(), 2);
            assert_eq!(
                quote_state(&run),
                (UNPRICED.into(), true, ReplyState::Retained, 10)
            );
            assert_eq!(
                run.latest().unwrap().card_id.as_deref(),
                Some("example-card")
            );
        })
        .await;
        assert_eq!(script.ids(), [SECOND, UNPRICED]);
    }
}

#[tokio::test]
async fn linked_reservation_opener_and_step_pauses_can_alternate_across_rechecks() {
    for (recorded, unpriced) in [(SECOND, false), (PRICED, false), (UNPRICED, true)] {
        let memory = MemoryBackend::default();
        let scope = scope();
        let evidence = Evidence::new(&scope);
        let mut store = bound_session(&memory, &scope).await;
        let script = Script::new(
            [
                refuse(),
                held(),
                pending(),
                held(),
                refuse(),
                held(),
                held(),
            ]
            .map(Action::Sent),
        );
        let run = budget(&script);
        let cold = budget(&script);
        with_writer(&mut store, async |writer| {
            let mut linked = LinkedReservation::new(&run, writer, &scope, &evidence);
            let pause = linked
                .check(&selection(), STEP, 21, unpriced, None, None)
                .await
                .unwrap();
            assert!(matches!(pause, LinkedReservationResult::Paused(pause)
                if pause.request_id == SECOND && pause.detail.card_id.is_none()));
            let answer = linked
                .recheck(&selection(), STEP, 99, !unpriced, None, SECOND)
                .await
                .unwrap();
            let LinkedReservationResult::Waiting(extension) = answer else {
                panic!("expected extension pause")
            };
            let id = if unpriced { UNPRICED } else { PRICED };
            assert_eq!(extension.request_id, id);
            assert_eq!(extension.detail.card_id.as_deref(), Some("example-card"));
            assert_eq!(
                quote_state(&run),
                (id.into(), unpriced, ReplyState::Retained, 21)
            );

            assert!(matches!(
                linked
                    .recheck(&selection(), STEP, 99, !unpriced, None, recorded)
                    .await,
                Ok(LinkedReservationResult::Ready)
            ));

            let mut linked = LinkedReservation::new(&cold, writer, &scope, &evidence);
            let answer = linked
                .recheck(
                    &selection(),
                    STEP,
                    21,
                    !unpriced,
                    None,
                    &extension.request_id,
                )
                .await
                .unwrap();
            let LinkedReservationResult::Waiting(opening) = answer else {
                panic!("expected recovery opener pause")
            };
            assert_eq!(opening.request_id, SECOND);
            assert!(opening.detail.card_id.is_none());
            assert_eq!(
                quote_state(&cold),
                (id.into(), unpriced, ReplyState::Retained, 21)
            );
            assert!(matches!(
                linked
                    .recheck(&selection(), STEP, 99, !unpriced, None, &opening.request_id)
                    .await,
                Ok(LinkedReservationResult::Ready)
            ));
        })
        .await;
        let id = if unpriced { UNPRICED } else { PRICED };
        assert_eq!(script.ids(), [SECOND, SECOND, id, id, SECOND, SECOND, id]);
        assert!(run.is_checked(2) && cold.is_checked(2));
        assert!(cold.held_request(2).is_none() && cold.latest().is_none());
    }
}

#[tokio::test]
async fn linked_reservation_cold_recheck_accepts_the_recorded_opener_or_either_step_id() {
    for (recorded, caller_unpriced, expected) in [
        (SECOND, true, UNPRICED),
        (PRICED, true, PRICED),
        (UNPRICED, false, UNPRICED),
    ] {
        let memory = MemoryBackend::default();
        let scope = scope();
        let evidence = Evidence::new(&scope);
        let mut store = bound_session(&memory, &scope).await;
        let script = Script::new([Action::Sent(held()), Action::Sent(held())]);
        let run = budget(&script);
        with_writer(&mut store, async |writer| {
            let mut linked = LinkedReservation::new(&run, writer, &scope, &evidence);
            assert!(matches!(
                linked
                    .recheck(&selection(), STEP, 42, caller_unpriced, None, recorded)
                    .await,
                Ok(LinkedReservationResult::Ready)
            ));
        })
        .await;
        assert_eq!(script.ids(), [SECOND, expected]);
    }
}

#[tokio::test(start_paused = true)]
async fn linked_reservation_repeats_the_actual_terms_after_timeout_or_dropped_future() {
    for (unpriced, negotiate) in [(false, false), (true, false), (true, true)] {
        for drop_answer in [false, true] {
            for from_pause in [false, true] {
                let memory = MemoryBackend::default();
                let scope = scope();
                let evidence = Evidence::new(&scope);
                let mut store = bound_session(&memory, &scope).await;
                let actions = from_pause
                    .then(|| Action::Sent(pending()))
                    .into_iter()
                    .chain([Action::Sent(held())])
                    .chain(negotiate.then_some(Action::NeedsPriced))
                    .chain([if drop_answer {
                        Action::Hang
                    } else {
                        Action::Timeout
                    }])
                    .chain((unpriced && !negotiate).then_some(Action::NeedsPriced))
                    .chain([Action::Sent(refuse()), Action::Sent(held())]);
                let script = Script::new(actions);
                let run = budget(&script);
                with_writer(&mut store, async |writer| {
                    let mut linked = LinkedReservation::new(&run, writer, &scope, &evidence);
                    let usage = Some(usage(13));
                    let key = selection();
                    if from_pause {
                        assert!(matches!(linked.check(&key, STEP, 21, unpriced, usage, None).await,
                            Ok(LinkedReservationResult::Paused(_))));
                    }
                    let interrupted = async {
                        if from_pause {
                            linked.recheck(&key, STEP, 21, unpriced, usage, SECOND).await
                        } else {
                            linked.check(&key, STEP, 21, unpriced, usage, None).await
                        }
                    };
                    if drop_answer {
                        tokio::select! {
                            _ = script.hanging.notified() => {}
                            result = interrupted => panic!("expected a live send, got {result:?}"),
                        }
                    } else {
                        assert!(matches!(interrupted.await, Ok(LinkedReservationResult::Unavailable)));
                    }
                    let actual_unpriced = unpriced && !negotiate;
                    let actual_id = if actual_unpriced { UNPRICED } else { PRICED };
                    assert_eq!(quote_state(&run), (actual_id.into(), actual_unpriced, ReplyState::AwaitingAnswer, 21));
                    assert_eq!(run.latest().and_then(|detail| detail.card_id).as_deref(), from_pause.then_some("example-card"));
                    assert_eq!(linked.retained_reprice_usage(2), usage);
                    let mut different_key = selection();
                    different_key.resolved_credential_id = Some("wrong-key".into());
                    if actual_unpriced {
                        assert!(matches!(linked.recheck(&different_key, STEP, 99, false, usage, actual_id).await,
                            Err(LinkedReservationError::LostUnpricedSupport)));
                        assert_eq!(quote_state(&run).2, ReplyState::AwaitingAnswer);
                    }
                    assert!(matches!(linked.check(&different_key, STEP, 99, !actual_unpriced, usage, None).await,
                        Ok(LinkedReservationResult::Paused(pause)) if pause.request_id == actual_id));
                    assert_eq!(quote_state(&run), (actual_id.into(), actual_unpriced, ReplyState::Retained, 21));
                    assert!(matches!(linked.recheck(&different_key, STEP, 55, !actual_unpriced, usage, actual_id).await,
                        Ok(LinkedReservationResult::Ready)));
                    let asked = script.asked.lock().unwrap();
                    let first_extension = usize::from(from_pause) + 1;
                    assert_eq!(asked[first_extension].body, asked[first_extension + 1].body);
                    assert_eq!(asked[first_extension + 2].body["credential_id"], "example-key");
                    assert_eq!(asked[first_extension + 2].body["hold_id"], HOLD);
                    if !actual_unpriced {
                        assert_eq!(asked[first_extension + 2].body["est_cost_nanos"], 55);
                    }
                    assert!(run.is_checked(2) && run.held_request(2).is_none() && run.latest().is_none());
                }).await;
            }
        }
    }
}

#[tokio::test]
async fn linked_reservation_retained_counts_and_credential_control_repricing() {
    for original_usage in [None, Some(usage(3))] {
        let memory = MemoryBackend::default();
        let scope = scope();
        let evidence = Evidence::new(&scope);
        let mut store = bound_session(&memory, &scope).await;
        let script =
            Script::new([held(), pending(), pending(), pending(), held()].map(Action::Sent));
        let run = budget(&script);
        with_writer(&mut store, async |writer| {
            let mut linked = LinkedReservation::new(&run, writer, &scope, &evidence);
            assert!(matches!(linked.check(&selection(), STEP, 10, false, original_usage, None).await,
                Ok(LinkedReservationResult::Paused(_))));
            let mut other_selection = selection();
            other_selection.resolved_credential_id = Some("different-key".into());
            for (price, counts, expected) in [(70, None, 10), (80, Some(usage(2)), if original_usage.is_none() { 80 } else { 10 })] {
                assert!(matches!(linked.recheck(&other_selection, STEP, price, true, counts, PRICED).await,
                    Ok(LinkedReservationResult::Waiting(pause)) if pause.request_id == PRICED));
                assert_eq!(quote_state(&run), (PRICED.into(), false, ReplyState::Retained, expected));
            }
            let retained = linked.retained_reprice_usage(2);
            assert_eq!(retained, original_usage.or(Some(usage(2))));
            assert!(matches!(linked.recheck(&other_selection, STEP, 90, true, retained, PRICED).await,
                Ok(LinkedReservationResult::Ready)));
        }).await;
        let sent = script.asked.lock().unwrap();
        for ask in &sent[1..] {
            assert_eq!(ask.body["credential_id"], "example-key");
        }
        assert_eq!(sent[4].body["est_cost_nanos"], 90);
    }
}

#[tokio::test]
async fn linked_reservation_lost_support_does_not_send_an_alternate_form() {
    for cold in [false, true] {
        let memory = MemoryBackend::default();
        let scope = scope();
        let evidence = Evidence::new(&scope);
        let mut store = bound_session(&memory, &scope).await;
        let actions = [Action::Sent(held()), Action::Sent(pending())]
            .into_iter()
            .chain(cold.then(|| Action::Sent(held())))
            .chain([Action::NeedsPriced]);
        let script = Script::new(actions);
        let run = budget(&script);
        let restarted = budget(&script);
        with_writer(&mut store, async |writer| {
            let mut linked = LinkedReservation::new(&run, writer, &scope, &evidence);
            let Ok(LinkedReservationResult::Paused(pause)) =
                linked.check(&selection(), STEP, 0, true, None, None).await
            else {
                panic!("expected an unpriced approval")
            };
            let retry = if cold { &restarted } else { &run };
            retry.set_latest(pause.detail.clone());
            let mut linked = LinkedReservation::new(retry, writer, &scope, &evidence);
            assert!(matches!(
                linked
                    .recheck(&selection(), STEP, 25, false, None, &pause.request_id)
                    .await,
                Err(LinkedReservationError::LostUnpricedSupport)
            ));
            assert!(retry.has_asked() && retry.has_hold() && !retry.is_checked(2));
            assert_eq!(retry.latest(), Some(pause.detail));
            if !cold {
                assert_eq!(
                    quote_state(retry),
                    (UNPRICED.into(), true, ReplyState::Retained, 0)
                );
            }
        })
        .await;
        assert_eq!(script.ids().len(), if cold { 3 } else { 2 });
        assert_eq!(evidence.count(), if cold { 4 } else { 3 });
    }
}

#[tokio::test]
async fn linked_reservation_unsubmitted_unpriced_request_can_negotiate_a_priced_form() {
    let memory = MemoryBackend::default();
    let scope = scope();
    let evidence = Evidence::new(&scope);
    let mut store = bound_session(&memory, &scope).await;
    let script = Script::new([
        Action::Sent(refuse()),
        Action::Sent(held()),
        Action::NeverSent(BudgetReply::Unavailable),
        Action::NeedsPriced,
        Action::Sent(held()),
    ]);
    let run = budget(&script);
    with_writer(&mut store, async |writer| {
        let mut linked = LinkedReservation::new(&run, writer, &scope, &evidence);
        assert!(
            matches!(linked.check(&selection(), STEP, 0, true, None, None).await,
            Ok(LinkedReservationResult::Paused(pause)) if pause.request_id == SECOND)
        );
        assert!(matches!(
            linked
                .recheck(&selection(), STEP, 0, true, None, SECOND)
                .await,
            Ok(LinkedReservationResult::Unavailable)
        ));
        assert_eq!(
            quote_state(&run),
            (SECOND.into(), true, ReplyState::Retained, 0)
        );
        assert!(matches!(
            linked
                .recheck(&selection(), STEP, 0, true, None, SECOND)
                .await,
            Ok(LinkedReservationResult::Ready)
        ));
    })
    .await;
    assert_eq!(script.ids(), [SECOND, SECOND, PRICED]);
    assert_eq!(evidence.count(), 4);
}

#[tokio::test(start_paused = true)]
async fn linked_reservation_reopens_an_unanswered_extension_only_on_the_same_hold() {
    for replacement in [None, Some("different-hold"), Some(HOLD)] {
        let memory = MemoryBackend::default();
        let scope = scope();
        let evidence = Evidence::new(&scope);
        let mut store = bound_session(&memory, &scope).await;
        let open = replacement.map_or_else(unlimited, |hold| {
            BudgetReply::answer(Verdict::allow_with_hold(hold, 60_000))
        });
        let actions = [
            Action::Sent(pending()),
            Action::Sent(held()),
            Action::Timeout,
            Action::Sent(open),
        ]
        .into_iter()
        .chain((replacement == Some(HOLD)).then(|| Action::Sent(held())));
        let script = Script::new(actions);
        let run = budget(&script);
        with_writer(&mut store, async |writer| {
            let mut linked = LinkedReservation::new(&run, writer, &scope, &evidence);
            let Ok(LinkedReservationResult::Paused(pause)) = linked
                .check(&selection(), STEP, 21, false, None, None)
                .await
            else {
                panic!("expected opener pause")
            };
            assert!(matches!(
                linked
                    .recheck(&selection(), STEP, 21, false, None, SECOND)
                    .await,
                Ok(LinkedReservationResult::Unavailable)
            ));
            run.state.lock().unwrap().reopen = true;
            let answer = linked
                .recheck(&selection(), STEP, 99, true, None, SECOND)
                .await;
            if replacement == Some(HOLD) {
                assert!(matches!(answer, Ok(LinkedReservationResult::Ready)));
                assert_eq!(script.ids(), [SECOND, SECOND, PRICED, SECOND, PRICED]);
                let asked = script.asked.lock().unwrap();
                assert_eq!(asked[2].body, asked[4].body);
            } else {
                assert!(matches!(answer, Err(LinkedReservationError::HoldMismatch)));
                assert!(!run.is_checked(2));
                assert_eq!(run.latest(), Some(pause.detail));
                assert_eq!(
                    quote_state(&run),
                    (PRICED.into(), false, ReplyState::AwaitingAnswer, 21)
                );
                assert_eq!(run.state.lock().unwrap().hold_id.as_deref(), Some(HOLD));
                assert_eq!(script.ids(), [SECOND, SECOND, PRICED, SECOND]);
            }
        })
        .await;
    }
}

#[tokio::test]
async fn linked_reservation_distinguishes_missing_answers_and_checked_errors_in_all_operations() {
    use LinkedReservationResult as Answer;
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Mode {
        Check,
        Recheck,
        Fallback,
    }
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Case {
        Removed,
        Unavailable,
        Nonpayment,
        Unknown,
    }
    for expected in [
        Case::Removed,
        Case::Unavailable,
        Case::Nonpayment,
        Case::Unknown,
    ] {
        for extending in [false, true] {
            for mode in [Mode::Check, Mode::Recheck, Mode::Fallback] {
                let memory = MemoryBackend::default();
                let scope = scope();
                let evidence = Evidence::new(&scope);
                let mut store = bound_session(&memory, &scope).await;
                let action = match expected {
                    Case::Removed => Action::NeverSent(BudgetReply::Removed),
                    Case::Unavailable => Action::NeverSent(BudgetReply::Unavailable),
                    Case::Nonpayment => Action::Error(CheckedNonpayment::Encoding),
                    Case::Unknown => Action::Sent(BudgetReply::answer(Verdict::wait(100))),
                };
                let is_paused = mode == Mode::Recheck;
                let script = Script::new(
                    is_paused
                        .then(|| Action::Sent(pending()))
                        .into_iter()
                        .chain(extending.then(|| Action::Sent(held())))
                        .chain([action]),
                );
                let run = budget(&script);
                with_writer(&mut store, async |writer| {
                    let mut linked = LinkedReservation::new(&run, writer, &scope, &evidence);
                    let pause = if is_paused {
                        let Ok(Answer::Paused(pause)) = linked
                            .check(&selection(), STEP, 21, false, None, None)
                            .await
                        else {
                            panic!("expected a parked opener")
                        };
                        Some(pause)
                    } else {
                        None
                    };
                    let result = match mode {
                        Mode::Check => {
                            linked
                                .check(&selection(), STEP, 21, false, None, None)
                                .await
                        }
                        Mode::Recheck => {
                            linked
                                .recheck(&selection(), STEP, 21, false, None, SECOND)
                                .await
                        }
                        Mode::Fallback => {
                            linked.reserve_fallback(&selection(), RUN, 2, 1, 21).await
                        }
                    };
                    match expected {
                        Case::Removed => assert!(matches!(result, Ok(Answer::Removed))),
                        Case::Unknown if mode == Mode::Fallback => {
                            assert!(matches!(result, Ok(Answer::Refused)))
                        }
                        Case::Unavailable | Case::Unknown => {
                            assert!(matches!(result, Ok(Answer::Unavailable)))
                        }
                        Case::Nonpayment => assert!(matches!(
                            result,
                            Err(LinkedReservationError::Nonpayment(
                                CheckedNonpayment::Encoding
                            ))
                        )),
                    }
                    assert!(!run.is_checked(2));
                    assert_eq!(run.latest(), pause.map(|pause| pause.detail));
                    assert_eq!(run.has_hold(), extending);
                    assert_eq!(
                        run.has_asked(),
                        mode != Mode::Fallback
                            && (is_paused || extending || expected == Case::Unknown)
                    );
                    assert_eq!(
                        evidence.count(),
                        1 + usize::from(is_paused) + usize::from(extending)
                    );
                    if mode != Mode::Fallback && extending && expected == Case::Unknown {
                        assert_eq!(
                            quote_state(&run),
                            (PRICED.into(), false, ReplyState::AwaitingAnswer, 21)
                        );
                    } else if is_paused {
                        assert_eq!(
                            quote_state(&run),
                            (SECOND.into(), false, ReplyState::Retained, 21)
                        );
                    } else {
                        assert!(run.held_request(2).is_none());
                    }
                })
                .await;
            }
        }
    }
}

#[tokio::test]
async fn linked_reservation_fallback_never_cards_or_changes_the_checked_step() {
    for extension_allows in [false, true] {
        let memory = MemoryBackend::default();
        let scope = scope();
        let evidence = Evidence::new(&scope);
        let mut store = bound_session(&memory, &scope).await;
        let script = Script::new([
            Action::Sent(held()),
            Action::Sent(if extension_allows {
                unlimited()
            } else {
                pending()
            }),
        ]);
        let run = budget(&script);
        run.checked(7);
        with_writer(&mut store, async |writer| {
            let mut linked = LinkedReservation::new(&run, writer, &scope, &evidence);
            let answer = linked
                .reserve_fallback(&selection(), RUN, 2, 1, 21)
                .await
                .unwrap();
            assert!(matches!(answer, LinkedReservationResult::Ready) == extension_allows);
            assert!(matches!(answer, LinkedReservationResult::Refused) != extension_allows);
        })
        .await;
        assert_eq!(script.ids(), [SECOND, "example-run:step-2:fallback-1"]);
        for request in &script.asked.lock().unwrap()[..] {
            assert_eq!(request.body["card"], "never");
        }
        assert!(!run.has_asked() && run.is_checked(7) && !run.is_checked(2));
        assert!(run.latest().is_none() && run.held_request(2).is_none());
        assert_eq!(run.usable_hold().is_none(), extension_allows);
        assert!(run.has_hold());
    }
}

#[tokio::test]
async fn linked_reservation_id_limit_is_enforced_before_each_observation() {
    for (suffix, unpriced, fallback) in [
        ("", false, false),
        (":step-2", false, false),
        (":step-2:unpriced", true, false),
        (":step-2:fallback-1", false, true),
    ] {
        for bytes in [128, 129] {
            let memory = MemoryBackend::default();
            let scope = scope();
            let evidence = Evidence::new(&scope);
            let mut store = bound_session(&memory, &scope).await;
            // Count bytes, not Unicode scalar values.
            let len = bytes - suffix.len();
            let run_id = "é".repeat(len / 2) + if len % 2 == 0 { "" } else { "r" };
            let script = Script::new([Action::Sent(unlimited())]);
            let run = RunBudget::new(script.clone(), session());
            run.started_with(&start(&run_id, None));
            if !suffix.is_empty() {
                run.learn_hold(HOLD.into());
            }
            with_writer(&mut store, async |writer| {
                let mut linked = LinkedReservation::new(&run, writer, &scope, &evidence);
                let answer = if fallback {
                    linked
                        .reserve_fallback(&selection(), &run_id, 2, 1, 34)
                        .await
                } else {
                    linked
                        .check(&selection(), (&run_id, 2), 34, unpriced, None, None)
                        .await
                };
                if bytes == 128 {
                    assert!(matches!(answer, Ok(LinkedReservationResult::Ready)));
                    assert_eq!(script.ids(), [format!("{run_id}{suffix}")]);
                    assert_eq!(evidence.count(), 1);
                } else {
                    assert!(matches!(
                        answer,
                        Err(LinkedReservationError::Nonpayment(
                            CheckedNonpayment::RequestIdTooLong
                        ))
                    ));
                    assert_eq!(evidence.count(), 0);
                    assert!(script.ids().is_empty() && !run.has_asked() && !run.is_checked(2));
                }
            })
            .await;
        }
    }
}

#[tokio::test(start_paused = true)]
async fn linked_reservation_records_lookup_at_handoff_not_before_or_at_receipt() {
    let memory = MemoryBackend::default();
    let scope = scope();
    let evidence = Evidence::new(&scope);
    let mut store = bound_session(&memory, &scope).await;
    let script = Script::new([
        Action::NeverSent(BudgetReply::Unavailable),
        Action::Timeout,
        Action::NeverSent(BudgetReply::Removed),
        Action::Hang,
    ]);
    let run = budget(&script);
    with_writer(&mut store, async |writer| {
        let mut linked = LinkedReservation::new(&run, writer, &scope, &evidence);
        let key = selection();
        let mut alternate = selection();
        alternate.resolved_credential_id = Some("alternate-key".into());
        assert!(matches!(linked.check(&key, STEP, 21, false, None, None).await,
            Ok(LinkedReservationResult::Unavailable)));
        assert!(!run.has_asked());
        assert!(matches!(linked.check(&key, STEP, 21, false, None, None).await,
            Ok(LinkedReservationResult::Unavailable)));
        assert!(run.has_asked() && !run.has_hold());
        assert!(matches!(linked.check(&alternate, STEP, 21, false, None, None).await,
            Ok(LinkedReservationResult::Removed)));
        let lookup = run.state.lock().unwrap().last_checked.as_ref().unwrap().request.clone();
        assert_eq!(lookup.credential_id.as_deref(), Some("example-key"));
        assert_eq!(lookup.request_id, SECOND);
        assert_eq!(lookup.est_cost_nanos, 0);

        let scratch = budget(&script);
        let mut linked = LinkedReservation::new(&scratch, writer, &scope, &evidence);
        tokio::select! {
            _ = script.hanging.notified() => {}
            answer = linked.check(&key, STEP, 21, false, None, None) => panic!("expected dropped reply: {answer:?}"),
        }
        assert!(scratch.has_asked() && !scratch.has_hold() && !scratch.is_checked(2));
        assert!(scratch.latest().is_none() && scratch.held_request(2).is_none());
    }).await;
    assert_eq!(script.ids(), [SECOND, SECOND]);
}

#[tokio::test(start_paused = true)]
async fn linked_reservation_expiry_inside_a_decision_finishes_the_write_without_submitting() {
    let memory = MemoryBackend::default();
    let scope = scope();
    let evidence = Evidence::new(&scope);
    let mut store = bound_session(&memory, &scope).await;
    let script = Script::new([Action::Sent(held())]);
    let run = budget(&script);
    let (mut writer, mut link) = ActorWriter::new(&store, None);
    let (answer, holds) = tokio::join!(
        async {
            LinkedReservation::new(&run, &mut writer, &scope, &evidence)
                .check(&selection(), STEP, 21, false, None, None)
                .await
        },
        async {
            let mut holds = 0;
            loop {
                let request = link.next().await.unwrap();
                match request {
                    Request::Hold { .. } => {
                        holds += 1;
                        if holds == 2 {
                            tokio::time::advance(script.bound()).await;
                        }
                    }
                    Request::WriterSnapshot { .. } if holds == 2 => {
                        link.serve(&mut store, request).await;
                        break holds;
                    }
                    _ => {}
                }
                link.serve(&mut store, request).await;
            }
        }
    );
    assert!(matches!(
        answer,
        Err(LinkedReservationError::Payer(PayerRefusal::Expired))
    ));
    assert_eq!(holds, 2);
    assert!(!store.poisoned());
    assert_eq!(evidence.count(), 2);
    assert_eq!(script.ids(), [SECOND]);
    assert!(run.has_asked() && run.has_hold() && !run.is_checked(2));
}

#[tokio::test]
async fn linked_reservation_rechecks_payer_after_open_and_preserves_a_hold_on_refusal() {
    let memory = MemoryBackend::default();
    let scope = scope();
    let evidence = Evidence::new(&scope);
    let mut store = bound_session(&memory, &scope).await;
    let script = Script::new([Action::Sent(held())]);
    let run = budget(&script);
    evidence
        .kinds
        .lock()
        .unwrap()
        .extend([observed(&scope, "payer"), observed(&scope, "other-payer")]);
    with_writer(&mut store, async |writer| {
        let mut linked = LinkedReservation::new(&run, writer, &scope, &evidence);
        assert!(matches!(
            linked
                .check(&selection(), STEP, 21, false, None, None)
                .await,
            Err(LinkedReservationError::Payer(PayerRefusal::Changed))
        ));
        assert!(matches!(
            linked.reserve_fallback(&selection(), RUN, 2, 1, 21).await,
            Err(LinkedReservationError::Payer(PayerRefusal::Changed))
        ));
    })
    .await;
    assert!(store.operations.owner.billing_binding().unwrap().changed());
    assert_eq!(script.ids(), [SECOND]);
    assert_eq!(evidence.count(), 3);
    assert!(run.has_hold() && run.has_asked() && !run.is_checked(2));
    assert!(run.latest().is_none() && run.held_request(2).is_none());
}

#[tokio::test]
async fn linked_reservation_wrong_or_failed_writer_does_not_observe_or_append() {
    let memory = MemoryBackend::default();
    let scope = scope();
    let evidence = Evidence::new(&scope);
    let mut store = bound_session(&memory, &scope).await;
    let script = Script::new([]);
    let before = store.next_seq();
    for wrong in [
        BindIdentity::new("/another", "budget", "session"),
        BindIdentity::new("/example", "another", "session"),
        BindIdentity::new("/example", "budget", "another"),
    ] {
        let run = RunBudget::new(script.clone(), wrong);
        run.started_with(&start(RUN, Some(SECOND)));
        with_writer(&mut store, async |writer| {
            let mut linked = LinkedReservation::new(&run, writer, &scope, &evidence);
            assert!(matches!(
                linked
                    .check(&selection(), STEP, 21, false, None, None)
                    .await,
                Err(LinkedReservationError::Nonpayment(
                    CheckedNonpayment::WrongSession
                ))
            ));
        })
        .await;
        assert!(!run.has_asked());
        assert_eq!(store.next_seq(), before);
    }
    memory.fail_once(0);
    assert!(store
        .append(&[Record::RunStart(Box::new(start(RUN, None)))], true)
        .await
        .is_err());
    let before = store.next_seq();
    let run = budget(&script);
    with_writer(&mut store, async |writer| {
        assert!(matches!(
            LinkedReservation::new(&run, writer, &scope, &evidence)
                .check(&selection(), STEP, 21, false, None, None)
                .await,
            Err(LinkedReservationError::Writer(SessionError::Poisoned))
        ));
    })
    .await;
    assert_eq!(store.next_seq(), before);
    assert_eq!(evidence.count(), 0);
    assert!(script.ids().is_empty() && !run.has_asked());
}

#[tokio::test]
async fn linked_reservation_billing_append_error_does_not_submit_and_stops_reusing_the_writer() {
    let memory = MemoryBackend::default();
    let scope = scope();
    let evidence = Evidence::new(&scope);
    let mut store = bound_session(&memory, &scope).await;
    let script = Script::new([]);
    let run = budget(&script);
    evidence
        .kinds
        .lock()
        .unwrap()
        .push_back(observed(&scope, "other-payer"));
    memory.fail_once(0);
    with_writer(&mut store, async |writer| {
        let mut linked = LinkedReservation::new(&run, writer, &scope, &evidence);
        assert!(matches!(
            linked
                .check(&selection(), STEP, 21, false, None, None)
                .await,
            Err(LinkedReservationError::Writer(SessionError::Backend(_)))
        ));
        assert!(matches!(
            linked
                .check(&selection(), STEP, 21, false, None, None)
                .await,
            Err(LinkedReservationError::Writer(SessionError::OwnerGone))
        ));
    })
    .await;
    assert!(store.poisoned());
    assert_eq!(evidence.count(), 1);
    assert!(script.ids().is_empty() && !run.has_asked() && !run.is_checked(2));
}

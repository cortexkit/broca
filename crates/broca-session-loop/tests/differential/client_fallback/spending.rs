//! A refusal fallback is a second paid request, to another model. These runs pay per token, so
//! each fallback needs its own model's price and its own reservation before it is sent.

use super::*;
use broca_core::provider::BeforeAttempt;
use broca_protocol::spend_budget::{CardPolicy, SpendLimit, Verdict, VerdictRequest};
use broca_protocol::LogicalServiceTier::{self, Fast, Standard};
use broca_provider::spec::CostSchedule;
use broca_records::record::AuthSelection;
use broca_session_loop::account_move::{AccountContinue, Answer, Sending, Wall};
use broca_session_loop::spend_limit::{BudgetOwner, BudgetReply, Question, RunBudget};
use std::sync::atomic::{AtomicBool, Ordering};

tokio::task_local! {
    static SPENDING: Arc<Spending>;
}

#[derive(Default)]
struct Owner {
    /// Refuse every reservation for a fallback.
    refuses_fallbacks: bool,
    requests: Mutex<Vec<VerdictRequest>>,
}

impl Owner {
    /// Every reservation asked for, by its id after the run's, with its estimate.
    fn asked(&self) -> Vec<(String, u64)> {
        let requests = self.requests.lock().unwrap();
        requests
            .iter()
            .filter_map(|request| {
                let (_, send) = request.request_id.split_once(':')?;
                Some((send.to_owned(), request.est_cost_nanos))
            })
            .collect()
    }
}

fn limit() -> SpendLimit {
    serde_json::from_value(
        json!({"scope": "overall", "period": "day", "limit_nanos": 20,
        "spent_nanos": 20, "resets_at_ms": 30}),
    )
    .unwrap()
}

/// What each model charges for a million tokens in or out. Reading the cache costs a tenth.
fn price(model: &str) -> f64 {
    match model {
        FIRST => 20.0,
        SECOND => 30.0,
        _ => 10.0,
    }
}

fn schedule(price: f64) -> CostSchedule {
    CostSchedule {
        input: Some(price),
        output: Some(price),
        cache_read: Some(price / 10.0),
        cache_write: Some(price * 1.25),
        ..Default::default()
    }
}

#[async_trait]
impl BudgetOwner for Owner {
    fn needs_check(&self, _: &AuthSelection) -> bool {
        true
    }
    fn rates(&self, _: &str, model: &str) -> Option<CostSchedule> {
        Some(schedule(price(model)))
    }
    fn accelerated_rates(
        &self,
        _: &str,
        model: &str,
        render: &Value,
        _: u64,
    ) -> Option<CostSchedule> {
        assert_eq!(render["service_tier_applied"], "fast");
        let own = if model == "m" { "claude-source" } else { model };
        assert_eq!(render["wire_model_id"], own, "priced by its own render");
        Some(schedule(price(model) * 2.0))
    }
    async fn verdict(
        &self,
        _: &broca_protocol::BindIdentity,
        _: Option<&broca_protocol::SessionScope>,
        request: VerdictRequest,
        _: Question,
        _: tokio::time::Instant,
    ) -> BudgetReply {
        let fallback = request.request_id.contains(":fallback-");
        assert_eq!(
            request.card,
            fallback.then_some(CardPolicy::Never),
            "only an optional send asks for no card: {}",
            request.request_id
        );
        self.requests.lock().unwrap().push(request);
        BudgetReply::answer(if fallback && self.refuses_fallbacks {
            Verdict::Refuse { limit: limit() }
        } else {
            Verdict::allow_with_hold("run-hold", harness_now() + 60_000)
        })
    }
    async fn release(&self, _: &str, _: String) -> bool {
        true
    }
}

struct Spending {
    owner: Arc<Owner>,
    budget: RunBudget,
    /// Models the catalog no longer sells at the level their render froze.
    gone: Vec<&'static str>,
    /// The catalog drops `gone` only once a fallback was reserved.
    gone_later: bool,
}

struct Gone(Option<Arc<Owner>>, AtomicBool);

#[async_trait]
impl BeforeAttempt for Gone {
    async fn check(&self) -> Result<(), broca_protocol::ProviderError> {
        let still_there = self.0.as_ref().is_some_and(|owner| {
            let requests = owner.requests.lock().unwrap();
            !requests.iter().any(|r| r.request_id.contains("fallback"))
        });
        self.1.store(true, Ordering::SeqCst);
        if still_there {
            return Ok(());
        }
        Err(
            serde_json::from_value(json!({"class": "permanent", "message": "no longer sold"}))
                .unwrap(),
        )
    }
}

#[async_trait]
impl AccountContinue<ScriptedProvider> for Spending {
    async fn ask(&self, _: &Wall<'_>) -> Answer<ScriptedProvider> {
        unreachable!("no account wall")
    }
    fn adopted(&self, _: &AuthSelection) {}
    fn spend_budget(&self) -> Option<&RunBudget> {
        Some(&self.budget)
    }
    fn before_attempt(&self, sending: &Sending<'_>) -> Option<Arc<dyn BeforeAttempt>> {
        self.gone
            .contains(&sending.model.model_id.as_str())
            .then(|| {
                Arc::new(Gone(
                    self.gone_later.then(|| Arc::clone(&self.owner)),
                    AtomicBool::new(false),
                )) as Arc<dyn BeforeAttempt>
            })
    }
}

/// The spending service and sign-in the runs of a test in this module use.
pub(in super::super) fn accounts() -> Option<Arc<dyn AccountContinue<ScriptedProvider>>> {
    SPENDING.try_with(|spending| Arc::clone(spending) as _).ok()
}

pub(in super::super) fn selection() -> Option<AuthSelection> {
    SPENDING
        .try_with(|_| {
            serde_json::from_value(json!({"credential_id": "example-key", "auth_method": "apikey"}))
                .unwrap()
        })
        .ok()
}

/// The run's render with its two fallback targets, each frozen at `level`, or as runs recorded
/// before they stored a level.
fn frozen_at(level: Option<LogicalServiceTier>) -> Value {
    let mut frozen = planned_frozen();
    let mark = |frozen: &mut broca_provider::wire::FrozenRenderConfig| {
        frozen.service_tier_requested = level;
        frozen.service_tier_applied = level;
        frozen.speed = (level == Some(Fast)).then(|| "fast".into());
    };
    mark(&mut frozen);
    for target in &mut frozen.refusal_fallback_plan.as_mut().unwrap().targets {
        mark(&mut target.frozen);
    }
    serde_json::to_value(frozen).unwrap()
}

struct Case {
    level: Option<LogicalServiceTier>,
    refuses_fallbacks: bool,
    gone: Vec<&'static str>,
    gone_later: bool,
}

fn at(level: LogicalServiceTier) -> Case {
    Case {
        level: Some(level),
        refuses_fallbacks: false,
        gone: Vec::new(),
        gone_later: false,
    }
}

async fn spend(
    case: Case,
    steps: Vec<Vec<NormalizedEvent>>,
) -> (Source, Vec<Retried>, Vec<(String, u64)>) {
    let owner = Arc::new(Owner {
        refuses_fallbacks: case.refuses_fallbacks,
        ..Default::default()
    });
    let spending = Arc::new(Spending {
        budget: RunBudget::new(Arc::clone(&owner) as _, bind()),
        owner: Arc::clone(&owner),
        gone: case.gone,
        gone_later: case.gone_later,
    });
    let (source, retries) = FROZEN
        .scope(
            frozen_at(case.level),
            SPENDING.scope(spending, run(&[], steps)),
        )
        .await;
    let asked = owner.asked();
    (source, retries, asked)
}

fn refusal() -> Vec<NormalizedEvent> {
    attempted(refused("a0", Vec::new(), Some("cyber"), true), complete())
}

fn answered(id: &str) -> Vec<NormalizedEvent> {
    attempted(text_step(id, "served"), complete())
}

/// The tier facts each attempt recorded, with the fallback it went to.
fn attempt_tiers(source: &Source) -> Vec<(Value, Value)> {
    source
        .records
        .iter()
        .filter_map(|record| match record {
            Record::Attempt(attempt) => {
                let telemetry = attempt.telemetry.as_ref()?.parse();
                Some((
                    telemetry["routed_model"]["model_id"].clone(),
                    telemetry[broca_records::record::AttemptServiceTiers::TELEMETRY_KEY].clone(),
                ))
            }
            _ => None,
        })
        .collect()
}

/// The refusal is the step's answer: nothing else was sent, no refusal record or round was
/// written, and the run did not pause for a spending limit.
fn assert_refusal_stands(source: &Source) {
    let records = &source.outcome.records;
    assert_eq!(source.outcome.requests.len(), 1);
    assert!(named(records, "StepRefused").is_empty());
    assert!(named(records, "Pause").is_empty());
    let ends = named(records, "StepEnd");
    assert_eq!(ends.len(), 1);
    assert_eq!(ends[0]["finish_reason"], "content_filter");
    let fallback = &step_fallbacks(records)[0];
    assert!(fallback.get("route").is_none() && fallback.get("refusal_fallback").is_none());
}

/// An allowed fallback is reserved from its own model's price at its own level, on the run's
/// hold, before it is sent. Its attempt records the level it was sent at.
#[tokio::test]
async fn an_eligible_fallback_reserves_its_own_models_price() {
    for (level, factor) in [(Standard, 1), (Fast, 2)] {
        let (source, retries, asked) = spend(at(level), vec![refusal(), answered("a1")]).await;
        assert_eq!(retries.len(), 1);
        assert_eq!(retries[0].model, FIRST);
        let ids: Vec<_> = asked.iter().map(|(id, _)| id.as_str()).collect();
        assert_eq!(ids, ["step-1", "step-1:fallback-1"]);
        // The refused prompt of 100 tokens is credited, so it is billed as a cache read. The
        // run has answered nothing yet, so 4,096 tokens of output are expected.
        assert_eq!(
            asked[1].1,
            factor * (100 * 2_000 + 4_096 * 20_000),
            "{level:?}"
        );
        let expected = |requested: &str| json!({"requested": requested, "applied": requested});
        let tiers = attempt_tiers(&source);
        assert_eq!(tiers.len(), 2, "{tiers:?}");
        assert_eq!(tiers[0], (Value::Null, expected(level.as_str())));
        assert_eq!(tiers[1], (json!(FIRST), expected(level.as_str())));
    }
}

/// Without room for it under the spending limit, the fallback isn't sent, and the model's own
/// refusal is the answer.
#[tokio::test]
async fn a_fallback_the_spending_limit_refuses_leaves_the_refusal() {
    let mut case = at(Fast);
    case.refuses_fallbacks = true;
    let (source, retries, asked) = spend(case, vec![refusal(), answered("unused")]).await;
    assert!(retries.is_empty());
    assert_refusal_stands(&source);
    let ids: Vec<_> = asked.iter().map(|(id, _)| id.as_str()).collect();
    // Nothing was sent under the first id, so the next target asks under it again.
    assert_eq!(ids, ["step-1", "step-1:fallback-1", "step-1:fallback-1"]);
}

/// A target the catalog no longer sells at its level is passed over for one it does. With none
/// left, the refusal stands and no reservation is asked for.
#[tokio::test]
async fn a_fallback_without_a_current_price_is_not_sent() {
    let mut case = at(Fast);
    case.gone = vec![FIRST];
    let (_, retries, asked) = spend(case, vec![refusal(), answered("a1")]).await;
    assert_eq!(retries.len(), 1);
    assert_eq!(retries[0].model, SECOND);
    assert_eq!(asked[1].0, "step-1:fallback-1");
    assert_eq!(asked[1].1, 2 * (100 * 3_000 + 4_096 * 30_000));

    let mut case = at(Fast);
    case.gone = vec![FIRST, SECOND];
    let (source, retries, asked) = spend(case, vec![refusal(), answered("unused")]).await;
    assert!(retries.is_empty());
    assert_refusal_stands(&source);
    assert_eq!(asked.len(), 1, "{asked:?}");
}

/// Each fallback send of a step has its own reservation, counted from what the log holds.
#[tokio::test]
async fn a_second_fallback_send_reserves_under_the_next_id() {
    let rejected = attempted(rejected(400, &wrong_model_body()), complete());
    let (_, retries, asked) = spend(at(Fast), vec![refusal(), rejected, answered("a1")]).await;
    assert_eq!(retries.len(), 2);
    let ids: Vec<_> = asked.iter().map(|(id, _)| id.as_str()).collect();
    assert_eq!(ids, ["step-1", "step-1:fallback-1", "step-1:fallback-2"]);
}

/// A round goes on to later steps, each reserved at the round's model. Once that model can't be
/// sent any more, the next step goes back to the run's own.
#[tokio::test]
async fn a_round_ends_when_its_model_can_no_longer_be_sent() {
    let steps = || {
        let calls = answer(
            "a1",
            vec![call("c1", "read", json!({"path": "a"}))],
            FinishReason::ToolCalls,
        );
        vec![refusal(), attempted(calls, complete()), answered("a2")]
    };
    let mut step_two = Vec::new();
    for gone_later in [false, true] {
        let mut case = at(Fast);
        case.gone_later = gone_later;
        if gone_later {
            case.gone = vec![FIRST];
        }
        let (source, _, asked) = spend(case, steps()).await;
        let last = routed(source.outcome.requests.last().unwrap());
        if gone_later {
            assert_eq!(last["routed"], "Source");
        } else {
            assert_eq!(last, json!({"routed": "Fallback", "target": FIRST}));
        }
        let (id, estimate) = asked.last().unwrap().clone();
        assert_eq!(id, "step-2");
        step_two.push(estimate);
    }
    // Both estimates are for the same tokens, and the round's model costs twice the run's own.
    assert!(step_two[1] > 0);
    assert_eq!(step_two[0], 2 * step_two[1]);
}

/// A refusal after a tool call starts its round with the next step. The round's model has not
/// seen that prompt, so what the run's own model read from its cache is reserved as a cache
/// write.
#[tokio::test]
async fn the_first_step_of_a_round_reserves_an_unseen_prompt() {
    let mut calls = refused(
        "a0",
        vec![call("c1", "read", json!({"path": "a"}))],
        Some("cyber"),
        false,
    );
    let NormalizedEvent::Control(ProviderControl::Finished { usage, .. }) =
        calls.last_mut().unwrap()
    else {
        panic!("a step ends with its usage")
    };
    *usage = broca_protocol::Usage {
        input_tokens: Some(100),
        cached_input_tokens: Some(900),
        output_tokens: Some(50),
        ..Default::default()
    };
    let steps = vec![attempted(calls, complete()), answered("a1")];
    let (source, _, asked) = spend(at(Standard), steps).await;
    assert_eq!(
        routed(source.outcome.requests.last().unwrap()),
        json!({"routed": "Fallback", "target": FIRST})
    );
    let expected = 1_000 * 25_000 + 50 * 20_000;
    assert_eq!(asked.last().unwrap(), &("step-2".to_owned(), expected));
}

/// Runs recorded before they stored a level send their fallbacks as they always did.
#[tokio::test]
async fn an_old_render_sends_its_fallback_without_a_new_question() {
    let mut case = at(Standard);
    case.level = None;
    case.refuses_fallbacks = true;
    let (source, retries, asked) = spend(case, vec![refusal(), answered("a1")]).await;
    assert_eq!(retries.len(), 1);
    assert_eq!(asked.len(), 1, "{asked:?}");
    assert!(attempt_tiers(&source)
        .iter()
        .all(|(_, tiers)| tiers.is_null()));
}

//! A refusal fallback is a second paid request, to another model. These runs pay per token, so
//! each fallback needs its own model's price and its own reservation before it is sent.

use super::*;
use broca_core::provider::BeforeAttempt;
use broca_protocol::spend_budget::{CardPolicy, SpendLimit, Verdict, VerdictRequest};
use broca_protocol::LogicalServiceTier::{self, Fast, Standard};
use broca_provider::spec::CostSchedule;
use broca_provider::wire::CacheTtl;
use broca_records::record::AuthSelection;
use broca_session_loop::account_move::{AccountContinue, Answer, Sending, Wall};
use broca_session_loop::spend_limit::{
    BudgetOwner, BudgetReply, HoldRelease, ModelDispatch, Question, RunBudget,
};

tokio::task_local! {
    static SPENDING: Arc<Spending>;
}

#[derive(Default)]
struct Owner {
    /// Refuse every reservation for a fallback.
    refuses_fallbacks: bool,
    /// The one request to refuse, such as `step-1` for the request `<run id>:step-1`.
    refuses: Option<&'static str>,
    /// No spending service is installed.
    absent: bool,
    /// Models without any price.
    unpriced: Vec<&'static str>,
    /// What the run's own model charges, when not the price [`price`] gives it.
    own_price: Option<f64>,
    missing_write: Option<&'static str>,
    requests: Mutex<Vec<VerdictRequest>>,
    releases: Mutex<Vec<ModelDispatch>>,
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

    fn price(&self, model: &str) -> Option<f64> {
        if self.unpriced.contains(&model) {
            return None;
        }
        Some(
            self.own_price
                .filter(|_| model == "m")
                .unwrap_or(price(model)),
        )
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
        let mut rates = schedule(self.price(model)?);
        if self.missing_write == Some(model) {
            rates.cache_write = None;
        }
        Some(rates)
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
        self.price(model).map(|price| schedule(price * 2.0))
    }
    async fn removed(&self) -> bool {
        self.absent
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
        let refused = (fallback && self.refuses_fallbacks)
            || self.refuses.is_some_and(|id| {
                (request.request_id.split_once(':')).is_some_and(|(_, send)| send == id)
            });
        self.requests.lock().unwrap().push(request);
        if self.absent {
            return BudgetReply::Removed;
        }
        BudgetReply::answer(if refused {
            Verdict::Refuse { limit: limit() }
        } else {
            Verdict::allow_with_hold("run-hold", harness_now() + 60_000)
        })
    }
    async fn release(&self, release: HoldRelease<'_>) -> bool {
        self.releases.lock().unwrap().push(release.dispatch);
        true
    }
}

struct Spending {
    owner: Arc<Owner>,
    budget: Arc<RunBudget>,
    /// Models the catalog no longer sells at the level their render froze.
    gone: Vec<&'static str>,
    /// The catalog drops `gone` only once a fallback was reserved.
    gone_later: bool,
    /// The catalog isn't loaded yet, so it can't say whether `gone` is still sold.
    not_loaded: bool,
}

struct Gone {
    /// Still sold until this owner reserved a fallback.
    until: Option<Arc<Owner>>,
    class: &'static str,
}

#[async_trait]
impl BeforeAttempt for Gone {
    async fn check(&self) -> Result<(), broca_protocol::ProviderError> {
        let still_there = self.until.as_ref().is_some_and(|owner| {
            let requests = owner.requests.lock().unwrap();
            !requests.iter().any(|r| r.request_id.contains("fallback"))
        });
        if still_there {
            return Ok(());
        }
        Err(
            serde_json::from_value(json!({"class": self.class, "message": "no longer sold"}))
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
    fn recheck_spend_limit(&self) -> bool {
        true
    }
    fn before_attempt(&self, sending: &Sending<'_>) -> Option<Arc<dyn BeforeAttempt>> {
        self.gone
            .contains(&sending.model.model_id.as_str())
            .then(|| {
                Arc::new(Gone {
                    until: self.gone_later.then(|| Arc::clone(&self.owner)),
                    class: if self.not_loaded {
                        "transient"
                    } else {
                        "permanent"
                    },
                }) as Arc<dyn BeforeAttempt>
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

/// The run's render with its two fallback targets, or, in the older mode, with [`FIRST`] as its
/// only one. Each is frozen at `level`, or as runs recorded before they stored a level, and asks
/// for its cache to be kept for `cache`.
fn frozen_at(level: Option<LogicalServiceTier>, single: bool, cache: Option<CacheTtl>) -> Value {
    let mut frozen = planned_frozen();
    let mark = |frozen: &mut broca_provider::wire::FrozenRenderConfig| {
        frozen.service_tier_requested = level;
        frozen.service_tier_applied = level;
        frozen.speed = (level == Some(Fast)).then(|| "fast".into());
        frozen.cache = cache.map(|kept| {
            let mut policy = cached_config().cache.unwrap();
            if let broca_provider::wire::CacheClass::Markers { ttl, .. } = &mut policy.class {
                *ttl = kept;
            }
            policy
        });
    };
    mark(&mut frozen);
    for target in &mut frozen.refusal_fallback_plan.as_mut().unwrap().targets {
        mark(&mut target.frozen);
    }
    if single {
        let plan = frozen.refusal_fallback_plan.take().unwrap();
        frozen.refusal_fallback = plan.targets.into_iter().next().map(Box::new);
    }
    serde_json::to_value(frozen).unwrap()
}

#[derive(Default)]
struct Case {
    level: Option<LogicalServiceTier>,
    /// The run froze one fallback and no plan, as runs did before client mode.
    single: bool,
    /// How long the run's cache markers ask for, when it froze any.
    cache: Option<CacheTtl>,
    refuses_fallbacks: bool,
    refuses: Option<&'static str>,
    absent: bool,
    unpriced: Vec<&'static str>,
    own_price: Option<f64>,
    missing_write: Option<&'static str>,
    gone: Vec<&'static str>,
    gone_later: bool,
    not_loaded: bool,
    check_released_dispatch: bool,
}

fn at(level: LogicalServiceTier) -> Case {
    Case {
        level: Some(level),
        ..Default::default()
    }
}

async fn spend(
    case: Case,
    steps: Vec<Vec<NormalizedEvent>>,
) -> (Source, Vec<Retried>, Vec<(String, u64)>) {
    spend_from(case, None, steps).await
}

/// [`spend`], resuming the session `start` left when there is one.
async fn spend_from(
    case: Case,
    start: Option<Start>,
    steps: Vec<Vec<NormalizedEvent>>,
) -> (Source, Vec<Retried>, Vec<(String, u64)>) {
    let owner = Arc::new(Owner {
        refuses_fallbacks: case.refuses_fallbacks,
        refuses: case.refuses,
        absent: case.absent,
        unpriced: case.unpriced,
        own_price: case.own_price,
        missing_write: case.missing_write,
        requests: Default::default(),
        releases: Default::default(),
    });
    let budget = Arc::new(RunBudget::new(owner.clone(), bind()));
    if case.check_released_dispatch {
        budget.recover_model_dispatch(ModelDispatch::NothingSent);
    }
    let spending = Arc::new(Spending {
        budget: budget.clone(),
        owner: Arc::clone(&owner),
        gone: case.gone,
        gone_later: case.gone_later,
        not_loaded: case.not_loaded,
    });
    let script = script(&[]);
    let retries = Arc::clone(&script.retries);
    let single = FallbackScript {
        model: ModelHandle::new("anthropic", FIRST),
        context_limit: Some(200_000),
    };
    let source = FROZEN
        .scope(
            frozen_at(case.level, case.single, case.cache),
            SPENDING.scope(spending, async {
                let run = async { new_source(&scenario(steps.clone()), start, steps).await };
                if case.single {
                    Box::pin(FALLBACK.scope(Some(single), run)).await
                } else {
                    Box::pin(CLIENT.scope(script, run)).await
                }
            }),
        )
        .await;
    if case.check_released_dispatch {
        let run = source
            .records
            .iter()
            .find_map(|record| match record {
                Record::RunStart(start) => Some(start.run_id.as_str()),
                _ => None,
            })
            .expect("the test turn started");
        budget.release(run, || async { Ok(None) }).await;
        assert_eq!(*owner.releases.lock().unwrap(), [ModelDispatch::Sent]);
    }
    let retries = retries.lock().unwrap().clone();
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

#[tokio::test]
async fn failed_model_handoffs_do_not_release_the_turn_hold_as_unused() {
    let reject = || attempted(rejected(400, &wrong_model_body()), complete());
    for (steps, count, fallback) in [
        (vec![reject()], 1, false),
        (vec![vec![]], 1, false),
        (vec![refusal(), reject(), reject()], 3, true),
    ] {
        let mut case = at(Fast);
        case.check_released_dispatch = true;
        let (source, retries, _) = spend(case, steps).await;
        assert_eq!(source.outcome.requests.len(), count);
        assert_eq!(!retries.is_empty(), fallback);
    }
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

/// An hour in the cache costs twice the input price, and five minutes the catalog's price for a
/// cache write. A step after one that wrote for an hour is reserved at the hour's price, by the
/// run's own model as by a round's model that has not seen the prompt.
#[tokio::test]
async fn a_step_after_one_hour_cache_writes_reserves_their_price() {
    let read = || vec![call("c1", "read", json!({"path": "a"}))];
    let own = 100 * 10_000 + 900 * 1_000 + 200 * 12_500 + 800 * 20_000 + 50 * 10_000;
    let round = 2_000 * 40_000 + 50 * 20_000;
    for (mut calls, expected) in [
        (answer("a0", read(), FinishReason::ToolCalls), own),
        (refused("a0", read(), Some("cyber"), false), round),
    ] {
        let NormalizedEvent::Control(ProviderControl::Finished { usage, .. }) =
            calls.last_mut().unwrap()
        else {
            panic!("a step ends with its usage")
        };
        *usage = broca_protocol::Usage {
            input_tokens: Some(100),
            cached_input_tokens: Some(900),
            cache_write_tokens: Some(1_000),
            cache_write_5m_tokens: Some(200),
            cache_write_1h_tokens: Some(800),
            output_tokens: Some(50),
            ..Default::default()
        };
        let steps = vec![attempted(calls, complete()), answered("a1")];
        let (_, _, asked) = spend(at(Standard), steps).await;
        assert_eq!(asked.last().unwrap(), &("step-2".to_owned(), expected));
    }
}

/// A refusal can come with a credit, for which the provider bills the fallback's prompt as a cache
/// read. Without one, the fallback pays for writing the whole prompt into its cache. Until a step
/// has written to the cache, the chat's own cache setting says for how long, and so at what price.
#[tokio::test]
async fn a_first_fallback_is_reserved_at_the_price_of_the_chats_cache_setting() {
    let refusal = || attempted(refused("a1", Vec::new(), Some("cyber"), false), complete());
    for (cache, write_price) in [
        (None, 25_000),
        (Some(CacheTtl::FiveMinutes), 25_000),
        (Some(CacheTtl::OneHour), 40_000),
    ] {
        for single in [false, true] {
            let mut case = at(Standard);
            (case.cache, case.single) = (cache, single);
            let (_, _, asked) = spend(case, vec![refusal(), answered("a2")]).await;
            let expected = 100 * write_price + 4_096 * 20_000;
            assert_eq!(
                asked[1],
                ("step-1:fallback-1".to_owned(), expected),
                "{cache:?} {single}"
            );
        }
    }

    let input = broca_protocol::Usage {
        input_tokens: Some(100),
        output_tokens: Some(50),
        ..Default::default()
    };
    let only_read = broca_protocol::Usage {
        cached_input_tokens: Some(900),
        ..input
    };
    let wrote_for_five_minutes = broca_protocol::Usage {
        cache_write_tokens: Some(900),
        cache_write_5m_tokens: Some(900),
        cache_write_1h_tokens: Some(0),
        ..input
    };
    for (reported, write_price) in [(only_read, 40_000), (wrote_for_five_minutes, 25_000)] {
        let content = vec![call("c1", "read", json!({"path": "a"}))];
        let mut calls = answer("a0", content, FinishReason::ToolCalls);
        let NormalizedEvent::Control(ProviderControl::Finished { usage, .. }) =
            calls.last_mut().unwrap()
        else {
            panic!("a step ends with its usage")
        };
        *usage = reported;
        let mut case = at(Standard);
        case.cache = Some(CacheTtl::OneHour);
        let steps = vec![attempted(calls, complete()), refusal(), answered("a2")];
        let (_, _, asked) = spend(case, steps).await;
        let expected = 100 * write_price + 50 * 20_000;
        assert_eq!(
            asked.last().unwrap(),
            &("step-2:fallback-1".to_owned(), expected),
            "{reported:?}"
        );
    }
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

/// Without a spending service nothing is billed against a limit, so a fallback needs no price: a
/// refused step still goes to it. With one, the same fallbacks can't be reserved and stay out.
#[tokio::test]
async fn without_a_spending_service_an_unpriced_fallback_is_still_sent() {
    for level in [Standard, Fast] {
        for absent in [true, false] {
            let mut case = at(level);
            case.absent = absent;
            case.unpriced = vec![FIRST, SECOND];
            let (source, retries, _) = spend(case, vec![refusal(), answered("a1")]).await;
            if absent {
                assert_eq!(retries.len(), 1, "{level:?}");
                assert_eq!(retries[0].model, FIRST);
            } else {
                assert!(retries.is_empty(), "{level:?}");
                assert_refusal_stands(&source);
            }
        }
    }
}

/// A restart after a fallback was sent, but before the step ended, sends the step to the run's
/// own model again. When that is refused again, the next fallback send is the step's second: it
/// must not reserve under the id the first one used.
#[tokio::test]
async fn after_a_restart_the_next_fallback_send_counts_on() {
    let rejected = attempted(rejected(400, &wrong_model_body()), complete());
    let (source, _, _) = spend(at(Fast), vec![refusal(), rejected, answered("a1")]).await;
    let position = |wanted: fn(&Record) -> bool| {
        let at = source.records.iter().position(wanted).unwrap();
        *source.batch_ends.iter().find(|end| **end > at).unwrap()
    };
    let refused = position(|record| matches!(record, Record::StepRefused(_)));
    let sent = position(|record| {
        matches!(record, Record::Attempt(attempt) if attempt.telemetry.as_ref()
            .is_some_and(|telemetry| !telemetry.parse()["routed_model"].is_null()))
    });
    assert!(
        refused < sent,
        "the refusal is durable before the fallback is sent"
    );
    for (cut, next) in [(refused, "step-1:fallback-1"), (sent, "step-1:fallback-2")] {
        let steps = vec![refusal(), answered("a2")];
        let (_, retries, asked) = spend_from(at(Fast), Some(source.cut(cut)), steps).await;
        assert_eq!(retries.len(), 1, "{next}");
        let ids: Vec<_> = asked.iter().map(|(id, _)| id.as_str()).collect();
        assert_eq!(ids, ["step-1", next]);
    }
}

/// A lost price keeps the request paused. Once it has a price again, the
/// frozen route must still be usable before asking for money or sending.
#[tokio::test]
async fn a_waiting_run_ends_once_its_level_is_gone_for_good() {
    let mut case = at(Fast);
    case.refuses = Some("step-1");
    let (paused, _, _) = spend(case, vec![answered("unused")]).await;
    assert_eq!(named(&paused.outcome.records, "Pause").len(), 1);
    assert!(paused.outcome.requests.is_empty());
    for not_loaded in [false, true] {
        let mut case = at(Fast);
        case.unpriced = vec!["m"];
        case.gone = vec!["m"];
        case.not_loaded = not_loaded;
        let start = paused.cut(paused.records.len());
        let (source, _, asked) = spend_from(case, Some(start), vec![answered("unused")]).await;
        assert!(source.outcome.requests.is_empty(), "nothing is sent");
        assert!(asked.is_empty(), "nothing is reserved: {asked:?}");
        assert!(source
            .records
            .iter()
            .all(|r| !matches!(r, Record::RunEnd(_) | Record::Resumed(_))));
        let mut priced = at(Fast);
        priced.gone = vec!["m"];
        priced.not_loaded = not_loaded;
        let start = source.cut(source.records.len());
        let (source, _, asked) = spend_from(priced, Some(start), vec![answered("unused")]).await;
        assert!(
            source.outcome.requests.is_empty(),
            "no request on a lost route"
        );
        assert!(
            asked.is_empty(),
            "no reservation on a lost route: {asked:?}"
        );
        let end = source.records.iter().find_map(|record| match record {
            Record::RunEnd(end) => Some(end.error.as_ref().expect("the end has a reason").parse()),
            _ => None,
        });
        if not_loaded {
            assert!(end.is_none(), "the run waits on: {end:?}");
        } else {
            let end = end.expect("the run ends");
            assert_eq!(end["provider_code"], "service_tier_unavailable");
            assert_eq!(end["class"], "permanent");
        }
    }
    let start = paused.cut(paused.records.len());
    let (source, _, asked) = spend_from(at(Fast), Some(start), vec![answered("available")]).await;
    assert_eq!(asked.len(), 1);
    assert_eq!(asked[0].0, "step-1");
    assert!(asked[0].1 > 0);
    assert_eq!(source.outcome.requests.len(), 1);
}

/// A run waits at a spending limit in the middle of a refusal round. Its next step can still go
/// to the round's model or back to its own, so the check at a wake reserves for the dearer.
#[tokio::test]
async fn a_wake_during_a_round_reserves_for_the_dearer_model() {
    for level in [Standard, Fast] {
        let calls = answer(
            "a1",
            vec![call("c1", "read", json!({"path": "a"}))],
            FinishReason::ToolCalls,
        );
        let mut case = at(level);
        case.refuses = Some("step-2");
        let steps = vec![refusal(), attempted(calls, complete())];
        let (paused, _, asked) = spend(case, steps).await;
        assert_eq!(named(&paused.outcome.records, "Pause").len(), 1);
        // Priced live for the round's model, at twice what the run's own model charges.
        let (id, on_the_fallback) = asked.last().unwrap().clone();
        assert_eq!(id, "step-2");
        assert!(on_the_fallback > 0);
        for (own_price, expected) in [(10.0, on_the_fallback), (40.0, 2 * on_the_fallback)] {
            let mut case = at(level);
            case.own_price = Some(own_price);
            let start = paused.cut(paused.records.len());
            let (source, _, asked) = spend_from(case, Some(start), vec![answered("a2")]).await;
            assert_eq!(
                asked,
                [("step-2".to_owned(), expected)],
                "{level:?} {own_price}"
            );
            assert_eq!(source.outcome.requests.len(), 1);
        }
    }
}

/// A tool result is waiting for the first request to the fallback. The original model
/// read a cached prompt; the fallback has to pay to write the same prompt.
#[tokio::test]
async fn a_paused_fallback_waits_for_its_write_price_not_the_original_models() {
    let read = vec![call("c1", "read", json!({"path":"a"}))];
    let mut calls = refused("a0", read, Some("cyber"), false);
    let NormalizedEvent::Control(ProviderControl::Finished { usage, .. }) =
        calls.last_mut().unwrap()
    else {
        panic!("a step ends with its usage");
    };
    *usage = broca_protocol::Usage {
        cached_input_tokens: Some(900),
        output_tokens: Some(50),
        ..Default::default()
    };
    let mut first = at(Standard);
    first.refuses = Some("step-2");
    let (paused, _, asked) = spend(first, vec![attempted(calls, complete())]).await;
    let quoted = ("step-2".to_owned(), 900 * 25_000 + 50 * 20_000);
    assert_eq!(asked.last(), Some(&quoted));
    assert_eq!(named(&paused.outcome.records, "Pause").len(), 1);
    for missing in [None, Some("m"), Some(FIRST)] {
        let mut case = at(Standard);
        case.missing_write = missing;
        let start = paused.cut(paused.records.len());
        let (source, _, asked) = spend_from(case, Some(start), vec![answered("a2")]).await;
        if missing == Some(FIRST) {
            assert!(
                asked.is_empty(),
                "the fallback lost its write price: {asked:?}"
            );
            assert!(source.outcome.requests.is_empty());
        } else {
            assert_eq!(asked.as_slice(), std::slice::from_ref(&quoted));
            assert_eq!(source.outcome.requests.len(), 1);
            assert_eq!(routed(&source.outcome.requests[0])["routed"], "Fallback");
        }
    }
}

/// A run with a single fallback and no plan, whose level is gone or not.
fn single_fallback(gone: bool) -> Case {
    let mut case = at(Fast);
    case.single = true;
    case.gone = if gone { vec![FIRST] } else { Vec::new() };
    case
}

fn read_a_file(id: &str, reason: FinishReason) -> Vec<NormalizedEvent> {
    let content = vec![call("c1", "read", json!({"path": "a"}))];
    attempted(answer(id, content, reason), complete())
}

/// The run's own model refuses after a tool call. The next request answers the tool's result
/// either way: at the fallback, which starts a round, or, once its level is gone, at the run's
/// own model with no round.
#[tokio::test]
async fn a_single_fallback_that_is_gone_starts_no_round() {
    for gone in [false, true] {
        let steps = vec![
            read_a_file("a0", FinishReason::ContentFilter),
            answered("a1"),
        ];
        let (source, _, _) = spend(single_fallback(gone), steps).await;
        assert_eq!(source.outcome.requests.len(), 2);
        let next = if gone { "Source" } else { "Fallback" };
        assert_eq!(routed(&source.outcome.requests[1])["routed"], next);
        let rounds = step_fallbacks(&source.outcome.records);
        assert!(
            (rounds.iter()).all(|step| step.get("refusal_fallback").is_some() != gone),
            "{rounds:?}"
        );
    }
}

/// A single fallback's level goes away while its round runs: the next step goes back to the
/// run's own model.
#[tokio::test]
async fn a_running_round_leaves_a_single_fallback_that_is_gone() {
    for gone in [false, true] {
        let mut case = single_fallback(gone);
        case.gone_later = true;
        let steps = vec![
            refusal(),
            read_a_file("a1", FinishReason::ToolCalls),
            answered("a2"),
        ];
        let (source, _, asked) = spend(case, steps).await;
        let routes: Vec<_> = (source.outcome.requests.iter())
            .map(|request| routed(request)["routed"].clone())
            .collect();
        let last = if gone { "Source" } else { "Fallback" };
        assert_eq!(routes, ["Source", "Fallback", last]);
        let ids: Vec<_> = asked.iter().map(|(id, _)| id.as_str()).collect();
        assert_eq!(ids, ["step-1", "step-1:fallback-1", "step-2"]);
    }
}

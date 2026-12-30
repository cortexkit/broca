//! A `client`-mode episode's refusal handling. These tests run the run loop alone rather than
//! comparing two implementations, since only this loop has a client mode. The provider's plan,
//! the retries it is asked for and the target each step goes to come from [`CLIENT`].

use super::*;
use broca_core::refusal_fallback::{ClientPlan, ClientTarget};

#[path = "client_fallback/spending.rs"]
pub(super) mod spending;

tokio::task_local! {
    /// A real frozen render config for the run, carrying its client plan, for the tests that
    /// rebuild a recorded request from the session's records.
    static FROZEN: Value;
}

pub(super) fn frozen_blob() -> Option<Value> {
    FROZEN.try_with(Clone::clone).ok()
}

const FIRST: &str = "claude-opus-4-8";
const SECOND: &str = "claude-opus-5";
const CREDIT: &str = "fct_scripted_credit_9f2c";

/// One retry the loop asked the provider for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Retried {
    pub model: String,
    pub credited: bool,
    pub prefill: Option<usize>,
    pub folded: bool,
    pub input_tokens: u64,
}

#[derive(Clone)]
pub(super) struct ClientScript {
    plan: ClientPlan,
    /// Targets the provider can't send a retry to, as when the request doesn't fit them.
    unsendable: Vec<String>,
    retries: Arc<Mutex<Vec<Retried>>>,
    target: Arc<Mutex<Option<String>>>,
    /// Set, the episode froze no plan, as under another mode.
    plan_off: Arc<std::sync::atomic::AtomicBool>,
    /// Set, the provider renders for a wire family without signed reasoning (an OpenAI route).
    unsigned: Arc<std::sync::atomic::AtomicBool>,
    /// The cache lifetime the provider says each request sent.
    sent_ttl: Option<u64>,
    /// Set, the provider reports its attempts, as a live transport does.
    reports_attempts: Arc<std::sync::atomic::AtomicBool>,
}

tokio::task_local! {
    static CLIENT: ClientScript;
}

pub(super) fn plan() -> Option<ClientPlan> {
    CLIENT
        .try_with(|script| {
            (!script.plan_off.load(std::sync::atomic::Ordering::SeqCst))
                .then(|| script.plan.clone())
        })
        .ok()
        .flatten()
}

/// Whether the provider renders for Anthropic Messages, whose thinking is bound to what precedes
/// it: under a client script, unless it says otherwise.
pub(super) fn signed_reasoning() -> bool {
    CLIENT
        .try_with(|script| !script.unsigned.load(std::sync::atomic::Ordering::SeqCst))
        .unwrap_or(false)
}

pub(super) fn sent_ttl() -> Option<u64> {
    CLIENT.try_with(|script| script.sent_ttl).ok().flatten()
}

pub(super) fn set_target(model: Option<&str>) {
    let _ = CLIENT.try_with(|script| *script.target.lock().unwrap() = model.map(str::to_owned));
}

pub(super) fn target() -> Option<String> {
    CLIENT
        .try_with(|script| script.target.lock().unwrap().clone())
        .ok()
        .flatten()
}

/// Whether the provider can send `retry`, without asking it to.
pub(super) fn retry_ready(retry: &broca_core::provider::CreditedRetry) -> bool {
    CLIENT
        .try_with(|script| !script.unsendable.contains(&retry.model))
        .unwrap_or(false)
}

/// Records `retry` and answers whether the provider sends it.
pub(super) fn retry_sent(retry: &broca_core::provider::CreditedRetry) -> bool {
    CLIENT
        .try_with(|script| {
            script.retries.lock().unwrap().push(Retried {
                model: retry.model.clone(),
                credited: retry.credit.is_some(),
                prefill: retry.prefill.as_ref().map(Vec::len),
                folded: retry.folded,
                input_tokens: retry.input_tokens,
            });
            !script.unsendable.contains(&retry.model)
        })
        .unwrap_or(false)
}

fn script(unsendable: &[&str]) -> ClientScript {
    let target = |model: &str| ClientTarget {
        model: ModelHandle::new("anthropic", model),
        context_limit: Some(200_000),
    };
    ClientScript {
        plan: ClientPlan {
            routes: vec![
                ("bio".into(), vec![FIRST.into(), SECOND.into()]),
                ("cyber".into(), vec![FIRST.into(), SECOND.into()]),
            ],
            targets: vec![target(FIRST), target(SECOND)],
        },
        unsendable: unsendable.iter().map(|model| (*model).to_owned()).collect(),
        retries: Default::default(),
        target: Default::default(),
        plan_off: Default::default(),
        unsigned: Default::default(),
        sent_ttl: None,
        reports_attempts: Default::default(),
    }
}

/// Whether the client fallback tests' provider reports its attempts.
pub(super) fn reports_attempts() -> bool {
    CLIENT
        .try_with(|script| {
            script
                .reports_attempts
                .load(std::sync::atomic::Ordering::SeqCst)
        })
        .unwrap_or(false)
}

/// The run's own model refusing a step: `content` streamed before the refusal, which names
/// `category` and carries a credit (with Anthropic's claim that the answer can be continued)
/// when `credit` is set.
fn refused(
    id: &str,
    content: Vec<ContentBlock>,
    category: Option<&str>,
    credit: bool,
) -> Vec<NormalizedEvent> {
    let mut events = answer(id, content, FinishReason::ContentFilter);
    let refusal = broca_protocol::provider::RefusalStop {
        category: category.map(str::to_owned),
        prefill_claim: credit,
        credit: credit.then(|| broca_protocol::provider::FallbackCredit::new(CREDIT.into())),
        unheld_content: false,
    };
    events.insert(
        1,
        NormalizedEvent::Control(ProviderControl::RefusalDetails { refusal }),
    );
    events
}

fn rejected(status: u16, message: &str) -> Vec<NormalizedEvent> {
    vec![NormalizedEvent::Control(ProviderControl::Error {
        error: serde_json::from_value(json!({
            "class": "permanent",
            "message": message,
            "status": status,
        }))
        .expect("a provider error decodes"),
        retries_used: 0,
    })]
}

/// The message of Anthropic's 400 rejecting a credit as not valid for the target's model, as the
/// transport words an HTTP error: the status, then the body.
fn wrong_model_body() -> String {
    format!(
        "400: {}",
        json!({"type": "error", "error": {"type": "invalid_request_error",
            "message": "fallback_credit_token: is not valid for model claude-opus-4-8"}})
    )
}

fn scenario(steps: Vec<Vec<NormalizedEvent>>) -> Scenario {
    Scenario {
        input: vec![user("read a")],
        tools: vec![tool("read", ExecutionMode::Parallel)],
        manifest: None,
        stop_when: Vec::new(),
        steps,
    }
}

/// Runs `steps` under a client plan, returning what the loop did and the retries it asked for.
async fn run(unsendable: &[&str], steps: Vec<Vec<NormalizedEvent>>) -> (Source, Vec<Retried>) {
    let script = script(unsendable);
    let retries = Arc::clone(&script.retries);
    let source = CLIENT
        .scope(script, async {
            Box::pin(new_source(&scenario(steps.clone()), None, steps)).await
        })
        .await;
    let retries = retries.lock().unwrap().clone();
    (source, retries)
}

fn named<'a>(records: &'a [Value], name: &str) -> Vec<&'a Value> {
    records
        .iter()
        .filter_map(|record| record.get(name))
        .collect()
}

/// Each step end's fallback facts, in order, as objects.
fn step_fallbacks(records: &[Value]) -> Vec<Value> {
    named(records, "StepEnd")
        .into_iter()
        .map(|end| match &end["fallback"] {
            Value::String(text) => serde_json::from_str(text).expect("fallback facts are JSON"),
            other => other.clone(),
        })
        .collect()
}

fn routed(request: &CallOptions) -> Value {
    (*request.provider_options).clone()
}

/// A routed refusal with nothing streamed is retried in the same request on the category's
/// first target, with the refusal's credit. The target's answer is the step's, the refused
/// attempt's record is marked credited, and a round on the target starts with nine responses
/// left, so the next step goes there.
#[tokio::test]
async fn a_routed_refusal_is_retried_on_the_first_target_and_starts_a_round() {
    let (source, retries) = run(
        &[],
        vec![
            refused("a0", Vec::new(), Some("cyber"), true),
            answer(
                "a1",
                vec![call("c1", "read", json!({"path": "a"}))],
                FinishReason::ToolCalls,
            ),
            text_step("a2", "done"),
        ],
    )
    .await;
    let records = &source.outcome.records;
    assert_eq!(
        retries,
        vec![Retried {
            model: FIRST.into(),
            credited: true,
            prefill: None,
            folded: false,
            input_tokens: 100,
        }]
    );
    let refusals = named(records, "StepRefused");
    assert_eq!(refusals.len(), 1);
    assert_eq!(refusals[0]["category"], "cyber");
    assert_eq!(refusals[0]["credited"], true);
    let fallbacks = step_fallbacks(records);
    assert_eq!(fallbacks[0]["route"]["model"]["model_id"], FIRST);
    assert_eq!(fallbacks[0]["route"]["reason"], "refusal");
    let schedule = &fallbacks[0]["refusal_fallback"];
    assert_eq!(
        schedule["phase"],
        json!({"kind": "fallback", "remaining": 9})
    );
    assert_eq!(schedule["category"], "cyber");
    assert_eq!(schedule["fallback"]["model_id"], FIRST);
    assert_eq!(
        schedule["round_view"], 0,
        "the round records the view its step was sent with"
    );
    // The tool step answered the retry; the step after it is a round step on the target.
    let requests = &source.outcome.requests;
    assert_eq!(
        requests.len(),
        3,
        "the source step, its retry, and the round step"
    );
    assert_eq!(
        routed(&requests[2]),
        json!({"routed": "Fallback", "target": FIRST})
    );
    assert_eq!(
        fallbacks[1]["refusal_fallback"]["phase"],
        json!({"kind": "fallback", "remaining": 8})
    );
    let text = serde_json::to_string(records).unwrap();
    assert!(!text.contains(CREDIT), "no record holds the credit");
}

/// A refusal of a category the plan doesn't route, or of none, stands for its step: no retry,
/// no refusal record, no round.
#[tokio::test]
async fn a_refusal_of_an_unrouted_category_stands() {
    for category in [Some("other"), None] {
        let (source, retries) = run(
            &[],
            vec![
                refused("a0", Vec::new(), category, true),
                text_step("a1", "unused"),
            ],
        )
        .await;
        assert!(retries.is_empty(), "{category:?}");
        let records = &source.outcome.records;
        assert!(named(records, "StepRefused").is_empty(), "{category:?}");
        assert_eq!(source.outcome.requests.len(), 1, "{category:?}");
        assert!(step_fallbacks(records)[0].get("route").is_none());
    }
}

/// A target that rejects the credit as not valid for its model passes the retry on to the next
/// target; a target the provider can't send the request to is passed over.
#[tokio::test]
async fn a_wrong_model_rejection_or_an_unsendable_target_moves_to_the_next() {
    let (source, retries) = run(
        &[],
        vec![
            refused("a0", Vec::new(), Some("bio"), true),
            rejected(400, &wrong_model_body()),
            text_step("a1", "served"),
        ],
    )
    .await;
    assert_eq!(
        retries.iter().map(|r| r.model.as_str()).collect::<Vec<_>>(),
        [FIRST, SECOND]
    );
    let fallbacks = step_fallbacks(&source.outcome.records);
    assert_eq!(fallbacks[0]["route"]["model"]["model_id"], SECOND);

    // The provider is asked whether it can send the retry before anything is sent or made
    // durable, so the target it can't send to is never asked to send.
    let (source, retries) = run(
        &[FIRST],
        vec![
            refused("a0", Vec::new(), Some("bio"), true),
            text_step("a1", "served"),
        ],
    )
    .await;
    assert_eq!(
        retries.iter().map(|r| r.model.as_str()).collect::<Vec<_>>(),
        [SECOND]
    );
    let fallbacks = step_fallbacks(&source.outcome.records);
    assert_eq!(fallbacks[0]["route"]["model"]["model_id"], SECOND);
}

/// Any other rejection of the retry, or a retry refused too, leaves the refusal standing for its
/// step, with no uncredited resend and no round.
#[tokio::test]
async fn a_rejected_or_refused_retry_leaves_the_refusal_standing() {
    for answer in [
        rejected(400, "fallback_credit_token: expired"),
        rejected(429, "rate limited"),
        refused("r1", Vec::new(), Some("bio"), false),
    ] {
        let (source, retries) = run(
            &[],
            vec![refused("a0", Vec::new(), Some("bio"), true), answer],
        )
        .await;
        assert_eq!(retries.len(), 1);
        let records = &source.outcome.records;
        // The refusal's record was made durable before the retry was sent, marked so replay
        // arms nothing from it.
        let refusals = named(records, "StepRefused");
        assert!(!refusals.is_empty());
        assert!(refusals.iter().all(|refused| refused["credited"] == true));
        let fallbacks = step_fallbacks(records);
        assert!(fallbacks[0].get("route").is_none());
        assert!(fallbacks[0].get("refusal_fallback").is_none());
        let assistant = named(records, "Assistant");
        assert_eq!(assistant.len(), 1, "the refused answer commits");
        // The retry was sent, so the step counts it.
        let ends = named(records, "StepEnd");
        assert_eq!(ends[0]["retries_used"], 1, "{ends:?}");
    }
}

/// A provider that reports its attempts says which retries were sent: one that failed before its
/// request left (no attempt) isn't counted in the standing step's retries, one that was sent and
/// rejected is.
#[tokio::test]
async fn only_a_sent_retry_counts_in_the_standing_steps_retries() {
    for (retry, counted) in [
        (rejected(500, "the request didn't render"), 0),
        (
            attempted(
                rejected(429, "429: rate limited"),
                vec![attempt(0, 429, "http_error")],
            ),
            1,
        ),
    ] {
        let script = script(&[]);
        script
            .reports_attempts
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let source = CLIENT
            .scope(script, async {
                let steps = vec![
                    attempted(refused("a0", Vec::new(), Some("bio"), true), complete()),
                    retry,
                ];
                Box::pin(new_source(&scenario(steps.clone()), None, steps)).await
            })
            .await;
        let ends = named(&source.outcome.records, "StepEnd");
        assert_eq!(ends[0]["retries_used"], counted, "{ends:?}");
    }
}

/// A response whose error code reads like the provider's own "never sent" answer is still an
/// answer to a request that was sent: the retry ends there and the refusal stands; the next
/// target is never tried.
#[tokio::test]
async fn a_response_naming_the_unsent_code_still_ends_the_retry() {
    let mut sentinel = rejected(400, "refusal_retry_not_sent");
    if let NormalizedEvent::Control(ProviderControl::Error { error, .. }) = &mut sentinel[0] {
        error.provider_code = Some("refusal_retry_not_sent".into());
    }
    let (source, retries) = run(
        &[],
        vec![
            refused("a0", Vec::new(), Some("bio"), true),
            sentinel,
            text_step("a1", "served by the next target"),
        ],
    )
    .await;
    assert_eq!(retries.len(), 1, "{retries:?}");
    let assistant = named(&source.outcome.records, "Assistant");
    assert_eq!(assistant.len(), 1, "the refused answer commits");
}

/// Once the refused answer has streamed, a retry can only continue it: with the credit and the
/// claim it does, appending the streamed blocks, and the answer reads as one. Without them the
/// refusal stands and the round starts with the next request, on the first target.
#[tokio::test]
async fn a_streamed_refusal_is_continued_with_a_claim_or_defers_the_round() {
    let streamed = || {
        vec![ContentBlock::Text {
            text: "Here is the first part".into(),
        }]
    };
    let (source, retries) = run(
        &[],
        vec![
            refused("a0", streamed(), Some("cyber"), true),
            text_step("a1", " and the rest."),
        ],
    )
    .await;
    assert_eq!(retries[0].prefill, Some(1));
    assert!(retries[0].credited);
    let records = &source.outcome.records;
    let assistant = named(records, "Assistant");
    let text = serde_json::to_string(&assistant[0]).unwrap();
    assert!(text.contains("Here is the first part") && text.contains(" and the rest."));
    assert_eq!(named(records, "StepRefused")[0]["discarded_blocks"], 0);

    let (source, retries) = run(
        &[],
        vec![
            refused("a0", streamed(), Some("cyber"), false),
            text_step("a1", "round step"),
        ],
    )
    .await;
    assert!(retries.is_empty());
    let records = &source.outcome.records;
    assert!(named(records, "StepRefused").is_empty());
    let fallbacks = step_fallbacks(records);
    let schedule = &fallbacks[0]["refusal_fallback"];
    assert_eq!(schedule["deferred"], true);
    assert_eq!(
        schedule["phase"],
        json!({"kind": "fallback", "remaining": 10})
    );
    assert_eq!(
        source.outcome.requests.len(),
        1,
        "the refusal ends the run's answer"
    );
}

/// A refusal after a tool call commits as a tool step, its call runs, and the round starts with
/// the next request: on the first target, with its full length.
#[tokio::test]
async fn a_refusal_after_a_tool_call_defers_the_round_to_the_next_request() {
    let (source, retries) = run(
        &[],
        vec![
            answer(
                "a0",
                vec![call("c1", "read", json!({"path": "a"}))],
                FinishReason::ContentFilter,
            )
            .into_iter()
            .enumerate()
            .flat_map(|(index, event)| {
                let details = NormalizedEvent::Control(ProviderControl::RefusalDetails {
                    refusal: broca_protocol::provider::RefusalStop {
                        category: Some("bio".into()),
                        prefill_claim: false,
                        credit: None,
                        unheld_content: false,
                    },
                });
                if index == 1 {
                    vec![details, event]
                } else {
                    vec![event]
                }
            })
            .collect(),
            text_step("a1", "done"),
        ],
    )
    .await;
    assert!(retries.is_empty());
    assert!(
        source.outcome.calls.iter().any(|call| call.contains("c1")),
        "the call runs: {:?}",
        source.outcome.calls
    );
    let requests = &source.outcome.requests;
    assert_eq!(
        routed(&requests[1]),
        json!({"routed": "Fallback", "target": FIRST})
    );
    let fallbacks = step_fallbacks(&source.outcome.records);
    assert_eq!(fallbacks[0]["refusal_fallback"]["deferred"], true);
    assert_eq!(
        fallbacks[1]["refusal_fallback"]["phase"],
        json!({"kind": "fallback", "remaining": 9})
    );
    assert_eq!(fallbacks[1]["refusal_fallback"]["deferred"], json!(null));
}

/// A crash between the refusal and its retry leaves nothing of the refusal durable, so the
/// resume sends the step to the run's own model again; a crash after the served retry's record
/// but before its step end resumes there too, because the credit died with the process.
#[tokio::test]
async fn a_crash_around_the_retry_resumes_the_step_on_the_runs_own_model() {
    let steps = vec![
        refused("a0", Vec::new(), Some("cyber"), true),
        text_step("a1", "served"),
    ];
    let script = script(&[]);
    CLIENT
        .scope(script, async {
            let source = Box::pin(new_source(&scenario(steps.clone()), None, steps.clone())).await;
            let refused_at = source
                .records
                .iter()
                .position(|record| matches!(record, Record::StepRefused(_)))
                .expect("a served retry writes the refusal");
            for &cut in source
                .batch_ends
                .iter()
                .filter(|&&end| end <= refused_at + 1)
            {
                if cut == 0
                    || !source.records[..cut]
                        .iter()
                        .any(|r| matches!(r, Record::StepStart(_)))
                {
                    continue;
                }
                let resumed = Box::pin(new_source(
                    &scenario(steps.clone()),
                    Some(source.cut(cut)),
                    vec![text_step("a2", "again")],
                ))
                .await;
                let first = resumed
                    .outcome
                    .requests
                    .first()
                    .unwrap_or_else(|| panic!("cut {cut}: the resume sends the step"));
                assert_ne!(
                    routed(first)["routed"],
                    "Fallback",
                    "cut {cut}: the step goes to the run's own model"
                );
            }
        })
        .await;
}

/// A crash during a round resumes the round's step on its serving model: the round is durable in
/// the step ends before it.
#[tokio::test]
async fn a_crash_during_a_round_resumes_on_the_serving_model() {
    let steps = vec![
        refused("a0", Vec::new(), Some("cyber"), true),
        answer(
            "a1",
            vec![call("c1", "read", json!({"path": "a"}))],
            FinishReason::ToolCalls,
        ),
        text_step("a2", "done"),
    ];
    CLIENT
        .scope(script(&[]), async {
            let source = Box::pin(new_source(&scenario(steps.clone()), None, steps.clone())).await;
            // The last step start is the round step after the tool step.
            let round_step = source
                .records
                .iter()
                .rposition(|record| matches!(record, Record::StepStart(_)))
                .unwrap();
            let cut = *source
                .batch_ends
                .iter()
                .find(|&&end| end > round_step)
                .expect("a batch ends after the round step starts");
            let resumed = Box::pin(new_source(
                &scenario(steps.clone()),
                Some(source.cut(cut)),
                vec![text_step("a3", "done again")],
            ))
            .await;
            let first = resumed
                .outcome
                .requests
                .first()
                .expect("the resume sends the step");
            assert_eq!(
                routed(first),
                json!({"routed": "Fallback", "target": FIRST})
            );
        })
        .await;
}

/// A clock file the session's runs read, starting at `now_ms`, with a way to move it.
struct TestClock {
    dir: std::path::PathBuf,
    clock: broca_core::Clock,
}

impl TestClock {
    fn new(now_ms: u64) -> Self {
        let dir = broca_test_support::scratch_root().join(format!(
            "client-fallback-clock-{}-{}",
            std::process::id(),
            rand_suffix()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let clock = Self {
            clock: {
                std::fs::write(dir.join("test-clock"), format!(r#"{{"now_ms":{now_ms}}}"#))
                    .unwrap();
                broca_core::Clock::for_state_root(&dir).unwrap()
            },
            dir,
        };
        clock
    }

    fn set(&self, now_ms: u64) {
        std::fs::write(
            self.dir.join("test-clock"),
            format!(r#"{{"now_ms":{now_ms}}}"#),
        )
        .unwrap();
        self.clock.refresh().unwrap();
        assert_eq!(self.clock.now_ms(), now_ms);
    }
}

/// Two runs of one session: a refusal served by a retry starts a round in the first, and the
/// second starts `idle_ms` later. A round idle past the five minutes its step asked for (it sent
/// no cache marker) sends the next step back to the run's own model; within them, the round goes
/// on.
async fn second_run_after(idle_ms: u64) -> Outcome {
    const NOW_MS: u64 = 1_800_000_000_000;
    let clock = TestClock::new(NOW_MS);
    let scenario = Scenario {
        input: Vec::new(),
        tools: vec![tool("read", ExecutionMode::Parallel)],
        manifest: None,
        stop_when: Vec::new(),
        steps: vec![
            refused("a0", Vec::new(), Some("cyber"), true),
            text_step("a1", "served"),
            text_step("a2", "second run"),
        ],
    };
    let set = |run: &str, _: &mut Admission| {
        if run == "r2" {
            clock.set(NOW_MS + idle_ms);
        }
    };
    let outcome = ACCOUNT_CLOCK
        .scope(
            clock.clock.clone(),
            CLIENT.scope(
                script(&[]),
                drive_runs(
                    scenario,
                    &[
                        ("r1", vec![user("first task")]),
                        ("r2", vec![user("second task")]),
                    ],
                    set,
                ),
            ),
        )
        .await;
    let _ = std::fs::remove_dir_all(&clock.dir);
    outcome
}

/// After a round ends, the request keep-warm keeps warm is still the one the round kept: a
/// refusal on the first request back keeps that prefix for the round it starts, rather than
/// losing it because the step before went to the round's model.
#[tokio::test]
async fn a_refusal_right_after_a_round_keeps_the_rounds_prefix() {
    const NOW_MS: u64 = 1_800_000_000_000;
    let clock = TestClock::new(NOW_MS);
    let scenario = Scenario {
        input: Vec::new(),
        tools: vec![tool("read", ExecutionMode::Parallel)],
        manifest: None,
        stop_when: Vec::new(),
        steps: vec![
            answer(
                "a9",
                vec![call("c0", "read", json!({"path": "z"}))],
                FinishReason::ToolCalls,
            ),
            refused("a0", Vec::new(), Some("cyber"), true),
            text_step("a1", "served"),
            refused("a2", Vec::new(), Some("cyber"), true),
            text_step("a3", "served again"),
        ],
    };
    let set = |run: &str, _: &mut Admission| {
        if run == "r2" {
            clock.set(NOW_MS + DEFAULT_IDLE_MS + 60_000);
        }
    };
    let outcome = ACCOUNT_CLOCK
        .scope(
            clock.clock.clone(),
            CLIENT.scope(
                script(&[]),
                drive_runs(
                    scenario,
                    &[
                        ("r1", vec![user("first task")]),
                        ("r2", vec![user("second task")]),
                    ],
                    set,
                ),
            ),
        )
        .await;
    let _ = std::fs::remove_dir_all(&clock.dir);
    let armed: Vec<Value> = step_fallbacks(&outcome.records)
        .into_iter()
        .filter(|fallback| !fallback["refusal_fallback"].is_null())
        .collect();
    assert_eq!(armed[0]["refusal_fallback"]["kept_prefix_messages"], 1);
    let last = &armed.last().unwrap()["refusal_fallback"];
    assert_eq!(last["category"], "cyber");
    assert_eq!(last["kept_prefix_messages"], 1, "{armed:?}");
}

#[tokio::test]
async fn an_idle_round_sends_the_next_step_back_to_the_runs_own_model() {
    let idle = second_run_after(DEFAULT_IDLE_MS + 1).await;
    let last = idle.requests.last().unwrap();
    assert_eq!(routed(last)["routed"], "Source");
    let fallbacks = step_fallbacks(&idle.records);
    assert_eq!(
        fallbacks.last().unwrap()["refusal_fallback"]["phase"],
        json!({"kind": "probe", "clean": 1}),
        "the round ended before the step, which then counted as a clean response"
    );

    let live = second_run_after(DEFAULT_IDLE_MS).await;
    let last = live.requests.last().unwrap();
    assert_eq!(routed(last), json!({"routed": "Fallback", "target": FIRST}));
}

const DEFAULT_IDLE_MS: u64 = broca_core::refusal_fallback::DEFAULT_IDLE_TTL_MS;

/// The plan of [`script`], with targets whose window a request of the scripted usage (100
/// tokens) no longer fits.
fn narrow_script() -> ClientScript {
    let mut script = script(&[]);
    for target in &mut script.plan.targets {
        target.context_limit = Some(50);
    }
    script
}

/// An accepted answer of the run's own model, then a refusal whose served retry calls a tool; the
/// round then can't take the next request, which goes back to the run's own model.
fn back_after_a_round() -> Vec<Vec<NormalizedEvent>> {
    vec![
        answer(
            "a9",
            vec![call("c0", "read", json!({"path": "z"}))],
            FinishReason::ToolCalls,
        ),
        refused("a0", Vec::new(), Some("cyber"), true),
        answer(
            "a1",
            vec![call("c1", "read", json!({"path": "a"}))],
            FinishReason::ToolCalls,
        ),
        text_step("a2", "done"),
    ]
}

fn markers(request: &CallOptions) -> Vec<(usize, u32)> {
    request
        .declared_markers
        .iter()
        .map(|marker| (marker.message_index, marker.rank))
        .collect()
}

/// A round keeps the prefix keep-warm keeps warm: the last request the run's own model answered
/// with an accepted answer, which ends where that answer begins, not the refused request. The
/// first request back after the round, which extends it, marks it for the cache so the run's own
/// model reads it again, and the step that answers clears it.
#[tokio::test]
async fn the_first_request_back_marks_the_kept_prefix_for_the_cache() {
    let steps = back_after_a_round();
    let source = CLIENT
        .scope(narrow_script(), async {
            Box::pin(new_source(&scenario(steps.clone()), None, steps.clone())).await
        })
        .await;
    let requests = &source.outcome.requests;
    assert_eq!(requests.len(), 4);
    assert_eq!(
        routed(&requests[3])["routed"],
        "Source",
        "the round ended on the window"
    );
    assert_eq!(
        markers(&requests[3]),
        [(0, 0)],
        "the one-message prefix the accepted answer followed, not the refused request's three"
    );
    assert!(markers(&requests[1]).is_empty());
    let fallbacks = step_fallbacks(&source.outcome.records);
    let armed = fallbacks
        .iter()
        .find(|fallback| !fallback["refusal_fallback"].is_null())
        .expect("the served retry's step armed the round");
    assert_eq!(armed["refusal_fallback"]["kept_prefix_messages"], 1);
    let last = &fallbacks.last().unwrap()["refusal_fallback"];
    assert_eq!(last["phase"], json!({"kind": "probe", "clean": 1}));
    assert!(last.get("kept_prefix_messages").is_none());
}

/// A crash on the first request back resumes it with the same marker: the kept prefix is cleared
/// only by the step end that answers it.
#[tokio::test]
async fn a_crash_on_the_first_request_back_resumes_it_with_the_marker() {
    let steps = back_after_a_round();
    CLIENT
        .scope(narrow_script(), async {
            let source = Box::pin(new_source(&scenario(steps.clone()), None, steps.clone())).await;
            let back = source
                .records
                .iter()
                .rposition(|record| matches!(record, Record::StepStart(_)))
                .unwrap();
            let cut = *source
                .batch_ends
                .iter()
                .find(|&&end| end > back)
                .expect("a batch ends after the step back starts");
            let resumed = Box::pin(new_source(
                &scenario(steps.clone()),
                Some(source.cut(cut)),
                vec![text_step("a3", "done again")],
            ))
            .await;
            let first = resumed
                .outcome
                .requests
                .first()
                .expect("the step is sent again");
            assert_eq!(routed(first)["routed"], "Source");
            assert_eq!(markers(first), [(0, 0)]);
        })
        .await;
}

fn signed(signature: &str) -> ContentBlock {
    ContentBlock::Reasoning {
        text: format!("{signature} thought").into(),
        signature: Some(signature.into()),
    }
}

fn round_with_tool_result(continued: bool) -> Vec<Vec<NormalizedEvent>> {
    let prefill = if continued {
        vec![signed("own")]
    } else {
        Vec::new()
    };
    vec![
        refused("a0", prefill, Some("cyber"), true),
        answer(
            "a1",
            vec![signed("fallback"), call("c1", "read", json!({"path": "a"}))],
            FinishReason::ToolCalls,
        ),
    ]
}

fn assert_tool_answer_sent_to_source(request: &CallOptions) {
    assert_eq!(routed(request)["routed"], "Source");
    let assistant = request
        .prompt
        .iter()
        .rfind(|message| message.role == Role::Assistant)
        .unwrap();
    assert_eq!(
        assistant.content,
        [signed("own"), call("c1", "read", json!({"path": "a"}))]
    );
}

#[tokio::test]
async fn mixed_round_step_probes_the_own_model_after_tool_results() {
    let mut steps = round_with_tool_result(true);
    steps.push(text_step("a2", "done"));
    let (source, retries) = run(&[], steps).await;
    assert_eq!(retries.len(), 1);
    assert_eq!(retries[0].prefill, Some(1));
    assert_eq!(
        named(&source.outcome.records, "Assistant")[0]["fallback_reasoning"],
        json!([1])
    );
    let requests = &source.outcome.requests;
    assert_eq!(requests.len(), 3);
    assert_eq!(requests[2].prompt.last().unwrap().role, Role::Tool);
    assert_tool_answer_sent_to_source(&requests[2]);
    assert_eq!(
        step_fallbacks(&source.outcome.records)[1]["refusal_fallback"]["phase"],
        json!({"kind": "probe", "clean": 1})
    );
}

#[tokio::test]
async fn mixed_round_step_probes_the_own_model_on_a_new_run() {
    let mut steps = round_with_tool_result(true);
    // Leave the mixed assistant message and its results as the last answer of the first run.
    steps.push(rejected(400, "scripted failure"));
    steps.push(text_step("a2", "done"));
    let outcome = CLIENT
        .scope(
            script(&[]),
            drive_runs(
                scenario(steps),
                &[
                    ("r1", vec![user("first task")]),
                    ("r2", vec![user("new task")]),
                ],
                |_, _| {},
            ),
        )
        .await;
    assert_eq!(outcome.requests.len(), 4);
    let first = &outcome.requests[3];
    assert_eq!(
        first.prompt.last().unwrap().content,
        user("new task").content
    );
    assert_tool_answer_sent_to_source(first);
}

#[tokio::test]
async fn mixed_round_step_refused_on_the_own_model_can_retry() {
    let mut steps = round_with_tool_result(true);
    steps.push(refused("a2", Vec::new(), Some("cyber"), true));
    steps.push(text_step("a3", "served the probe"));
    let (source, retries) = run(&[], steps).await;
    assert_tool_answer_sent_to_source(&source.outcome.requests[2]);
    assert_eq!(retries.len(), 2);
    assert_eq!(retries[1].model, FIRST);
    assert!(retries[1].credited);
    assert_eq!(
        step_fallbacks(&source.outcome.records)[1]["route"]["reason"],
        "refusal"
    );
}

#[tokio::test]
async fn a_round_step_after_only_fallback_reasoning_keeps_its_target() {
    let mut steps = round_with_tool_result(false);
    steps.push(text_step("a2", "done"));
    let (source, _) = run(&[], steps).await;
    assert_eq!(
        named(&source.outcome.records, "Assistant")[0]["fallback_reasoning"],
        json!([0])
    );
    assert_eq!(
        routed(&source.outcome.requests[2]),
        json!({"routed": "Fallback", "target": FIRST})
    );
    assert_eq!(
        step_fallbacks(&source.outcome.records)[1]["refusal_fallback"]["phase"],
        json!({"kind": "fallback", "remaining": 8})
    );
}

#[tokio::test]
async fn a_round_step_after_only_own_reasoning_probes_the_own_model() {
    let (source, retries) = run(
        &[],
        vec![
            refused(
                "a0",
                vec![signed("own"), call("c1", "read", json!({"path": "a"}))],
                Some("cyber"),
                false,
            ),
            text_step("a1", "done"),
        ],
    )
    .await;
    assert!(retries.is_empty());
    assert_eq!(
        step_fallbacks(&source.outcome.records)[0]["refusal_fallback"]["deferred"],
        true
    );
    assert_tool_answer_sent_to_source(&source.outcome.requests[1]);
}

#[tokio::test]
async fn mixed_round_step_resumes_with_the_same_request_bytes() {
    let frozen = planned_frozen();
    let mut steps = round_with_tool_result(true);
    steps.push(text_step("a2", "done"));
    let steps: Vec<_> = steps
        .into_iter()
        .map(|step| attempted(step, complete()))
        .collect();
    FROZEN
        .scope(
            serde_json::to_value(&frozen).unwrap(),
            CLIENT.scope(script(&[]), async {
                let scenario = scenario(steps.clone());
                let source = Box::pin(new_source(&scenario, None, steps)).await;
                let start = source
                    .records
                    .iter()
                    .rposition(|record| matches!(record, Record::StepStart(_)))
                    .unwrap();
                // A crash after routing but before the send leaves the step start and no attempt.
                let cut = *source.batch_ends.iter().find(|&&end| end > start).unwrap();
                let resumed = Box::pin(new_source(
                    &scenario,
                    Some(source.cut(cut)),
                    vec![attempted(text_step("a3", "resumed"), complete())],
                ))
                .await;
                let original = source.outcome.requests.last().unwrap();
                let first = resumed.outcome.requests.first().unwrap();
                assert_tool_answer_sent_to_source(original);
                assert_tool_answer_sent_to_source(first);
                assert_eq!(rendered(&frozen, first), rendered(&frozen, original));
                let attempt = resumed
                    .records
                    .iter()
                    .rev()
                    .find_map(|record| match record {
                        Record::Attempt(attempt) => Some(attempt),
                        _ => None,
                    })
                    .unwrap();
                assert_eq!(attempt.removed_reasoning.len(), 1);
                assert_eq!(attempt.removed_reasoning[0].part, 1);
                let rebuilt = rebuilt_last(&resumed).await;
                assert!(rebuilt.route.is_none());
                assert_eq!(
                    rendered(&frozen, &rebuilt.opts),
                    rendered(&frozen, original)
                );
            }),
        )
        .await;
}

/// Reasoning the target wrote is marked on the committed answer, and the request back to the
/// run's own model leaves it out where the own model's reasoning comes first in the turn; the
/// own model's reasoning and every other block stay.
#[tokio::test]
async fn the_request_back_leaves_out_the_targets_thinking_after_the_own_models() {
    let (marked, _) = request_back(false).await;
    assert_eq!(marked.len(), 3, "{marked:?}");
}

/// The same session with its route moved to another wire family (an OpenAI route, whose
/// reasoning isn't bound to what precedes it) sends the answer with every block, byte for byte
/// the request it sends with the marks gone.
#[tokio::test]
async fn a_request_for_another_wire_family_keeps_the_fallback_thinking() {
    let (with_marks, unmarked) = request_back(true).await;
    assert_eq!(with_marks, unmarked);
    assert_eq!(with_marks.len(), 4, "{with_marks:?}");
}

/// The answer a client round's continued retry joined, as the request back to the run's own
/// model sends it (rendered for another wire family when `unsigned`), and the same answer as a
/// session without the marks sends it.
async fn request_back(unsigned: bool) -> (Vec<ContentBlock>, Vec<ContentBlock>) {
    let signed = |signature: &str| ContentBlock::Reasoning {
        text: format!("{signature} thought").into(),
        signature: Some(signature.into()),
    };
    let part = ContentBlock::Text {
        text: "Part one".into(),
    };
    let read = call("c1", "read", json!({"path": "a"}));
    let steps = vec![
        refused("a0", vec![signed("own"), part.clone()], Some("cyber"), true),
        answer(
            "a1",
            vec![signed("fallback"), read.clone()],
            FinishReason::ToolCalls,
        ),
        text_step("a2", "done"),
    ];
    let script = narrow_script();
    script
        .unsigned
        .store(unsigned, std::sync::atomic::Ordering::SeqCst);
    let source = CLIENT
        .scope(script, async {
            Box::pin(new_source(&scenario(steps.clone()), None, steps.clone())).await
        })
        .await;
    let answers = named(&source.outcome.records, "Assistant");
    assert_eq!(answers[0]["fallback_reasoning"], json!([2]));
    let back = &source.outcome.requests[2];
    assert_eq!(routed(back)["routed"], "Source");
    let joined = back
        .prompt
        .iter()
        .find(|message| message.role == Role::Assistant)
        .expect("the joined answer is in the request");
    assert_eq!(joined.content[0], signed("own"));
    assert_eq!(
        joined.content.contains(&signed("fallback")),
        unsigned,
        "{:?}",
        joined.content
    );
    // What a session without the marks sends: the joined answer as it was stored.
    let unmarked = vec![signed("own"), part, signed("fallback"), read];
    (joined.content.clone(), unmarked)
}

/// A target whose call retried internally (a 529, then the credit refused as not valid for its
/// model) before the next target served: every attempt of the step keeps its own ordinal, and
/// the served step counts each one before the serving call as a retry.
#[tokio::test]
async fn attempts_across_retries_keep_distinct_ordinals_and_all_count() {
    let wrong_model = {
        let mut events = vec![attempt(0, 529, "http_error"), attempt(0, 400, "http_error")];
        let mut rejection = rejected(400, &wrong_model_body());
        if let NormalizedEvent::Control(ProviderControl::Error { retries_used, .. }) =
            &mut rejection[0]
        {
            *retries_used = 1;
        }
        events.extend(rejection);
        events
    };
    let steps = vec![
        attempted(
            refused("a0", Vec::new(), Some("bio"), true),
            vec![attempt(0, 200, "complete")],
        ),
        wrong_model,
        attempted(text_step("a1", "served"), vec![attempt(0, 200, "complete")]),
    ];
    let (source, retries) = run(&[], steps).await;
    assert_eq!(retries.len(), 2);
    let ends = named(&source.outcome.records, "StepEnd");
    let step = ends[0]["step_id"].clone();
    let ordinals: Vec<u64> = named(&source.outcome.records, "Attempt")
        .iter()
        .filter(|attempt| attempt["step_id"] == step)
        .map(|attempt| attempt["attempt"].as_u64().unwrap())
        .collect();
    assert_eq!(ordinals.len(), 4, "{ordinals:?}");
    let mut distinct = ordinals.clone();
    distinct.sort_unstable();
    distinct.dedup();
    assert_eq!(distinct.len(), ordinals.len(), "{ordinals:?}");
    assert_eq!(
        ends[0]["retries_used"], 3,
        "the refused attempt and both failed ones"
    );
}

/// An episode under another mode (it froze no plan) ends a round an earlier client episode left
/// running, so a later client episode starts with no round rather than picking it up again.
#[tokio::test]
async fn an_episode_without_a_plan_ends_a_running_round() {
    let scenario = Scenario {
        input: Vec::new(),
        tools: vec![tool("read", ExecutionMode::Parallel)],
        manifest: None,
        stop_when: Vec::new(),
        steps: vec![
            refused("a0", Vec::new(), Some("cyber"), true),
            text_step("a1", "served"),
            text_step("a2", "off-mode run"),
            text_step("a3", "client again"),
        ],
    };
    let script = script(&[]);
    let plan_off = Arc::clone(&script.plan_off);
    let set = |run: &str, _: &mut Admission| {
        plan_off.store(run == "r2", std::sync::atomic::Ordering::SeqCst);
    };
    let outcome = CLIENT
        .scope(
            script,
            drive_runs(
                scenario,
                &[
                    ("r1", vec![user("first task")]),
                    ("r2", vec![user("second task")]),
                    ("r3", vec![user("third task")]),
                ],
                set,
            ),
        )
        .await;
    let last = outcome.requests.last().unwrap();
    assert_eq!(routed(last)["routed"], "Source", "{:?}", routed(last));
    let fallbacks = step_fallbacks(&outcome.records);
    assert_eq!(
        fallbacks[fallbacks.len() - 2]["refusal_fallback"]["phase"],
        json!({"kind": "probe", "clean": 0}),
        "the plan-less step ended the round: {fallbacks:?}"
    );
}

/// The attempt facts billing builds from `records`, the session's records in order, for its
/// first run: each fact's model and the input tokens it bills. Panics unless every attempt
/// record has its fact (billing gives none when a usage record has no attempt to go to).
fn billed(records: &[Record], parts: &MemoryParts) -> Vec<(String, u64)> {
    let records: Vec<(u64, Record)> = records
        .iter()
        .cloned()
        .enumerate()
        .map(|(at, record)| (at as u64 + 1, record))
        .collect();
    let run_id = records
        .iter()
        .find_map(|(_, record)| match record {
            Record::RunStart(start) => Some(start.run_id.clone()),
            _ => None,
        })
        .expect("a run started");
    let billing =
        broca_session_loop::billing::billing_records(&records, &run_id, &bind(), parts).unwrap();
    let attempts = broca_session_loop::billing::attempt_evidence(&records, &run_id);
    let facts = broca_core::billing::attempt::compute_attempt_facts(
        &billing,
        &RunId(run_id),
        &attempts,
        "differential",
    );
    assert!(!attempts.is_empty());
    assert_eq!(
        facts.attempts.len(),
        attempts.len(),
        "every attempt has its fact: {:?}",
        named_kinds(&records)
    );
    // Every share an attempt's fact carries is usage of the model that attempt went to.
    for fact in &facts.attempts {
        for share in fact.usage_by_model.iter().flatten() {
            assert_eq!(
                share.model, fact.model,
                "a share under another model: {fact:?}"
            );
        }
    }
    facts
        .attempts
        .iter()
        .map(|fact| {
            let input = fact
                .usage_by_model
                .iter()
                .flatten()
                .map(|share| share.usage.input_tokens.unwrap_or(0))
                .sum();
            (fact.model.clone(), input)
        })
        .collect()
}

fn named_kinds(records: &[(u64, Record)]) -> Vec<String> {
    records
        .iter()
        .map(|(_, record)| {
            serde_json::to_value(record)
                .ok()
                .and_then(|value| Some(value.get("kind")?.as_str()?.to_owned()))
                .unwrap_or_default()
        })
        .collect()
}

fn complete() -> Vec<NormalizedEvent> {
    vec![attempt(0, 200, "complete")]
}

/// A refusal on the run's own model, sent once, with its attempt.
fn refused_attempt(credit: bool) -> Vec<NormalizedEvent> {
    attempted(refused("a0", Vec::new(), Some("bio"), credit), complete())
}

async fn billed_run(steps: Vec<Vec<NormalizedEvent>>) -> (Vec<(String, u64)>, Source) {
    let (source, _) = run(&[], steps).await;
    let parts = MemoryParts {
        parts: source.parts.clone(),
    };
    (billed(&source.records, &parts), source)
}

/// Each send of a served retry is billed once, on the attempt that made it, under the model it
/// went to: the refusal on the run's own model, then the target's answer. With the credit and
/// without it alike.
#[tokio::test]
async fn a_served_retry_bills_each_send_once_under_its_model() {
    for credit in [true, false] {
        let (facts, _) = billed_run(vec![
            refused_attempt(credit),
            attempted(text_step("a1", "served"), complete()),
        ])
        .await;
        assert_eq!(facts.len(), 2, "credit {credit}: {facts:?}");
        assert_ne!(facts[0].0, FIRST);
        assert_eq!(facts[0].1, 100);
        assert_eq!(facts[1], (FIRST.to_owned(), 100), "credit {credit}");
    }
}

/// A target that rejects the credit as not valid for its model is billed nothing, under its own
/// model; the next target that serves is billed its answer.
#[tokio::test]
async fn a_wrong_model_rejection_then_a_serving_target_bill_under_their_models() {
    let (facts, _) = billed_run(vec![
        refused_attempt(true),
        attempted(
            rejected(400, &wrong_model_body()),
            vec![attempt(0, 400, "http_error")],
        ),
        attempted(text_step("a1", "served"), complete()),
    ])
    .await;
    assert_eq!(facts.len(), 3, "{facts:?}");
    assert_eq!(facts[1], (FIRST.to_owned(), 0));
    assert_eq!(facts[2], (SECOND.to_owned(), 100));
}

/// A retry the target refuses too, or rejects, leaves the first refusal standing; every send is
/// still billed once (the refused retry under the target), and the standing step bills nothing
/// more.
#[tokio::test]
async fn a_refused_or_rejected_retry_bills_each_send_once() {
    let (facts, _) = billed_run(vec![
        refused_attempt(true),
        attempted(refused("a1", Vec::new(), Some("bio"), false), complete()),
    ])
    .await;
    assert_eq!(facts.len(), 2, "{facts:?}");
    assert_eq!(facts[0].1, 100);
    assert_eq!(facts[1], (FIRST.to_owned(), 100));

    let (facts, _) = billed_run(vec![
        refused_attempt(true),
        attempted(
            rejected(429, "429: rate limited"),
            vec![attempt(0, 429, "http_error")],
        ),
    ])
    .await;
    assert_eq!(facts.len(), 2, "{facts:?}");
    assert_eq!(facts[0].1, 100);
    assert_eq!(facts[1], (FIRST.to_owned(), 0));
}

/// The refusal's record, with its usage, is durable before the retry is sent: at every cut
/// from there to the step's end the resumed session sends the step to the run's own model again
/// and bills every send once, the first refusal included.
#[tokio::test]
async fn a_crash_after_the_refusal_bills_every_send_once_on_resume() {
    let steps = vec![
        refused_attempt(true),
        attempted(text_step("a1", "served"), complete()),
    ];
    CLIENT
        .scope(script(&[]), async {
            let source = Box::pin(new_source(&scenario(steps.clone()), None, steps.clone())).await;
            let refused_at = source
                .records
                .iter()
                .position(|record| matches!(record, Record::StepRefused(_)))
                .expect("the refusal's record");
            let retry_attempt = source.records[refused_at..]
                .iter()
                .position(|record| matches!(record, Record::Attempt(_)))
                .map(|at| refused_at + at)
                .expect("the retry's attempt");
            // The refusal's record is synced before the retry is sent: a batch ends right
            // after it, before the retry's attempt.
            assert!(
                source
                    .batch_ends
                    .iter()
                    .any(|&end| end > refused_at && end <= retry_attempt),
                "the refusal is synced before the retry: {:?}",
                source.batch_ends
            );
            let end = source
                .records
                .iter()
                .rposition(|record| matches!(record, Record::StepEnd(_)))
                .unwrap();
            for &cut in source
                .batch_ends
                .iter()
                .filter(|&&cut| cut > refused_at && cut <= end)
            {
                let resumed = Box::pin(new_source(
                    &scenario(steps.clone()),
                    Some(source.cut(cut)),
                    vec![attempted(text_step("a2", "again"), complete())],
                ))
                .await;
                let first = resumed
                    .outcome
                    .requests
                    .first()
                    .expect("the step is resent");
                assert_ne!(routed(first)["routed"], "Fallback", "cut {cut}");
                let mut records = source.records[..cut].to_vec();
                records.extend(resumed.records.iter().cloned());
                let parts = MemoryParts {
                    parts: resumed.parts.clone(),
                };
                let facts = billed(&records, &parts);
                let sends = records
                    .iter()
                    .filter(|record| matches!(record, Record::Attempt(_)))
                    .count();
                assert_eq!(facts.len(), sends, "cut {cut}");
                // The first refusal, and the resumed answer, each billed once; a retry cut off
                // before its step's end bills nothing it didn't record.
                assert_eq!(facts[0].1, 100, "cut {cut}: {facts:?}");
                assert_eq!(facts.last().unwrap().1, 100, "cut {cut}: {facts:?}");
                let schedules = step_fallbacks(&resumed.outcome.records);
                assert!(
                    schedules
                        .iter()
                        .all(|fallback| fallback["refusal_fallback"].is_null()
                            || fallback["refusal_fallback"]["phase"]["kind"] != "fallback"),
                    "cut {cut}: no round survives the cut: {schedules:?}"
                );
            }
        })
        .await;
}

/// A round's step after the served retry goes to the round's target, and its attempt is billed
/// under that target, not the run's own model.
#[tokio::test]
async fn a_round_step_bills_under_the_rounds_target() {
    let (facts, _) = billed_run(vec![
        refused_attempt(true),
        attempted(
            answer(
                "a1",
                vec![call("c1", "read", json!({"path": "a"}))],
                FinishReason::ToolCalls,
            ),
            complete(),
        ),
        attempted(text_step("a2", "done"), complete()),
    ])
    .await;
    assert_eq!(facts.len(), 3, "{facts:?}");
    assert_eq!(facts[1], (FIRST.to_owned(), 100));
    assert_eq!(facts[2], (FIRST.to_owned(), 100), "the round step");
}

/// A round step that crashed after it started is resumed on the round's target even when the
/// resume comes after the round's idle cutoff: the round decides with the time the step's start
/// recorded, as its first send did, not the time of the resume.
#[tokio::test]
async fn a_round_step_resumed_after_the_idle_cutoff_keeps_its_route() {
    const NOW_MS: u64 = 1_800_000_000_000;
    let clock = TestClock::new(NOW_MS);
    let steps = vec![
        refused("a0", Vec::new(), Some("cyber"), true),
        answer(
            "a1",
            vec![call("c1", "read", json!({"path": "a"}))],
            FinishReason::ToolCalls,
        ),
        text_step("a2", "done"),
    ];
    ACCOUNT_CLOCK
        .scope(
            clock.clock.clone(),
            CLIENT.scope(script(&[]), async {
                let source =
                    Box::pin(new_source(&scenario(steps.clone()), None, steps.clone())).await;
                let round_step = source
                    .records
                    .iter()
                    .rposition(|record| matches!(record, Record::StepStart(_)))
                    .unwrap();
                let Record::StepStart(start) = &source.records[round_step] else {
                    unreachable!()
                };
                assert_eq!(
                    start.started_at_ms,
                    Some(NOW_MS),
                    "the start records its clock"
                );
                let cut = *source
                    .batch_ends
                    .iter()
                    .find(|&&end| end > round_step)
                    .expect("a batch ends after the round step starts");
                clock.set(NOW_MS + DEFAULT_IDLE_MS + 60_000);
                let resumed = Box::pin(new_source(
                    &scenario(steps.clone()),
                    Some(source.cut(cut)),
                    vec![text_step("a3", "done again")],
                ))
                .await;
                let first = resumed
                    .outcome
                    .requests
                    .first()
                    .expect("the resume sends the step");
                assert_eq!(
                    routed(first),
                    json!({"routed": "Fallback", "target": FIRST})
                );
            }),
        )
        .await;
    let _ = std::fs::remove_dir_all(&clock.dir);
}

/// The account script of a run sent on account `name`.
fn on_account(name: &str) -> Option<AccountScript> {
    Some(AccountScript {
        selection: super::routed(name),
        wait: broca_core::SameAccountWait::default(),
        wait_for_reset: false,
    })
}

/// Where a round step started on acct-a, cut after its start, goes when resumed under `resume`.
async fn round_step_resumed_under(resume: Option<AccountScript>) -> Value {
    let steps = vec![
        refused("a0", Vec::new(), Some("cyber"), true),
        answer(
            "a1",
            vec![call("c1", "read", json!({"path": "a"}))],
            FinishReason::ToolCalls,
        ),
        text_step("a2", "done"),
    ];
    CLIENT
        .scope(script(&[]), async {
            let source = ACCOUNT
                .scope(
                    on_account("acct-a"),
                    Box::pin(new_source(&scenario(steps.clone()), None, steps.clone())),
                )
                .await;
            let round_step = source
                .records
                .iter()
                .rposition(|record| matches!(record, Record::StepStart(_)))
                .unwrap();
            let Record::StepStart(start) = &source.records[round_step] else {
                unreachable!()
            };
            assert_eq!(start.account_ref.as_deref(), Some("acct-a"));
            assert_eq!(
                routed(source.outcome.requests.last().unwrap()),
                json!({"routed": "Fallback", "target": FIRST}),
                "the step went to the round's model"
            );
            let cut = *source
                .batch_ends
                .iter()
                .find(|&&end| end > round_step)
                .expect("a batch ends after the round step starts");
            let resumed = ACCOUNT
                .scope(
                    resume,
                    Box::pin(new_source(
                        &scenario(steps.clone()),
                        Some(source.cut(cut)),
                        vec![text_step("a3", "done again")],
                    )),
                )
                .await;
            let first = resumed
                .outcome
                .requests
                .first()
                .expect("the resume sends the step");
            routed(first)
        })
        .await
}

/// A round step resumed on another account than it started on goes back to the run's own model:
/// the round's model hasn't seen the request on that account, as when a live step moves.
#[tokio::test]
async fn a_round_step_resumed_on_another_account_ends_the_round() {
    let routed = round_step_resumed_under(on_account("acct-b")).await;
    assert_eq!(routed["routed"], "Source");
}

/// A round step resumed on a selection that names no account goes back to the run's own model
/// too: nothing shows the account didn't move. On the same account it stays on the round's
/// model.
#[tokio::test]
async fn a_round_step_resumed_with_no_account_ends_the_round() {
    let unnamed = Some(AccountScript {
        selection: serde_json::from_value(json!({"credential_id": "oauth:anthropic"}))
            .expect("a selection without an account decodes"),
        wait: broca_core::SameAccountWait::default(),
        wait_for_reset: false,
    });
    let routed = round_step_resumed_under(unnamed).await;
    assert_eq!(routed["routed"], "Source");
    let same = round_step_resumed_under(on_account("acct-a")).await;
    assert_eq!(same, json!({"routed": "Fallback", "target": FIRST}));
}

/// A retry that streams text and is then refused too is discarded with everything it showed:
/// the display is told to drop it, so a live reader isn't left with text the transcript doesn't
/// hold.
/// A retry that continues the answer a refused attempt showed doesn't announce the answer's
/// blocks a second time on the ordered lane: it announces its own blocks after the shown ones,
/// where the stored message holds them, and each order is announced once.
#[tokio::test]
async fn a_continued_answer_is_announced_once_on_the_ordered_lane() {
    let shown = |id: &str, text: &str| {
        vec![
            NormalizedEvent::Display(DisplayEvent::BlockStarted {
                mid: None,
                order: 0,
                kind: "text".into(),
                tool_call_id: None,
                name: None,
            }),
            NormalizedEvent::Display(DisplayEvent::TextDelta {
                mid: None,
                part: Some(0),
                message_id: MessageId(id.into()),
                tool_call_id: None,
                delta: text.into(),
            }),
        ]
    };
    let mut first = refused(
        "a0",
        vec![ContentBlock::Text {
            text: "Here is the first part".into(),
        }],
        Some("cyber"),
        true,
    );
    first.splice(0..0, shown("a0", "Here is the first part"));
    let mut rest = text_step("a1", " and the rest.");
    rest.splice(0..0, shown("a1", " and the rest."));
    let (out, _events) = mpsc::channel(4096);
    let sink = Arc::new(OrderedOut::default());
    let retries = BLOCK_ORDER
        .scope(
            true,
            ORDERED_OUT.scope(
                Arc::clone(&sink),
                DISPLAY_OUT.scope(out, async { run(&[], vec![first, rest]).await.1 }),
            ),
        )
        .await;
    assert_eq!(retries[0].prefill, Some(1));
    let ordered = sink.0.lock().unwrap().clone();
    let mut announced = std::collections::BTreeSet::new();
    for event in &ordered {
        match event {
            DisplayEvent::DisplayReset => announced.clear(),
            DisplayEvent::BlockStarted { order, .. } => {
                assert!(
                    announced.insert(*order),
                    "order {order} announced twice: {ordered:?}"
                );
            }
            _ => {}
        }
    }
    assert_eq!(
        announced.into_iter().collect::<Vec<_>>(),
        [0, 1],
        "{ordered:?}"
    );
    let parts: Vec<_> = ordered
        .iter()
        .filter_map(|event| Some((event.part()?, event.delta()?)))
        .collect();
    assert_eq!(
        parts,
        [(0, "Here is the first part"), (1, " and the rest.")],
        "{ordered:?}"
    );
}

/// The ordered lane's events since its last reset: what it shows when the step's message is
/// stored, as (order, kind) announcements and (part, words) deltas.
type Shown = (Vec<(u32, String)>, Vec<(u64, String)>);

fn ordered_since_reset(events: &[DisplayEvent]) -> Shown {
    let start = events
        .iter()
        .rposition(|event| matches!(event, DisplayEvent::DisplayReset))
        .map_or(0, |reset| reset + 1);
    let mut starts = Vec::new();
    let mut words = Vec::new();
    for event in &events[start..] {
        match event {
            DisplayEvent::BlockStarted { order, kind, .. } => starts.push((*order, kind.clone())),
            event => {
                if let (Some(part), Some(delta)) = (event.part(), event.delta()) {
                    words.push((part, delta.to_owned()));
                }
            }
        }
    }
    (starts, words)
}

/// Runs `steps` on an ordered provider, returning the ordered lane's events and the stored
/// assistant messages.
async fn ordered_run(steps: Vec<Vec<NormalizedEvent>>) -> (Vec<DisplayEvent>, Vec<Value>) {
    let (out, _events) = mpsc::channel(4096);
    let sink = Arc::new(OrderedOut::default());
    let source = BLOCK_ORDER
        .scope(
            true,
            ORDERED_OUT.scope(
                Arc::clone(&sink),
                DISPLAY_OUT.scope(out, async { run(&[], steps).await.0 }),
            ),
        )
        .await;
    let stored = named(&source.outcome.records, "Assistant")
        .into_iter()
        .cloned()
        .collect();
    let ordered = sink.0.lock().unwrap().clone();
    (ordered, stored)
}

/// A shown answer's first and only block, streamed as an ordered provider streams it.
fn shown_text(id: &str, text: &str) -> Vec<NormalizedEvent> {
    vec![
        NormalizedEvent::Display(DisplayEvent::BlockStarted {
            mid: None,
            order: 0,
            kind: "text".into(),
            tool_call_id: None,
            name: None,
        }),
        NormalizedEvent::Display(DisplayEvent::TextDelta {
            mid: None,
            part: Some(0),
            message_id: MessageId(id.into()),
            tool_call_id: None,
            delta: text.into(),
        }),
    ]
}

/// A continuation served by a second target, after the first rejected it and its reset withdrew
/// the shown answer, still announces the shown answer at 0 and its own block after it: the
/// ordered lane shows the message as it is stored.
#[tokio::test]
async fn a_continuation_after_a_rejected_target_announces_the_stored_message() {
    let mut first = refused(
        "a0",
        vec![ContentBlock::Text {
            text: "Here is the first part".into(),
        }],
        Some("cyber"),
        true,
    );
    first.splice(0..0, shown_text("a0", "Here is the first part"));
    let mut rest = text_step("a1", " and the rest.");
    rest.splice(0..0, shown_text("a1", " and the rest."));
    let (ordered, stored) =
        ordered_run(vec![first, rejected(400, &wrong_model_body()), rest]).await;
    let text = serde_json::to_string(&stored[0]).unwrap();
    assert!(text.contains("Here is the first part") && text.contains(" and the rest."));
    let (starts, words) = ordered_since_reset(&ordered);
    assert_eq!(
        starts,
        [(0, "text".to_owned()), (1, "text".to_owned())],
        "{ordered:?}"
    );
    assert_eq!(
        words,
        [
            (0, "Here is the first part".to_owned()),
            (1, " and the rest.".to_owned())
        ],
        "{ordered:?}"
    );
}

/// A continuation whose provider withdrew the step's words streams the whole answer on the
/// ordered lane once it is complete. In a run that cleans its replies, that includes the refused
/// answer it continues, cleaned of the part number the model copied into it.
#[tokio::test]
async fn a_withdrawn_continuation_streams_the_whole_answer_cleaned() {
    let refused_words = "§57481§ The first part";
    let mut first = refused(
        "a0",
        vec![ContentBlock::Text {
            text: refused_words.into(),
        }],
        Some("cyber"),
        true,
    );
    first.splice(0..0, shown_text("a0", refused_words));
    let mut rest = text_step("a1", "§57482§ and the rest.");
    rest.splice(
        0..0,
        shown_text("a1", "§57482§ and")
            .into_iter()
            .chain([NormalizedEvent::Display(DisplayEvent::DisplayReset)])
            .chain(shown_text("a1", "§57482§ and the rest.")),
    );
    let steps = vec![first, rest];
    let mut scenario = scenario(steps.clone());
    scenario.manifest = Some(compacted_manifest(&scenario.tools));
    let (out, _events) = mpsc::channel(4096);
    let sink = Arc::new(OrderedOut::default());
    let client = script(&[]);
    let retries = Arc::clone(&client.retries);
    let run = live_replies::on_contract(new_source(&scenario, None, steps));
    BLOCK_ORDER
        .scope(
            true,
            ORDERED_OUT.scope(
                Arc::clone(&sink),
                DISPLAY_OUT.scope(out, CLIENT.scope(client, run)),
            ),
        )
        .await;
    assert_eq!(retries.lock().unwrap()[0].prefill, Some(1));
    let ordered = sink.0.lock().unwrap().clone();
    let (starts, words) = ordered_since_reset(&ordered);
    assert_eq!(
        starts,
        [(0, "text".to_owned()), (1, "text".to_owned())],
        "{ordered:?}"
    );
    assert_eq!(
        words,
        [
            (0, "The first part".to_owned()),
            (1, "and the rest.".to_owned())
        ],
        "{ordered:?}"
    );
}

/// A refusal that stands after its retry was refused too is stored as it was shown; the retry's
/// reset withdrew its announcements, so the ordered lane announces it again before it is
/// stored.
#[tokio::test]
async fn a_refusal_that_stands_is_announced_again_before_it_is_stored() {
    let mut first = refused(
        "a0",
        vec![ContentBlock::Text {
            text: "Here is the first part".into(),
        }],
        Some("cyber"),
        true,
    );
    first.splice(0..0, shown_text("a0", "Here is the first part"));
    let mut retry = refused("r1", Vec::new(), Some("cyber"), false);
    retry.splice(0..0, shown_text("r1", "partial"));
    let (ordered, stored) = ordered_run(vec![first, retry]).await;
    let text = serde_json::to_string(&stored[0]).unwrap();
    assert!(text.contains("Here is the first part"), "{text}");
    let (starts, words) = ordered_since_reset(&ordered);
    assert_eq!(starts, [(0, "text".to_owned())], "{ordered:?}");
    assert_eq!(
        words,
        [(0, "Here is the first part".to_owned())],
        "{ordered:?}"
    );
}

/// A message that isn't ordered goes through the plain lane's channel once, with nothing else
/// on it: the ordered lane gets each of its events, published as the event is sent.
#[tokio::test]
async fn an_unordered_message_is_sent_once_and_mirrored() {
    let (out, mut events) = mpsc::channel(4096);
    let sink = Arc::new(OrderedOut::default());
    let mut step = text_step("a0", "hello");
    step.insert(0, text_delta("a0", "hello"));
    ORDERED_OUT
        .scope(
            Arc::clone(&sink),
            DISPLAY_OUT.scope(out, async { run(&[], vec![step]).await }),
        )
        .await;
    let mut plain = Vec::new();
    while let Ok(event) = events.try_recv() {
        if let OutputEvent::Display(event) = event {
            plain.push(event);
        }
    }
    assert_eq!(
        plain
            .iter()
            .filter_map(DisplayEvent::delta)
            .collect::<Vec<_>>(),
        ["hello"]
    );
    let ordered = sink.0.lock().unwrap().clone();
    assert_eq!(
        ordered
            .iter()
            .filter_map(DisplayEvent::delta)
            .collect::<Vec<_>>(),
        ["hello"]
    );
    assert!(!ordered
        .iter()
        .any(|event| matches!(event, DisplayEvent::BlockStarted { .. })));
}

#[tokio::test]
async fn a_discarded_retry_resets_the_display() {
    let (out, mut events) = mpsc::channel(4096);
    let mut retry = refused("r1", Vec::new(), Some("bio"), false);
    retry.insert(0, text_delta("r1", "partial"));
    DISPLAY_OUT
        .scope(out, async {
            run(
                &[],
                vec![refused("a0", Vec::new(), Some("bio"), true), retry],
            )
            .await;
        })
        .await;
    let display = raw_display_events(&mut events);
    let shown = display
        .iter()
        .position(|event| event.delta() == Some("partial"))
        .expect("the retry's text was shown");
    assert!(
        display[shown..]
            .iter()
            .any(|event| matches!(event, DisplayEvent::DisplayReset)),
        "{display:?}"
    );
}

/// A credited, claimed refusal whose shown content can't be sent back exactly can't be
/// continued: thinking that arrived unsigned, or content Anthropic put inline in the message's
/// start, which no block repeats. The refusal stands for its step, nothing is sent, and the round
/// starts with the next request.
#[tokio::test]
async fn shown_content_that_cant_be_continued_exactly_defers_the_round() {
    let unsigned = refused(
        "a0",
        vec![ContentBlock::Reasoning {
            text: "unsigned".into(),
            signature: None,
        }],
        Some("cyber"),
        true,
    );
    let mut inline = refused("a0", Vec::new(), Some("cyber"), true);
    for event in &mut inline {
        if let NormalizedEvent::Control(ProviderControl::RefusalDetails { refusal }) = event {
            refusal.unheld_content = true;
        }
    }
    for (case, refusal) in [("unsigned thinking", unsigned), ("inline content", inline)] {
        let (source, retries) = run(&[], vec![refusal, text_step("a1", "next")]).await;
        assert!(retries.is_empty(), "{case}: nothing is sent: {retries:?}");
        assert!(
            named(&source.outcome.records, "StepRefused").is_empty(),
            "{case}"
        );
        let fallbacks = step_fallbacks(&source.outcome.records);
        assert_eq!(
            fallbacks[0]["refusal_fallback"]["deferred"], true,
            "{case}: the round starts with the next request: {fallbacks:?}"
        );
    }
}

/// A round step the serving model refuses for its context window ends the round, and the step
/// goes once more, as it is, to the run's own model, whose window may still take it: the run
/// neither compacts nor fails.
#[tokio::test]
async fn a_round_step_over_the_targets_window_goes_back_to_the_runs_own_model() {
    let overflow = vec![NormalizedEvent::Control(ProviderControl::Error {
        error: serde_json::from_value(json!({
            "class": "context_overflow",
            "message": "400: prompt is too long: 210000 tokens > 200000 maximum",
            "status": 400,
        }))
        .expect("a provider error decodes"),
        retries_used: 0,
    })];
    let (source, _) = run(
        &[],
        vec![
            refused("a0", Vec::new(), Some("cyber"), true),
            answer(
                "a1",
                vec![call("c1", "read", json!({"path": "a"}))],
                FinishReason::ToolCalls,
            ),
            overflow,
            text_step("a2", "done"),
        ],
    )
    .await;
    let requests = &source.outcome.requests;
    assert_eq!(
        requests.len(),
        4,
        "{:?}",
        requests.iter().map(routed).collect::<Vec<_>>()
    );
    assert_eq!(
        routed(&requests[2]),
        json!({"routed": "Fallback", "target": FIRST})
    );
    assert_eq!(routed(&requests[3])["routed"], "Source");
    assert_eq!(requests[3].prompt, requests[2].prompt, "sent as it is");
    let fallbacks = step_fallbacks(&source.outcome.records);
    assert_eq!(
        fallbacks.last().unwrap()["refusal_fallback"]["phase"]["kind"],
        "probe",
        "the round ended: {fallbacks:?}"
    );
    assert!(named(&source.outcome.records, "CeilingDecided").is_empty());
}

/// A round's idle clock runs on the cache lifetime the step's final request sent, which the
/// provider reads from that request, not on the lifetime the episode asks for: a request that
/// sent one-hour markers keeps the round for an hour, and one that sent none for five minutes.
#[tokio::test]
async fn the_rounds_idle_clock_uses_the_lifetime_the_request_sent() {
    for sent in [60 * 60 * 1000, DEFAULT_IDLE_MS] {
        let mut script = script(&[]);
        script.sent_ttl = Some(sent);
        let steps = vec![
            refused("a0", Vec::new(), Some("cyber"), true),
            text_step("a1", "served"),
        ];
        let source = CLIENT
            .scope(script, async {
                Box::pin(new_source(&scenario(steps.clone()), None, steps.clone())).await
            })
            .await;
        let fallbacks = step_fallbacks(&source.outcome.records);
        assert_eq!(
            fallbacks[0]["refusal_fallback"]["idle_ttl_ms"], sent,
            "{fallbacks:?}"
        );
    }
}

/// The frozen config of a `client`-mode episode on the run's model, with its plan's targets.
fn planned_frozen() -> broca_provider::wire::FrozenRenderConfig {
    use broca_provider::wire::{RefusalFallbackConfig, RefusalFallbackPlan, RefusalFallbackRoute};
    let mut frozen = broca_provider::families::anthropic_frozen_config("claude-source");
    let target = |model: &str| RefusalFallbackConfig {
        model: ModelHandle::new("anthropic", model),
        context_limit: Some(200_000),
        frozen: broca_provider::families::anthropic_frozen_config(model),
    };
    frozen.refusal_fallback_plan = Some(Box::new(RefusalFallbackPlan {
        routes: vec![RefusalFallbackRoute {
            category: "cyber".into(),
            targets: vec![FIRST.into(), SECOND.into()],
        }],
        targets: vec![target(FIRST), target(SECOND)],
    }));
    frozen
}

/// The request of the last step `source` started, rebuilt from its records.
async fn rebuilt_last(source: &Source) -> broca_core::cache_warm::RecordedRequest {
    let (run_id, step_id) = source
        .records
        .iter()
        .rev()
        .find_map(|record| match record {
            Record::StepStart(start) => Some((start.run_id.clone(), start.step_id)),
            _ => None,
        })
        .unwrap();
    let stored = super::plan_notes::historical::session_at(&source.records).await;
    let records = stored.open_log_records().await.unwrap();
    let parts = MemoryParts {
        parts: source.parts.clone(),
    };
    broca_session_loop::recorded_request::rebuild(
        &stored,
        &records,
        &parts,
        &bind(),
        &run_id,
        Some(step_id),
        broca_session_loop::recorded_request::Through::Request,
    )
    .await
    .unwrap()
}

fn rendered(frozen: &broca_provider::wire::FrozenRenderConfig, opts: &CallOptions) -> Vec<u8> {
    use broca_provider::wire::WireFamily as _;
    broca_provider::families::AnthropicMessages.render(frozen, opts)
}

/// A recorded round step is rebuilt for the round's target, with the bytes it sent: the cache
/// warm and the cache evidence that rebuild it find the digest it recorded.
#[tokio::test]
async fn a_rebuilt_round_step_matches_what_was_sent() {
    let frozen = planned_frozen();
    let steps: Vec<_> = back_after_a_round()
        .into_iter()
        .map(|step| attempted(step, complete()))
        .collect();
    let source = FROZEN
        .scope(
            serde_json::to_value(&frozen).unwrap(),
            CLIENT.scope(script(&[]), async {
                Box::pin(new_source(&scenario(steps.clone()), None, steps.clone())).await
            }),
        )
        .await;
    let round = source.outcome.requests.last().unwrap();
    assert_eq!(
        routed(round),
        json!({"routed": "Fallback", "target": FIRST})
    );
    let rebuilt = rebuilt_last(&source).await;
    let route = rebuilt.route.expect("the step went to the round's target");
    assert_eq!(route.model.model_id, FIRST);
    let target = frozen.routed(&route.model).expect("the plan's target");
    assert_eq!(rendered(target, &rebuilt.opts), rendered(target, round));
}

/// A recorded first request back is rebuilt with the fallback reasoning it left out and the cache
/// marker it carried, so its bytes are the ones it sent.
#[tokio::test]
async fn a_rebuilt_request_back_matches_what_was_sent() {
    let frozen = planned_frozen();
    let signed = |signature: &str| ContentBlock::Reasoning {
        text: format!("{signature} thought").into(),
        signature: Some(signature.into()),
    };
    let steps = vec![
        answer(
            "a9",
            vec![call("c0", "read", json!({"path": "z"}))],
            FinishReason::ToolCalls,
        ),
        refused(
            "a0",
            vec![
                signed("own"),
                ContentBlock::Text {
                    text: "Part one".into(),
                },
            ],
            Some("cyber"),
            true,
        ),
        answer(
            "a1",
            vec![signed("fallback"), call("c1", "read", json!({"path": "a"}))],
            FinishReason::ToolCalls,
        ),
        text_step("a2", "done"),
    ]
    .into_iter()
    .map(|step| attempted(step, complete()))
    .collect::<Vec<_>>();
    let source = FROZEN
        .scope(
            serde_json::to_value(&frozen).unwrap(),
            CLIENT.scope(narrow_script(), async {
                Box::pin(new_source(&scenario(steps.clone()), None, steps.clone())).await
            }),
        )
        .await;
    let back = source.outcome.requests.last().unwrap();
    assert_eq!(routed(back)["routed"], "Source");
    assert!(
        !markers(back).is_empty(),
        "the request back carries the marker"
    );
    let rebuilt = rebuilt_last(&source).await;
    assert!(rebuilt.route.is_none());
    assert_eq!(markers(&rebuilt.opts), markers(back));
    assert_eq!(rendered(&frozen, &rebuilt.opts), rendered(&frozen, back));
}

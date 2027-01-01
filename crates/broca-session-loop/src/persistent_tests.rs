//! A ChatGPT persistent run's runner-owned clock: `clock.curr_time` answered at once,
//! `clock.sleep` recorded with its wake time before it waits, and ended early by new input; the
//! instructions, budget, reminders and renewals recorded before the requests that carry them.
//! Each test freezes the mode into the admission by hand, as the module's admission freezes it
//! for a model the catalog says takes the mode.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use broca_core::stub_plane::StubToolPlane;
use broca_protocol::content::{AssistantMessage, ContentBlock, FinishReason, Role, ToolCall};
use broca_protocol::request::CallOptions;
use broca_protocol::{
    BindIdentity, MessageId, NormalizedEvent, ProviderControl, RunFinishReason, RunId, StepId,
    SubmissionRequest, ToolCallId, Usage,
};
use broca_provider::persistent_reasoning as persistent;
use broca_session_store::backend::{MemoryBackend, SessionAddr};
use broca_session_store::head::SessionTriple;
use broca_session_store::keys::{Cipher, DeploymentKey};
use broca_session_store::record::{PersistentNoteKind, Record};
use broca_session_store::session::Session;
use tokio::sync::mpsc;

use crate::parts::MemoryParts;
use crate::run::Seams;
use crate::writer::Writer;

mod cancelled_reopen;
mod held;
mod inert_resume;
mod keep_warm;
mod killed;

pub(crate) fn finished(
    content: Vec<ContentBlock>,
    finish_reason: FinishReason,
) -> Vec<NormalizedEvent> {
    vec![
        NormalizedEvent::Control(ProviderControl::AssistantMessage {
            message: AssistantMessage {
                message_id: MessageId("m".into()),
                content,
            },
        }),
        NormalizedEvent::Control(ProviderControl::Finished {
            usage: Usage {
                input_tokens: Some(10),
                output_tokens: Some(1),
                ..Usage::default()
            },
            finish_reason,
            retries_used: 0,
        }),
    ]
}

pub(crate) fn clock_call(id: &str, name: &str, input: serde_json::Value) -> ContentBlock {
    ContentBlock::ToolCall(ToolCall {
        thought_signature: None,
        provider_state: None,
        tool_call_id: ToolCallId(id.into()),
        tool_name: name.into(),
        input: input.into(),
    })
}

/// Answers each model call with the next scripted step and keeps what each call was asked.
/// `frozen`, when set, is the render config and renderer version it serves, as a resume's
/// provider is built from what the run recorded.
struct Scripted {
    steps: Mutex<VecDeque<Vec<NormalizedEvent>>>,
    asked: Mutex<Vec<CallOptions>>,
    frozen: Option<(serde_json::Value, u32)>,
}

#[async_trait]
impl broca_core::provider::Provider for Scripted {
    async fn step(&self, _step_id: StepId, opts: &CallOptions) -> mpsc::Receiver<NormalizedEvent> {
        self.asked.lock().unwrap().push(opts.clone());
        let step = self.steps.lock().unwrap().pop_front().unwrap_or_default();
        let (tx, rx) = mpsc::channel(8);
        for event in step {
            tx.try_send(event).unwrap();
        }
        rx
    }

    async fn step_with_shutdown_seal(
        &self,
        step_id: StepId,
        opts: Arc<CallOptions>,
        _cancel: tokio_util::sync::CancellationToken,
        _deadline: Option<tokio::time::Instant>,
        seal: broca_core::ShutdownSeal,
    ) -> mpsc::Receiver<NormalizedEvent> {
        let body = self.render_request(&opts);
        seal.note_sent(
            broca_core::cache_warm::SentRequest {
                step_id,
                sha256: broca_core::render::request_digest_hex(&body),
                body: Arc::new(body),
                sent_at_ms: now_ms(),
                route: broca_core::refusal_fallback::StepRoute::Source,
                facts: None,
            },
            Some(1_000),
        );
        self.step(step_id, &opts).await
    }

    fn renderer_version(&self) -> u32 {
        self.frozen.as_ref().map_or(
            broca_core::render::CANONICAL_RENDERER_VERSION,
            |(_, version)| *version,
        )
    }

    fn render_config_blob(&self) -> serde_json::Value {
        self.frozen.as_ref().map_or_else(
            || serde_json::json!({"render_config": "stateless"}),
            |(blob, _)| blob.clone(),
        )
    }
}

pub(crate) fn chatgpt_mode(start_ms: u64) -> persistent::ChatgptPersistent {
    persistent::ChatgptPersistent {
        instructions: "Track the requested duration.".into(),
        turn_budget: persistent::TurnBudget {
            instructions: "Check the clock.".into(),
            deadline_template: "Finish by {{ deadline }}.".into(),
            budget_seconds: 86_400,
            refresh_interval_seconds: Some(43_200),
        },
        // Zero makes a reminder due before every request, as in Codex.
        reminder_interval_seconds: 0,
        budget_start_ms: start_ms,
    }
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

pub(crate) struct Ran {
    pub(crate) backend: &'static MemoryBackend,
    pub(crate) session: Session<&'static MemoryBackend>,
    pub(crate) asked: Vec<CallOptions>,
    pub(crate) reason: RunFinishReason,
    pub(crate) admission: crate::run::Admission,
    pub(crate) parts: MemoryParts,
}

/// Runs a ChatGPT persistent run whose model answers with `steps`, after `before` is appended.
async fn run_persistent(steps: Vec<Vec<NormalizedEvent>>, before: Vec<Record>) -> Ran {
    let mut frozen = broca_provider::families::openai_responses_chatgpt_frozen_config("m");
    assert!(persistent::freeze(
        &mut frozen,
        persistent::PersistentReasoning::Chatgpt(chatgpt_mode(now_ms()))
    ));
    run_frozen(frozen, steps, before).await
}

/// Runs a run frozen with `frozen` whose model answers with `steps`, after `before` is appended.
pub(crate) async fn run_frozen(
    frozen: broca_provider::wire::FrozenRenderConfig,
    steps: Vec<Vec<NormalizedEvent>>,
    before: Vec<Record>,
) -> Ran {
    run_frozen_at(frozen, steps, before, &now_ms).await
}

/// [`run_frozen`] on the clock `now`.
async fn run_frozen_at(
    frozen: broca_provider::wire::FrozenRenderConfig,
    steps: Vec<Vec<NormalizedEvent>>,
    before: Vec<Record>,
    now: &(dyn Fn() -> u64 + Sync),
) -> Ran {
    run_inner(frozen, steps, before, now, Default::default(), None).await
}

/// Runs a run frozen with `frozen`, with `stop` as the runner's shutdown signal.
async fn run_inner(
    frozen: broca_provider::wire::FrozenRenderConfig,
    steps: Vec<Vec<NormalizedEvent>>,
    before: Vec<Record>,
    now: &(dyn Fn() -> u64 + Sync),
    stop: tokio_util::sync::CancellationToken,
    warming: Option<keep_warm::SleepWarming>,
) -> Ran {
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let mut parts = MemoryParts::default();
    let tools = StubToolPlane::new().with_canned_text("read", "fn main() {}");
    let asks = Asks {
        frozen,
        steps,
        before,
        offered: Vec::new(),
    };
    let (session, asked, finished, admission) = run_on(
        backend,
        &mut parts,
        asks,
        now,
        stop,
        warming,
        (&tools, None),
    )
    .await;
    Ran {
        backend,
        session,
        asked,
        reason: finished.reason,
        admission,
        parts,
    }
}

/// What a test's run is started with.
struct Asks {
    frozen: broca_provider::wire::FrozenRenderConfig,
    /// What the model answers, call by call.
    steps: Vec<Vec<NormalizedEvent>>,
    /// Records the chat holds before the run.
    before: Vec<Record>,
    /// The tools the send offers, as the wire names them.
    offered: Vec<serde_json::Value>,
}

fn chat() -> (SessionAddr, SessionTriple, DeploymentKey) {
    (
        SessionAddr("5e55105e55105e55".into()),
        SessionTriple {
            project_root: "/synthetic".into(),
            harness: "persistent".into(),
            session: "s1".into(),
        },
        DeploymentKey::new(1, &[7; 32]).creating(Cipher::None),
    )
}

/// The seams of a run on the clock `now`, whose calls go to `tools` and whose held calls are
/// answered by `held`.
fn seams<'a, T>(
    provider: &'a Scripted,
    now: &'a (dyn Fn() -> u64 + Sync),
    (tools, held): (
        &'a T,
        Option<&'a dyn broca_core::tool_plane::ProviderHeldLifecycle>,
    ),
) -> Seams<'a, Scripted, T> {
    Seams {
        ordered: None,
        steer_yields: None,
        provider,
        tools,
        bind: BindIdentity::new("/synthetic", "persistent", "s1"),
        out: None,
        cancel: Default::default(),
        stop: Default::default(),
        held,
        approval: &broca_core::capability::AllowAll,
        hook_plane: None,
        now_ms: now,
        session_address: None,
        compaction_plane: None,
        compaction_session: None,
        compaction_changes: false,
        keep_warm: None,
        account_reports: None,
        max_same_account_wait: Default::default(),
        auth_selection: None,
        step_progress: None,
        accepting_drain: None,
        model_call_ready: None,
        shutdown_seal: None,
        pause_for_auth_at_start: None,
        account_continue: None,
    }
}

/// Starts the run of `asks` in a new chat on `backend`. Dropping the future kills the process: what
/// `backend` and `parts` hold is what the next one finds.
async fn run_on<T: broca_core::tool_plane::ToolPlane>(
    backend: &'static MemoryBackend,
    parts: &mut MemoryParts,
    asks: Asks,
    now: &(dyn Fn() -> u64 + Sync),
    stop: tokio_util::sync::CancellationToken,
    warming: Option<keep_warm::SleepWarming>,
    calls: (
        &T,
        Option<&dyn broca_core::tool_plane::ProviderHeldLifecycle>,
    ),
) -> (
    Session<&'static MemoryBackend>,
    Vec<CallOptions>,
    crate::run::Finished,
    crate::run::Admission,
) {
    let (address, triple, deployment) = chat();
    let mut session = Session::create(backend, address, triple, &deployment, false)
        .await
        .unwrap();
    if !asks.before.is_empty() {
        session.append(&asks.before, true).await.unwrap();
    }
    let provider = Scripted {
        steps: Mutex::new(asks.steps.into()),
        asked: Mutex::new(Vec::new()),
        frozen: None,
    };
    let mut request = serde_json::json!({
        "model": {"provider_module_id": "stub", "model_id": "m"},
        "input": [{"role": "user", "content": [{"type": "text", "text": "wait a little"}]}],
    });
    if !asks.offered.is_empty() {
        let names = asks.offered.iter().map(|tool| tool["name"].clone());
        request["policy_allowed"] = names.collect::<Vec<_>>().into();
        request["tools"] = asks.offered.into();
    }
    let request: SubmissionRequest = serde_json::from_value(request).unwrap();
    let mut request = broca_core::RunRequest::from_submission(
        request,
        RunId("persistent".into()),
        BindIdentity::new("/synthetic", "persistent", "s1"),
        broca_protocol::SubmissionId(String::new()),
    );
    let control = broca_core::RunControl {
        cancel: Some(Default::default()),
        ..Default::default()
    };
    let mut admission = crate::admit::admission(
        &mut request,
        &control,
        &provider,
        Writer::operations(&session),
        Some(now_ms()),
    )
    .unwrap();
    admission.render_config = Arc::new(serde_json::to_value(&asks.frozen).unwrap());
    // A restart continues the run, so a test can resume it.
    admission.on_restart = Some(broca_protocol::request::OnRestart::Resume);
    let mut seams = seams(&provider, now, calls);
    seams.stop = stop;
    seams.keep_warm = warming.map(|(policy, driver)| {
        admission.keep_warm = Some(policy);
        driver as Arc<dyn broca_core::keep_warm_wait::KeepWarmDriver<_>>
    });
    let admitted = admission.clone();
    let finished = crate::run::run(&mut session, parts, admission, &seams)
        .await
        .unwrap();
    let asked = provider.asked.lock().unwrap().clone();
    (session, asked, finished, admitted)
}

/// A model that answers "done", with the renderer a run frozen with `render_config` was started on.
fn done_model(render_config: serde_json::Value) -> Scripted {
    Scripted {
        steps: Mutex::new(
            vec![finished(
                vec![ContentBlock::Text {
                    text: "done".into(),
                }],
                FinishReason::Stop,
            )]
            .into(),
        ),
        asked: Mutex::new(Vec::new()),
        frozen: Some((
            render_config,
            broca_core::render::CANONICAL_RENDERER_VERSION,
        )),
    }
}

fn tool_text(opts: &CallOptions, id: &str) -> String {
    opts.prompt
        .iter()
        .flat_map(|message| &message.content)
        .find_map(|block| match block {
            ContentBlock::ToolResult(result) if result.tool_call_id.0 == id => {
                Some(result.output.model_text())
            }
            _ => None,
        })
        .unwrap_or_else(|| panic!("no result for {id}"))
}

fn notes_in(opts: &CallOptions) -> Vec<String> {
    opts.prompt
        .iter()
        .filter(|message| message.role == Role::System)
        .filter_map(|message| match message.content.as_slice() {
            [ContentBlock::ProviderItem { data, .. }] => Some(
                serde_json::from_str::<serde_json::Value>(data).unwrap()["content"][0]["text"]
                    .as_str()
                    .unwrap()
                    .to_owned(),
            ),
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn the_clock_is_served_by_the_runner_and_a_sleep_records_its_wake_time_first() {
    let ran = run_persistent(
        vec![
            finished(
                vec![
                    clock_call("c1", persistent::CURR_TIME_TOOL, serde_json::json!({})),
                    clock_call(
                        "c2",
                        persistent::SLEEP_TOOL,
                        serde_json::json!({"duration_ms": 60}),
                    ),
                    clock_call(
                        "c3",
                        persistent::SLEEP_TOOL,
                        serde_json::json!({"duration_ms": 0}),
                    ),
                ],
                FinishReason::ToolCalls,
            ),
            finished(
                vec![ContentBlock::Text {
                    text: "done".into(),
                }],
                FinishReason::Stop,
            ),
        ],
        Vec::new(),
    )
    .await;
    assert_eq!(ran.reason, RunFinishReason::Completed);
    assert_eq!(ran.asked.len(), 2);
    let second = &ran.asked[1];
    assert!(tool_text(second, "c1").starts_with("It is "));
    assert!(tool_text(second, "c1").ends_with(" UTC."));
    let slept = tool_text(second, "c2");
    assert!(
        slept.starts_with("Wall time: ") && slept.ends_with(" seconds\nSleep completed."),
        "{slept}"
    );
    let seconds: f64 = slept["Wall time: ".len()..slept.find(" seconds").unwrap()]
        .parse()
        .unwrap();
    assert!(seconds >= 0.06, "slept {seconds}s");
    assert_eq!(tool_text(second, "c3"), persistent::sleep_range_error());

    // The sleep's intent, with its wake time, is durable before its answer; the clock never
    // reached a tool module.
    let records = ran.session.open_log_records().await.unwrap();
    let position = |matches: &dyn Fn(&Record) -> bool| {
        records
            .iter()
            .position(|(_, record)| matches(record))
            .unwrap()
    };
    let intent = position(
        &|record| matches!(record, Record::ToolIntent(intent) if intent.tool_call_id.0 == "c2"),
    );
    let Record::ToolIntent(sleep) = &records[intent].1 else {
        unreachable!()
    };
    assert_eq!(sleep.module_id, None);
    let (started, wake) = (sleep.dispatched_at_ms.unwrap(), sleep.wake_at_ms.unwrap());
    assert_eq!(wake - started, 60);
    let answer = position(
        &|record| matches!(record, Record::ToolReply(reply) if reply.result.tool_call_id.0 == "c2"),
    );
    assert!(intent < answer);
    assert!(!records.iter().any(|(_, record)| matches!(
        record,
        Record::ToolIntent(intent) if intent.tool_call_id.0 != "c2"
    )));

    // A reminder is recorded before each request, the second after the tool results; each
    // request carries every reminder recorded before it.
    let reminders: Vec<_> = records
        .iter()
        .filter_map(|(_, record)| match record {
            Record::PersistentNote(note) if note.kind == PersistentNoteKind::TimeReminder => {
                Some(note)
            }
            _ => None,
        })
        .collect();
    assert_eq!(reminders.len(), 2);
    assert_eq!(reminders[0].anchor, 1, "after the run's input");
    assert_eq!(reminders[1].anchor, 3, "after the tool results");
    let reminders_in = |opts: &CallOptions| -> Vec<String> {
        notes_in(opts)
            .into_iter()
            .filter(|text| text.starts_with("<current_time_reminder>"))
            .collect()
    };
    assert_eq!(
        reminders_in(&ran.asked[0]),
        [persistent::time_reminder_text(reminders[0].at_ms)]
    );
    assert_eq!(
        reminders_in(second),
        [
            persistent::time_reminder_text(reminders[0].at_ms),
            persistent::time_reminder_text(reminders[1].at_ms),
        ]
    );

    // After a restart the session reads back the same notes, which render the same items.
    let reloaded = Session::load(
        ran.backend,
        SessionAddr("5e55105e55105e55".into()),
        &SessionTriple {
            project_root: "/synthetic".into(),
            harness: "persistent".into(),
            session: "s1".into(),
        },
        &DeploymentKey::new(1, &[7; 32]).creating(Cipher::None),
    )
    .await
    .unwrap();
    let notes = &Writer::conversation(&reloaded).persistent_notes;
    assert_eq!(notes, &Writer::conversation(&ran.session).persistent_notes);
    let items: Vec<String> = notes
        .iter()
        .map(|note| crate::run::persistent::note_item(note).to_string())
        .collect();
    let sent: Vec<String> = second
        .prompt
        .iter()
        .filter_map(|message| match message.content.as_slice() {
            [ContentBlock::ProviderItem { data, .. }] => Some(data.to_string()),
            _ => None,
        })
        .collect();
    assert_eq!(items, sent);
}

/// The runner's clock calls run in the model's order: a `clock.curr_time` before a sleep is
/// answered with the batch's start, before the sleep starts; one after it once the sleep ends.
#[tokio::test]
async fn clock_calls_run_in_the_order_the_model_made_them() {
    let ran = run_persistent(
        vec![
            finished(
                vec![
                    clock_call("c1", persistent::CURR_TIME_TOOL, serde_json::json!({})),
                    clock_call(
                        "c2",
                        persistent::SLEEP_TOOL,
                        serde_json::json!({"duration_ms": 60}),
                    ),
                    clock_call("c3", persistent::CURR_TIME_TOOL, serde_json::json!({})),
                    clock_call(
                        "c4",
                        persistent::SLEEP_TOOL,
                        serde_json::json!({"duration_ms": 0}),
                    ),
                ],
                FinishReason::ToolCalls,
            ),
            finished(
                vec![ContentBlock::Text {
                    text: "done".into(),
                }],
                FinishReason::Stop,
            ),
        ],
        Vec::new(),
    )
    .await;
    assert_eq!(ran.reason, RunFinishReason::Completed);
    let records = ran.session.open_log_records().await.unwrap();
    let at = |id: &str, intent: bool| {
        records
            .iter()
            .position(|(_, record)| match record {
                Record::ToolIntent(started) => intent && started.tool_call_id.0 == id,
                Record::ToolReply(reply) => !intent && reply.result.tool_call_id.0 == id,
                _ => false,
            })
            .unwrap_or_else(|| panic!("no record for {id}"))
    };
    // Each call starts after the one before it: the first answer is in before the sleep's
    // intent, and the calls after the sleep are answered after it, in order.
    assert!(
        at("c1", false) < at("c2", true),
        "curr_time ran after the sleep started"
    );
    assert!(at("c2", true) < at("c2", false));
    assert!(at("c2", false) < at("c3", false));
    assert!(at("c3", false) < at("c4", false));
    let reply_at = |id: &str| match &records[at(id, false)].1 {
        Record::ToolReply(reply) => reply.result.output.model_text(),
        _ => unreachable!(),
    };
    assert!(reply_at("c3").starts_with("It is "));
    assert_eq!(reply_at("c4"), persistent::sleep_range_error());
}

/// A clock the test sets: milliseconds since the Unix epoch.
#[derive(Clone)]
struct TestClock(Arc<std::sync::atomic::AtomicU64>);

impl TestClock {
    fn at(ms: u64) -> Self {
        Self(Arc::new(std::sync::atomic::AtomicU64::new(ms)))
    }

    fn set(&self, ms: u64) {
        self.0.store(ms, std::sync::atomic::Ordering::SeqCst);
    }

    fn now(&self) -> u64 {
        self.0.load(std::sync::atomic::Ordering::SeqCst)
    }
}

/// When the shutdown cases start: a fixed instant, so every time they record is known.
const T0: u64 = 1_797_000_000_000;

/// What a run whose model asks for `calls` records, when the runner's shutdown comes 100 ms
/// (real time) into it with the clock at `stop_at`: the records before the restart, and after
/// the resumed run, which starts with the clock at `resume_at` and moves to `wake_at` 50 ms
/// later.
async fn shutdown_case(
    calls: Vec<ContentBlock>,
    stop_at: u64,
    (resume_at, wake_at): (u64, u64),
) -> (Vec<(u64, Record)>, Vec<(u64, Record)>) {
    let mut frozen = broca_provider::families::openai_responses_chatgpt_frozen_config("m");
    assert!(persistent::freeze(
        &mut frozen,
        persistent::PersistentReasoning::Chatgpt(chatgpt_mode(T0))
    ));
    let clock = TestClock::at(T0);
    let now = {
        let clock = clock.clone();
        move || clock.now()
    };
    let stop = tokio_util::sync::CancellationToken::new();
    tokio::spawn({
        let (stop, clock) = (stop.clone(), clock.clone());
        async move {
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            clock.set(stop_at);
            stop.cancel();
        }
    });
    let mut ran = run_inner(
        frozen,
        vec![finished(calls, FinishReason::ToolCalls)],
        Vec::new(),
        &now,
        stop,
        None,
    )
    .await;
    let before = ran.session.open_log_records().await.unwrap();
    // The resumed run finishes what is left, then the model answers.
    clock.set(resume_at);
    tokio::spawn({
        let clock = clock.clone();
        async move {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            clock.set(wake_at);
        }
    });
    let provider = done_model(ran.admission.render_config.as_ref().clone());
    let tools = StubToolPlane::new();
    let seams = seams(&provider, &now, (&tools, None));
    let resumed = crate::run::resume(&mut ran.session, &ran.parts, &seams)
        .await
        .unwrap();
    assert_eq!(resumed.reason, RunFinishReason::Completed);
    (before, ran.session.open_log_records().await.unwrap())
}

/// Each terminal answer recorded for `id`, in order: its outcome and the result's text.
fn answers(records: &[(u64, Record)], id: &str) -> Vec<String> {
    records
        .iter()
        .filter_map(|(_, record)| match record {
            Record::ToolReply(reply) if reply.result.tool_call_id.0 == id => {
                Some(reply.result.output.model_text())
            }
            _ => None,
        })
        .collect()
}

/// The start and wake time the intent of the sleep `id` recorded.
fn sleep_times(records: &[(u64, Record)], id: &str) -> Vec<(u64, u64)> {
    records
        .iter()
        .filter_map(|(_, record)| match record {
            Record::ToolIntent(intent) if intent.tool_call_id.0 == id => {
                Some((intent.dispatched_at_ms?, intent.wake_at_ms?))
            }
            _ => None,
        })
        .collect()
}

fn paused_for_restart(records: &[(u64, Record)]) -> bool {
    records.iter().any(|(_, record)| {
        matches!(record, Record::Pause(pause) if pause.reason == broca_protocol::PauseReason::Restart)
    })
}

pub(crate) fn sleep_call(id: &str, ms: u64) -> ContentBlock {
    clock_call(
        id,
        persistent::SLEEP_TOOL,
        serde_json::json!({"duration_ms": ms}),
    )
}

/// The runner's shutdown never ends a sleep: the sleep and the clock call after it get no answer,
/// the run pauses for the restart, and the resumed run keeps the sleep's original deadline and
/// answers each call once.
#[tokio::test]
async fn a_shutdown_leaves_the_sleep_to_the_resumed_run() {
    let calls = vec![
        sleep_call("s1", 10_000),
        clock_call("c2", persistent::CURR_TIME_TOOL, serde_json::json!({})),
    ];
    let (before, after) = shutdown_case(calls, T0 + 2_000, (T0 + 4_000, T0 + 10_000)).await;
    assert_eq!(sleep_times(&before, "s1"), [(T0, T0 + 10_000)]);
    assert!(
        answers(&before, "s1").is_empty(),
        "the shutdown answered the sleep"
    );
    assert!(answers(&before, "c2").is_empty());
    assert!(paused_for_restart(&before));
    // The resume slept to the original deadline, not a fresh one, and answered each call once.
    assert_eq!(sleep_times(&after, "s1"), [(T0, T0 + 10_000)]);
    assert_eq!(
        answers(&after, "s1"),
        ["Wall time: 10.0000 seconds\nSleep completed."]
    );
    assert_eq!(
        answers(&after, "c2"),
        [persistent::current_time_sentence(T0 + 10_000)]
    );
}

/// A shutdown that comes exactly at the wake time finds the sleep over: it is answered, and the
/// run pauses for the restart at its next boundary.
#[tokio::test]
async fn a_shutdown_at_the_wake_time_answers_the_sleep() {
    let (before, after) = shutdown_case(
        vec![sleep_call("s1", 10_000)],
        T0 + 10_000,
        (T0 + 10_000, T0 + 10_000),
    )
    .await;
    assert_eq!(
        answers(&before, "s1"),
        ["Wall time: 10.0000 seconds\nSleep completed."]
    );
    assert!(paused_for_restart(&before));
    assert_eq!(answers(&after, "s1").len(), 1, "answered once");
}

/// A repeat of a sleeping call's id is not answered before the restart: its error would be read
/// back as the sleep's. After the resume each copy has its own answer.
#[tokio::test]
async fn a_repeated_sleep_id_is_answered_after_the_sleep() {
    let calls = vec![sleep_call("x", 10_000), sleep_call("x", 10_000)];
    let (before, after) = shutdown_case(calls, T0 + 2_000, (T0 + 4_000, T0 + 10_000)).await;
    assert!(
        answers(&before, "x").is_empty(),
        "{:?}",
        answers(&before, "x")
    );
    let answered = answers(&after, "x");
    assert_eq!(answered.len(), 2, "{answered:?}");
    assert_eq!(answered[0], "Wall time: 10.0000 seconds\nSleep completed.");
    assert!(
        answered[1].contains("duplicate tool_call_id"),
        "{answered:?}"
    );
}

/// Sleeps in one reply follow each other: each starts when the call before it ends, and sleeps
/// for its full length.
#[tokio::test]
async fn sequential_sleeps_each_sleep_their_full_length() {
    let mut frozen = broca_provider::families::openai_responses_chatgpt_frozen_config("m");
    assert!(persistent::freeze(
        &mut frozen,
        persistent::PersistentReasoning::Chatgpt(chatgpt_mode(T0))
    ));
    let clock = TestClock::at(T0);
    // Simulated time runs a thousand times faster than real time.
    let ticker = tokio::spawn({
        let clock = clock.clone();
        async move {
            loop {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                clock.set(clock.now() + 5_000);
            }
        }
    });
    let now = {
        let clock = clock.clone();
        move || clock.now()
    };
    let ran = run_inner(
        frozen,
        vec![
            finished(
                vec![
                    sleep_call("s1", 10_000),
                    clock_call("c2", persistent::CURR_TIME_TOOL, serde_json::json!({})),
                    sleep_call("s3", 10_000),
                ],
                FinishReason::ToolCalls,
            ),
            finished(
                vec![ContentBlock::Text {
                    text: "done".into(),
                }],
                FinishReason::Stop,
            ),
        ],
        Vec::new(),
        &now,
        Default::default(),
        None,
    )
    .await;
    ticker.abort();
    assert_eq!(ran.reason, RunFinishReason::Completed);
    let records = ran.session.open_log_records().await.unwrap();
    let [(s1_start, s1_wake)] = sleep_times(&records, "s1")[..] else {
        panic!("one intent for s1")
    };
    let [(s3_start, s3_wake)] = sleep_times(&records, "s3")[..] else {
        panic!("one intent for s3")
    };
    assert_eq!(s1_wake - s1_start, 10_000);
    assert_eq!(s3_wake - s3_start, 10_000);
    assert!(
        s3_start >= s1_wake,
        "s3 started at {s3_start}, before s1 woke at {s1_wake}"
    );
    let reply_order: Vec<String> = records
        .iter()
        .filter_map(|(_, record)| match record {
            Record::ToolReply(reply) => Some(reply.result.tool_call_id.0.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(reply_order, ["s1", "c2", "s3"]);
}

fn queued_send(delivery: Option<&str>) -> Record {
    Record::QueuedSend(broca_session_store::record::QueuedSend {
        wait_for_account: None,
        replaces_send_id: None,
        refuse_spend_limit: None,
        submission_id: "sub-1".into(),
        send_id: None,
        input: vec![broca_protocol::content::Message::new(
            Role::User,
            vec![ContentBlock::Text {
                text: "are you there?".into(),
            }],
        )],
        setup: Vec::new(),
        written_at_ms: Some(1),
        ts_ms: None,
        request: None,
        receipt: None,
        delivery: delivery.map(str::to_owned),
        media: Vec::new(),
        message_marks: None,
        named_speaker: None,
        kept_notice: None,
    })
}

pub(crate) fn sleep_then_done(duration_ms: u64) -> Vec<Vec<NormalizedEvent>> {
    vec![
        finished(
            vec![clock_call(
                "c1",
                persistent::SLEEP_TOOL,
                serde_json::json!({"duration_ms": duration_ms}),
            )],
            FinishReason::ToolCalls,
        ),
        finished(
            vec![ContentBlock::Text {
                text: "done".into(),
            }],
            FinishReason::Stop,
        ),
    ]
}

/// Input that joins the running run (here an interrupting send) ends a sleep early with Codex's
/// interrupted output; a plain queued send waits for the run to end and leaves the sleep alone.
#[tokio::test]
async fn only_input_joining_the_run_ends_a_sleep_early() {
    let ran = run_persistent(
        sleep_then_done(3_600_000),
        vec![queued_send(Some("interrupt"))],
    )
    .await;
    let slept = tool_text(&ran.asked[1], "c1");
    assert!(
        slept.ends_with(" seconds\nSleep interrupted by new input."),
        "{slept}"
    );
    let ran = run_persistent(sleep_then_done(50), vec![queued_send(None)]).await;
    let slept = tool_text(&ran.asked[1], "c1");
    assert!(slept.ends_with(" seconds\nSleep completed."), "{slept}");
}

/// A sleep already past its wake time answers as completed even with input waiting: the wake
/// time is read first.
#[tokio::test]
async fn a_sleep_past_its_wake_time_completes_whatever_input_waits() {
    // Every clock reading is a second after the last, so the sleep's wake time has passed by the
    // time it first looks.
    static TICK: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let base = now_ms();
    let ticking = move || base + 1_000 * TICK.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let mut frozen = broca_provider::families::openai_responses_chatgpt_frozen_config("m");
    assert!(persistent::freeze(
        &mut frozen,
        persistent::PersistentReasoning::Chatgpt(chatgpt_mode(base))
    ));
    let ran = run_frozen_at(
        frozen,
        sleep_then_done(60),
        vec![queued_send(Some("interrupt"))],
        &ticking,
    )
    .await;
    let slept = tool_text(&ran.asked[1], "c1");
    assert!(slept.ends_with(" seconds\nSleep completed."), "{slept}");
}

/// Notes render only in a persistent run on their own route: an ordinary run, or a run on the
/// other route, leaves them out of its request.
#[tokio::test]
async fn notes_render_only_on_their_own_route() {
    let note = |kind: PersistentNoteKind, text: Option<&str>| {
        Record::PersistentNote(broca_session_store::record::PersistentNote {
            run_id: "earlier".into(),
            anchor: 0,
            kind,
            text: text.map(str::to_owned),
            at_ms: 1,
        })
    };
    let before = vec![
        note(
            PersistentNoteKind::ModeInstructions,
            Some("<persistent_mode>\nx\n</persistent_mode>"),
        ),
        note(PersistentNoteKind::ApiRenewal, None),
    ];
    let done = || {
        vec![finished(
            vec![ContentBlock::Text {
                text: "done".into(),
            }],
            FinishReason::Stop,
        )]
    };
    let items = |ran: &Ran| -> Vec<String> {
        ran.asked[0]
            .prompt
            .iter()
            .flat_map(|message| &message.content)
            .filter_map(|block| match block {
                ContentBlock::ProviderItem { data, .. } => Some(data.to_string()),
                _ => None,
            })
            .collect()
    };
    let ordinary = run_frozen(
        broca_provider::families::openai_responses_frozen_config("m"),
        done(),
        before.clone(),
    )
    .await;
    assert!(items(&ordinary).is_empty());
    let ordinary_chatgpt = run_frozen(
        broca_provider::families::openai_responses_chatgpt_frozen_config("m"),
        done(),
        before.clone(),
    )
    .await;
    assert!(items(&ordinary_chatgpt).is_empty());
    let api = run_frozen(api_frozen(), done(), before.clone()).await;
    let api_items = items(&api);
    assert_eq!(api_items.len(), 1);
    assert!(api_items[0].contains("configuration_update"));
    let chatgpt = run_persistent(done(), before).await;
    let chatgpt_items = items(&chatgpt);
    assert!(chatgpt_items
        .iter()
        .any(|item| item.contains("persistent_mode")));
    assert!(!chatgpt_items
        .iter()
        .any(|item| item.contains("configuration_update")));
}

pub(crate) fn api_frozen() -> broca_provider::wire::FrozenRenderConfig {
    let mut frozen = broca_provider::families::openai_responses_frozen_config("m");
    assert!(persistent::freeze(
        &mut frozen,
        persistent::PersistentReasoning::Api {
            deadline: persistent::API_DEADLINE.into()
        }
    ));
    frozen
}

fn deadline_item(deadline: &str) -> ContentBlock {
    ContentBlock::ProviderItem {
        data: format!(
            r#"{{"type":"reasoning_deadline","id":"rd_1","deadline":"{deadline}","reason":"activated"}}"#
        )
        .into(),
        provider_format: broca_protocol::content::EncryptedReasoningFormat::OpenAiResponses,
    }
}

fn read_call(id: &str) -> ContentBlock {
    clock_call(id, "read", serde_json::json!({"path": "a.rs"}))
}

/// Once the stored deadline has passed, the request after the tool results carries the renewal,
/// recorded with the step's start before it is sent, and only once per deadline.
#[tokio::test]
async fn an_api_key_run_renews_a_passed_deadline_once_before_the_send() {
    let ran = run_frozen(
        api_frozen(),
        vec![
            finished(
                vec![deadline_item("2020-01-01T00:00:00Z"), read_call("c1")],
                FinishReason::ToolCalls,
            ),
            finished(vec![read_call("c2")], FinishReason::ToolCalls),
            finished(
                vec![deadline_item("2999-01-01T00:00:00Z"), read_call("c3")],
                FinishReason::ToolCalls,
            ),
            finished(
                vec![ContentBlock::Text {
                    text: "done".into(),
                }],
                FinishReason::Stop,
            ),
        ],
        Vec::new(),
    )
    .await;
    assert_eq!(ran.reason, RunFinishReason::Completed);
    let renewals = |opts: &CallOptions| {
        opts.prompt
            .iter()
            .filter(|message| {
                matches!(message.content.as_slice(), [ContentBlock::ProviderItem { data, .. }]
                    if data.contains("configuration_update"))
            })
            .count()
    };
    let counts: Vec<_> = ran.asked.iter().map(renewals).collect();
    // No renewal before the first reply; one after the passed deadline, kept in every later
    // request; none again for the same deadline or once a new one arrived.
    assert_eq!(counts, [0, 1, 1, 1]);
    let records = ran.session.open_log_records().await.unwrap();
    let notes: Vec<_> = records
        .iter()
        .filter_map(|(_, record)| match record {
            Record::PersistentNote(note) => Some(note),
            _ => None,
        })
        .collect();
    assert_eq!(notes.len(), 1);
    assert_eq!(notes[0].kind, PersistentNoteKind::ApiRenewal);
    assert_eq!(notes[0].anchor, 3, "after the first tool results");
    // Recorded after the second step's start and before its request.
    let note_at = records
        .iter()
        .position(|(_, record)| matches!(record, Record::PersistentNote(_)))
        .unwrap();
    let step_start = records
        .iter()
        .position(|(_, record)| matches!(record, Record::StepStart(start) if start.step_id == 2))
        .unwrap();
    let reply = records
        .iter()
        .position(|(_, record)| matches!(record, Record::Assistant(reply) if reply.step_id == 2))
        .unwrap();
    assert!(
        step_start < note_at && note_at < reply,
        "{step_start} {note_at} {reply}"
    );
}

/// A reply cut off by the passed deadline ends the run as a permanent error with its own code,
/// keeping the partial reply.
#[tokio::test]
async fn a_deadline_cut_ends_the_run_with_its_own_code() {
    let mut cut = finished(
        vec![ContentBlock::Text {
            text: "partial".into(),
        }],
        FinishReason::Other,
    );
    cut.insert(
        1,
        NormalizedEvent::Control(ProviderControl::StepFinished {
            step_id: StepId(1),
            usage: Usage::default(),
            finish_reason: FinishReason::Other,
            raw_finish_reason: Some(format!(
                "incomplete:{}",
                persistent::DEADLINE_EXCEEDED_INCOMPLETE_REASON
            )),
            service_tier_used: None,
            speed_used: None,
            served_model: None,
            usage_iterations: None,
        }),
    );
    let ran = run_frozen(api_frozen(), vec![cut.clone()], Vec::new()).await;
    assert_eq!(ran.reason, RunFinishReason::Error);
    let records = ran.session.open_log_records().await.unwrap();
    let end = records
        .iter()
        .find_map(|(_, record)| match record {
            Record::RunEnd(end) => Some(end),
            _ => None,
        })
        .unwrap();
    let error = serde_json::to_value(end).unwrap();
    assert_eq!(
        error["error"]["provider_code"],
        persistent::REASONING_DEADLINE_PROVIDER_CODE,
        "{error}"
    );
    assert_eq!(error["error"]["class"], "permanent", "{error}");
    assert!(records.iter().any(|(_, record)| matches!(
        record,
        Record::Assistant(assistant) if assistant.message.content
            == [ContentBlock::Text { text: "partial".into() }]
    )));
    // The same reply on a run without the mode ends as it always did.
    let plain = run_frozen(
        broca_provider::families::openai_responses_frozen_config("m"),
        vec![cut],
        Vec::new(),
    )
    .await;
    assert_eq!(plain.reason, RunFinishReason::Completed);
}

/// An ordered send that can only start a new run (`idle_start` alone) can't join the running
/// one, so it leaves a sleep alone.
#[tokio::test]
async fn an_ordered_send_that_cannot_join_the_run_leaves_a_sleep_alone() {
    let ordered = Record::DeliveryOrdered(broca_session_store::record::DeliveryOrdered {
        submission_id: "sub-1".into(),
        order: serde_json::json!({"modes": ["idle_start"]}),
        sent_by: None,
    });
    let ran = run_persistent(sleep_then_done(50), vec![ordered, queued_send(None)]).await;
    let slept = tool_text(&ran.asked[1], "c1");
    assert!(slept.ends_with(" seconds\nSleep completed."), "{slept}");
}

/// A queued send that waits, sent with another service tier and with the list `modes` when given,
/// whose `pre_user` hooks changed its words, and which was promoted into the run `into` since.
pub(crate) fn promoted_send(modes: Option<&[&str]>, into: Option<&str>) -> Vec<Record> {
    let mut records = Vec::new();
    if let Some(modes) = modes {
        records.push(Record::DeliveryOrdered(
            broca_session_store::record::DeliveryOrdered {
                submission_id: "sub-1".into(),
                order: serde_json::json!({"modes": modes, "expires_at_ms": 1}),
                sent_by: None,
            },
        ));
    }
    let Record::QueuedSend(mut queued) = queued_send(None) else {
        unreachable!()
    };
    queued.request = Some(serde_json::json!({"service_tier_level": "fast"}).into());
    queued.receipt = Some(
        serde_json::json!({"hooks": {"ops": [], "final": [{
            "role": "user",
            "content": [{"type": "text", "text": "words the hooks left"}],
        }]}})
        .into(),
    );
    records.push(Record::QueuedSend(queued));
    records.extend(into.map(|run_id| {
        Record::SendPromoted(broca_session_store::record::SendPromoted {
            request_id: "ask-1".into(),
            caller: "reserved:chat".into(),
            send_id: "send-1".into(),
            submission_id: Some("sub-1".into()),
            outcome: broca_session_store::record::PromoteOutcome::Promoted,
            reason: None,
            run_id: Some(run_id.into()),
            at_ms: 1,
        })
    }));
    records
}

/// A promoted send joins its run's next step, with the words its hooks left when it was accepted.
/// What it was sent with doesn't hold it back: not a list that names no mode of a step, not an
/// expiry that has passed, not another service tier.
#[tokio::test]
async fn a_promoted_send_joins_the_next_step_once() {
    for modes in [None, Some(&["idle_start"][..]), Some(&["tool_result"])] {
        let sent = promoted_send(modes, Some("persistent"));
        let ran = run_persistent(sleep_then_done(1), sent).await;
        assert_joined_once(&ran, &format!("{modes:?}")).await;
    }
}

/// The run after the one a send was promoted into leaves it in the queue, whatever its own list
/// says: it waits for a turn of its own.
#[tokio::test]
async fn a_send_promoted_into_an_earlier_run_waits_for_its_own_turn() {
    for modes in [None, Some(&["steer"][..]), Some(&["tool_result", "steer"])] {
        let sent = promoted_send(modes, Some("earlier"));
        let ran = run_persistent(sleep_then_done(1), sent).await;
        let queue = &ran.session.operations.queue;
        assert_eq!(queue.len(), 1, "{modes:?}");
        let asked = serde_json::to_string(&ran.asked.last().unwrap().prompt).unwrap();
        assert!(!asked.contains("words the hooks left"), "{modes:?}");
        let records = ran.session.open_log_records().await.unwrap();
        assert!(!records.iter().any(|(_, record)| matches!(
            record,
            Record::Delivery(_) | Record::ResultAppend(_) | Record::SendEnded(_)
        )));
    }
}

/// A promoted send that asked to ride on a tool result is a message of its own at the next step,
/// as a steer is.
#[tokio::test]
async fn a_promoted_send_never_rides_on_a_tool_result() {
    let steps = vec![
        finished(vec![read_call("c1")], FinishReason::ToolCalls),
        finished(
            vec![ContentBlock::Text {
                text: "done".into(),
            }],
            FinishReason::Stop,
        ),
    ];
    let sent = promoted_send(Some(&["tool_result", "steer"]), Some("persistent"));
    let ran = run_persistent(steps, sent).await;
    assert_joined_once(&ran, "after a tool call").await;
    let records = ran.session.open_log_records().await.unwrap();
    assert!(!records
        .iter()
        .any(|(_, record)| matches!(record, Record::ResultAppend(_))));
}

async fn assert_joined_once(ran: &Ran, what: &str) {
    let records = ran.session.open_log_records().await.unwrap();
    let modes: Vec<_> = records
        .iter()
        .filter_map(|(_, record)| match record {
            Record::Delivery(delivery) => Some(delivery.mode.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(modes, ["steer"], "{what}");
    assert!(ran.session.operations.queue.is_empty(), "{what}");
    assert!(!records
        .iter()
        .any(|(_, record)| matches!(record, Record::SendEnded(_))));
    let asked: Vec<String> = ran
        .asked
        .iter()
        .map(|opts| serde_json::to_string(&opts.prompt).unwrap())
        .collect();
    let times = |words: &str| asked.last().unwrap().matches(words).count();
    assert_eq!(times("words the hooks left"), 1, "{what}: {asked:?}");
    assert_eq!(times("are you there?"), 0, "{what}: {asked:?}");
}

/// A pending Fast steer can neither land on a Standard step nor wake its clock. A
/// mismatched message is still subject to expiry, even during a persistent turn.
#[tokio::test]
async fn service_tier_mismatch_neither_joins_nor_wakes_a_sleep() {
    for expired in [false, true] {
        let mut order = serde_json::json!({"modes":["steer"]});
        if expired {
            order["expires_at_ms"] = serde_json::json!(1);
        }
        let ordered = Record::DeliveryOrdered(broca_session_store::record::DeliveryOrdered {
            submission_id: "sub-1".into(),
            order,
            sent_by: None,
        });
        let Record::QueuedSend(mut queued) = queued_send(None) else {
            unreachable!()
        };
        queued.request = Some(serde_json::json!({"service_tier_level":"fast"}).into());
        let ran = run_persistent(
            sleep_then_done(50),
            vec![ordered, Record::QueuedSend(queued)],
        )
        .await;
        let slept = tool_text(&ran.asked[1], "c1");
        assert!(slept.ends_with(" seconds\nSleep completed."), "{slept}");
        let records = ran.session.open_log_records().await.unwrap();
        assert!(!records
            .iter()
            .any(|(_, r)| matches!(r, Record::Delivery(_))));
        assert_eq!(ran.session.operations.queue.len(), usize::from(!expired));
        assert_eq!(records.iter().filter(|(_,r)| matches!(r, Record::SendEnded(e) if e.submission_id == "sub-1" && e.reason.as_ref().unwrap()["kind"] == "expired")).count(), usize::from(expired));
    }
}

/// Instructions a compaction cut carried to the window's start reach the next request, before
/// its first message, through the real seal, the run's prompt builder and the note projection.
#[tokio::test]
async fn notes_a_cut_carried_render_before_the_window() {
    let mode = "<persistent_mode>\nTrack the requested duration.\n</persistent_mode>";
    let before = vec![Record::PersistentNote(
        broca_session_store::record::PersistentNote {
            run_id: "r0".into(),
            anchor: 0,
            kind: PersistentNoteKind::ModeInstructions,
            text: Some(mode.into()),
            at_ms: 1,
        },
    )];
    let mut ran = run_persistent(
        vec![finished(
            vec![ContentBlock::Text {
                text: "done".into(),
            }],
            FinishReason::Stop,
        )],
        before,
    )
    .await;
    let carried_before_cut = |prompt: &[broca_protocol::content::Message]| {
        let first = prompt
            .iter()
            .position(|message| message.ordinal.is_some())
            .unwrap();
        let mode_at = prompt
            .iter()
            .position(|message| match message.content.as_slice() {
                [ContentBlock::ProviderItem { data, .. }] => data.contains("persistent_mode"),
                _ => false,
            });
        (first, mode_at)
    };
    // Cut after the run's input: the run's reply stays in the window.
    let records = ran.session.open_log_records().await.unwrap();
    let reply = records
        .iter()
        .find(|(_, record)| matches!(record, Record::Assistant(_)))
        .unwrap()
        .0;
    ran.session.seal(Some(reply), now_ms()).await.unwrap();
    let conversation = ran.session.conversation();
    assert_eq!(conversation.window_start(), 2, "the input is below the cut");
    // The instructions the session sent before carry over; this run's budget is carried too,
    // and its reminder, anchored after the input, left with it. The run sent no instructions of
    // its own: the session had sent the same ones.
    let kinds: Vec<_> = conversation
        .persistent_notes
        .iter()
        .map(|note| (note.kind, note.run_id.as_str()))
        .collect();
    assert_eq!(
        kinds,
        [
            (PersistentNoteKind::ModeInstructions, "r0"),
            (PersistentNoteKind::TurnBudget, "persistent"),
        ]
    );
    let opts = crate::run::persistent::prompt_for_test(&ran.session, &ran.admission).unwrap();
    let (first, none) = carried_before_cut(&opts.prompt);
    assert_eq!(none, None);
    let opts = crate::run::persistent::project(&ran.session, &ran.admission, opts);
    let (_, mode_at) = carried_before_cut(&opts.prompt);
    assert_eq!(
        mode_at,
        Some(first),
        "the carried instructions open the window"
    );
}

/// A step whose boundary runs again (a resumed pause during its request) keeps the notes
/// decision of its first start, here none because the deadline hadn't passed then, so its
/// request keeps its bytes. A new step decides afresh on the later clock.
#[tokio::test]
async fn a_step_started_again_keeps_its_first_notes_decision() {
    // Far enough ahead that step 2's first start is before it.
    let deadline = "2999-01-01T00:00:00Z";
    let deadline_ms = broca_provider::persistent_reasoning::parse_rfc3339_ms(deadline).unwrap();
    let ran = run_frozen(
        api_frozen(),
        vec![
            finished(
                vec![deadline_item(deadline), read_call("c1")],
                FinishReason::ToolCalls,
            ),
            finished(
                vec![ContentBlock::Text {
                    text: "done".into(),
                }],
                FinishReason::Stop,
            ),
        ],
        Vec::new(),
    )
    .await;
    assert_eq!(ran.reason, RunFinishReason::Completed);
    // The session as it stood right after step 2's start.
    let records = ran.session.open_log_records().await.unwrap();
    let started = records
        .iter()
        .position(|(_, record)| matches!(record, Record::StepStart(start) if start.step_id == 2))
        .unwrap();
    let at_start: Vec<Record> = records[..=started]
        .iter()
        .filter(|(_, record)| !matches!(record, Record::WriterOpened(_)))
        .map(|(_, record)| record.clone())
        .collect();
    assert!(!at_start
        .iter()
        .any(|record| matches!(record, Record::PersistentNote(_))));
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let mut session = Session::create(
        backend,
        SessionAddr("5e55105e55105e56".into()),
        SessionTriple {
            project_root: "/synthetic".into(),
            harness: "persistent".into(),
            session: "s2".into(),
        },
        &DeploymentKey::new(1, &[7; 32]).creating(Cipher::None),
        false,
    )
    .await
    .unwrap();
    session.append(&at_start, true).await.unwrap();
    let later = deadline_ms + 1_000;
    // At its first start, the decision on the later clock would renew.
    let first = crate::run::persistent::boundary_due(&session, &ran.admission, 2, later)
        .await
        .unwrap();
    assert_eq!(first.len(), 1, "a first start renews the passed deadline");
    // The step's boundary runs again: a second start of step 2.
    let Record::StepStart(again) = &records[started].1 else {
        unreachable!()
    };
    session
        .append(&[Record::StepStart(again.clone())], true)
        .await
        .unwrap();
    let rerun = crate::run::persistent::boundary_due(&session, &ran.admission, 2, later)
        .await
        .unwrap();
    assert!(rerun.is_empty(), "step 2 decided its notes again");
}

/// A ChatGPT run's first request carries, in Codex's order, the `<persistent_mode>`
/// instructions, a fresh task budget counted from the run's start, and a time reminder, each
/// recorded before the request. A later step of the run adds no second budget.
#[tokio::test]
async fn a_chatgpt_run_starts_with_its_instructions_and_a_fresh_budget() {
    let ran = run_persistent(sleep_then_done(1), Vec::new()).await;
    assert_eq!(ran.reason, RunFinishReason::Completed);
    let frozen: broca_provider::wire::FrozenRenderConfig =
        serde_json::from_value(ran.admission.render_config.as_ref().clone()).unwrap();
    let mode = persistent::chatgpt(&frozen).unwrap();
    let records = ran.session.open_log_records().await.unwrap();
    let notes: Vec<_> = records
        .iter()
        .filter_map(|(_, record)| match record {
            Record::PersistentNote(note) => Some(note),
            _ => None,
        })
        .collect();
    let kinds: Vec<_> = notes.iter().map(|note| note.kind).collect();
    assert_eq!(
        kinds,
        [
            PersistentNoteKind::ModeInstructions,
            PersistentNoteKind::TurnBudget,
            PersistentNoteKind::TimeReminder,
            PersistentNoteKind::TimeReminder,
        ]
    );
    assert_eq!(
        notes[1].at_ms, mode.budget_start_ms,
        "the budget counts from the start"
    );
    let first = notes_in(&ran.asked[0]);
    assert_eq!(
        first,
        [
            persistent::mode_instructions_text(&mode.instructions, false),
            persistent::turn_budget_text(&mode.turn_budget, mode.budget_start_ms),
            persistent::time_reminder_text(notes[2].at_ms),
        ]
    );
    // The second request replays them where they were recorded.
    assert_eq!(notes_in(&ran.asked[1])[..3], first[..]);
}

/// A later run of the session sends the `<persistent_mode>` instructions again only when they
/// changed, then with Codex's replacement notice; every run starts its own budget.
#[tokio::test]
async fn a_later_run_resends_the_instructions_only_when_they_changed() {
    let earlier = |text: String| {
        Record::PersistentNote(broca_session_store::record::PersistentNote {
            run_id: "earlier".into(),
            anchor: 0,
            kind: PersistentNoteKind::ModeInstructions,
            text: Some(text),
            at_ms: 1,
        })
    };
    let done = || {
        vec![finished(
            vec![ContentBlock::Text {
                text: "done".into(),
            }],
            FinishReason::Stop,
        )]
    };
    let instructions = chatgpt_mode(0).instructions;
    let added = |ran: &Ran| -> Vec<(PersistentNoteKind, Option<String>)> {
        Writer::conversation(&ran.session)
            .persistent_notes
            .iter()
            .filter(|note| note.run_id == "persistent")
            .map(|note| (note.kind, note.text.clone()))
            .filter(|(kind, _)| *kind != PersistentNoteKind::TimeReminder)
            .collect()
    };
    for replaced in [false, true] {
        let same = run_persistent(
            done(),
            vec![earlier(persistent::mode_instructions_text(
                &instructions,
                replaced,
            ))],
        )
        .await;
        let kinds: Vec<_> = added(&same).into_iter().map(|(kind, _)| kind).collect();
        assert_eq!(
            kinds,
            [PersistentNoteKind::TurnBudget],
            "replaced {replaced}"
        );
    }
    let changed = run_persistent(
        done(),
        vec![earlier(persistent::mode_instructions_text(
            "Older instructions.",
            false,
        ))],
    )
    .await;
    let notes = added(&changed);
    assert_eq!(notes.len(), 2);
    assert_eq!(
        notes[0],
        (
            PersistentNoteKind::ModeInstructions,
            Some(persistent::mode_instructions_text(&instructions, true)),
        )
    );
    assert_eq!(notes[1].0, PersistentNoteKind::TurnBudget);
}

/// A persistent run's start raises the session's `record-fields/v8` floor even when nothing
/// else it writes needs it (an API-key reply with no timing items): the mode in its render
/// config does. An ordinary run raises nothing.
#[tokio::test]
async fn a_persistent_run_start_requires_the_v8_floor() {
    let done = || {
        vec![finished(
            vec![ContentBlock::Text {
                text: "done".into(),
            }],
            FinishReason::Stop,
        )]
    };
    let has_v8 = |ran: &Ran| {
        ran.session
            .head()
            .features
            .iter()
            .any(|feature| feature == broca_records::floor::PERSISTENT_REASONING_FEATURE)
    };
    let api = run_frozen(api_frozen(), done(), Vec::new()).await;
    let records = api.session.open_log_records().await.unwrap();
    assert!(!records
        .iter()
        .any(|(_, record)| matches!(record, Record::PersistentNote(_))));
    assert!(has_v8(&api));
    let plain = run_frozen(
        broca_provider::families::openai_responses_frozen_config("m"),
        done(),
        Vec::new(),
    )
    .await;
    assert!(!has_v8(&plain));
}

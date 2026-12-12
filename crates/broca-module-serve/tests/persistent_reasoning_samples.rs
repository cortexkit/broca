//! Persistent reasoning through the real serve path: the `reasoning_mode` refusals a send meets
//! before anything is written, and reader samples of persistent runs.
//!
//! The rig's scripted provider answers in place of OpenAI; everything else is the real
//! producer: the store's run loop (which serves ChatGPT's clock tools itself and records its
//! notes), the session's log, `session.read`, `session.history`, `session.head` and the
//! subscribe projection. Each run's render config is frozen in persistent mode, as admission
//! freezes it for a model the catalog says takes the mode (admission's own decision is tested
//! in `broca-catalog` and the executor). Identities are synthetic and no call leaves the test.
//!
//! With `BROCA_PERSISTENT_SAMPLE_DIR` set, the sample test writes each captured reply there with
//! a `SHA256SUMS` file, for the modules and apps that read these replies to check against.

mod delivery_rig;

use broca_protocol::content::{ContentBlock, EncryptedReasoningFormat, ToolCall};
use broca_protocol::provider::{NormalizedEvent, ProviderControl};
use broca_protocol::{AssistantMessage, FinishReason, MessageId, StepId, ToolCallId, Usage};
use broca_provider::persistent_reasoning as persistent;
use delivery_rig::{result, Rig, Step};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::time::Duration;
use subc_protocol::Frame;

fn is_run_finished(frame: &Frame, run_id: &str) -> bool {
    serde_json::from_slice::<Value>(&frame.body).is_ok_and(|body| {
        let event = body.get("event").or_else(|| body.get("unit"));
        event.is_some_and(|event| event["type"] == "run_finished" && event["run_id"] == run_id)
    })
}

fn error_body(frame: &Frame) -> Value {
    assert_eq!(
        frame.header.ty,
        subc_protocol::FrameType::Error,
        "{}",
        String::from_utf8_lossy(&frame.body)
    );
    serde_json::from_slice(&frame.body).unwrap()
}

/// A send naming the mode together with an effort is refused `invalid_params` naming
/// `reasoning_mode`, and nothing is written. (A run left no tools is refused at admission,
/// once the model is known to take the mode: see the executor's `persistent_admission`.)
#[tokio::test]
async fn a_mode_with_an_effort_is_refused_before_anything_is_written() {
    let mut rig = Rig::start("persistent-refusals").await;
    for (send_id, extra) in [
        (
            "with-variant",
            json!({"reasoning_mode": "persistent",
                   "model": {"provider": "fake", "model": "fake", "variant": "high"}}),
        ),
        (
            "with-effort",
            json!({"reasoning_mode": "persistent", "reasoning_effort": "high"}),
        ),
    ] {
        let refused = rig.send_with(send_id, "work", None, extra).await;
        let error = error_body(&refused);
        assert_eq!(error["code"], "invalid_params", "{send_id}: {error}");
        assert_eq!(
            error["detail"]["field"], "reasoning_mode",
            "{send_id}: {error}"
        );
        assert!(rig.records().await.is_empty(), "{send_id} wrote records");
    }
    rig.finish().await;
}

fn chatgpt_frozen() -> broca_provider::wire::FrozenRenderConfig {
    let mut frozen =
        broca_provider::families::openai_responses_chatgpt_frozen_config("gpt-6.3-astra");
    let start_ms = broca_core::run::epoch_millis().unwrap();
    let texts = persistent::served_persistent_texts(
        &json!({"models": [{"slug": "gpt-6.3-astra", "model_messages": {
            "persistent_instructions": "Work until the task is done; check the clock as you go.",
            "persistent_turn_budget": {
                "instructions": "You have a time budget for this task.",
                "deadline_template": "The task deadline is {{ deadline }}.",
                "budget_seconds": 86400,
                "refresh_interval_seconds": 43200
            }
        }}]}),
        "gpt-6.3-astra",
    )
    .unwrap();
    assert!(persistent::freeze(
        &mut frozen,
        persistent::PersistentReasoning::Chatgpt(texts.freeze(start_ms))
    ));
    frozen
}

fn api_frozen() -> broca_provider::wire::FrozenRenderConfig {
    let mut frozen = broca_provider::families::openai_responses_frozen_config("gpt-6.3-astra");
    assert!(persistent::freeze(
        &mut frozen,
        persistent::PersistentReasoning::Api {
            deadline: persistent::API_DEADLINE.into()
        }
    ));
    frozen
}

fn call(id: &str, name: &str, input: Value) -> ContentBlock {
    ContentBlock::ToolCall(ToolCall {
        tool_call_id: ToolCallId(id.into()),
        tool_name: name.into(),
        input: input.into(),
        thought_signature: None,
        provider_state: None,
    })
}

fn api_item(item: Value) -> ContentBlock {
    ContentBlock::ProviderItem {
        data: item.to_string().into(),
        provider_format: EncryptedReasoningFormat::OpenAiResponses,
    }
}

/// A finished model step answering `content`.
fn finished(content: Vec<ContentBlock>, finish_reason: FinishReason) -> Vec<NormalizedEvent> {
    vec![
        NormalizedEvent::Control(ProviderControl::AssistantMessage {
            message: AssistantMessage {
                message_id: MessageId("m".into()),
                content,
            },
        }),
        NormalizedEvent::Control(ProviderControl::Finished {
            usage: Usage::default(),
            finish_reason,
            retries_used: 0,
        }),
    ]
}

/// A reply cut off because the run's deadline passed, keeping its partial text.
fn deadline_cut(partial: &str) -> Vec<NormalizedEvent> {
    vec![
        NormalizedEvent::Control(ProviderControl::AssistantMessage {
            message: AssistantMessage {
                message_id: MessageId("m".into()),
                content: vec![ContentBlock::Text {
                    text: partial.into(),
                }],
            },
        }),
        NormalizedEvent::Control(ProviderControl::StepFinished {
            step_id: StepId(2),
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
        NormalizedEvent::Control(ProviderControl::Finished {
            usage: Usage::default(),
            finish_reason: FinishReason::Other,
            retries_used: 0,
        }),
    ]
}

/// The capture a reader sees of a run: each reply's body under its file name.
type Files = Vec<(String, Vec<u8>)>;

/// The replies of the read operations named in `reads`, each saved as `{tag}.{name}.json`.
async fn read_all(rig: &mut Rig, tag: &str, reads: &[(&str, &str, Value)]) -> (Value, Files) {
    let mut files = Vec::new();
    let mut status = Value::Null;
    for (name, method, params) in reads {
        let reply = rig
            .request(7, json!({"method": method, "params": params}))
            .await;
        assert_eq!(
            reply.header.ty,
            subc_protocol::FrameType::Response,
            "{method}: {}",
            String::from_utf8_lossy(&reply.body)
        );
        if matches!(*method, "run.status" | "run.result") && status.is_null() {
            status = result(&reply);
        }
        files.push((format!("{tag}.{name}.json"), reply.body));
    }
    (status, files)
}

/// The reads every capture takes of a run once it ended.
fn reads_after(run_id: &str) -> Vec<(&'static str, &'static str, Value)> {
    vec![
        ("session_read", "session.read", json!({"limit": 50})),
        ("session_history", "session.history", json!({})),
        ("session_head", "session.head", json!({})),
        ("run_status", "run.status", json!({"run_id": run_id})),
        ("run_result", "run.result", json!({"run_id": run_id})),
    ]
}

/// The subscribe frames from the session's start until `until` matches, as JSON lines.
async fn subscribed(
    rig: &mut Rig,
    channel: u16,
    quiet: Duration,
    until: impl Fn(&Frame) -> bool,
) -> Vec<u8> {
    rig.bind(channel).await;
    let frames = rig
        .subscribe_collect_bound_until(channel, json!({"from": "start"}), quiet, until)
        .await;
    let mut lines = Vec::new();
    for frame in &frames {
        lines.extend_from_slice(&frame.body);
        lines.push(b'\n');
    }
    lines
}

/// Sends one persistent send on `rig` with `extra` merged in, and returns its run id.
async fn send_persistent(rig: &mut Rig, tag: &str, extra: Value) -> String {
    let mut params = json!({"reasoning_mode": "persistent"});
    for (key, value) in extra.as_object().unwrap() {
        params[key] = value.clone();
    }
    let sent = rig
        .send_with(
            &format!("{tag}-send"),
            "Measure the work, then report.",
            None,
            params,
        )
        .await;
    result(&sent)["run_id"].as_str().unwrap().to_owned()
}

/// Runs one persistent send on `rig` and captures what readers see of it once it ended.
async fn capture(rig: &mut Rig, tag: &str) -> (Value, Files) {
    let run_id = send_persistent(rig, tag, json!({})).await;
    rig.wait_for_finished(1).await;
    rig.wait_idle().await;
    let (status, mut files) = read_all(rig, tag, &reads_after(&run_id)).await;
    let subscribe = subscribed(rig, 9, Duration::ZERO, |frame| {
        is_run_finished(frame, &run_id)
    })
    .await;
    files.push((format!("{tag}.subscribe.jsonl"), subscribe));
    (status, files)
}

/// The ChatGPT run's model steps: a `clock.curr_time` before a `clock.sleep` of `sleep_ms`, then
/// a final answer.
fn chatgpt_steps(rig: &Rig, sleep_ms: u64) {
    rig.script.push(&[
        Step::Stream(vec![
            call("clock-1", persistent::CURR_TIME_TOOL, json!({})),
            call(
                "clock-2",
                persistent::SLEEP_TOOL,
                json!({"duration_ms": sleep_ms}),
            ),
        ]),
        Step::Stream(vec![ContentBlock::Text {
            text: "Measured; the work took under a second.".into(),
        }]),
    ]);
}

/// The API-key run's model steps: OpenAI's timing items and a tool call, then a reply the
/// run's deadline cuts.
fn api_steps(rig: &Rig) {
    rig.script.normalized_steps.lock().unwrap().extend([
        finished(
            vec![
                api_item(json!({"type": "reasoning_deadline", "id": "rd_sample",
                                "deadline": "2026-12-13T12:00:00Z", "reason": "activated"})),
                api_item(json!({"type": "clock_call", "id": "ck_sample",
                                "call_id": "ckc_sample", "status": "completed"})),
                api_item(json!({"type": "clock_call_output", "id": "cko_sample",
                                "call_id": "ckc_sample", "output": "2026-12-12T12:00:00Z"})),
                call("call-1", "work", json!({})),
            ],
            FinishReason::ToolCalls,
        ),
        deadline_cut("Partial findings so far"),
    ]);
}

/// The clock tools ran in the order the model asked for them: `clock.curr_time`'s start comes
/// before `clock.sleep`'s in the subscribe stream.
fn assert_clock_order(subscribe: &[u8]) {
    let started: Vec<String> = String::from_utf8_lossy(subscribe)
        .lines()
        .filter_map(|line| {
            let body: Value = serde_json::from_str(line).ok()?;
            let event = body.get("event")?;
            (event["type"] == "tool_started")
                .then(|| event["tool_call_id"].as_str().map(str::to_owned))?
        })
        .collect();
    assert_eq!(started, ["clock-1", "clock-2"], "tool_started order");
}

/// Writes `files` under `dir/sub` with a `SHA256SUMS` file.
fn write_samples(dir: &std::path::Path, sub: &str, mut files: Files) {
    let dir = dir.join(sub);
    std::fs::create_dir_all(&dir).unwrap();
    files.sort_unstable_by(|(left, _), (right, _)| left.cmp(right));
    let mut sums = String::new();
    for (name, bytes) in files {
        use std::fmt::Write;
        writeln!(sums, "{:x}  {name}", Sha256::digest(&bytes)).unwrap();
        std::fs::write(dir.join(name), bytes).unwrap();
    }
    std::fs::write(dir.join("SHA256SUMS"), sums).unwrap();
}

/// Reader samples of the two routes' persistent runs (`v1.2`): what `session.read`,
/// `session.history`, `session.head`, `run.status`, `run.result` and the subscribe stream show
/// once each run ended, and, for the ChatGPT run, the same while it sleeps, before the sleep's
/// result exists.
#[tokio::test]
async fn persistent_reasoning_reader_samples() {
    // A ChatGPT sign-in: the runner serves `clock.curr_time` and `clock.sleep` itself.
    let mut chatgpt = Rig::start("persistent-chatgpt").await;
    *chatgpt.script.media_frozen.lock().unwrap() = Some(chatgpt_frozen());
    chatgpt_steps(&chatgpt, 20);
    let (status, mut files) = capture(&mut chatgpt, "chatgpt").await;
    assert_eq!(status["state"], "completed", "{status}");
    let read = String::from_utf8(files[0].1.clone()).unwrap();
    assert!(
        read.contains("clock.curr_time") && read.contains("clock.sleep"),
        "{read}"
    );
    assert!(read.contains("Sleep completed."), "{read}");
    let subscribe = &files
        .iter()
        .find(|(name, _)| name.ends_with("subscribe.jsonl"))
        .unwrap()
        .1;
    assert_clock_order(subscribe);
    chatgpt.finish().await;

    // The same run while it sleeps: the sleep has started and has no result yet.
    let mut sleeping = Rig::start("persistent-sleeping").await;
    *sleeping.script.media_frozen.lock().unwrap() = Some(chatgpt_frozen());
    chatgpt_steps(&sleeping, 4_000);
    let run_id = send_persistent(&mut sleeping, "chatgpt_sleeping", json!({})).await;
    let sleep_started = |frame: &Frame| {
        serde_json::from_slice::<Value>(&frame.body).is_ok_and(|body| {
            body.get("event").is_some_and(|event| {
                event["type"] == "tool_started" && event["tool_call_id"] == "clock-2"
            })
        })
    };
    let baseline = subscribed(&mut sleeping, 9, Duration::from_millis(200), sleep_started).await;
    let (status, mid) = read_all(
        &mut sleeping,
        "chatgpt_sleeping",
        &[
            ("run_status", "run.status", json!({"run_id": run_id})),
            ("session_head", "session.head", json!({})),
            ("session_read", "session.read", json!({"limit": 50})),
        ],
    )
    .await;
    assert_eq!(status["state"], "active", "{status}");
    let page = String::from_utf8(mid[2].1.clone()).unwrap();
    assert!(
        page.contains("clock.sleep") && !page.contains("Sleep completed."),
        "{page}"
    );
    assert_clock_order(&baseline);
    files.extend(mid);
    files.push(("chatgpt_sleeping.subscribe_baseline.jsonl".into(), baseline));
    sleeping.wait_for_finished(1).await;
    sleeping.finish().await;

    // An API key: OpenAI's timing items are stored as provider items, and the run's deadline
    // cuts its second reply.
    let mut api = Rig::start("persistent-api").await;
    *api.script.media_frozen.lock().unwrap() = Some(api_frozen());
    api_steps(&api);
    let (status, api_files) = capture(&mut api, "api_deadline").await;
    assert_eq!(status["state"], "error", "{status}");
    assert_eq!(
        status["error"]["provider_code"],
        persistent::REASONING_DEADLINE_PROVIDER_CODE
    );
    assert_eq!(status["error"]["class"], "permanent");
    let read = String::from_utf8(api_files[0].1.clone()).unwrap();
    assert!(read.contains("Partial findings so far"), "{read}");
    files.extend(api_files);
    api.finish().await;

    if let Some(dir) = std::env::var_os("BROCA_PERSISTENT_SAMPLE_DIR") {
        write_samples(std::path::Path::new(&dir), "v1.2", files);
    }
}

/// The compaction provider the plan names, as Magic Context is bound.
const COMPACTION: &str = "sample-compaction";

/// Admits every plan as sent, with the `work` tool and a system text, as a fetch would.
struct SamplePlan;

#[async_trait::async_trait]
impl broca_fetch_plan::PlanAdmitter for SamplePlan {
    async fn admit(
        &self,
        plan: &broca_fetch_plan::Plan,
        _: &broca_protocol::BindIdentity,
        _: Option<&broca_protocol::SessionScope>,
    ) -> Result<broca_fetch_plan::Admitted, broca_fetch_plan::Refusal> {
        Ok(broca_fetch_plan::Admitted {
            manifest: broca_records::record::PlanManifest {
                route_providers: Vec::new(),
                rich_ui: None,
                plan: broca_records::record::OpaqueJson::from_json_text(plan.text.clone()).unwrap(),
                plan_identity: plan.identity.clone(),
                composition_digest: plan.composition_digest.clone(),
                fetches: vec![],
                tools: std::sync::Arc::new(vec![serde_json::from_value(json!({
                    "name": "work",
                    "description": "does work",
                    "input_schema": {"type": "object"},
                }))
                .unwrap()]),
                system_text: "You are a synthetic worker.".into(),
                system_digest: "system".into(),
                join_version: 1,
                role_versions: Default::default(),
                declarations: vec![],
            },
        })
    }
}

/// A plan naming [`COMPACTION`] as the session's compaction provider.
fn compacting_plan() -> Value {
    let composition = json!({"providers": [{"provider": COMPACTION, "tools": []}],
        "step_transform_items": [], "compaction": {"provider": COMPACTION}});
    json!({"tool_items": [], "system_text_items": [], "step_transform_items": [],
        "composition_digest":
            cortexkit_role_tool_provider::catalog::composition_digest(&composition).unwrap(),
        "composition": composition,
        "compaction_item": {"provider": COMPACTION, "preset": "default", "params": {}}})
}

/// A compaction provider that is always ready, never hands over a view, and keeps every
/// `compaction.notice` it is sent.
#[derive(Default)]
struct RecordingCompaction {
    notices: std::sync::Mutex<Vec<Value>>,
}

#[async_trait::async_trait]
impl broca_core::CompactionPlane for RecordingCompaction {
    async fn provider_capabilities(&self, provider: &str) -> broca_core::ProviderCapabilities {
        assert_eq!(provider, COMPACTION);
        broca_core::ProviderCapabilities::Declared(vec!["compaction-provider/v2".into()])
    }

    async fn setup(
        &self,
        _: &str,
        _: &broca_protocol::BindIdentity,
        _: Option<&broca_protocol::SessionScope>,
        _: broca_core::compaction_provider::setup::SetupRequest,
    ) -> Result<
        broca_core::compaction_provider::setup::SetupAnswer,
        broca_core::CompactionUnavailable,
    > {
        panic!("a session on the current compaction contract never calls the first protocol")
    }

    async fn call_v2(
        &self,
        provider: &str,
        _: &broca_protocol::BindIdentity,
        _: Option<&broca_protocol::SessionScope>,
        method: &str,
        params: Value,
        _: u64,
    ) -> Result<Box<serde_json::value::RawValue>, broca_core::compaction_v2::runtime::CallError>
    {
        assert_eq!(provider, COMPACTION);
        let answer = match method {
            "compaction.setup" => "ready",
            "compaction.notice" => {
                self.notices.lock().unwrap().push(params);
                "received"
            }
            "compaction.ride" => "nothing",
            other => panic!("unexpected compaction method {other}"),
        };
        Ok(serde_json::value::to_raw_value(&json!({"answer": answer})).unwrap())
    }
}

/// Runs one persistent send on a planned session whose compaction provider records what it is
/// told, and captures what Magic Context reads: the bare `session.entries` page of the
/// compaction route, the `compaction.notice` messages, and the run's `run.result`.
async fn capture_compaction(rig: &mut Rig, tag: &str) -> (Value, Files) {
    let plane = std::sync::Arc::new(RecordingCompaction::default());
    rig.set_compaction_plane(plane.clone());
    rig.registry()
        .set_plan_admitter(std::sync::Arc::new(SamplePlan));
    let run_id = send_persistent(
        rig,
        tag,
        json!({"plan": compacting_plan(), "context_limit": 200_000, "tools": null}),
    )
    .await;
    rig.wait_for_finished(1).await;
    rig.wait_idle().await;
    let (result, mut files) = read_all(
        rig,
        tag,
        &[("run_result", "run.result", json!({"run_id": run_id}))],
    )
    .await;
    rig.bind_compaction(8, COMPACTION).await;
    let entries = rig
        .request(
            8,
            json!({"method": "session.entries",
                   "params": {"select": {"by": "after"}, "detail": "full"}}),
        )
        .await;
    assert_eq!(
        entries.header.ty,
        subc_protocol::FrameType::Response,
        "{}",
        String::from_utf8_lossy(&entries.body)
    );
    files.push((format!("{tag}.session_entries.json"), entries.body.to_vec()));
    let notices = plane.notices.lock().unwrap().clone();
    assert!(!notices.is_empty(), "the run raised no compaction.notice");
    let mut lines = Vec::new();
    for notice in &notices {
        lines.extend(serde_json::to_vec(notice).unwrap());
        lines.push(b'\n');
    }
    files.push((format!("{tag}.compaction_notices.jsonl"), lines));
    (result, files)
}

/// Magic Context's reader samples (`v1.1`): the compaction route's bare `session.entries` page,
/// the `compaction.notice` messages and `run.result`, for the same two persistent runs.
#[tokio::test]
async fn persistent_reasoning_compaction_samples() {
    let mut chatgpt = Rig::start("persistent-compaction-chatgpt").await;
    *chatgpt.script.media_frozen.lock().unwrap() = Some(chatgpt_frozen());
    chatgpt_steps(&chatgpt, 20);
    let (result, mut files) = capture_compaction(&mut chatgpt, "chatgpt").await;
    assert_eq!(result["state"], "completed", "{result}");
    let entries = String::from_utf8(files[1].1.clone()).unwrap();
    assert!(
        entries.contains("clock.curr_time") && entries.contains("clock.sleep"),
        "{entries}"
    );
    chatgpt.finish().await;

    let mut api = Rig::start("persistent-compaction-api").await;
    *api.script.media_frozen.lock().unwrap() = Some(api_frozen());
    api_steps(&api);
    let (result, api_files) = capture_compaction(&mut api, "api_deadline").await;
    assert_eq!(result["state"], "error", "{result}");
    assert_eq!(
        result["error"]["provider_code"],
        persistent::REASONING_DEADLINE_PROVIDER_CODE
    );
    files.extend(api_files);
    api.finish().await;

    if let Some(dir) = std::env::var_os("BROCA_PERSISTENT_SAMPLE_DIR") {
        write_samples(std::path::Path::new(&dir), "v1.1", files);
    }
}

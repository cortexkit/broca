//! What a stopped answer leaves behind (`stopped_reply`, llm-runner §6.2).
//!
//! Every test here drives the real serve path, store actor, run loop and encrypted session
//! store in-process (the shared `delivery_rig`), with no `ck-subc` or other external binary;
//! two tests also put the real OpenAI Chat HTTP transport in front of a loopback SSE server
//! so cancellation, dropped partial bytes and stopped-step usage are checked across a real
//! HTTP stream.

mod delivery_rig;
#[cfg(feature = "test-clock")]
#[path = "stopped_reply/joined_message_samples.rs"]
mod joined_message_samples;
#[cfg(feature = "test-clock")]
#[path = "stopped_reply/numbered_reply_samples.rs"]
mod numbered_reply_samples;
#[cfg(feature = "test-clock")]
#[path = "stopped_reply/samples.rs"]
mod samples;

use broca_core::DispatchResult;
use broca_module::{Delivery, ServeHandler, SubscribeFrom};
use broca_protocol::caller::ControlUnit;
use broca_protocol::content::{
    AssistantMessage, ContentBlock, EncryptedReasoningFormat, Message, ToolCall, ToolOutput,
    ToolResult,
};
use broca_protocol::provider::{NormalizedEvent, ProviderControl};
use broca_protocol::{BindIdentity, FinishReason, MessageId, RunFinishReason, ToolCallId, Usage};
use broca_provider::persistent_reasoning as persistent;
use broca_session_store::record::Record;
use delivery_rig::{result, Rig, Step};
use serde_json::{json, value::RawValue, Value};
use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;
use subc_protocol::FrameType;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot};

const COMPACTION: &str = "stopped-reply-compaction";
const CONTEXT_LIMIT: u64 = 200_000;
const SSE_HEADERS: &[u8] =
    b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n";

fn work_tool() -> Value {
    json!({
        "name": "work",
        "description": "does work",
        "input_schema": {"type": "object"}
    })
}

async fn rpc(rig: &mut Rig, channel: u16, method: &str, params: Value) -> Value {
    let frame = rig
        .request(channel, json!({"method": method, "params": params}))
        .await;
    assert_eq!(
        frame.header.ty,
        FrameType::Response,
        "{method} refused: {}",
        String::from_utf8_lossy(&frame.body)
    );
    result(&frame)
}

async fn send_on(
    rig: &mut Rig,
    session: &BindIdentity,
    channel: u16,
    send_id: &str,
    prompt: &str,
    delivery: Option<&str>,
    extra: Value,
) -> Value {
    let mut params = json!({
        "prompt": prompt,
        "send_id": send_id,
        "model": {"provider": "fake", "model": "fake"},
        "tools": [work_tool()],
    });
    let records = rig.records_for(session).await;
    if records
        .iter()
        .find_map(|record| match record {
            Record::RunStart(start) => Some(start.send_id.as_deref()),
            _ => None,
        })
        .is_some_and(|first| first != Some(send_id))
    {
        params.as_object_mut().unwrap().remove("tools");
    }
    if let Some(delivery) = delivery {
        params["delivery"] = json!(delivery);
    }
    if let Some(extra) = extra.as_object() {
        for (key, value) in extra {
            params[key] = value.clone();
        }
    }
    rpc(rig, channel, "session.send", params).await
}

async fn wait_run_state(rig: &mut Rig, channel: u16, run_id: &str, want: &str) -> Value {
    broca_test_support::wait_for(
        &format!("run {run_id} reaches {want}"),
        async {
            loop {
                let body = rpc(rig, channel, "run.result", json!({"run_id": run_id})).await;
                if body["state"] == want {
                    break body;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        },
        || format!("run {run_id} never reached {want}"),
    )
    .await
}

async fn subscribe_inprocess(rig: &Rig, from: SubscribeFrom) -> mpsc::Receiver<Delivery> {
    let (tx, rx) = mpsc::channel(8192);
    ServeHandler::subscribe(rig.registry().as_ref(), &rig.session, from, tx)
        .await
        .expect("in-process subscribe attaches");
    rx
}

/// Reads live deliveries until a display delta containing `marker` arrives. Returns the
/// message id the display lane gave that delta (`None` if the delta named none).
async fn await_live_delta(rx: &mut mpsc::Receiver<Delivery>, marker: &str) -> Option<String> {
    broca_test_support::wait_for(
        &format!("live display delta holding {marker}"),
        async {
            while let Some(delivery) = rx.recv().await {
                if let Delivery::Display(event) = delivery {
                    if event.delta().is_some_and(|delta| delta.contains(marker)) {
                        return event.mid().map(str::to_owned);
                    }
                }
            }
            panic!("display stream ended before delta {marker}");
        },
        || format!("no live delta held {marker}"),
    )
    .await
}

fn is_run_finished(delivery: &Delivery, run_id: &str) -> bool {
    match delivery {
        Delivery::Control(event) => match event.1.as_ref() {
            Some(ControlUnit::RunFinished {
                run_id: id, reason, ..
            }) => {
                id.as_ref().is_some_and(|id| id.0 == run_id)
                    && *reason == RunFinishReason::Cancelled
            }
            _ => false,
        },
        _ => false,
    }
}

/// Waits for `run_finished { reason: cancelled }` of `run_id` on `rx`. The returned records
/// and read page are taken only AFTER that frame was delivered to this subscriber, without
/// any later settle or sleep.
async fn read_at_run_finished(
    rig: &mut Rig,
    rx: &mut mpsc::Receiver<Delivery>,
    run_id: &str,
) -> Value {
    broca_test_support::wait_for(
        &format!("run_finished for {run_id}"),
        async {
            while let Some(delivery) = rx.recv().await {
                if is_run_finished(&delivery, run_id) {
                    return;
                }
            }
            panic!("subscriber closed before run_finished of {run_id}");
        },
        || format!("run {run_id} produced no cancelled run_finished"),
    )
    .await;
    rpc(
        rig,
        7,
        "session.read",
        json!({"from_ordinal": 1, "limit": 500}),
    )
    .await
}

fn entry_texts(page: &Value) -> Vec<String> {
    page["messages"]
        .as_array()
        .into_iter()
        .flatten()
        .flat_map(|entry| {
            entry["message"]["content"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|block| block["text"].as_str().map(str::to_owned))
                .collect::<Vec<_>>()
        })
        .collect()
}

fn entry_mids(page: &Value) -> Vec<String> {
    page["messages"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|entry| entry["mid"].as_str().map(str::to_owned))
        .collect()
}

fn entry_ordinals(page: &Value) -> Vec<u64> {
    page["messages"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|entry| entry["ordinal"].as_u64())
        .collect()
}

async fn read_all_pages(rig: &mut Rig, originals: bool) -> Value {
    let mut messages = Vec::new();
    let mut from = 1;
    loop {
        let mut params = json!({"from_ordinal": from, "limit": 100});
        if originals {
            params["include_originals"] = json!(true);
        }
        let page = rpc(rig, 7, "session.read", params).await;
        let batch = page["messages"].as_array().unwrap().clone();
        let next = page["next_from_ordinal"].as_u64();
        messages.extend(batch);
        match next {
            Some(next) if next > from && !page["messages"].as_array().unwrap().is_empty() => {
                from = next
            }
            _ => break,
        }
    }
    json!({"messages": messages})
}

/// Every surface a reader or the model can reach for `session`, paired with its name, as
/// text. Used to prove a dropped reply is in none of them and a kept reply is in the reads.
async fn read_surfaces(
    rig: &mut Rig,
    subscribe_channel: u16,
    entries_channel: Option<u16>,
    run_id: &str,
) -> Vec<(&'static str, String)> {
    let mut surfaces = vec![
        (
            "stored records",
            serde_json::to_string(&rig.records().await).unwrap(),
        ),
        (
            "session.read",
            serde_json::to_string(&read_all_pages(rig, false).await).unwrap(),
        ),
        (
            "session.read originals",
            serde_json::to_string(&read_all_pages(rig, true).await).unwrap(),
        ),
        (
            "session.history",
            serde_json::to_string(&rpc(rig, 7, "session.history", json!({"limit": 200})).await)
                .unwrap(),
        ),
        (
            "session.history originals",
            serde_json::to_string(
                &rpc(
                    rig,
                    7,
                    "session.history",
                    json!({"limit": 200, "include_originals": true}),
                )
                .await,
            )
            .unwrap(),
        ),
        (
            "session.history display",
            serde_json::to_string(
                &rpc(
                    rig,
                    7,
                    "session.history",
                    json!({"form": "display", "limit": 200}),
                )
                .await,
            )
            .unwrap(),
        ),
        (
            "session.head",
            serde_json::to_string(&rpc(rig, 7, "session.head", json!({})).await).unwrap(),
        ),
        (
            "run.status",
            serde_json::to_string(&rpc(rig, 7, "run.status", json!({"run_id": run_id})).await)
                .unwrap(),
        ),
        (
            "run.result",
            serde_json::to_string(&rpc(rig, 7, "run.result", json!({"run_id": run_id})).await)
                .unwrap(),
        ),
    ];
    assert!(subscribe_channel != 7, "subscribe needs its own channel");
    let frames = rig
        .subscribe_collect_bound(
            subscribe_channel,
            json!({"from": "start"}),
            Duration::from_millis(200),
        )
        .await;
    let mut text = String::new();
    for frame in frames {
        text.push_str(&String::from_utf8_lossy(&frame.body));
        text.push('\n');
    }
    surfaces.push(("session.subscribe from start", text));
    if let Some(channel) = entries_channel {
        let frame = rig
            .request(
                channel,
                json!({"method": "session.entries",
                       "params": {"select": {"by": "after"}, "detail": "full"}}),
            )
            .await;
        assert_eq!(
            frame.header.ty,
            FrameType::Response,
            "session.entries refused: {}",
            String::from_utf8_lossy(&frame.body)
        );
        surfaces.push((
            "session.entries",
            String::from_utf8_lossy(&frame.body).into_owned(),
        ));
    }
    surfaces
}

fn assert_absent_from(surfaces: &[(&'static str, String)], markers: &[&str]) {
    for (surface, text) in surfaces {
        for marker in markers {
            assert!(
                !text.contains(marker),
                "{surface} holds {marker} of a dropped reply: {text}"
            );
        }
    }
}

fn assert_present_in(surfaces: &[(&'static str, String)], surface_name: &str, needles: &[&str]) {
    let text = &surfaces
        .iter()
        .find(|(name, _)| *name == surface_name)
        .unwrap_or_else(|| panic!("surface {surface_name} not collected"))
        .1;
    for needle in needles {
        assert!(
            text.contains(needle),
            "{surface_name} must hold {needle}: {text}"
        );
    }
}

/// Text strings of a rendered OpenAI Chat request body's `messages`, in order, matching
/// what a reader of the model's input sees.
fn chat_rendered_texts(body: &[u8]) -> Vec<String> {
    let request: Value = serde_json::from_slice(body).unwrap();
    let mut texts = Vec::new();
    for message in request["messages"].as_array().into_iter().flatten() {
        match &message["content"] {
            Value::String(text) => texts.push(text.clone()),
            Value::Array(parts) => {
                for part in parts {
                    if let Some(text) = part["text"].as_str() {
                        texts.push(text.to_owned());
                    }
                }
            }
            _ => {}
        }
    }
    texts
}

/// Texts in `last` that were not in `first`, compared as a multiset, with `replacements`
/// applied to each added string. Mirrors how the kit compares a next request with the
/// request before a step: only genuinely new texts appear in the result.
fn added_texts(first: &[String], last: &[String], replacements: &[(&str, &str)]) -> Vec<String> {
    let mut before = first.to_vec();
    let mut added = Vec::new();
    for text in last {
        if let Some(index) = before.iter().position(|earlier| earlier == text) {
            before.remove(index);
        } else {
            let mut text = text.clone();
            for (from, to) in replacements {
                text = text.replace(from, to);
            }
            added.push(text);
        }
    }
    added
}

/// The message id announced by the cancelled run's last `StepStart`, and proof that step
/// never placed an assistant `EntryFacts` with that id.
async fn announced_step_mid(rig: &Rig, run_id: &str, step_id: u64) -> String {
    rig.records()
        .await
        .into_iter()
        .find_map(|record| match record {
            Record::StepStart(start) if start.run_id == run_id && start.step_id == step_id => {
                start.mid
            }
            _ => None,
        })
        .expect("the cancelled step's StepStart recorded its announced mid")
}

async fn assert_dropped_mid_unused(rig: &mut Rig, dropped_mids: &[String]) {
    let read = read_all_pages(rig, false).await;
    let mids = entry_mids(&read);
    for dropped in dropped_mids {
        assert!(
            !mids.iter().any(|mid| mid == dropped),
            "dropped reply's mid {dropped} is served as a message: {mids:?}"
        );
        let frame = rig
            .request(
                7,
                json!({"method": "session.history", "params": {"from_mid": dropped, "limit": 1}}),
            )
            .await;
        assert_eq!(
            frame.header.ty,
            FrameType::Error,
            "session.history resolved dropped mid {dropped}: {}",
            String::from_utf8_lossy(&frame.body)
        );
        let error: Value = serde_json::from_slice(&frame.body).unwrap();
        assert_eq!(error["code"], "unknown_mid", "{error}");
    }
    let ordinals = entry_ordinals(&read);
    let expected: Vec<u64> = (1..=ordinals.len() as u64).collect();
    assert_eq!(
        ordinals, expected,
        "a dropped reply consumed or left a gap in message ordinals"
    );
    let facts: Vec<_> = rig
        .records()
        .await
        .into_iter()
        .filter_map(|record| match record {
            Record::EntryFacts(facts) => Some(facts),
            _ => None,
        })
        .collect();
    // Every placed message has facts whose mid is unique and none is a dropped mid.
    let fact_mids: BTreeSet<&str> = facts.iter().map(|facts| facts.mid.as_str()).collect();
    assert_eq!(
        fact_mids.len(),
        facts.len(),
        "EntryFacts mids must be unique"
    );
    for dropped in dropped_mids {
        assert!(
            !fact_mids.contains(dropped.as_str()),
            "EntryFacts carries the dropped mid {dropped}"
        );
    }
}

fn tool_block(id: &str, name: &str, input: Value) -> ContentBlock {
    ContentBlock::ToolCall(ToolCall {
        tool_call_id: ToolCallId(id.into()),
        tool_name: name.into(),
        input: input.into(),
        thought_signature: None,
        provider_state: None,
    })
}

fn finished_events(
    content: Vec<ContentBlock>,
    finish_reason: FinishReason,
) -> Vec<NormalizedEvent> {
    vec![
        NormalizedEvent::Control(ProviderControl::AssistantMessage {
            message: AssistantMessage {
                message_id: MessageId("m-partial".into()),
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

/// Display deltas of `prefix` followed by an assembled `full` answer, for `normalized_steps`.
/// With `Script::hold_stream(true)` the provider sends every display delta of `prefix` and
/// then waits before `AssistantMessage`, so a cancel while held interrupts a live stream
/// that has already shown `prefix` to subscribers and `model_step`.
fn held_stream_events(
    prefix: Vec<NormalizedEvent>,
    full: Vec<ContentBlock>,
    finish_reason: FinishReason,
) -> Vec<NormalizedEvent> {
    let mut events = prefix;
    events.extend(finished_events(full, finish_reason));
    events
}

fn text_delta_event(text: &str, part: u64) -> NormalizedEvent {
    let mut event = broca_protocol::display::DisplayEvent::TextDelta {
        mid: None,
        part: None,
        message_id: MessageId("m-partial".into()),
        tool_call_id: None,
        delta: text.to_owned(),
    };
    event.set_part(part);
    NormalizedEvent::Display(event)
}

fn reasoning_delta_event(text: &str, part: u64) -> NormalizedEvent {
    let mut event = broca_protocol::display::DisplayEvent::ReasoningDelta {
        mid: None,
        part: None,
        message_id: MessageId("m-partial".into()),
        delta: text.to_owned(),
    };
    event.set_part(part);
    NormalizedEvent::Display(event)
}

fn tool_arg_delta_event(id: &str, delta: &str, part: u64) -> NormalizedEvent {
    let mut event = broca_protocol::display::DisplayEvent::ToolInputDelta {
        mid: None,
        part: None,
        tool_call_id: ToolCallId(id.into()),
        tool_name: Some("work".into()),
        delta: delta.to_owned(),
    };
    event.set_part(part);
    NormalizedEvent::Display(event)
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

fn api_item(item: Value) -> ContentBlock {
    ContentBlock::ProviderItem {
        data: item.to_string().into(),
        provider_format: EncryptedReasoningFormat::OpenAiResponses,
    }
}

struct SampleCompaction;

#[async_trait::async_trait]
impl broca_fetch_plan::PlanAdmitter for SampleCompaction {
    async fn admit(
        &self,
        plan: &broca_fetch_plan::Plan,
        _: &BindIdentity,
        _: Option<&broca_protocol::SessionScope>,
    ) -> Result<broca_fetch_plan::Admitted, broca_fetch_plan::Refusal> {
        Ok(broca_fetch_plan::Admitted {
            manifest: broca_records::record::PlanManifest {
                route_providers: vec![],
                rich_ui: None,
                plan: broca_records::record::OpaqueJson::from_json_text(plan.text.clone()).unwrap(),
                plan_identity: plan.identity.clone(),
                composition_digest: plan.composition_digest.clone(),
                fetches: vec![],
                tools: Arc::new(vec![serde_json::from_value(work_tool()).unwrap()]),
                system_text: "".into(),
                system_digest: "system".into(),
                join_version: 1,
                role_versions: Default::default(),
                declarations: vec![],
            },
        })
    }
}

#[async_trait::async_trait]
impl broca_core::CompactionPlane for SampleCompaction {
    async fn provider_capabilities(&self, provider: &str) -> broca_core::ProviderCapabilities {
        assert_eq!(provider, COMPACTION);
        broca_core::ProviderCapabilities::Declared(vec!["compaction-provider/v2".into()])
    }

    async fn setup(
        &self,
        _: &str,
        _: &BindIdentity,
        _: Option<&broca_protocol::SessionScope>,
        _: broca_core::compaction_provider::setup::SetupRequest,
    ) -> Result<
        broca_core::compaction_provider::setup::SetupAnswer,
        broca_core::CompactionUnavailable,
    > {
        panic!("the session uses the current compaction contract")
    }

    async fn call_v2(
        &self,
        provider: &str,
        _: &BindIdentity,
        _: Option<&broca_protocol::SessionScope>,
        method: &str,
        _: Value,
        _: u64,
    ) -> Result<Box<RawValue>, broca_core::compaction_v2::runtime::CallError> {
        assert_eq!(provider, COMPACTION);
        let answer = match method {
            "compaction.setup" => "ready",
            "compaction.notice" => "received",
            "compaction.ride" => "nothing",
            other => panic!("unexpected compaction method {other}"),
        };
        Ok(serde_json::value::to_raw_value(&json!({"answer": answer})).unwrap())
    }
}

fn compacting_plan() -> Value {
    let composition = json!({"providers":[{"provider":COMPACTION,"tools":[]}],
        "step_transform_items":[],"compaction":{"provider":COMPACTION}});
    json!({"tool_items":[],"system_text_items":[],"step_transform_items":[],
        "composition_digest":
            cortexkit_role_tool_provider::catalog::composition_digest(&composition).unwrap(),
        "composition":composition,
        "compaction_item":{"provider":COMPACTION,"preset":"default","params":{}}})
}

fn enable_entries(rig: &Rig) {
    let plane = Arc::new(SampleCompaction);
    rig.set_compaction_plane(plane.clone());
    rig.registry().set_plan_admitter(plane);
}

async fn bind_entries_channel(rig: &mut Rig, channel: u16) {
    rig.bind_compaction(channel, COMPACTION).await;
}

fn plan_send_extra() -> Value {
    json!({"plan": compacting_plan(), "context_limit": CONTEXT_LIMIT, "tools": null})
}

#[test]
fn describe_declares_stopped_reply_and_it_passes_the_role_check() {
    for describe in [
        broca_wire::broca_role_describe("test"),
        broca_wire::broca_role_describe_with_writers("test", true, true, true),
    ] {
        let value = serde_json::to_value(&describe).unwrap();
        let checked = cortexkit_role_llm_runner::describe::check_describe(&value)
            .unwrap_or_else(|errors| panic!("role.describe refused: {errors:?}"));
        assert!(
            checked.declares(cortexkit_role_llm_runner::capabilities::STOPPED_REPLY),
            "{value} must declare stopped_reply"
        );
        assert_eq!(
            cortexkit_role_llm_runner::capabilities::group_ops(
                cortexkit_role_llm_runner::capabilities::STOPPED_REPLY
            ),
            Some(&[][..]),
            "stopped_reply adds no operations of its own"
        );
    }
}

#[tokio::test]
async fn served_role_describe_declares_stopped_reply() {
    let mut rig = Rig::start("stopped-reply-served-describe").await;
    let reply = rpc(&mut rig, 7, "role.describe", json!({})).await;
    let checked = cortexkit_role_llm_runner::describe::check_describe(&reply)
        .unwrap_or_else(|errors| panic!("served role.describe refused: {errors:?}"));
    assert!(checked.declares(cortexkit_role_llm_runner::capabilities::STOPPED_REPLY));
    rig.finish().await;
}

#[tokio::test]
async fn session_stop_all_is_undeclared_and_stops_nothing() {
    // Broca does not declare `stop_all` and refuses `session.stop_all` without cancelling
    // anything, so no run can end `cancelled` through it. Keep this pinned: if a `stop_all`
    // op is ever added, its stopped replies must be audited against `stopped_reply` too.
    let mut rig = Rig::start("stopped-reply-no-stop-all").await;
    let _diagnostics = rig.failure_diagnostics();
    let describe = rpc(&mut rig, 7, "role.describe", json!({})).await;
    let checked = cortexkit_role_llm_runner::describe::check_describe(&describe).unwrap();
    assert!(!checked.declares("stop_all"));
    assert!(!reply_ops(&describe).contains(&"session.stop_all"));

    *rig.script.hold_stream.lock().unwrap() = true;
    rig.script.push(&[Step::Stream(vec![ContentBlock::Text {
        text: "zzStopAllStreamText".into(),
    }])]);
    let mut live = subscribe_inprocess(&rig, SubscribeFrom::Live).await;
    let session = rig.session.clone();
    let started = send_on(&mut rig, &session, 7, "sa-1", "work on it", None, json!({})).await;
    let run_id = started["run_id"].as_str().unwrap().to_owned();
    await_live_delta(&mut live, "zzStopAllStreamText").await;

    let frame = rig
        .request(
            7,
            json!({"method": "session.stop_all", "params": {"request_id": "stop-all-1"}}),
        )
        .await;
    assert_eq!(frame.header.ty, FrameType::Error, "{frame:?}");
    let error: Value = serde_json::from_slice(&frame.body).unwrap();
    assert_eq!(error["code"], "unknown_method", "{error}");

    let status = rpc(&mut rig, 7, "run.status", json!({"run_id": run_id})).await;
    assert_eq!(
        status["state"], "active",
        "stop_all must not stop the run: {status}"
    );
    assert!(
        !rig.records()
            .await
            .iter()
            .any(|record| matches!(record, Record::CancelRequest(_))),
        "stop_all must write no cancel request"
    );

    rig.script.hold_stream(false);
    wait_run_state(&mut rig, 7, &run_id, "completed").await;
    rig.finish().await;
}

#[derive(Clone, Copy)]
enum StopHow {
    CancelOmittedAt,
    CancelNowAt,
    Interrupt,
}

impl StopHow {
    fn label(self) -> &'static str {
        match self {
            Self::CancelOmittedAt => "cancel-omitted",
            Self::CancelNowAt => "cancel-now",
            Self::Interrupt => "interrupt",
        }
    }
}

fn text_block(text: &str) -> ContentBlock {
    ContentBlock::Text { text: text.into() }
}

fn reply_ops(describe: &Value) -> Vec<&str> {
    describe["majors"][0]["ops"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .collect()
}

/// A reply interrupted while streaming text, partial tool-call arguments or reasoning:
/// nothing of that step is kept, the next model request only adds the person's next
/// message (the ordinary next send, or the interrupting message itself), and what
/// finished before the stop stays. Covers `stopped_reply.dropped` and `.silent` and
/// the mid/ordinal rules for `run.cancel` and `delivery: interrupt`.
async fn dropped_midstream_case(how: StopHow, shape: &str) {
    let mut rig = Rig::start(&format!("sr-{}-{shape}", how.label())).await;
    let _diagnostics = rig.failure_diagnostics();
    let session = rig.session.clone();

    let (prefix, full, finish, markers, words): (
        Vec<NormalizedEvent>,
        Vec<ContentBlock>,
        FinishReason,
        Vec<String>,
        [String; 2],
    ) = match shape {
        "text" => {
            let w0 = format!("zzTextFirst-{}", how.label());
            let w1 = format!("zzTextSecond-{}", how.label());
            (
                vec![text_delta_event(&w0, 0), text_delta_event(&w1, 1)],
                vec![text_block(&w0), text_block(&w1)],
                FinishReason::Stop,
                vec![w0.clone(), w1.clone()],
                [w0, w1],
            )
        }
        "tool_args" => {
            let a = format!("zzArgHead-{}", how.label());
            let b = format!("zzArgTail-{}", how.label());
            let call_id = format!("call-partial-{}", how.label());
            let delta1 = format!("{{\"path\":\"/tmp/{a}");
            let delta2 = b.clone();
            (
                vec![
                    tool_arg_delta_event(&call_id, &delta1, 0),
                    tool_arg_delta_event(&call_id, &delta2, 0),
                ],
                vec![tool_block(
                    &call_id,
                    "work",
                    json!({"path": format!("/tmp/{a}{b}")}),
                )],
                FinishReason::ToolCalls,
                vec![a.clone(), b.clone(), call_id],
                [a, b],
            )
        }
        "thinking" => {
            let w0 = format!("zzThinkFirst-{}", how.label());
            let w1 = format!("zzThinkSecond-{}", how.label());
            (
                vec![reasoning_delta_event(&w0, 0), reasoning_delta_event(&w1, 1)],
                vec![
                    ContentBlock::Reasoning {
                        text: format!("{w0}{w1}").into(),
                        signature: Some("zzDroppedSigToken".into()),
                    },
                    text_block(&w1),
                ],
                FinishReason::Stop,
                vec![w0.clone(), w1.clone(), "zzDroppedSigToken".into()],
                [w0, w1],
            )
        }
        _ => unreachable!(),
    };
    let marker_refs: Vec<&str> = markers.iter().map(String::as_str).collect();

    // A completed earlier turn: its text and reasoning must survive the later stop.
    let prior_text = format!("zzPriorKept-{}", how.label());
    if shape == "thinking" {
        rig.script.push(&[Step::Stream(vec![
            ContentBlock::Reasoning {
                text: format!("zzPriorThink-{}", how.label()).into(),
                signature: None,
            },
            text_block(&prior_text),
        ])]);
    } else {
        rig.script
            .push(&[Step::Stream(vec![text_block(&prior_text)])]);
    }
    let prompt_prior = format!("prior prompt {}", how.label());
    let prompt_turn = format!("interrupted turn prompt {}", how.label());
    let prompt_next = format!("next message prompt {}", how.label());

    let sent_prior = send_on(
        &mut rig,
        &session,
        7,
        &format!("prior-{}", how.label()),
        &prompt_prior,
        None,
        json!({}),
    )
    .await;
    let prior_run = sent_prior["run_id"].as_str().unwrap().to_owned();
    wait_run_state(&mut rig, 7, &prior_run, "completed").await;
    rig.wait_idle().await;

    rig.bind(9).await;
    let mut live = subscribe_inprocess(&rig, SubscribeFrom::Live).await;

    rig.script
        .normalized_steps
        .lock()
        .unwrap()
        .push_back(held_stream_events(prefix, full, finish));
    script_set_hold_stream(&rig, true);

    let sent_turn = send_on(
        &mut rig,
        &session,
        7,
        &format!("turn-{}", how.label()),
        &prompt_turn,
        None,
        json!({}),
    )
    .await;
    let stopped_run = sent_turn["run_id"].as_str().unwrap().to_owned();
    let live_mid = await_live_delta(&mut live, &words[0]).await;
    let dropped_mid = announced_step_mid(&rig, &stopped_run, 1).await;
    assert_eq!(
        live_mid.as_deref(),
        Some(dropped_mid.as_str()),
        "live deltas of the stopped step must be named by the mid its StepStart announced"
    );
    if shape == "tool_args" {
        assert!(
            rig.script.dispatched.lock().unwrap().is_empty(),
            "a tool of a reply still arriving must not have started"
        );
    }

    // Stop the run while its stream is still held open, exactly as a person's Stop does.
    match how {
        StopHow::CancelOmittedAt | StopHow::CancelNowAt => {
            let mut params = json!({"run_id": stopped_run});
            if matches!(how, StopHow::CancelNowAt) {
                params["at"] = json!("now");
            }
            let ack = rpc(&mut rig, 7, "run.cancel", params).await;
            assert_eq!(ack, json!("ack"));
        }
        StopHow::Interrupt => {
            // The interrupting send is the person's next message; it must start the next
            // turn's reply script once the cancelled run ends.
            rig.script.push(&[Step::Text("zzAfterInterruptAnswer")]);
            let interrupted = send_on(
                &mut rig,
                &session,
                7,
                &format!("interrupt-{}", how.label()),
                &prompt_next,
                Some("interrupt"),
                json!({}),
            )
            .await;
            assert_eq!(
                interrupted["state"], "pending",
                "an interrupting send answers pending: {interrupted}"
            );
        }
    }

    // stopped_reply.reads: at the moment run_finished arrives, what is kept is already
    // stored and the unfinished step leaves no assistant entry.
    let page_at_end = read_at_run_finished(&mut rig, &mut live, &stopped_run).await;
    let texts_at_end = entry_texts(&page_at_end);
    assert!(
        texts_at_end.iter().any(|t| t.contains(&prior_text))
            && texts_at_end.iter().any(|t| t.contains(&prompt_prior))
            && texts_at_end.iter().any(|t| t.contains(&prompt_turn)),
        "finished turn and the person's messages are kept at run_finished: {texts_at_end:?}"
    );
    let assistant_at_end = page_at_end["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|entry| entry["message"]["role"] == "assistant")
        .count();
    assert_eq!(
        assistant_at_end, 1,
        "only the earlier finished turn's reply may be stored at run_finished: {texts_at_end:?}"
    );

    // Let the rest of the dropped stream go nowhere (or finish sending to a closed reader).
    script_set_hold_stream(&rig, false);

    if matches!(how, StopHow::CancelOmittedAt | StopHow::CancelNowAt) {
        rig.script.push(&[Step::Text("zzAfterCancelAnswer")]);
        wait_idle_and_run_count(&mut rig, 1).await;
        send_on(
            &mut rig,
            &session,
            7,
            &format!("after-{}", how.label()),
            &prompt_next,
            None,
            json!({}),
        )
        .await;
    }
    // Wait until the next turn's model request has been made and its run has completed,
    // never returning in a queue-drain gap before the next run starts.
    wait_idle_and_run_count(&mut rig, 3).await;

    let result_stopped = rpc(&mut rig, 7, "run.result", json!({"run_id": stopped_run})).await;
    assert_eq!(
        result_stopped["state"], "cancelled",
        "a run a person stops ends cancelled, never interrupted: {result_stopped}"
    );

    let rendered: Vec<Vec<u8>> = rig.script.rendered.lock().unwrap().clone();
    assert_eq!(
        rendered.len(),
        3,
        "expected exactly three model requests (prior turn, stopped turn, next turn): {}",
        rendered.len()
    );
    let next_texts = chat_rendered_texts(&rendered[2]).join("\n");
    for kept in [&prior_text, &prompt_prior, &prompt_turn] {
        assert!(
            next_texts.contains(kept.as_str()),
            "next model request must keep {kept} (prior steps and the person's messages stay): {next_texts}"
        );
    }
    let prompt_blocks = {
        let prompts = rig.script.prompts.lock().unwrap();
        assert_eq!(
            prompts.len(),
            3,
            "three model requests before control session"
        );
        serde_json::to_string(prompts.last().unwrap()).unwrap()
    };

    let surfaces = read_surfaces(&mut rig, 9, None, &stopped_run).await;
    assert_absent_from(&surfaces, &marker_refs);
    assert_present_in(
        &surfaces,
        "session.read",
        &[&prior_text, &prompt_prior, &prompt_turn],
    );

    for marker in &marker_refs {
        assert!(
            !prompt_blocks.contains(*marker),
            "next CallOptions.prompt holds {marker}: {prompt_blocks}"
        );
    }

    if shape == "tool_args" {
        assert!(
            rig.script.dispatched.lock().unwrap().is_empty(),
            "the dropped reply's tool ran after its run was stopped: {:?}",
            rig.script.dispatched.lock().unwrap()
        );
    }

    assert_dropped_mid_unused(&mut rig, &[dropped_mid]).await;
    assert_next_request_matches_control(&mut rig, &rendered[1], &rendered[2], &prompt_next, &words)
        .await;
    rig.finish().await;
}

fn script_set_hold_stream(rig: &Rig, hold: bool) {
    rig.script.hold_stream(hold);
}

async fn wait_idle_and_run_count(rig: &mut Rig, run_ends: usize) {
    broca_test_support::wait_for(
        &format!("{run_ends} run ends and actor idle"),
        async {
            loop {
                let records = rig.records().await;
                let ends = records
                    .iter()
                    .filter(|record| matches!(record, Record::RunEnd(_)))
                    .count();
                let status = rpc(rig, 7, "run.status", json!({})).await;
                if ends >= run_ends && status["state"] == "idle" {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        },
        || format!("never saw {run_ends} run ends and idle"),
    )
    .await;
}

async fn assert_next_request_matches_control(
    rig: &mut Rig,
    stopped_req1: &[u8],
    stopped_req2: &[u8],
    prompt_next: &str,
    words: &[String; 2],
) {
    let replacements = [
        (prompt_next, "<message>"),
        (words[0].as_str(), "<reply>"),
        (words[1].as_str(), "<rest>"),
    ];
    let seen_added = added_texts(
        &chat_rendered_texts(stopped_req1),
        &chat_rendered_texts(stopped_req2),
        &replacements,
    );
    assert!(
        seen_added.iter().any(|text| text.contains("<message>")),
        "the next request must carry the next message: {seen_added:?}"
    );

    // A chat that never had a stop: its first reply holds `words` so the comparison strips
    // the reply's own text, and its next request's other additions must equal `seen_added`.
    let ctrl_session = rig.bind_session(21, "control-unstopped-chat").await;
    let ctrl_base = rig.script.rendered.lock().unwrap().len();
    rig.script.push(&[
        Step::Stream(vec![text_block(&words[0]), text_block(&words[1])]),
        Step::Text("control second reply"),
    ]);
    let ctrl_first = send_on(
        rig,
        &ctrl_session,
        21,
        "ctrl-send-one",
        "control prompt one",
        None,
        json!({}),
    )
    .await;
    let ctrl_run1 = ctrl_first["run_id"].as_str().unwrap().to_owned();
    wait_run_state(rig, 21, &ctrl_run1, "completed").await;
    rig.wait_idle().await;
    let base = ctrl_base;
    send_on(
        rig,
        &ctrl_session,
        21,
        "ctrl-send-two",
        prompt_next,
        None,
        json!({}),
    )
    .await;
    rig.wait_idle().await;
    let all: Vec<Vec<u8>> = rig.script.rendered.lock().unwrap().clone();
    let ctrl_reqs = &all[base..];
    assert_eq!(ctrl_reqs.len(), 2, "control chat makes two model requests");
    let ctrl_added = added_texts(
        &chat_rendered_texts(&ctrl_reqs[0]),
        &chat_rendered_texts(&ctrl_reqs[1]),
        &replacements,
    );
    let expected: Vec<&String> = ctrl_added
        .iter()
        .filter(|text| !text.contains("<reply>") && !text.contains("<rest>"))
        .collect();
    assert_eq!(
        seen_added.iter().collect::<Vec<_>>(),
        expected,
        "after a stop the next request adds {seen_added:?}, but without one it adds {expected:?} beside the reply: the model must not be told of the stop"
    );
}

#[tokio::test]
async fn run_cancel_omitted_at_drops_streamed_text() {
    dropped_midstream_case(StopHow::CancelOmittedAt, "text").await;
}

#[tokio::test]
async fn run_cancel_at_now_drops_streamed_text() {
    dropped_midstream_case(StopHow::CancelNowAt, "text").await;
}

#[tokio::test]
async fn interrupt_drops_streamed_text() {
    dropped_midstream_case(StopHow::Interrupt, "text").await;
}

#[tokio::test]
async fn run_cancel_omitted_at_drops_tool_call_arguments_mid_json() {
    dropped_midstream_case(StopHow::CancelOmittedAt, "tool_args").await;
}

#[tokio::test]
async fn interrupt_drops_tool_call_arguments_mid_json() {
    dropped_midstream_case(StopHow::Interrupt, "tool_args").await;
}

#[tokio::test]
async fn run_cancel_at_now_drops_tool_call_arguments_mid_json() {
    dropped_midstream_case(StopHow::CancelNowAt, "tool_args").await;
}

#[tokio::test]
async fn run_cancel_drops_streamed_reasoning_with_signature() {
    dropped_midstream_case(StopHow::CancelOmittedAt, "thinking").await;
}

#[tokio::test]
async fn interrupt_drops_streamed_reasoning_with_signature() {
    dropped_midstream_case(StopHow::Interrupt, "thinking").await;
}

/// Persistent reasoning on an OpenAI API key: OpenAI's timing items from a finished step are
/// kept and sent back on later steps of the run (`docs/persistent-reasoning.md`). When the
/// person stops the run during a LATER step's thinking, that later step's partial thinking
/// and timing items are dropped and never sent to the model, while step one's items stay.
async fn persistent_api_thinking_case(how: StopHow) {
    let mut rig = Rig::start(&format!("sr-persist-api-{}", how.label())).await;
    let _diagnostics = rig.failure_diagnostics();
    *rig.script.media_frozen.lock().unwrap() = Some(api_frozen());
    let session = rig.session.clone();

    let kept_item = "rd_kept_first_step";
    let stopped_item = "zz_stopped_deadline_item";
    let stopped_think = format!("zzPersistThink-{}", how.label());
    let stopped_words = format!("zzPersistWords-{}", how.label());

    // Step 1 answers with OpenAI's timing item and a `work` tool call; its tool holds so the
    // test can arm `hold_stream` after step 1 has completed and before step 2 starts.
    let step1 = finished_events(
        vec![
            api_item(json!({"type": "reasoning_deadline", "id": kept_item,
                            "deadline": "2026-12-25T12:00:00Z", "reason": "activated"})),
            tool_block("call-persist-one", "work", json!({"part": 1})),
        ],
        FinishReason::ToolCalls,
    );
    let mut step2 = vec![
        reasoning_delta_event(&stopped_think, 0),
        text_delta_event(&stopped_words, 1),
    ];
    step2.extend(finished_events(
        vec![
            api_item(json!({"type": "reasoning_deadline", "id": stopped_item,
                            "deadline": "2026-12-25T12:05:00Z", "reason": "renewed"})),
            text_block(&stopped_words),
        ],
        FinishReason::Stop,
    ));
    rig.script
        .normalized_steps
        .lock()
        .unwrap()
        .extend([step1, step2]);
    rig.script.hold_tool(true);

    rig.bind(9).await;
    let mut live = subscribe_inprocess(&rig, SubscribeFrom::Live).await;

    let prompt_one = "Persistent work, first message";
    let sent = send_on(
        &mut rig,
        &session,
        7,
        &format!("persist-one-{}", how.label()),
        prompt_one,
        None,
        json!({"reasoning_mode": "persistent"}),
    )
    .await;
    let run_id = sent["run_id"].as_str().unwrap().to_owned();

    // Step 1 is stored and its tool is holding.
    broca_test_support::wait_for(
        "step 1 assistant stored and tool intent durable",
        async {
            loop {
                let records = rig.records().await;
                let assistant = records
                    .iter()
                    .any(|r| matches!(r, Record::Assistant(a) if a.run_id == run_id));
                let intent = records.iter().any(
                    |r| matches!(r, Record::ToolIntent(i) if i.tool_call_id.0 == "call-persist-one"),
                );
                if assistant && intent {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        },
        || format!("step 1 assistant or intent not durable for {run_id}"),
    )
    .await;
    script_set_hold_stream(&rig, true);
    rig.script.hold_tool(false);

    await_live_delta(&mut live, &stopped_think).await;

    // Precondition: step 1's OpenAI timing item really is kept across steps and sent to the
    // model in step 2's request, so a later absence from the next request is meaningful.
    {
        let rendered = rig.script.rendered.lock().unwrap();
        assert_eq!(
            rendered.len(),
            2,
            "step 1 and step 2 each made one model request"
        );
        let step2_body = String::from_utf8_lossy(&rendered[1]);
        assert!(
            step2_body.contains(kept_item),
            "step 2's request must carry step 1's kept provider item: {step2_body}"
        );
    }

    let prompt_next = format!("after persistent stop {}", how.label());
    match how {
        StopHow::Interrupt => {
            rig.script.push(&[Step::Text("zzPersistInterruptReply")]);
            send_on(
                &mut rig,
                &session,
                7,
                &format!("persist-int-{}", how.label()),
                &prompt_next,
                Some("interrupt"),
                json!({}),
            )
            .await;
        }
        _ => {
            let ack = rpc(&mut rig, 7, "run.cancel", json!({"run_id": run_id})).await;
            assert_eq!(ack, json!("ack"));
        }
    }

    let page_at_end = read_at_run_finished(&mut rig, &mut live, &run_id).await;
    let at_end_json = serde_json::to_string(&page_at_end).unwrap();
    assert!(
        at_end_json.contains(kept_item),
        "step 1 stays in session.read at run_finished"
    );
    for marker in [stopped_item, stopped_think.as_str(), stopped_words.as_str()] {
        assert!(
            !at_end_json.contains(marker),
            "session.read at run_finished holds {marker} of the stopped thinking step"
        );
    }

    script_set_hold_stream(&rig, false);
    if !matches!(how, StopHow::Interrupt) {
        rig.script.push(&[Step::Text("zzPersistFollowUpReply")]);
        wait_idle_and_run_count(&mut rig, 1).await;
        send_on(
            &mut rig,
            &session,
            7,
            &format!("persist-next-{}", how.label()),
            &prompt_next,
            None,
            json!({}),
        )
        .await;
    }
    wait_idle_and_run_count(&mut rig, 2).await;

    let result = rpc(&mut rig, 7, "run.result", json!({"run_id": run_id})).await;
    assert_eq!(result["state"], "cancelled", "{result}");

    let rendered: Vec<Vec<u8>> = rig.script.rendered.lock().unwrap().clone();
    assert_eq!(
        rendered.len(),
        3,
        "next run made exactly one model request (no extra step after stop)"
    );
    let next_body = String::from_utf8_lossy(&rendered[2]);
    assert!(
        next_body.contains(kept_item),
        "step 1's provider item must still be sent in the next request: {next_body}"
    );
    for marker in [stopped_item, stopped_think.as_str(), stopped_words.as_str()] {
        assert!(
            !next_body.contains(marker),
            "next model request carries {marker} of the stopped thinking step: {next_body}"
        );
    }

    // stopped_reply.silent on the raw OpenAI Responses `input` array: the next request adds
    // exactly the person's new user message and no item of its own (no notice about the stop,
    // no reasoning item left over from the cancelled step).
    let input_before: Vec<Value> = serde_json::from_slice::<Value>(&rendered[1]).unwrap()["input"]
        .as_array()
        .unwrap()
        .clone();
    let input_after: Vec<Value> = serde_json::from_slice::<Value>(&rendered[2]).unwrap()["input"]
        .as_array()
        .unwrap()
        .clone();
    let mut remaining: Vec<Value> = input_before.clone();
    let mut added = Vec::new();
    for item in &input_after {
        if let Some(at) = remaining.iter().position(|seen| seen == item) {
            remaining.remove(at);
        } else {
            added.push(item.clone());
        }
    }
    assert_eq!(
        added.len(),
        1,
        "next request must add only one item (the person's next message): {added:?}"
    );
    assert_eq!(
        added[0]["role"], "user",
        "the added item is the person's message: {added:?}"
    );
    assert!(
        added[0].to_string().contains(&prompt_next),
        "the added user message must be the person's next prompt: {added:?}"
    );
    // Step 1's tool call and its tool result also stay in the next request.
    assert!(next_body.contains("call-persist-one") && next_body.contains("worked"));

    let surfaces = read_surfaces(&mut rig, 9, None, &run_id).await;
    assert_absent_from(
        &surfaces,
        &[stopped_item, stopped_think.as_str(), stopped_words.as_str()],
    );
    assert_present_in(&surfaces, "session.read", &[kept_item]);

    rig.finish().await;
}

#[tokio::test]
async fn persistent_api_run_cancel_during_thinking_is_dropped_and_silent() {
    persistent_api_thinking_case(StopHow::CancelOmittedAt).await;
}

#[tokio::test]
async fn persistent_api_interrupt_during_thinking_is_dropped_and_silent() {
    persistent_api_thinking_case(StopHow::Interrupt).await;
}

/// ChatGPT persistent mode: a `clock.sleep` tool is already running when the person stops
/// the run. The sleep ends with the run (`docs/persistent-reasoning.md`): the run ends
/// `cancelled` (never paused for a sleep resume), and the reply with its `clock.sleep` call
/// and that call's recorded answer stay for the model, as any reply whose tool started does.
async fn persistent_sleep_started_tool_case(interrupt: bool) {
    let label = if interrupt { "interrupt" } else { "cancel" };
    let mut rig = Rig::start(&format!("sr-persist-sleep-{label}")).await;
    let _diagnostics = rig.failure_diagnostics();
    *rig.script.media_frozen.lock().unwrap() = Some(chatgpt_frozen());
    let session = rig.session.clone();

    rig.script.push(&[
        Step::Stream(vec![tool_block(
            "clock-sleep-1",
            persistent::SLEEP_TOOL,
            json!({"duration_ms": 120_000}),
        )]),
        Step::Stream(vec![text_block("zzAfterSleepReply")]),
    ]);

    let sent = send_on(
        &mut rig,
        &session,
        7,
        &format!("sleep-send-{label}"),
        "Work patiently",
        None,
        json!({"reasoning_mode": "persistent"}),
    )
    .await;
    let run_id = sent["run_id"].as_str().unwrap().to_owned();

    // Wait until the model's step with the sleep call is stored and the run is running tools.
    broca_test_support::wait_for(
        "clock.sleep batch is running",
        async {
            loop {
                let status = rpc(&mut rig, 7, "run.status", json!({"run_id": run_id})).await;
                let records = rig.records().await;
                let has_call = records.iter().any(
                    |r| matches!(r, Record::ToolIntent(i) if i.tool_call_id.0 == "clock-sleep-1"),
                );
                if status["state"] == "active"
                    && has_call
                    && status["step"]["phase"] == "running_tools"
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        },
        || format!("clock.sleep batch did not start for {run_id}"),
    )
    .await;

    if interrupt {
        send_on(
            &mut rig,
            &session,
            7,
            "sleep-interrupt",
            "Instead do this now",
            Some("interrupt"),
            json!({}),
        )
        .await;
        rig.wait_for_finished(2).await;
        rig.wait_idle().await;
    } else {
        assert_eq!(rig.cancel(&run_id).await, json!("ack"));
        wait_run_state(&mut rig, 7, &run_id, "cancelled").await;
        rig.wait_idle().await;
        // Next ordinary turn completes using the second scripted step.
        send_on(
            &mut rig,
            &session,
            7,
            "sleep-next",
            "What is next?",
            None,
            json!({}),
        )
        .await;
        rig.wait_for_finished(2).await;
        rig.wait_idle().await;
    }

    let result = rpc(&mut rig, 7, "run.result", json!({"run_id": run_id})).await;
    assert_eq!(
        result["state"], "cancelled",
        "a cancel ends a persistent sleep with its run, cancelled and never paused: {result}"
    );

    // In the next model request every tool call has exactly one answer, and the sleep's
    // answer is among them (no dangling `clock.sleep` call left for the model).
    let calls_and_results = {
        let prompts = rig.script.prompts.lock().unwrap();
        let next = prompts.last().expect("a next model request ran");
        let mut calls = BTreeSet::new();
        let mut results = BTreeSet::new();
        for message in next {
            for block in &message.content {
                match block {
                    ContentBlock::ToolCall(call) => {
                        calls.insert(call.tool_call_id.0.clone());
                    }
                    ContentBlock::ToolResult(result) => {
                        results.insert(result.tool_call_id.0.clone());
                    }
                    _ => {}
                }
            }
        }
        (calls, results)
    };
    let (calls, results) = calls_and_results;
    assert!(
        calls.contains("clock-sleep-1"),
        "the sleep call's assistant reply stays for the model: {calls:?}"
    );
    assert_eq!(
        calls, results,
        "every tool call in the next model request has its result: {calls:?} vs {results:?}"
    );

    let read = rpc(&mut rig, 7, "session.read", json!({"limit": 200})).await;
    let read_json = serde_json::to_string(&read).unwrap();
    assert!(read_json.contains("clock-sleep-1"));
    rig.finish().await;
}

#[tokio::test]
async fn persistent_chatgpt_sleep_run_cancel_ends_cancelled_and_keeps_call_and_result() {
    persistent_sleep_started_tool_case(false).await;
}

#[tokio::test]
async fn persistent_chatgpt_sleep_interrupt_ends_cancelled_and_keeps_call_and_result() {
    persistent_sleep_started_tool_case(true).await;
}

/// A reply whose tool batch already started when the person stops: the reply is kept with
/// its call and its tool's result in `session.read` and in the next model request, the tool
/// never runs twice, and all of it is stored before `run_finished` is sent.
async fn started_tool_kept_case(how: StopHow) {
    let mut rig = Rig::start(&format!("sr-started-tool-{}", how.label())).await;
    let _diagnostics = rig.failure_diagnostics();
    let session = rig.session.clone();

    rig.script.tool_results.lock().unwrap().insert(
        "call-started-1".into(),
        DispatchResult::Completed(
            ToolResult {
                tool_call_id: ToolCallId("call-started-1".into()),
                output: ToolOutput::Text {
                    text: "zzStartedToolResult".into(),
                },
                cut: None,
                provider_error_code: None,
                refused: false,
                is_error: false,
            }
            .into(),
        ),
    );
    rig.script.push(&[
        Step::Stream(vec![
            text_block("zzStartedReplyText"),
            tool_block("call-started-1", "work", json!({"k": "zzStartedArg"})),
        ]),
        Step::Stream(vec![text_block("zzAfterToolStopAnswer")]),
    ]);
    rig.script.hold_tool(true);

    rig.bind(9).await;
    let mut live = subscribe_inprocess(&rig, SubscribeFrom::Live).await;

    let sent = send_on(
        &mut rig,
        &session,
        7,
        &format!("started-one-{}", how.label()),
        "please run the tool",
        None,
        json!({}),
    )
    .await;
    let run_id = sent["run_id"].as_str().unwrap().to_owned();
    broca_test_support::wait_until("tool intent durable before cancel", || async {
        let records = rig.records().await;
        let intent = records
            .iter()
            .any(|r| matches!(r, Record::ToolIntent(i) if i.tool_call_id.0 == "call-started-1"));
        let assistant = records.iter().any(|r| matches!(r, Record::Assistant(_)));
        if intent && assistant {
            Ok(())
        } else {
            Err(format!("intent {intent}, assistant {assistant}"))
        }
    })
    .await;

    // Precondition: the reply is already stored before its tool even starts.
    let read_before = rpc(&mut rig, 7, "session.read", json!({"limit": 100})).await;
    assert!(
        serde_json::to_string(&read_before)
            .unwrap()
            .contains("zzStartedReplyText"),
        "reply must be stored before tool dispatch: {read_before}"
    );

    match how {
        StopHow::CancelNowAt | StopHow::CancelOmittedAt => {
            let mut params = json!({"run_id": run_id});
            if matches!(how, StopHow::CancelNowAt) {
                params["at"] = json!("now");
            }
            assert_eq!(rpc(&mut rig, 7, "run.cancel", params).await, json!("ack"));
        }
        StopHow::Interrupt => {
            send_on(
                &mut rig,
                &session,
                7,
                "started-interrupt",
                "stop and listen to this",
                Some("interrupt"),
                json!({}),
            )
            .await;
        }
    }
    // The cancel was accepted while the tool was still held. Now let the tool answer.
    assert_eq!(
        rpc(&mut rig, 7, "run.status", json!({"run_id": run_id})).await["state"],
        "active",
        "cancel while an ordinary tool runs waits for its answer before ending"
    );
    rig.script.hold_tool(false);

    let page_at_end = read_at_run_finished(&mut rig, &mut live, &run_id).await;
    let at_end = serde_json::to_string(&page_at_end).unwrap();
    for kept in [
        "zzStartedReplyText",
        "call-started-1",
        "zzStartedToolResult",
    ] {
        assert!(
            at_end.contains(kept),
            "stopped_reply.reads: {kept} must already be in session.read when run_finished is sent: {at_end}"
        );
    }

    if !matches!(how, StopHow::Interrupt) {
        wait_idle_and_run_count(&mut rig, 1).await;
        send_on(
            &mut rig,
            &session,
            7,
            "started-after",
            "continue after the tool",
            None,
            json!({}),
        )
        .await;
    }
    wait_idle_and_run_count(&mut rig, 2).await;

    let result = rpc(&mut rig, 7, "run.result", json!({"run_id": run_id})).await;
    assert_eq!(result["state"], "cancelled", "{result}");
    let dispatched = rig.script.dispatched.lock().unwrap().clone();
    assert_eq!(
        dispatched
            .iter()
            .filter(|id| id.as_str() == "call-started-1")
            .count(),
        1,
        "the started tool must run exactly once, never again after the stop: {dispatched:?}"
    );

    // The next model request carries the reply's text, the call and its exact result.
    let next_prompt = rig.script.prompts.lock().unwrap().last().unwrap().clone();
    let next_json = serde_json::to_string(&next_prompt).unwrap();
    for kept in [
        "zzStartedReplyText",
        "call-started-1",
        "zzStartedToolResult",
    ] {
        assert!(
            next_json.contains(kept),
            "next model request must carry {kept} of a reply whose tool started: {next_json}"
        );
    }
    let mut call_ids = BTreeSet::new();
    let mut result_ids = BTreeSet::new();
    for message in &next_prompt {
        for block in &message.content {
            match block {
                ContentBlock::ToolCall(call) => {
                    call_ids.insert(call.tool_call_id.0.clone());
                }
                ContentBlock::ToolResult(result) => {
                    result_ids.insert(result.tool_call_id.0.clone());
                }
                _ => {}
            }
        }
    }
    assert_eq!(
        call_ids, result_ids,
        "every call in next request is answered"
    );
    assert!(call_ids.contains("call-started-1"));

    // Reads hold nothing for the cancelled run that the model doesn't get: every assistant
    // text of run 1 in session.read also stands in the next model request.
    let surfaces = read_surfaces(&mut rig, 9, None, &run_id).await;
    assert_present_in(
        &surfaces,
        "session.read",
        &["zzStartedReplyText", "zzStartedToolResult"],
    );
    rig.finish().await;
}

#[tokio::test]
async fn started_tool_run_cancel_at_now_keeps_reply_call_and_result() {
    started_tool_kept_case(StopHow::CancelNowAt).await;
}

#[tokio::test]
async fn started_tool_run_cancel_omitted_at_keeps_reply_call_and_result() {
    started_tool_kept_case(StopHow::CancelOmittedAt).await;
}

#[tokio::test]
async fn started_tool_interrupt_keeps_reply_call_and_result() {
    started_tool_kept_case(StopHow::Interrupt).await;
}

/// `run.cancel` at `step_boundary` is the documented contrast: the current model step
/// finishes and its whole tool batch runs and records results; the run then ends
/// `cancelled` without another model step. Because the model finished that reply and its
/// tools ran, the reply is kept with its calls and results.
#[tokio::test]
async fn run_cancel_step_boundary_keeps_finished_step_and_tool_results() {
    let mut rig = Rig::start("sr-step-boundary").await;
    let _diagnostics = rig.failure_diagnostics();
    let session = rig.session.clone();

    rig.script.push(&[
        Step::Stream(vec![
            text_block("zzBoundaryStepText"),
            tool_block("call-boundary", "work", json!({"k": "v"})),
        ]),
        Step::Stream(vec![text_block("zzBoundaryMustNotBeAsked")]),
        Step::Stream(vec![text_block("zzBoundaryNextTurnAnswer")]),
    ]);
    script_set_hold_stream(&rig, true);
    let mut live = subscribe_inprocess(&rig, SubscribeFrom::Live).await;

    let sent = send_on(
        &mut rig,
        &session,
        7,
        "b-1",
        "boundary test",
        None,
        json!({}),
    )
    .await;
    let run_id = sent["run_id"].as_str().unwrap().to_owned();
    await_live_delta(&mut live, "zzBoundaryStepText").await;

    assert_eq!(
        rpc(
            &mut rig,
            7,
            "run.cancel",
            json!({"run_id": run_id, "at": "step_boundary"})
        )
        .await,
        json!("ack")
    );
    // While held mid-step, a boundary cancel must not cut the model stream.
    assert_eq!(
        rpc(&mut rig, 7, "run.status", json!({"run_id": run_id})).await["state"],
        "active"
    );
    script_set_hold_stream(&rig, false);
    rig.wait_for_finished(1).await;
    rig.wait_idle().await;

    let result = rpc(&mut rig, 7, "run.result", json!({"run_id": run_id})).await;
    assert_eq!(result["state"], "cancelled", "{result}");
    assert_eq!(
        rig.script.prompts.lock().unwrap().len(),
        1,
        "step_boundary starts no further model step in the cancelled run"
    );
    let read = rpc(&mut rig, 7, "session.read", json!({"limit": 100})).await;
    let read_text = serde_json::to_string(&read).unwrap();
    assert!(read_text.contains("zzBoundaryStepText") && read_text.contains("call-boundary"));

    send_on(
        &mut rig,
        &session,
        7,
        "b-2",
        "next after boundary",
        None,
        json!({}),
    )
    .await;
    rig.wait_for_finished(2).await;
    rig.wait_idle().await;
    let next_json = {
        let prompts = rig.script.prompts.lock().unwrap();
        assert_eq!(prompts.len(), 2, "next turn adds one model request");
        serde_json::to_string(&prompts[1]).unwrap()
    };
    assert!(next_json.contains("zzBoundaryStepText") && next_json.contains("call-boundary"));
    rig.finish().await;
}

/// Stop right when the step ends: whether cancel beats `Finished` or `Finished` beats
/// cancel, no half reply is ever kept and reads always equal what the model has next.
#[tokio::test]
async fn cancel_right_when_step_ends_keeps_reads_equal_to_model_input() {
    for round in 0..4 {
        let mut rig = Rig::start(&format!("sr-step-end-race-{round}")).await;
        let _diagnostics = rig.failure_diagnostics();
        let session = rig.session.clone();
        let text = format!("zzRaceCompleteReply{round}");
        rig.script.push(&[Step::Stream(vec![text_block(&text)])]);
        script_set_hold_stream(&rig, true);
        let mut live = subscribe_inprocess(&rig, SubscribeFrom::Live).await;
        let sent = send_on(
            &mut rig,
            &session,
            7,
            "race-1",
            "race prompt",
            None,
            json!({}),
        )
        .await;
        let run_id = sent["run_id"].as_str().unwrap().to_owned();
        await_live_delta(&mut live, &text).await;

        // Release the answer and send cancel at the same moment; either order is legal.
        let script = rig.script.clone();
        let ((), cancel) = tokio::join!(
            async move {
                script.hold_stream(false);
            },
            rpc(&mut rig, 7, "run.cancel", json!({"run_id": run_id}))
        );
        assert!(
            cancel == json!("ack") || cancel == json!("not_active"),
            "cancel answers ack or not_active: {cancel}"
        );
        rig.wait_for_finished(1).await;
        rig.wait_idle().await;

        let result = rpc(&mut rig, 7, "run.result", json!({"run_id": run_id})).await;
        let state = result["state"].as_str().unwrap().to_owned();
        assert!(
            state == "cancelled" || state == "completed",
            "first terminal wins: {result}"
        );
        let read = rpc(&mut rig, 7, "session.read", json!({"limit": 100})).await;
        let stored_has_reply = serde_json::to_string(&read).unwrap().contains(&text);
        let records = rig.records().await;
        let assistant_records = records
            .iter()
            .filter(|r| matches!(r, Record::Assistant(_)))
            .count();

        if !stored_has_reply {
            assert_eq!(assistant_records, 0);
            assert!(
                !serde_json::to_string(&records).unwrap().contains(&text),
                "records hold words of a reply that is not in session.read"
            );
        } else {
            assert_eq!(assistant_records, 1, "a kept reply is stored exactly once");
        }

        rig.script
            .push(&[Step::Stream(vec![text_block("zzRaceNextAnswer")])]);
        send_on(
            &mut rig,
            &session,
            7,
            "race-2",
            "next after race",
            None,
            json!({}),
        )
        .await;
        rig.wait_for_finished(2).await;
        rig.wait_idle().await;
        let next_json = {
            let prompts = rig.script.prompts.lock().unwrap();
            serde_json::to_string(prompts.last().unwrap()).unwrap()
        };
        assert_eq!(
            next_json.contains(&text),
            stored_has_reply,
            "what is stored when the run ends ({stored_has_reply}) must equal what the model gets next"
        );
        assert_dropped_mid_unused_if_dropped(&rig, stored_has_reply).await;
        rig.finish().await;
    }
}

async fn assert_dropped_mid_unused_if_dropped(rig: &Rig, kept: bool) {
    let records = rig.records().await;
    let starts: Vec<_> = records
        .iter()
        .filter_map(|r| match r {
            Record::StepStart(start) if start.step_id == 1 => start.mid.clone(),
            _ => None,
        })
        .collect();
    assert_eq!(starts.len(), 2, "two runs each started one step");
    if !kept {
        // First step wrote no message: its announced id resolves to nothing.
        let facts_have_mid = records
            .iter()
            .any(|r| matches!(r, Record::EntryFacts(f) if f.mid.as_str() == starts[0].as_str()));
        assert!(!facts_have_mid, "dropped reply's mid got EntryFacts");
    }
}

/// On a session on the compaction contract (`session.entries` and part numbering active),
/// two dropped replies — one by `run.cancel`, one by `delivery: interrupt` — leave nothing in
/// `session.entries` or any other surface, consume no ordinal and no `§N§` part number, and
/// their announced message ids are never used again.
#[tokio::test]
async fn compaction_session_entries_and_part_numbers_skip_dropped_replies() {
    let mut rig = Rig::start("sr-compaction-entries-tags").await;
    let _diagnostics = rig.failure_diagnostics();
    enable_entries(&rig);
    let session = rig.session.clone();

    rig.bind(9).await;
    let mut live = subscribe_inprocess(&rig, SubscribeFrom::Live).await;

    let m1 = "zzCompactionDropOne";
    let m2 = "zzCompactionDropTwo";

    rig.script.push(&[
        Step::Stream(vec![text_block(m1)]),
        Step::Stream(vec![text_block("zzKeptReplyBetweenDrops")]),
        Step::Stream(vec![text_block(m2)]),
        Step::Stream(vec![text_block("zzKeptReplyAfterBoth")]),
    ]);

    // First dropped reply: run.cancel while its text streams.
    script_set_hold_stream(&rig, true);
    let first = send_on(
        &mut rig,
        &session,
        7,
        "cd-one",
        "first compaction prompt",
        None,
        plan_send_extra(),
    )
    .await;
    let run_one = first["run_id"].as_str().unwrap().to_owned();
    await_live_delta(&mut live, m1).await;
    assert_eq!(rig.cancel(&run_one).await, json!("ack"));
    script_set_hold_stream(&rig, false);
    rig.wait_for_finished(1).await;
    rig.wait_idle().await;

    // A completed reply between the two dropped ones stays.
    send_on(
        &mut rig,
        &session,
        7,
        "cd-two",
        "middle kept prompt",
        None,
        json!({"context_limit": CONTEXT_LIMIT}),
    )
    .await;
    rig.wait_for_finished(2).await;
    rig.wait_idle().await;

    // Second dropped reply: delivery interrupt while its text streams.
    script_set_hold_stream(&rig, true);
    let third = send_on(
        &mut rig,
        &session,
        7,
        "cd-three",
        "third interrupted prompt",
        None,
        json!({"context_limit": CONTEXT_LIMIT}),
    )
    .await;
    let run_three = third["run_id"].as_str().unwrap().to_owned();
    await_live_delta(&mut live, m2).await;
    send_on(
        &mut rig,
        &session,
        7,
        "cd-interrupt",
        "interrupting prompt after drop two",
        Some("interrupt"),
        json!({"context_limit": CONTEXT_LIMIT}),
    )
    .await;
    script_set_hold_stream(&rig, false);
    rig.wait_for_finished(4).await;
    rig.wait_idle().await;

    assert_eq!(
        rpc(&mut rig, 7, "run.result", json!({"run_id": run_one})).await["state"],
        "cancelled"
    );
    assert_eq!(
        rpc(&mut rig, 7, "run.result", json!({"run_id": run_three})).await["state"],
        "cancelled"
    );

    bind_entries_channel(&mut rig, 8).await;
    let surfaces = read_surfaces(&mut rig, 9, Some(8), &run_three).await;
    assert_absent_from(&surfaces, &[m1, m2]);
    assert_present_in(
        &surfaces,
        "session.entries",
        &["zzKeptReplyBetweenDrops", "zzKeptReplyAfterBoth"],
    );
    assert_present_in(
        &surfaces,
        "session.read",
        &["zzKeptReplyBetweenDrops", "zzKeptReplyAfterBoth"],
    );

    let d1 = announced_step_mid(&rig, &run_one, 1).await;
    let d3 = announced_step_mid(&rig, &run_three, 1).await;
    assert_ne!(d1, d3, "each step mints its own message id");
    assert_dropped_mid_unused(&mut rig, &[d1, d3]).await;

    // No `§N§` number skipped: each placed EntryFacts' tag_base starts exactly where the
    // previous placed message's numbered parts ended.
    let records = rig.records().await;
    let mut facts: Vec<_> = records
        .into_iter()
        .filter_map(|record| match record {
            Record::EntryFacts(facts) => Some(facts),
            _ => None,
        })
        .collect();
    facts.sort_by_key(|facts| facts.ordinal);
    assert!(facts.len() >= 4, "placed messages exist: {}", facts.len());
    assert!(
        facts.iter().all(|facts| facts.render_tags),
        "compaction plan must render tags so the numbering check is meaningful"
    );
    let read = read_all_pages(&mut rig, false).await;
    let entries = read["messages"].as_array().unwrap();
    assert_eq!(
        facts.len(),
        entries.len(),
        "one EntryFacts per placed message"
    );
    let mut messages = Vec::new();
    for facts in &facts {
        let row = entries
            .iter()
            .find(|row| row["ordinal"].as_u64() == Some(facts.ordinal))
            .expect("facts ordinal is a placed ordinal");
        assert_eq!(
            row["mid"].as_str(),
            Some(facts.mid.as_str()),
            "facts mid matches the read message's mid"
        );
        let message: Message = serde_json::from_value(row["message"].clone()).unwrap();
        messages.push(message);
    }
    for index in 0..facts.len() - 1 {
        let parts = broca_core::compaction_v2::metadata::numbered_parts(&messages[index]);
        assert_eq!(
            facts[index + 1].tag_base,
            facts[index].tag_base + parts,
            "part numbers between ordinal {} and {} are consecutive (no dropped reply took a tag)",
            facts[index].ordinal,
            facts[index + 1].ordinal
        );
    }

    rig.finish().await;
}

async fn read_http_request(listener: &TcpListener) -> (TcpStream, Value) {
    broca_test_support::wait_for(
        "HTTP model request arrives",
        async {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut bytes = Vec::new();
            let mut buf = [0u8; 8192];
            let end = loop {
                let n = stream.read(&mut buf).await.unwrap();
                assert_ne!(n, 0, "transport closed before sending HTTP headers");
                bytes.extend_from_slice(&buf[..n]);
                if let Some(i) = bytes.windows(4).position(|w| w == b"\r\n\r\n") {
                    break i + 4;
                }
            };
            let len = std::str::from_utf8(&bytes[..end])
                .unwrap()
                .lines()
                .filter_map(|line| line.split_once(':'))
                .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
                .unwrap()
                .1
                .trim()
                .parse::<usize>()
                .unwrap();
            while bytes.len() < end + len {
                let n = stream.read(&mut buf).await.unwrap();
                assert_ne!(n, 0, "transport closed before sending HTTP body");
                bytes.extend_from_slice(&buf[..n]);
            }
            let body: Value = serde_json::from_slice(&bytes[end..end + len]).unwrap();
            (stream, body)
        },
        || "model HTTP request never arrived".to_owned(),
    )
    .await
}

fn sse_frame(value: Value) -> String {
    format!("data: {}\n\n", serde_json::to_string(&value).unwrap())
}

/// Real OpenAI Chat transport over HTTP: partial words reach broca and live subscribers,
/// then the person stops. The bytes the server writes after the stop go nowhere, the next
/// HTTP request carries no trace of the stop, and the stopped step's usage on both
/// `run.result` and `run.status` reports one stopped step and estimated output tokens, with
/// the same usage summary in both replies.
async fn real_http_midstream_case(interrupt: bool) {
    let label = if interrupt { "interrupt" } else { "cancel" };
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut rig = Rig::start(&format!("sr-real-http-{label}")).await;
    let _diagnostics = rig.failure_diagnostics();
    *rig.script.model_url.lock().unwrap() =
        Some(format!("http://{}", listener.local_addr().unwrap()));

    let (release_tx, release_rx) = oneshot::channel::<()>();
    let bodies: Arc<std::sync::Mutex<Vec<Value>>> = Arc::new(std::sync::Mutex::new(Vec::new()));
    let server_bodies = bodies.clone();
    let server = tokio::spawn(async move {
        let (mut first, first_body) = read_http_request(&listener).await;
        server_bodies.lock().unwrap().push(first_body);
        let chunk = |delta: Value, finish: Option<&str>, usage: Option<Value>| {
            json!({"id": "chatcmpl-sr", "object": "chat.completion.chunk", "model": "fake",
                   "choices": [{"index": 0, "delta": delta, "finish_reason": finish}],
                   "usage": usage})
        };
        let mut prefix = String::from_utf8_lossy(SSE_HEADERS).into_owned();
        prefix.push_str(&sse_frame(chunk(json!({"role": "assistant"}), None, None)));
        prefix.push_str(&sse_frame(chunk(
            json!({"content": "zzHttpStreamedWord"}),
            None,
            None,
        )));
        first.write_all(prefix.as_bytes()).await.unwrap();
        first.flush().await.unwrap();

        let _ = release_rx.await;
        let mut tail = sse_frame(chunk(json!({"content": "zzHttpUnsentTail"}), None, None));
        tail.push_str(&sse_frame(chunk(json!({}), Some("stop"), None)));
        tail.push_str("data: [DONE]\n\n");
        let _ = first.write_all(tail.as_bytes()).await;
        let _ = first.flush().await;
        let _ = first.shutdown().await;

        let (mut second, second_body) = read_http_request(&listener).await;
        server_bodies.lock().unwrap().push(second_body);
        let mut body = String::from_utf8_lossy(SSE_HEADERS).into_owned();
        body.push_str(&sse_frame(chunk(
            json!({"content": "zzHttpSecondAnswer"}),
            Some("stop"),
            Some(json!({"prompt_tokens": 50, "completion_tokens": 4, "total_tokens": 54})),
        )));
        body.push_str("data: [DONE]\n\n");
        second.write_all(body.as_bytes()).await.unwrap();
        second.flush().await.unwrap();
        second.shutdown().await.unwrap();
    });

    rig.bind(9).await;
    let mut live = subscribe_inprocess(&rig, SubscribeFrom::Live).await;
    let session = rig.session.clone();
    let prompt_next = format!("http next prompt {label}");
    let sent = send_on(
        &mut rig,
        &session,
        7,
        &format!("http-one-{label}"),
        "http first prompt",
        None,
        json!({}),
    )
    .await;
    let run_id = sent["run_id"].as_str().unwrap().to_owned();
    await_live_delta(&mut live, "zzHttpStreamedWord").await;

    if interrupt {
        send_on(
            &mut rig,
            &session,
            7,
            &format!("http-int-{label}"),
            &prompt_next,
            Some("interrupt"),
            json!({}),
        )
        .await;
    } else {
        assert_eq!(rig.cancel(&run_id).await, json!("ack"));
    }
    // Release the rest of the HTTP response only after the stop was accepted.
    let _ = release_tx.send(());

    wait_run_state(&mut rig, 7, &run_id, "cancelled").await;
    if !interrupt {
        rig.wait_idle().await;
        send_on(
            &mut rig,
            &session,
            7,
            &format!("http-two-{label}"),
            &prompt_next,
            None,
            json!({}),
        )
        .await;
    }
    rig.wait_for_finished(2).await;
    rig.wait_idle().await;
    broca_test_support::wait_for("scripted HTTP server finished", server, || {
        "HTTP server did not finish".to_owned()
    })
    .await
    .unwrap();

    let result = rpc(&mut rig, 7, "run.result", json!({"run_id": run_id})).await;
    let usage = result["usage"].as_object().cloned().unwrap_or_default();
    assert_eq!(
        usage.get("steps").and_then(Value::as_u64),
        Some(0),
        "{usage:?}"
    );
    assert_eq!(
        usage.get("unreported_steps").and_then(Value::as_u64),
        Some(0),
        "{usage:?}"
    );
    assert_eq!(
        usage.get("stopped_steps").and_then(Value::as_u64),
        Some(1),
        "one stopped step is reported in usage: {usage:?}"
    );
    assert!(
        usage
            .get("output_tokens")
            .and_then(Value::as_u64)
            .is_some_and(|t| t > 0),
        "stopped step estimates output tokens from what arrived: {usage:?}"
    );
    assert!(
        usage
            .get("estimated")
            .and_then(Value::as_array)
            .is_some_and(|names| names.iter().any(|name| name == "output_tokens")),
        "estimated output is marked estimated: {usage:?}"
    );
    let status = rpc(&mut rig, 7, "run.status", json!({"run_id": run_id})).await;
    assert_eq!(
        status["usage"],
        Value::Object(usage.clone()),
        "run.status and run.result usage agree"
    );

    let captured = bodies.lock().unwrap().clone();
    assert_eq!(
        captured.len(),
        2,
        "exactly two HTTP model requests reached the server (no retry of the stopped step): {}",
        captured.len()
    );
    let req1 = serde_json::to_vec(&captured[0]).unwrap();
    let req2 = serde_json::to_vec(&captured[1]).unwrap();
    let added = added_texts(
        &chat_rendered_texts(&req1),
        &chat_rendered_texts(&req2),
        &[],
    );
    assert_eq!(
        added,
        vec![prompt_next.clone()],
        "next HTTP request adds only the person's next message and no stop notice"
    );

    let mut surfaces = read_surfaces(&mut rig, 9, None, &run_id).await;
    surfaces.push((
        "next raw HTTP model request",
        String::from_utf8_lossy(&req2).into_owned(),
    ));
    surfaces.push((
        "first raw HTTP model request",
        String::from_utf8_lossy(&req1).into_owned(),
    ));
    assert_absent_from(&surfaces, &["zzHttpStreamedWord", "zzHttpUnsentTail"]);

    let dropped_mid = announced_step_mid(&rig, &run_id, 1).await;
    assert_dropped_mid_unused(&mut rig, &[dropped_mid]).await;
    rig.finish().await;
}

#[tokio::test]
async fn real_http_run_cancel_mid_stream_drops_bytes_and_reports_usage() {
    real_http_midstream_case(false).await;
}

#[tokio::test]
async fn real_http_interrupt_mid_stream_drops_bytes_and_is_silent() {
    real_http_midstream_case(true).await;
}

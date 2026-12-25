use super::{result, FrameType, Principal, Rig, Step};
use async_trait::async_trait;
use broca_core::capability::ToolManifest;
use broca_core::tool_plane::{BatchCtx, DispatchKey, ToolOpenGuard, ToolPlaneError};
use broca_core::{DispatchResult, ToolPlane};
use broca_fetch_plan::admit::{Admitted, DescribeAnswer, FetchError, Fetcher};
use broca_fetch_plan::{Plan, PlanAdmitter, Refusal};
use broca_protocol::{
    BindIdentity, ContentBlock, SessionScope, ToolCall, ToolCallId, ToolOutput, ToolResult,
};
use broca_records::record::DispatchSchemaPin;
use cortexkit_role_step_transform_provider::subscription::DeclareRequest;
use cortexkit_role_tool_provider::catalog::{
    composition_digest, schema_digest, system_text_digest, CatalogRequest,
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs,
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::Notify;

const SET: &str = "call-outcomes-v1.1";
const START_TEXT: &str = "I'll read the notes, run the tests and tell you.";
const FINAL_TEXT: &str = "The notes are read and the tests passed. The message didn't go out.";
const UI_DIGEST: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

/// The step's calls in the model's order: a slow one, a quick one and one that fails. They
/// finish in the order read, say, bash.
const CALLS: [(&str, &str); 3] = [
    ("example-tests", "bash"),
    ("example-read", "read"),
    ("example-say", "say"),
];

fn output(tool: &str) -> (&'static str, bool) {
    match tool {
        "bash" => ("test result: ok. 2 passed; 0 failed", false),
        "read" => ("1: Résumé of the notes.", false),
        "say" => ("The message couldn't be delivered.", true),
        other => panic!("no output for {other}"),
    }
}

#[derive(Default)]
struct Aft {
    pins: Mutex<BTreeMap<String, DispatchSchemaPin>>,
    entered: Mutex<Vec<String>>,
    release: [Notify; 3],
}

fn index(tool: &str) -> usize {
    CALLS.iter().position(|(_, name)| *name == tool).unwrap()
}

fn input_schema(tool: &str) -> Value {
    let field = match tool {
        "bash" => "command",
        "read" => "path",
        _ => "text",
    };
    json!({
        "type": "object",
        "properties": {field: {"type": "string"}},
        "required": [field],
        "additionalProperties": false
    })
}

fn arguments(tool: &str) -> Value {
    match tool {
        "bash" => json!({"command":"cargo test -p example"}),
        "read" => json!({"path":"notes.md"}),
        _ => json!({"text":"The tests are running."}),
    }
}

#[async_trait]
impl PlanAdmitter for Aft {
    async fn admit(
        &self,
        plan: &Plan,
        bind: &BindIdentity,
        _: Option<&SessionScope>,
    ) -> Result<Admitted, Refusal> {
        let admitted =
            broca_fetch_plan::admit::admit(plan, self, bind, Duration::from_secs(2)).await?;
        assert_eq!(admitted.manifest.role_versions["tool-provider"], "v1");
        Ok(admitted)
    }
}

#[async_trait]
impl Fetcher for Aft {
    async fn catalog(&self, provider: &str, request: &CatalogRequest) -> Result<Value, FetchError> {
        assert_eq!(provider, "aft");
        let request = serde_json::to_value(request).unwrap();
        let composition = composition_digest(&request["composition"]).unwrap();
        let system_text = "Use the tools of the example project.";
        let tools: Vec<Value> = CALLS
            .iter()
            .map(|(_, name)| {
                let schema = input_schema(name);
                json!({
                    "name": name,
                    "description": format!("The {name} tool."),
                    "input_schema": schema,
                    "schema_digest": schema_digest(&schema).unwrap(),
                    "version": "2.4.1",
                    "semantics": 7,
                    "capabilities": []
                })
            })
            .collect();
        Ok(json!({
            "generation": "1",
            "catalog_digest": "synthetic-aft-catalog",
            "composition_digest": composition,
            "tools": tools,
            "system_text": {
                "text": system_text,
                "item_digest": system_text_digest(system_text),
                "preflight_digest": "synthetic-aft-preflight",
                "composition_digest": composition,
                "tool_names": ["bash", "read", "say"],
                "rich_ui": {"dialect":"1.0", "catalog_digest":UI_DIGEST}
            }
        }))
    }

    async fn declare(&self, _: &str, _: &DeclareRequest) -> Result<Value, FetchError> {
        unreachable!("sample plan has no step transforms")
    }

    async fn describe_compaction(&self, _: &str) -> Result<DescribeAnswer, FetchError> {
        unreachable!("sample plan has no compaction item")
    }
}

#[async_trait]
impl ToolPlane for Aft {
    async fn batch_started(
        &self,
        _: &BatchCtx,
        _: &[ToolCall],
        manifest: &ToolManifest,
    ) -> Result<(), ToolPlaneError> {
        // Use the pins saved in the run's manifest, not a second catalog lookup.
        *self.pins.lock().unwrap() = manifest
            .provider_declarations("aft")
            .and_then(|declarations| declarations.schema_pins.clone())
            .unwrap_or_default()
            .into_iter()
            .collect();
        Ok(())
    }

    async fn batch_finished(&self, _: &BatchCtx) -> Result<(), ToolPlaneError> {
        Ok(())
    }

    fn dispatch_target(&self, _: &BatchCtx, _: &ToolCallId) -> Option<String> {
        Some("aft".into())
    }

    fn dispatch_schema_pin(
        &self,
        _: &BatchCtx,
        _: &ToolCallId,
        tool: &str,
    ) -> Option<DispatchSchemaPin> {
        self.pins.lock().unwrap().get(tool).cloned()
    }

    /// A stopped turn asks the provider to end the call, and a provider that ends it sends no
    /// result.
    async fn dispatch_guarded(
        &self,
        ctx: &BatchCtx,
        call: &ToolCall,
        _: Option<DispatchKey<'_>>,
        guard: &ToolOpenGuard,
    ) -> DispatchResult {
        tokio::select! {
            result = self.dispatch(ctx, call) => result,
            () = guard.cancelled() => DispatchResult::SentButOutcomeUnknown {
                reason: "cancelled".into(),
            },
        }
    }

    async fn dispatch(&self, _: &BatchCtx, call: &ToolCall) -> DispatchResult {
        let at = index(&call.tool_name);
        assert_eq!(call.tool_call_id.0, CALLS[at].0);
        self.entered.lock().unwrap().push(call.tool_name.clone());
        self.release[at].notified().await;
        let (text, is_error) = output(&call.tool_name);
        let result = ToolResult {
            tool_call_id: call.tool_call_id.clone(),
            output: ToolOutput::Text { text: text.into() },
            cut: None,
            provider_error_code: None,
            refused: false,
            is_error,
        };
        DispatchResult::Completed(result.into())
    }
}

fn plan() -> Value {
    let composition = json!({"providers":[{"provider":"aft", "tools":[
            {"name":"bash","capabilities":[]}, {"name":"read","capabilities":[]}, {"name":"say","capabilities":[]}]}]});
    json!({
        "tool_items":[{"provider":"aft", "preset":"head", "params":{}}],
        "system_text_items":[{"provider":"aft", "preset":"head", "params":{}}],
        "step_transform_items":[],
        "composition_digest":composition_digest(&composition).unwrap(),
        "composition":composition
    })
}

type Samples = BTreeMap<String, Vec<u8>>;

async fn snapshot(rig: &mut Rig, samples: &mut Samples, phase: &str) -> [Value; 3] {
    let mut replies = Vec::new();
    for (method, params) in [
        (
            "session.read",
            json!({"from_ordinal":1, "include_display_facts":true, "include_rich_ui":true}),
        ),
        ("session.history", json!({"form":"display", "limit":50})),
        ("session.head", json!({})),
    ] {
        let request = json!({"method":method, "params":params});
        let reply = rig.request(7, request.clone()).await;
        assert_eq!(reply.header.ty, FrameType::Response, "{reply:?}");
        replies.push(result(&reply));
        samples.insert(
            format!("{method}.{phase}.request.json"),
            serde_json::to_vec(&request).unwrap(),
        );
        samples.insert(format!("{method}.{phase}.reply.json"), reply.body);
    }
    replies.try_into().unwrap()
}

async fn collect_until(rig: &mut Rig, corr: u64, frames: &mut Vec<u8>, kind: &str) -> Value {
    tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
        loop {
            let frame = rig.reply_to(corr).await;
            assert_eq!(frame.header.ty, FrameType::StreamData, "{frame:?}");
            let data: Value = serde_json::from_slice(&frame.body).unwrap();
            frames.extend_from_slice(&frame.body);
            frames.push(b'\n');
            if data["event"]["type"] == kind {
                break data;
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("the subscription did not reach {kind}"))
}

/// The three facts of each call in a `session.read` reply and in a display page, by call id.
fn facts(read: &Value, history: &Value) -> [BTreeMap<String, Value>; 2] {
    let take = |item: &Value| {
        json!({
            "finished_at": item.get("finished_at"),
            "outcome": item.get("outcome"),
            "output_bytes": item.get("output_bytes"),
        })
    };
    let times = read["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|row| row["tool_times"].as_array())
        .flatten()
        .map(|item| (item["tool_call_id"].as_str().unwrap().into(), take(item)))
        .collect();
    let mut parts = BTreeMap::new();
    collect_calls(history, &mut |part| {
        parts.insert(part["tool_call_id"].as_str().unwrap().into(), take(part));
    });
    [times, parts]
}

/// Visits each `tool_call` part of a display page, wherever the page keeps its rows.
fn collect_calls(value: &Value, visit: &mut impl FnMut(&Value)) {
    match value {
        Value::Array(items) => items.iter().for_each(|item| collect_calls(item, visit)),
        Value::Object(map) => {
            if map.get("type") == Some(&json!("tool_call")) && map.contains_key("tool_call_id") {
                visit(value);
            }
            map.values().for_each(|item| collect_calls(item, visit));
        }
        _ => {}
    }
}

/// Checks both display surfaces against the live events: a finished call has the event's three
/// facts, and a running one has none of them.
fn assert_facts(phase: &str, read: &Value, history: &Value, finished: &BTreeMap<String, Value>) {
    for (surface, facts) in ["session.read", "session.history"]
        .iter()
        .zip(facts(read, history))
    {
        for (id, _) in CALLS {
            let shown = facts
                .get(id)
                .unwrap_or_else(|| panic!("{phase} {surface} lacks {id}"));
            let want = finished.get(id).map_or(
                json!({"finished_at": null, "outcome": null, "output_bytes": null}),
                |event| {
                    json!({
                        "finished_at": event["finished_at"],
                        "outcome": event["outcome"],
                        "output_bytes": event["output_bytes"],
                    })
                },
            );
            assert_eq!(shown, &want, "{phase} {surface} {id}");
        }
    }
}

struct Recording {
    rig: Rig,
    aft: Arc<Aft>,
    corr: u64,
    frames: Vec<u8>,
    samples: Samples,
    finished: BTreeMap<String, Value>,
    run_id: String,
}

impl Recording {
    /// Starts a turn whose one step makes the three calls, and waits until all three run.
    async fn start(tag: &str) -> Self {
        let mut rig = Rig::start(tag).await;
        let aft = Arc::new(Aft::default());
        rig.registry().set_plan_admitter(aft.clone());
        *rig.script.tool_plane.lock().unwrap() = Some(aft.clone());
        bind(&mut rig).await;
        let cfg = broca_provider::families::anthropic_apikey_frozen_config("sample-model");
        *rig.script.media_frozen.lock().unwrap() = Some(cfg);
        *rig.script.record_sample_attempts.lock().unwrap() = true;
        *rig.script.block_order.lock().unwrap() = true;
        let mut step = vec![ContentBlock::Text {
            text: START_TEXT.into(),
        }];
        step.extend(CALLS.iter().map(|(id, tool)| {
            ContentBlock::ToolCall(ToolCall {
                tool_call_id: ToolCallId((*id).into()),
                tool_name: (*tool).into(),
                input: arguments(tool).into(),
                thought_signature: None,
                provider_state: None,
            })
        }));
        rig.script.push(&[
            Step::Stream(step),
            Step::Stream(vec![ContentBlock::Text {
                text: FINAL_TEXT.into(),
            }]),
        ]);
        let subscription =
            json!({"method":"session.subscribe", "params":{"from":"live","block_order":true}});
        let corr = rig.request_open(8, subscription.clone()).await;
        let mut frames = Vec::new();
        collect_until(&mut rig, corr, &mut frames, "display_reset").await;
        rig.script.hold_model(true);
        let request = json!({"method":"session.send", "params":{
            "send_id":"run-example-tests", "prompt":"Read the notes, run the tests and tell me.",
            "model":{"provider":"fake", "model":"fake"}, "plan":plan()
        }});
        let sent = rig.request(7, request).await;
        assert_eq!(sent.header.ty, FrameType::Response, "{sent:?}");
        let run_id = result(&sent)["run_id"].as_str().unwrap().to_owned();
        collect_until(&mut rig, corr, &mut frames, "run_started").await;
        rig.script.hold_model(false);
        for _ in CALLS {
            collect_until(&mut rig, corr, &mut frames, "tool_started").await;
        }
        broca_test_support::wait_for(
            "the provider received every call",
            async {
                while aft.entered.lock().unwrap().len() < CALLS.len() {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            },
            || "a call was not dispatched".to_owned(),
        )
        .await;
        let mut samples = Samples::new();
        samples.insert(
            "session.subscribe.request.json".into(),
            serde_json::to_vec(&subscription).unwrap(),
        );
        Self {
            rig,
            aft,
            corr,
            frames,
            samples,
            finished: BTreeMap::new(),
            run_id,
        }
    }

    async fn read(&mut self, phase: &str) -> Value {
        let [read, history, head] = snapshot(&mut self.rig, &mut self.samples, phase).await;
        assert_facts(phase, &read, &history, &self.finished);
        head
    }

    /// Lets one call answer and waits for its live event.
    async fn finish(&mut self, tool: &str) {
        self.aft.release[index(tool)].notify_one();
        let event = self.next_finished().await;
        assert_eq!(event["tool_call_id"], CALLS[index(tool)].0);
        // The next call's end gets a later time, so a reader can tell the two apart.
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    async fn next_finished(&mut self) -> Value {
        let frame =
            collect_until(&mut self.rig, self.corr, &mut self.frames, "tool_finished").await;
        let event = frame["event"].clone();
        let id = event["tool_call_id"].as_str().unwrap().to_owned();
        assert!(self.finished.insert(id, event.clone()).is_none());
        event
    }

    async fn until_ended(&mut self, reason: &str) {
        let before = self.frames.len();
        let frame = collect_until(&mut self.rig, self.corr, &mut self.frames, "run_finished").await;
        assert_eq!(frame["event"]["reason"], reason, "{frame}");
        // A stop ends the calls still running, so their events come before the turn's end.
        for line in std::str::from_utf8(&self.frames[before..]).unwrap().lines() {
            let event = &serde_json::from_str::<Value>(line).unwrap()["event"];
            if event["type"] == "tool_finished" {
                let id = event["tool_call_id"].as_str().unwrap().to_owned();
                assert!(self.finished.insert(id, event.clone()).is_none());
            }
        }
        self.rig.wait_idle().await;
    }

    /// Restarts the runner on the same store and reads once more.
    async fn after_restart(mut self, name: &str) {
        self.rig = self.rig.restart().await;
        bind(&mut self.rig).await;
        self.read("after_restart").await;
        self.samples
            .insert("session.subscribe.frames.jsonl".into(), self.frames);
        self.rig.finish().await;
        if std::env::var_os("BROCA_RECORD_CALL_OUTCOMES").is_some() {
            write_samples(name, self.samples);
        }
    }
}

async fn bind(rig: &mut Rig) {
    for channel in [7, 8] {
        rig.bind_as(
            channel,
            Some(Principal::Reserved {
                module_id: "owner".into(),
            }),
        )
        .await;
    }
}

/// Three calls of one step that end one after another, while the results' row doesn't exist yet.
#[tokio::test]
async fn call_outcomes_finished_samples() {
    let mut recording = Recording::start("call-outcomes-finished").await;
    let running = recording.read("1-all-running").await;
    assert_eq!(running["last_run_state"]["state"], "active");
    recording.finish("read").await;
    recording.read("2-read-finished").await;
    recording.finish("say").await;
    recording.read("3-say-failed").await;
    recording.rig.script.hold_model(true);
    recording.finish("bash").await;
    recording.read("4-bash-finished").await;
    recording.rig.script.hold_model(false);
    recording.until_ended("completed").await;
    recording.read("5-turn-ended").await;
    recording.after_restart("finished").await;
}

/// The user stops the turn after the first call ended. The other two never answer.
#[tokio::test]
async fn call_outcomes_stopped_samples() {
    let mut recording = Recording::start("call-outcomes-stopped").await;
    recording.finish("read").await;
    recording.read("1-read-finished").await;
    let run_id = recording.run_id.clone();
    recording.rig.cancel(&run_id).await;
    recording.until_ended("cancelled").await;
    for (id, tool) in CALLS.iter().filter(|(_, tool)| *tool != "read") {
        let event = &recording.finished[*id];
        assert_eq!(event["outcome"], "cancelled", "{tool}: {event}");
    }
    recording.read("2-turn-stopped").await;
    recording.after_restart("stopped").await;
}

fn write_samples(name: &str, samples: Samples) {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/samples")
        .join(SET)
        .join(name);
    fs::create_dir_all(&dir).unwrap();
    let mut sums = String::new();
    for (file, body) in samples {
        use std::fmt::Write;
        writeln!(sums, "{:x}  {file}", Sha256::digest(&body)).unwrap();
        fs::write(dir.join(file), body).unwrap();
    }
    fs::write(dir.join("SHA256SUMS"), sums).unwrap();
}

use super::{result, FrameType, Principal, Rig, Step};
use async_trait::async_trait;
use broca_core::capability::ToolManifest;
use broca_core::tool_plane::{BatchCtx, ToolPlaneError};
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

const CALL_ID: &str = "example-tests";
const START_TEXT: &str = "I'll run the example tests.";
const FINAL_TEXT: &str = "The example tests passed.";
const TOOL_TEXT: &str = "test result: ok. 2 passed; 0 failed";
const UI_DIGEST: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

#[derive(Default)]
struct Aft {
    pin: Mutex<Option<DispatchSchemaPin>>,
    entered: Notify,
    release: Notify,
}

fn input_schema() -> Value {
    json!({
        "type": "object",
        "properties": {
            "command": {"type": "string"},
            "description": {"type": "string"}
        },
        "required": ["command"],
        "additionalProperties": false
    })
}

fn arguments() -> Value {
    json!({"command":"cargo test -p example", "description":"Run the example tests"})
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
        let schema = input_schema();
        let system_text = "Use bash to run the example tests.";
        Ok(json!({
            "generation": "1",
            "catalog_digest": "synthetic-aft-catalog",
            "composition_digest": composition,
            "tools": [{
                "name": "bash",
                "description": "Run a shell command.",
                "input_schema": schema,
                "schema_digest": schema_digest(&schema).unwrap(),
                "version": "2.4.1",
                "semantics": 7,
                "capabilities": []
            }],
            "system_text": {
                "text": system_text,
                "item_digest": system_text_digest(system_text),
                "preflight_digest": "synthetic-aft-preflight",
                "composition_digest": composition,
                "tool_names": ["bash"],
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
        // Use the pin saved in the run's manifest, not a second catalog lookup.
        *self.pin.lock().unwrap() = manifest
            .provider_declarations("aft")
            .and_then(|declarations| declarations.schema_pins.as_ref())
            .and_then(|pins| pins.get("bash"))
            .cloned();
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
        assert_eq!(tool, "bash");
        self.pin.lock().unwrap().clone()
    }

    async fn dispatch(&self, _: &BatchCtx, call: &ToolCall) -> DispatchResult {
        assert_eq!(call.tool_name, "bash");
        assert_eq!(call.tool_call_id.0, CALL_ID);
        assert_eq!(call.input.parse(), arguments());
        self.entered.notify_one();
        self.release.notified().await;
        DispatchResult::Completed(
            ToolResult {
                tool_call_id: call.tool_call_id.clone(),
                output: ToolOutput::Text {
                    text: TOOL_TEXT.into(),
                },
                cut: None,
                provider_error_code: None,
                refused: false,
                is_error: false,
            }
            .into(),
        )
    }
}

fn plan() -> Value {
    let composition =
        json!({"providers":[{"provider":"aft", "tools":[{"name":"bash","capabilities":[]}]}]});
    json!({
        "tool_items":[{"provider":"aft", "preset":"head", "params":{}}],
        "system_text_items":[{"provider":"aft", "preset":"head", "params":{}}],
        "step_transform_items":[],
        "composition_digest":composition_digest(&composition).unwrap(),
        "composition":composition
    })
}

type Samples = BTreeMap<String, Vec<u8>>;

async fn snapshot(rig: &mut Rig, samples: &mut Samples, phase: &str) -> (Value, Value) {
    let mut replies = Vec::new();
    for (method, params) in [
        (
            "session.read",
            json!({"from_ordinal":1, "include_display_facts":true, "include_rich_ui":true}),
        ),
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
    let [read, head]: [Value; 2] = replies.try_into().unwrap();
    (read, head)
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

fn assert_read(read: &Value, started: &Value, finished: Option<&Value>) {
    let messages = read["messages"].as_array().unwrap();
    let step = messages
        .iter()
        .find(|row| row["mid"] == started["mid"])
        .unwrap();
    assert_eq!(step["message"]["role"], "assistant");
    assert_eq!(step["rich_ui"]["catalog_digest"], UI_DIGEST);
    let parts = step["message"]["content"].as_array().unwrap();
    assert_eq!(parts[0], json!({"type":"text", "text":START_TEXT}));
    assert_eq!(
        parts[1],
        json!({"type":"tool_call", "tool_call_id":CALL_ID, "tool_name":"bash", "input":arguments()})
    );
    let timing = &step["tool_times"][0];
    for field in ["tool_call_id", "call_key", "schema_pin", "started_at"] {
        assert_eq!(timing[field], started[field], "{field}");
    }
    let results: Vec<_> = messages
        .iter()
        .flat_map(|row| row["message"]["content"].as_array().unwrap())
        .filter(|part| part["type"] == "tool_result")
        .cloned()
        .collect();
    if let Some(finished) = finished {
        assert_eq!(timing["finished_at"], finished["finished_at"]);
        assert_eq!(
            results,
            [json!({"type":"tool_result", "tool_call_id":CALL_ID,
            "output":{"kind":"text", "text":TOOL_TEXT}, "is_error":false})]
        );
    } else {
        assert!(timing.get("finished_at").is_none(), "{timing}");
        assert!(
            results.is_empty(),
            "the held call already has a result: {results:?}"
        );
    }
}

#[tokio::test]
async fn running_pinned_call_samples() {
    let mut rig = Rig::start("running-pinned-call-samples").await;
    let _diagnostics = rig.failure_diagnostics();
    let aft = Arc::new(Aft::default());
    rig.registry().set_plan_admitter(aft.clone());
    *rig.script.tool_plane.lock().unwrap() = Some(aft.clone());
    for channel in [7, 8] {
        rig.bind_as(
            channel,
            Some(Principal::Reserved {
                module_id: "owner".into(),
            }),
        )
        .await;
    }
    let cfg = broca_provider::families::anthropic_apikey_frozen_config("sample-model");
    *rig.script.media_frozen.lock().unwrap() = Some(cfg);
    *rig.script.record_sample_attempts.lock().unwrap() = true;
    rig.script.push(&[
        Step::Stream(vec![
            ContentBlock::Text {
                text: START_TEXT.into(),
            },
            ContentBlock::ToolCall(ToolCall {
                tool_call_id: ToolCallId(CALL_ID.into()),
                tool_name: "bash".into(),
                input: arguments().into(),
                thought_signature: None,
                provider_state: None,
            }),
        ]),
        Step::Stream(vec![ContentBlock::Text {
            text: FINAL_TEXT.into(),
        }]),
    ]);

    let subscription = json!({"method":"session.subscribe", "params":{"from":"live"}});
    let corr = rig.request_open(8, subscription.clone()).await;
    let mut frames = Vec::new();
    collect_until(&mut rig, corr, &mut frames, "display_reset").await;
    // Let the reader catch up to the run, then wait for the best-effort display
    // frames before letting the model commit each message.
    rig.script.hold_model(true);
    rig.script.hold_stream(true);
    let sent = rig
        .request(
            7,
            json!({"method":"session.send", "params":{
                "send_id":"run-example-tests", "prompt":"Run the example tests.",
                "model":{"provider":"fake", "model":"fake"}, "plan":plan()
            }}),
        )
        .await;
    assert_eq!(sent.header.ty, FrameType::Response, "{sent:?}");
    let run_id = result(&sent)["run_id"].clone();
    collect_until(&mut rig, corr, &mut frames, "run_started").await;
    rig.script.hold_model(false);
    collect_until(&mut rig, corr, &mut frames, "tool_input_delta").await;
    rig.script.hold_stream(false);

    let started = collect_until(&mut rig, corr, &mut frames, "tool_started").await["event"].clone();
    assert_eq!(started["tool_call_id"], CALL_ID);
    assert_eq!(started["name"], "bash");
    assert!(
        started["call_key"]
            .as_str()
            .is_some_and(|key| !key.is_empty()),
        "{started}"
    );
    let pin = started["schema_pin"].as_str().unwrap();
    assert!(pin.starts_with("tp2:bash:"), "{started}");
    assert_eq!(
        pin,
        format!("tp2:bash:{}:2", schema_digest(&input_schema()).unwrap())
    );
    assert_eq!(
        serde_json::from_str::<Value>(started["arguments"].as_str().unwrap()).unwrap(),
        arguments()
    );
    tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, aft.entered.notified())
        .await
        .expect("the provider received the dispatch");

    let mut samples = BTreeMap::new();
    let (held_read, held_head) = snapshot(&mut rig, &mut samples, "running").await;
    assert_read(&held_read, &started, None);
    assert_eq!(held_head["last_run_state"]["run_id"], run_id);
    assert_eq!(held_head["last_run_state"]["state"], "active");

    rig.script.hold_stream(true);
    aft.release.notify_one();
    let finished =
        collect_until(&mut rig, corr, &mut frames, "tool_finished").await["event"].clone();
    assert_eq!(finished["call_key"], started["call_key"]);
    assert_eq!(finished["schema_pin"], started["schema_pin"]);
    assert_eq!(finished["outcome"], "ok");
    collect_until(&mut rig, corr, &mut frames, "text_delta").await;
    rig.script.hold_stream(false);
    let ended = collect_until(&mut rig, corr, &mut frames, "run_finished").await["event"].clone();
    assert_eq!(ended["run_id"], run_id);
    assert_eq!(ended["reason"], "completed");
    rig.wait_idle().await;
    let (completed_read, completed_head) = snapshot(&mut rig, &mut samples, "completed").await;
    assert_read(&completed_read, &started, Some(&finished));
    assert_eq!(completed_head["last_run_state"]["run_id"], run_id);
    assert_eq!(completed_head["last_run_state"]["state"], "completed");
    assert_eq!(
        completed_head["last_run_rich_ui"]["catalog_digest"],
        UI_DIGEST
    );
    assert_sequence(&frames, &started["mid"]);
    rig.finish().await;

    if std::env::var_os("BROCA_RECORD_RUNNING_PINNED_CALL").is_some() {
        samples.insert(
            "session.subscribe.request.json".into(),
            serde_json::to_vec(&subscription).unwrap(),
        );
        samples.insert("session.subscribe.frames.jsonl".into(), frames);
        write_samples(samples);
    }
}

fn assert_sequence(frames: &[u8], first_mid: &Value) {
    let raw = std::str::from_utf8(frames).unwrap();
    let frames: Vec<Value> = raw
        .lines()
        .map(|body| serde_json::from_str(body).unwrap())
        .collect();
    let mut frames = frames.iter();
    for (event, field, value) in [
        (
            "run_started",
            "rich_ui",
            json!({"dialect":"1.0", "catalog_digest":UI_DIGEST}),
        ),
        ("text_delta", "delta", json!(START_TEXT)),
        ("message_finished", "mid", first_mid.clone()),
        ("tool_started", "tool_call_id", json!(CALL_ID)),
        ("tool_finished", "tool_call_id", json!(CALL_ID)),
        ("text_delta", "delta", json!(FINAL_TEXT)),
        ("run_finished", "reason", json!("completed")),
    ] {
        assert!(
            frames.any(|frame| frame["event"]["type"] == event && frame["event"][field] == value),
            "expected {event} with {field}={value} after the preceding frame:\n{raw}"
        );
    }
}

fn write_samples(mut samples: Samples) {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/samples/running-pinned-call-v1");
    samples.insert("README.md".into(), fs::read(dir.join("README.md")).unwrap());
    let mut sums = String::new();
    for (name, body) in samples {
        use std::fmt::Write;
        writeln!(sums, "{:x}  {name}", Sha256::digest(&body)).unwrap();
        if name != "README.md" {
            fs::write(dir.join(name), body).unwrap();
        }
    }
    fs::write(dir.join("SHA256SUMS"), sums).unwrap();
}

//! A failed tool result's own `errorCode` through the real serve path, session store and readers.

mod delivery_rig;

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use broca_core::compaction_v2::runtime::CallError;
use broca_core::tool_plane::{BatchCtx, ToolPlaneError};
use broca_core::{
    CompactionPlane, DispatchResult, HookPlane, HookUnavailable, ProviderCapabilities, ToolPlane,
    UncutResult,
};
use broca_fetch_plan::{Admitted, Plan, PlanAdmitter, Refusal};
use broca_protocol::{BindIdentity, SessionScope, ToolCall, ToolCallId, ToolOutput, ToolResult};
use broca_records::record::{FrozenDeclaration, OpaqueJson, PlanManifest};
use broca_session_store::codec::Message as _;
use broca_session_store::record::Record;
use cortexkit_role_step_transform_provider::answer::{HookAnswer, Operation};
use cortexkit_role_step_transform_provider::hook::{HookCall, Subject};
use cortexkit_role_tool_provider::catalog::composition_digest;
use delivery_rig::{result, Rig, Step};
use serde_json::{json, value::RawValue, Value};

const COMPACTION: &str = "code-compaction";
const HOOK: &str = "code-hook";
const CODE: &str = "remote_script_failure_zz";
const TEXT: &str = "short failure text";

#[derive(Clone, Copy, PartialEq, Eq)]
enum HookMode {
    Pass,
    Append,
    Replace,
    Withhold,
}

fn hook_subscription(mode: HookMode) -> Value {
    let on_unavailable = if mode == HookMode::Withhold {
        "refuse"
    } else {
        "pass"
    };
    json!({
        "hook": "post_tool",
        "ops": ["prepend", "append", "replace"],
        "on_unavailable": on_unavailable,
        "budget_ms": 5000
    })
}

fn plan_json(hook: Option<HookMode>) -> Value {
    let subscriptions = hook.map(hook_subscription);
    let step_items = subscriptions
        .map(|sub| {
            json!([{
                "provider": HOOK,
                "preset": "default",
                "params": {},
                "subscriptions": [sub]
            }])
        })
        .unwrap_or_else(|| json!([]));
    let user_grants = match hook {
        Some(HookMode::Replace | HookMode::Withhold) => {
            json!([{"module": HOOK, "hook": "post_tool", "tools": ["work"], "ops": ["replace"]}])
        }
        _ => json!([]),
    };
    let mut providers = vec![
        json!({"provider": "work-provider", "tools": [{"name": "work", "capabilities": []}]}),
        json!({"provider": COMPACTION, "tools": []}),
    ];
    if hook.is_some() {
        providers.push(json!({"provider": HOOK, "tools": []}));
    }
    providers.sort_by(|a, b| a["provider"].as_str().cmp(&b["provider"].as_str()));
    let composition = json!({
        "providers": providers,
        "step_transform_items": step_items,
        "compaction": {"provider": COMPACTION}
    });
    json!({
        "tool_items": [{"provider": "work-provider", "preset": "reader", "params": {}}],
        "system_text_items": [],
        "step_transform_items": step_items,
        "composition_digest": composition_digest(&composition).unwrap(),
        "composition": composition,
        "compaction_item": {"provider": COMPACTION, "preset": "default", "params": {}},
        "user_grants": user_grants,
    })
}

struct PlanSupport {
    hook: Option<HookMode>,
}

#[async_trait]
impl PlanAdmitter for PlanSupport {
    async fn admit(
        &self,
        plan: &Plan,
        _: &BindIdentity,
        _: Option<&SessionScope>,
    ) -> Result<Admitted, Refusal> {
        let mut manifest: PlanManifest = serde_json::from_value(json!({
            "plan": plan.text,
            "plan_identity": plan.identity,
            "composition_digest": plan.composition_digest,
            "tools": [{
                "name": "work",
                "description": "does work",
                "input_schema": {"type": "object"},
                "module": "work-provider",
                "execution_mode": "sequential"
            }],
            "fetches": [{
                "provider": "work-provider",
                "catalog_digest": "d",
                "tools": [],
                "result_ops": {"work": ["prepend", "append", "replace"]}
            }],
            "system_text": "",
            "system_digest": "s",
            "join_version": 1,
            "role_versions": {}
        }))
        .unwrap();
        if let Some(mode) = self.hook {
            manifest.declarations = vec![FrozenDeclaration {
                provider: HOOK.into(),
                answer: OpaqueJson::from_json_text(
                    json!({"subscriptions": [hook_subscription(mode)]}).to_string(),
                )
                .unwrap(),
            }];
        }
        Ok(Admitted { manifest })
    }
}

#[async_trait]
impl CompactionPlane for PlanSupport {
    async fn provider_capabilities(&self, provider: &str) -> ProviderCapabilities {
        assert_eq!(provider, COMPACTION);
        ProviderCapabilities::Declared(vec!["compaction-provider/v2".into()])
    }

    async fn setup(
        &self,
        _: &str,
        _: &BindIdentity,
        _: Option<&SessionScope>,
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
        _: Option<&SessionScope>,
        method: &str,
        _: Value,
        _: u64,
    ) -> Result<Box<RawValue>, CallError> {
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

struct CodeHook {
    mode: HookMode,
    calls: Mutex<Vec<Value>>,
}

#[async_trait]
impl HookPlane for CodeHook {
    async fn hook(
        &self,
        provider: &str,
        _: &BindIdentity,
        _: Option<&SessionScope>,
        call: HookCall,
    ) -> Result<HookAnswer, HookUnavailable> {
        assert_eq!(provider, HOOK);
        self.calls
            .lock()
            .unwrap()
            .push(serde_json::to_value(&call).unwrap());
        let Subject::PostTool { .. } = call.subject else {
            return Ok(HookAnswer::Pass);
        };
        match self.mode {
            HookMode::Pass => Ok(HookAnswer::Pass),
            HookMode::Append => Ok(HookAnswer::Ops {
                ops: vec![Operation::Append {
                    block: 0,
                    text: " (checked)".into(),
                    note: None,
                }],
            }),
            HookMode::Replace => Ok(HookAnswer::Ops {
                ops: vec![Operation::Replace {
                    block: 0,
                    value: "hooked text".into(),
                    note: None,
                }],
            }),
            HookMode::Withhold => Err(HookUnavailable),
        }
    }
}

async fn start_rig(tag: &str, mode: Option<HookMode>) -> (Rig, Arc<CodeHook>, Arc<PlanSupport>) {
    let rig = Rig::start(tag).await;
    let support = Arc::new(PlanSupport { hook: mode });
    rig.set_compaction_plane(support.clone());
    rig.registry().set_plan_admitter(support.clone());
    let code_hook = Arc::new(CodeHook {
        mode: mode.unwrap_or(HookMode::Pass),
        calls: Mutex::default(),
    });
    if mode.is_some() {
        rig.set_hook_plane(code_hook.clone());
    }
    (rig, code_hook, support)
}

async fn send_calls(
    rig: &mut Rig,
    send_id: &str,
    ids: &'static [&'static str],
    hook: Option<HookMode>,
) -> String {
    rig.script.push(&[Step::Calls(ids), Step::Text("done")]);
    let reply = rig
        .send_with(
            send_id,
            "run the tools",
            None,
            json!({
                "plan": plan_json(hook),
                "context_limit": 200_000,
                "tools": null,
            }),
        )
        .await;
    let run_id = result(&reply)["run_id"]
        .as_str()
        .expect("send returns run_id")
        .to_owned();
    rig.wait_for_finished(1).await;
    rig.wait_idle().await;
    run_id
}

fn map_v1(id: &str, text: &str, code: Option<&str>) -> UncutResult {
    let mut body = json!({
        "content": [{"type": "text", "text": text}],
        "isError": true,
    });
    if let Some(code) = code {
        body["errorCode"] = json!(code);
    }
    let reply = serde_json::from_value(body).expect("tool-result/v1 body decodes");
    broca_subc::content_v1::map_content_v1_result(&ToolCallId(id.into()), &reply)
        .expect("valid tool-result/v1 reply maps")
}

fn stored_replies(records: &[Record]) -> HashMap<String, ToolResult> {
    records
        .iter()
        .filter_map(|record| match record {
            Record::ToolReply(reply) => {
                Some((reply.result.tool_call_id.0.clone(), reply.result.clone()))
            }
            _ => None,
        })
        .collect()
}

fn result_blocks_in_read(read: &Value) -> HashMap<String, Value> {
    let mut out = HashMap::new();
    for block in read["messages"]
        .as_array()
        .into_iter()
        .flatten()
        .flat_map(|entry| entry["message"]["content"].as_array().into_iter().flatten())
    {
        if block.get("output").is_some() {
            if let Some(id) = block["tool_call_id"].as_str() {
                out.insert(id.to_owned(), block.clone());
            }
        }
    }
    out
}

fn model_requests_text(rig: &Rig) -> String {
    let rendered = rig.script.rendered.lock().unwrap();
    rendered
        .iter()
        .map(|bytes| String::from_utf8_lossy(bytes).into_owned())
        .collect::<Vec<_>>()
        .join("\n")
}

fn find_tool_units(value: &Value, out: &mut Vec<Value>) {
    match value {
        Value::Object(map) => {
            if map.get("type").and_then(Value::as_str) == Some("tool_result")
                && map.get("result").is_some_and(Value::is_object)
            {
                out.push(map["result"].clone());
            }
            for child in map.values() {
                find_tool_units(child, out);
            }
        }
        Value::Array(items) => {
            for item in items {
                find_tool_units(item, out);
            }
        }
        _ => {}
    }
}

#[tokio::test]
async fn dispatched_results_keep_codes_and_no_code_results_keep_every_byte() {
    let mut rig = Rig::start("error-code-dispatched").await;
    let support = Arc::new(PlanSupport { hook: None });
    rig.set_compaction_plane(support.clone());
    rig.registry().set_plan_admitter(support);

    let max_code = "a".repeat(128);
    let over_code = "a".repeat(129);
    let unknown = broca_core::tool_results::live_outcome_unknown_result(
        &ToolCallId("c-unkn".into()),
        "route closed",
    );
    // `tool-result/v1` requires `errorCode` on an error; build the uncoded legacy result the
    // plain text mapper writes.
    let plain_uncut = UncutResult::from(ToolResult {
        tool_call_id: ToolCallId("c-plain".into()),
        output: ToolOutput::error(TEXT),
        is_error: true,
        cut: None,
        provider_error_code: None,
        refused: false,
    });
    let uncut_plain_for_longc = ToolResult {
        tool_call_id: ToolCallId("c-longc".into()),
        output: ToolOutput::error(TEXT),
        is_error: true,
        cut: None,
        provider_error_code: None,
        refused: false,
    };
    let answers = vec![
        ("c-coded", map_v1("c-coded", TEXT, Some(CODE))),
        ("c-plain", plain_uncut),
        ("c-longc", map_v1("c-longc", TEXT, Some(&over_code))),
        ("c-max", map_v1("c-max", TEXT, Some(&max_code))),
        ("c-cut", map_v1("c-cut", &"x".repeat(51_201), Some(CODE))),
        ("c-unkn", UncutResult::from(unknown)),
    ];
    for (id, answer) in answers {
        rig.script
            .tool_results
            .lock()
            .unwrap()
            .insert(id.to_owned(), DispatchResult::Completed(answer));
    }

    let ids: &'static [&'static str] =
        &["c-coded", "c-plain", "c-longc", "c-max", "c-cut", "c-unkn"];
    let run_id = send_calls(&mut rig, "send-1", ids, None).await;
    let records = rig.records().await;
    let stored = stored_replies(&records);
    assert_eq!(stored.len(), 6, "six results stored: {stored:?}");

    assert_eq!(stored["c-coded"].provider_error_code.as_deref(), Some(CODE));
    assert!(stored["c-coded"].is_error && stored["c-coded"].cut.is_none());
    assert_eq!(stored["c-coded"].output, ToolOutput::error(TEXT));
    assert_eq!(
        serde_json::to_string(&stored["c-coded"]).unwrap(),
        format!(
            r#"{{"tool_call_id":"c-coded","output":{{"kind":"error","message":"{TEXT}"}},"is_error":true,"provider_error_code":"{CODE}"}}"#
        )
    );

    assert_eq!(stored["c-plain"].provider_error_code, None);
    assert_eq!(
        serde_json::to_string(&stored["c-plain"]).unwrap(),
        format!(
            r#"{{"tool_call_id":"c-plain","output":{{"kind":"error","message":"{TEXT}"}},"is_error":true}}"#
        )
    );

    // A code over 128 bytes is dropped, not cut: the stored result's JSON and binary encoding
    // equal a result that never had a code.
    assert!(stored["c-longc"].is_error);
    assert_eq!(stored["c-longc"].cut, None);
    assert_eq!(stored["c-longc"].provider_error_code, None);
    assert_eq!(stored["c-longc"].output, stored["c-plain"].output);
    assert_eq!(
        stored["c-longc"].encode(),
        uncut_plain_for_longc.encode(),
        "dropped-code binary encoding equals a codeless result"
    );
    let encoded_longc = stored["c-longc"].encode();
    assert_eq!(
        ToolResult::decode(&encoded_longc).unwrap().encode(),
        encoded_longc
    );

    assert_eq!(
        stored["c-max"].provider_error_code.as_deref(),
        Some(max_code.as_str())
    );
    assert!(stored["c-cut"].cut.is_some());
    assert_eq!(stored["c-cut"].provider_error_code.as_deref(), Some(CODE));

    // The runner's own error keeps its code only in `ToolOutput::Error.code`.
    assert_eq!(stored["c-unkn"].provider_error_code, None);
    assert!(matches!(
        &stored["c-unkn"].output,
        ToolOutput::Error { code, .. } if code.as_deref() == Some("outcome_unknown")
    ));

    // Model request bytes carry only the error text, never the `errorCode` or `provider_error_code`.
    let requests_text = model_requests_text(&rig);
    assert!(requests_text.contains(TEXT));
    assert!(
        !requests_text.contains(CODE),
        "code in model request: {requests_text}"
    );
    assert!(!requests_text.contains("provider_error_code"));

    // `session.read` and `session.history` raw serve it; display history and `session.entries` omit it.
    let read_before = result(
        &rig.request(7, json!({"method":"session.read","params":{}}))
            .await,
    );
    let desc_before = result(
        &rig.request(
            7,
            json!({"method":"session.read","params":{"media":"descriptors"}}),
        )
        .await,
    );
    let blocks = result_blocks_in_read(&read_before);
    assert_eq!(blocks["c-coded"]["provider_error_code"], json!(CODE));
    assert_eq!(blocks["c-max"]["provider_error_code"], json!(max_code));
    assert!(blocks["c-plain"].get("provider_error_code").is_none());
    assert!(blocks["c-longc"].get("provider_error_code").is_none());
    assert!(blocks["c-unkn"].get("provider_error_code").is_none());
    assert_eq!(
        blocks["c-coded"]["output"],
        json!({"kind":"error","message":TEXT})
    );

    // Live/durable subscribe control units carry the exact same stored `ToolResult` JSON.
    let frames = rig
        .subscribe_collect_until(
            9,
            json!({"from":"start"}),
            Duration::from_millis(30),
            |frame| {
                serde_json::from_slice::<Value>(&frame.body)
                    .is_ok_and(|value| value["unit"]["type"] == "run_finished")
            },
        )
        .await;
    let mut units = Vec::new();
    for frame in &frames {
        if let Ok(value) = serde_json::from_slice::<Value>(&frame.body) {
            find_tool_units(&value, &mut units);
        }
    }
    let mut unit_by_id = HashMap::new();
    for unit in units {
        if let Some(id) = unit["tool_call_id"].as_str() {
            unit_by_id.insert(id.to_owned(), unit);
        }
    }
    let mut read_block = blocks.get("c-coded").cloned();
    if let Some(block) = read_block.as_mut() {
        // `session.read` wraps a `ToolResult` in a tagged `ContentBlock`; `ControlUnit::ToolResult`
        // carries the `ToolResult` itself.
        block.as_object_mut().unwrap().remove("type");
    }
    assert_eq!(unit_by_id.get("c-coded"), read_block.as_ref());
    let mut plain_block = blocks.get("c-plain").cloned();
    if let Some(block) = plain_block.as_mut() {
        block.as_object_mut().unwrap().remove("type");
    }
    assert_eq!(unit_by_id.get("c-plain"), plain_block.as_ref());
    assert_eq!(unit_by_id["c-coded"]["provider_error_code"], json!(CODE));
    assert!(unit_by_id["c-plain"].get("provider_error_code").is_none());

    // `run.tool_calls` exposes only `result_bytes`, never the code.
    let tool_calls = result(
        &rig.request(
            7,
            json!({"method":"run.tool_calls","params":{"run_id":run_id}}),
        )
        .await,
    );
    let calls = tool_calls["calls"].as_array().unwrap();
    assert_eq!(calls.len(), 6);
    for call in calls {
        assert!(call.get("provider_error_code").is_none(), "{call}");
    }
    let bytes_of = |id: &str| {
        calls
            .iter()
            .find(|call| call["tool_call_id"] == id)
            .unwrap()["result_bytes"]
            .as_u64()
            .unwrap()
    };
    assert_eq!(
        bytes_of("c-coded"),
        serde_json::to_vec(&stored["c-coded"]).unwrap().len() as u64
    );
    assert_eq!(
        bytes_of("c-longc"),
        bytes_of("c-plain"),
        "dropped-code result has the same result_bytes as an uncoded result"
    );

    // `session.entries` (compaction view) carries no code and gives identical part digests for
    // the same output text with or without a code.
    rig.bind_compaction(8, COMPACTION).await;
    let entries_frame = rig
        .request(
            8,
            json!({"method":"session.entries","params":{"select":{"by":"after"},"detail":"full"}}),
        )
        .await;
    assert_eq!(entries_frame.header.ty, subc_protocol::FrameType::Response);
    // `session.entries` answers with the page itself as the frame body (no `result` wrapper).
    let entries: Value = serde_json::from_slice(&entries_frame.body).unwrap();
    assert!(!entries.to_string().contains("provider_error_code"));
    let tool_part = |call_id: &str| -> Value {
        for entry in entries["entries"].as_array().unwrap() {
            for part in entry["parts"].as_array().unwrap() {
                if part["call_id"] == call_id {
                    return part.clone();
                }
            }
        }
        panic!("no session.entries part for {call_id}")
    };
    // `body_digest` also covers `call_id`, so compare the projected output and status here; the
    // cross-session test above compares digests for the same `call_id` with and without a code.
    let coded_part = tool_part("c-coded");
    let plain_part = tool_part("c-plain");
    assert_eq!(coded_part["output"], json!(TEXT));
    assert_eq!(coded_part["output"], plain_part["output"]);
    assert_eq!(coded_part["status"], plain_part["status"]);

    // `session.history` raw serves the member; display history never does.
    let raw_history = result(
        &rig.request(
            7,
            json!({"method":"session.history","params":{"form":"raw","limit":100}}),
        )
        .await,
    );
    assert!(raw_history.to_string().contains("provider_error_code"));
    let display_history = result(
        &rig.request(
            7,
            json!({"method":"session.history","params":{"form":"display","limit":100}}),
        )
        .await,
    );
    assert!(!display_history.to_string().contains("provider_error_code"));

    // After a restart, stored bytes served by reads and digests of already-stored messages are
    // unchanged (`session.read` Descriptors `digest` and `part_digests` included).
    let mut rig = rig.restart().await;
    let read_after = result(
        &rig.request(7, json!({"method":"session.read","params":{}}))
            .await,
    );
    let desc_after = result(
        &rig.request(
            7,
            json!({"method":"session.read","params":{"media":"descriptors"}}),
        )
        .await,
    );
    assert_eq!(read_after["messages"], read_before["messages"]);
    assert_eq!(desc_after["messages"], desc_before["messages"]);
    assert!(desc_after["messages"]
        .as_array()
        .unwrap()
        .iter()
        .any(|row| row.get("digest").is_some_and(Value::is_string)));
    rig.finish().await;
}

#[tokio::test]
async fn compaction_digests_never_change_with_a_code_and_read_digests_stay_fixed() {
    async fn digests_for(code: Option<&str>) -> (Vec<Value>, Vec<Value>, Value) {
        let mut rig = Rig::start(&format!("digest-rig-{}", code.is_some())).await;
        let support = Arc::new(PlanSupport { hook: None });
        rig.set_compaction_plane(support.clone());
        rig.registry().set_plan_admitter(support);
        let coded_result = ToolResult {
            tool_call_id: ToolCallId("c1".into()),
            output: ToolOutput::error(TEXT),
            is_error: true,
            cut: None,
            provider_error_code: code.map(str::to_owned),
            refused: false,
        };
        rig.script
            .tool_results
            .lock()
            .unwrap()
            .insert("c1".into(), DispatchResult::Completed(coded_result.into()));
        send_calls(&mut rig, "send-digest", &["c1"], None).await;
        rig.bind_compaction(8, COMPACTION).await;
        let entries_frame = rig
            .request(
                8,
                json!({"method":"session.entries","params":{"select":{"by":"after"},"detail":"full"}}),
            )
            .await;
        assert_eq!(entries_frame.header.ty, subc_protocol::FrameType::Response);
        let entries: Value = serde_json::from_slice(&entries_frame.body).unwrap();
        let entries = entries["entries"].as_array().unwrap().clone();
        let entry_digests = entries
            .iter()
            .map(|e| e["digest"].clone())
            .collect::<Vec<_>>();
        let part_digests = entries
            .iter()
            .flat_map(|e| e["parts"].as_array().unwrap())
            .map(|p| p["digest"].clone())
            .collect::<Vec<_>>();
        assert!(part_digests.iter().any(Value::is_string));
        let desc = result(
            &rig.request(
                7,
                json!({"method":"session.read","params":{"media":"descriptors"}}),
            )
            .await,
        );
        let tool_digest = desc["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["message"]["role"] == "tool")
            .expect("tool message in descriptors read")["digest"]
            .clone();
        assert!(tool_digest.is_string());
        (entry_digests, part_digests, tool_digest)
    }

    let (entries_with, parts_with, read_digest_with) = digests_for(Some(CODE)).await;
    let (entries_without, parts_without, read_digest_without) = digests_for(None).await;
    assert_eq!(
        entries_with, entries_without,
        "session.entries entry digests are identical with and without provider_error_code"
    );
    assert_eq!(
        parts_with, parts_without,
        "session.entries part digests are identical with and without provider_error_code"
    );
    assert_ne!(
        read_digest_with, read_digest_without,
        "session.read Descriptors content digest covers the serialized provider_error_code"
    );
}

#[tokio::test]
async fn post_tool_hooks_keep_code_on_replace_or_append_and_drop_on_withhold() {
    for (mode, expected_text) in [
        (HookMode::Pass, TEXT.to_owned()),
        (HookMode::Append, format!("{TEXT} (checked)")),
        (HookMode::Replace, "hooked text".to_owned()),
    ] {
        let (mut rig, code_hook, _support) = start_rig("error-code-hooks", Some(mode)).await;
        rig.script.tool_results.lock().unwrap().insert(
            "c-coded".into(),
            DispatchResult::Completed(map_v1("c-coded", TEXT, Some(CODE))),
        );
        send_calls(&mut rig, "send-hooks", &["c-coded"], Some(mode)).await;
        assert_eq!(
            code_hook.calls.lock().unwrap().len(),
            1,
            "post_tool hook asked once about the coded result"
        );
        let records = rig.records().await;
        let stored = stored_replies(&records);
        let result = &stored["c-coded"];
        assert!(result.is_error);
        assert_eq!(result.provider_error_code.as_deref(), Some(CODE));
        assert_eq!(result.output.model_text(), expected_text);
        assert!(matches!(
            &result.output,
            ToolOutput::Error { code: None, .. }
        ));
        let requests_text = model_requests_text(&rig);
        assert!(requests_text.contains(&expected_text));
        assert!(!requests_text.contains(CODE));
        rig.finish().await;
    }

    let (mut rig, code_hook, _support) =
        start_rig("error-code-withheld", Some(HookMode::Withhold)).await;
    rig.script.tool_results.lock().unwrap().insert(
        "c-coded".into(),
        DispatchResult::Completed(map_v1("c-coded", TEXT, Some(CODE))),
    );
    send_calls(
        &mut rig,
        "send-withhold",
        &["c-coded"],
        Some(HookMode::Withhold),
    )
    .await;
    assert_eq!(code_hook.calls.lock().unwrap().len(), 1);
    let records = rig.records().await;
    let stored = stored_replies(&records);
    let result = &stored["c-coded"];
    assert!(result.is_error);
    assert_eq!(result.provider_error_code, None);
    assert_eq!(result.cut, None);
    assert_eq!(
        result.output.model_text(),
        "post_tool_unavailable: code-hook; the call executed, but its result is withheld"
    );
    let reason = records.iter().find_map(|record| match record {
        Record::ToolOutcome(outcome) if outcome.tool_call_id.0 == "c-coded" => {
            outcome.reason.clone()
        }
        _ => None,
    });
    assert_eq!(reason.as_deref(), Some("post_tool_unavailable"));
    let requests_text = model_requests_text(&rig);
    assert!(!requests_text.contains(TEXT));
    assert!(!requests_text.contains(CODE));
    rig.finish().await;
}

struct GatedPlane {
    answer: UncutResult,
    entered: tokio::sync::Notify,
    release: tokio::sync::watch::Sender<bool>,
}

#[async_trait]
impl ToolPlane for GatedPlane {
    async fn batch_started(
        &self,
        _: &BatchCtx,
        _: &[ToolCall],
        _: &broca_core::ToolManifest,
    ) -> Result<(), ToolPlaneError> {
        Ok(())
    }

    async fn batch_finished(&self, _: &BatchCtx) -> Result<(), ToolPlaneError> {
        Ok(())
    }

    async fn dispatch(&self, _: &BatchCtx, _: &ToolCall) -> DispatchResult {
        self.entered.notify_one();
        let mut release = self.release.subscribe();
        while !*release.borrow() {
            if release.changed().await.is_err() {
                break;
            }
        }
        DispatchResult::Completed(self.answer.clone())
    }
}

#[tokio::test]
async fn a_call_answered_while_the_run_stops_keeps_its_code() {
    for hook in [None, Some(HookMode::Replace)] {
        let (mut rig, code_hook, _support) = start_rig("error-code-stopping", hook).await;
        let (release, _) = tokio::sync::watch::channel(false);
        let gated = Arc::new(GatedPlane {
            answer: map_v1("stop-call", "answered while stopping", Some(CODE)),
            entered: tokio::sync::Notify::new(),
            release,
        });
        *rig.script.tool_plane.lock().unwrap() = Some(gated.clone());
        rig.script.push(&[Step::Call("stop-call")]);
        let sent = rig
            .send_with(
                "send-stop",
                "go",
                None,
                json!({
                    "plan": plan_json(hook),
                    "context_limit": 200_000,
                    "tools": null,
                }),
            )
            .await;
        let run_id = result(&sent)["run_id"].as_str().unwrap().to_owned();
        tokio::time::timeout(Duration::from_secs(10), gated.entered.notified())
            .await
            .expect("the tool call reached its provider");
        tokio::time::timeout(Duration::from_secs(10), rig.cancel(&run_id))
            .await
            .expect("run.cancel answered while the call was still running");
        gated.release.send(true).unwrap();

        let records = rig.wait_for_finished(1).await;
        rig.wait_idle().await;
        let stored = stored_replies(&records);
        let result = stored
            .get("stop-call")
            .expect("the answered call has a stored result");
        assert!(result.is_error);
        assert_eq!(result.provider_error_code.as_deref(), Some(CODE));
        // Once the run is already cancelled before the tool answers, its `post_tool` hooks are
        // cancelled too and are not asked; the tool's own result and code are still stored.
        assert_eq!(result.provider_error_code.as_deref(), Some(CODE));
        assert_eq!(result.output.model_text(), "answered while stopping");
        if hook.is_some() {
            assert!(code_hook.calls.lock().unwrap().is_empty());
        }
        let reason = records.iter().find_map(|record| match record {
            Record::ToolOutcome(outcome) if outcome.tool_call_id.0 == "stop-call" => {
                outcome.reason.clone()
            }
            _ => None,
        });
        assert_eq!(reason, None);
        let requests_text = model_requests_text(&rig);
        assert!(!requests_text.contains(CODE));
        rig.finish().await;
    }
}

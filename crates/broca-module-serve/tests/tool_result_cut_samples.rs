//! Model requests and display history across a store restart, with raw session read samples.

mod delivery_rig;

use broca_core::DispatchResult;
use broca_protocol::{BindIdentity, SessionScope, ToolCallId};
use broca_session_store::record::Record;
use delivery_rig::{result, Rig, Step};
use serde_json::{json, value::RawValue, Value};
use sha2::{Digest, Sha256};
use std::sync::Arc;

const CALL: &str = "cut-fixture";
const NOTE: &str = "[The runner cut this result: 1 more lines (65537 bytes) were left out.]";
const COMPACTION: &str = "sample-compaction";
const CONTEXT_LIMIT: u64 = 200_000;

struct SampleCompaction;

#[async_trait::async_trait]
impl broca_fetch_plan::PlanAdmitter for SampleCompaction {
    async fn admit(
        &self,
        plan: &broca_fetch_plan::Plan,
        _: &BindIdentity,
        _: Option<&SessionScope>,
    ) -> Result<broca_fetch_plan::Admitted, broca_fetch_plan::Refusal> {
        Ok(broca_fetch_plan::Admitted {
            manifest: broca_records::record::PlanManifest {
                route_providers: vec![],
                rich_ui: None,
                plan: broca_records::record::OpaqueJson::from_json_text(plan.text.clone()).unwrap(),
                plan_identity: plan.identity.clone(),
                composition_digest: plan.composition_digest.clone(),
                fetches: vec![],
                tools: Arc::new(vec![serde_json::from_value(json!({
                    "name": "work",
                    "description": "does work",
                    "input_schema": {"type": "object"}
                }))
                .unwrap()]),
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
    ) -> Result<Box<RawValue>, broca_core::compaction_v2::runtime::CallError> {
        assert_eq!(provider, COMPACTION);
        let answer = match method {
            "compaction.setup" => "ready",
            "compaction.notice" => "received",
            "compaction.ride" => "nothing",
            other => panic!("unexpected compaction method {other}"),
        };
        Ok(serde_json::value::to_raw_value(&json!({"answer":answer})).unwrap())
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

fn tool_message(rig: &Rig, step: usize) -> String {
    #[derive(serde::Deserialize)]
    struct Request<'a> {
        #[serde(borrow)]
        messages: Vec<&'a RawValue>,
    }
    let captured = rig.script.rendered.lock().unwrap();
    let body: Request<'_> = serde_json::from_slice(&captured[step]).unwrap();
    body.messages
        .into_iter()
        .find(|message| {
            let value: Value = serde_json::from_str(message.get()).unwrap();
            value["role"] == "tool" && value["tool_call_id"] == CALL
        })
        .expect("the model received the tool result")
        .get()
        .to_owned()
}

async fn display_result(rig: &mut Rig) -> Value {
    let reply = rig
        .request(
            7,
            json!({"method":"session.history","params":{"form":"display","limit":100}}),
        )
        .await;
    result(&reply)["messages"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|entry| entry["row"]["parts"].as_array().into_iter().flatten())
        .find(|part| part["type"] == "tool_result" && part["tool_call_id"] == CALL)
        .expect("display history includes the tool result")
        .clone()
}

struct Samples {
    display: Value,
    read: Vec<u8>,
    compaction_entries: Vec<u8>,
}

async fn exercise(cut: bool) -> Samples {
    let mut rig = Rig::start(if cut { "tool-cut-on" } else { "tool-cut-off" }).await;
    let _diagnostics = rig.failure_diagnostics();
    let compaction = Arc::new(SampleCompaction);
    rig.set_compaction_plane(compaction.clone());
    rig.registry().set_plan_admitter(compaction.clone());
    let kept = "\n".repeat(2_000);
    let provider_reply = cortexkit_role_tool_provider::result::ToolResult::new(vec![
        cortexkit_role_tool_provider::result::ContentPart::text(format!(
            "{kept}{}",
            "x".repeat(65_537)
        )),
    ]);
    let mapped = broca_subc::content_v1::map_content_v1_result_with_cut(
        &ToolCallId(CALL.into()),
        &provider_reply,
        cut,
    )
    .unwrap();
    rig.script
        .tool_results
        .lock()
        .unwrap()
        .insert(CALL.into(), DispatchResult::Completed(mapped));
    rig.script.push(&[Step::Call(CALL), Step::Text("done")]);
    result(
        &rig.send_with(
            "ask",
            "Run the fixture once",
            None,
            json!({"plan":compacting_plan(),"context_limit":CONTEXT_LIMIT,"tools":null}),
        )
        .await,
    );
    let records = rig.wait_for_finished(1).await;
    rig.wait_idle().await;
    let stored = records
        .iter()
        .find_map(|record| match record {
            Record::ToolReply(reply) if reply.result.tool_call_id.0 == CALL => Some(&reply.result),
            _ => None,
        })
        .unwrap();
    let initial_message = tool_message(&rig, 1);
    let tool: Value = serde_json::from_str(&initial_message).unwrap();
    let part = display_result(&mut rig).await;
    let read = rig
        .request(7, json!({"method":"session.read","params":{}}))
        .await;
    let page = result(&read);
    let raw = page["messages"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|entry| entry["message"]["content"].as_array().into_iter().flatten())
        .find(|block| block["type"] == "tool_result" && block["tool_call_id"] == CALL)
        .expect("session.read includes the raw tool result");
    assert!(raw.get("provider_error_code").is_none());
    if cut {
        let text = format!("{kept}{NOTE}");
        assert!(tool["content"].as_str().unwrap().ends_with(&text));
        assert_eq!(
            part["cut"],
            json!({"lines_omitted":1,"bytes_omitted":65_537})
        );
        assert_eq!(raw["cut"], part["cut"]);
        assert_eq!(raw["output"], json!({"kind":"text","text":text}));
        assert!(!stored.is_error);
    } else {
        assert!(tool["content"]
            .as_str()
            .unwrap()
            .contains("tool_result_too_large"));
        assert!(part.get("cut").is_none());
        assert!(raw.get("cut").is_none());
        assert_eq!(raw["output"]["kind"], "error");
        assert_eq!(raw["output"]["code"], "tool_result_too_large");
        assert!(stored.is_error);
    }
    rig.bind_compaction(8, COMPACTION).await;
    let entries = rig
        .request(
            8,
            json!({"method":"session.entries","params":{
                "select":{"by":"after"},"detail":"full"
            }}),
        )
        .await;
    assert_eq!(
        entries.header.ty,
        subc_protocol::FrameType::Response,
        "{}",
        String::from_utf8_lossy(&entries.body)
    );
    let page: Value = serde_json::from_slice(&entries.body).unwrap();
    let projected = page["entries"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|entry| entry["parts"].as_array().into_iter().flatten())
        .find(|part| part["kind"] == "tool" && part["call_id"] == CALL)
        .expect("session.entries includes the projected tool result");
    assert_eq!(projected["output"], stored.output.model_text());
    assert!(projected.get("cut").is_none());
    assert!(projected.get("provider_error_code").is_none());

    assert_eq!(*rig.script.dispatched.lock().unwrap(), [CALL]);
    assert!(rig.registry().stop_and_seal().await);
    let mut rig = rig.restart().await;
    rig.set_compaction_plane(compaction);
    assert_eq!(display_result(&mut rig).await, part);
    rig.script.push(&[Step::Text("continued")]);
    result(
        &rig.send_with(
            "after-restart",
            "Continue",
            None,
            json!({"context_limit":CONTEXT_LIMIT}),
        )
        .await,
    );
    rig.wait_for_finished(2).await;
    assert_eq!(tool_message(&rig, 0), initial_message);
    assert!(rig.script.dispatched.lock().unwrap().is_empty());
    rig.finish().await;
    Samples {
        display: part,
        read: read.body,
        compaction_entries: entries.body,
    }
}

#[tokio::test]
async fn tool_result_cut_and_legacy_discard_are_resent_unchanged_after_restart() {
    let off = exercise(false).await;
    let on = exercise(true).await;
    if let Some(dir) = std::env::var_os("BROCA_TOOL_RESULT_CUT_SAMPLES") {
        let dir = std::path::PathBuf::from(dir);
        std::fs::create_dir_all(&dir).unwrap();
        let mut sums = String::new();
        let off_display = serde_json::to_vec_pretty(&off.display).unwrap();
        let on_display = serde_json::to_vec_pretty(&on.display).unwrap();
        for (name, bytes) in [
            ("cut-off.display.json", off_display),
            ("cut-off.entries.json", off.read),
            ("cut-off.session-entries.json", off.compaction_entries),
            ("cut-on.display.json", on_display),
            ("cut-on.entries.json", on.read),
            ("cut-on.session-entries.json", on.compaction_entries),
        ] {
            std::fs::write(dir.join(name), &bytes).unwrap();
            sums.push_str(&format!("{:x}  {name}\n", Sha256::digest(&bytes)));
        }
        std::fs::write(dir.join("SHA256SUMS"), sums).unwrap();
    }
}

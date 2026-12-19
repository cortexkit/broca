//! Model requests and display history across a store restart, with raw session read samples.

mod delivery_rig;

use broca_core::DispatchResult;
use broca_protocol::{BindIdentity, SessionScope, ToolCallId};
use broca_session_store::record::Record;
use cortexkit_role_llm_runner::tool_result_limit::{cut_note, ResultCut};
use delivery_rig::{result, Rig, Step};
use serde_json::{json, value::RawValue, Value};
use std::sync::Arc;

const CALL: &str = "cut-fixture";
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

/// One recorded cut: the provider's text and the text Model Runner stores for it.
struct CutCase {
    /// The rig's tag and the prefix of the sample files.
    name: &'static str,
    provider_text: String,
    stored_text: String,
    cut: Value,
}

/// 2,000 empty lines, then one 65,537-byte line: the kept text already ends a line, so the note
/// follows it directly.
fn note_after_a_line_end() -> CutCase {
    let kept = "\n".repeat(2_000);
    CutCase {
        name: "cut-on",
        provider_text: format!("{kept}{}", "x".repeat(65_537)),
        stored_text: format!("{kept}{}", cut_note(&ResultCut::new(1, 65_537))),
        cut: json!({"lines_omitted":1,"bytes_omitted":65_537}),
    }
}

/// One line one byte over the byte limit: the kept text doesn't end a line, so a `\n` puts the
/// note on its own line, and the note counts a single byte.
fn note_on_its_own_line() -> CutCase {
    let kept = "x".repeat(51_200);
    CutCase {
        name: "cut-line",
        provider_text: format!("{kept}x"),
        stored_text: format!(
            "{kept}\n[The runner cut this result: 0 more lines (1 byte) were left out.]"
        ),
        cut: json!({"lines_omitted":0,"bytes_omitted":1}),
    }
}

async fn exercise(case: &CutCase) -> Samples {
    let mut rig = Rig::start(&format!("tool-{}", case.name)).await;
    let _diagnostics = rig.failure_diagnostics();
    let compaction = Arc::new(SampleCompaction);
    rig.set_compaction_plane(compaction.clone());
    rig.registry().set_plan_admitter(compaction.clone());
    let provider_reply = cortexkit_role_tool_provider::result::ToolResult::new(vec![
        cortexkit_role_tool_provider::result::ContentPart::text(case.provider_text.clone()),
    ]);
    let mapped =
        broca_subc::content_v1::map_content_v1_result(&ToolCallId(CALL.into()), &provider_reply)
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
    let text = &case.stored_text;
    assert!(tool["content"].as_str().unwrap().ends_with(text.as_str()));
    assert_eq!(part["cut"], case.cut);
    assert_eq!(raw["cut"], part["cut"]);
    assert_eq!(raw["output"], json!({"kind":"text","text":text}));
    assert!(!stored.is_error);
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
async fn tool_result_cut_is_resent_unchanged_after_restart() {
    let dir = std::env::var_os("BROCA_TOOL_RESULT_CUT_SAMPLES").map(std::path::PathBuf::from);
    for case in [note_after_a_line_end(), note_on_its_own_line()] {
        let samples = exercise(&case).await;
        let Some(dir) = &dir else { continue };
        std::fs::create_dir_all(dir).unwrap();
        let display = serde_json::to_vec_pretty(&samples.display).unwrap();
        for (suffix, bytes) in [
            ("display.json", display),
            ("entries.json", samples.read),
            ("session-entries.json", samples.compaction_entries),
        ] {
            std::fs::write(dir.join(format!("{}.{suffix}", case.name)), bytes).unwrap();
        }
    }
}

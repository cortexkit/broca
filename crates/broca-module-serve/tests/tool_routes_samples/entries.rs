use super::*;
use broca_protocol::content::ToolOutputPart;
use subc_protocol::Frame;

const COMPACTION: &str = "sample-compaction";
pub(super) const PARTS: &str = "answered-parts";
pub(super) const ANSWERED_ERROR: &str = "answered-error";
const FIRST_TEXT: &str = "First line of notes.";
const SECOND_TEXT: &str = "Second line of notes.";
const ERROR_MESSAGE: &str = "The target could not read the notes.";
const ERROR_CODE: &str = "permission_denied";
const ERROR_DETAIL: &str = r#"{"path":"notes.txt"}"#;
const RAN_ON: &str = "Ran on laptop.";

pub(super) fn parts() -> ToolOutput {
    ToolOutput::Parts {
        parts: [FIRST_TEXT, SECOND_TEXT]
            .map(|text| ToolOutputPart::Text { text: text.into() })
            .into(),
    }
}

pub(super) fn answered_error() -> ToolOutput {
    ToolOutput::Error {
        message: ERROR_MESSAGE.into(),
        module: Some(REMOTE.into()),
        code: Some(ERROR_CODE.into()),
        detail: Some(ERROR_DETAIL.into()),
        nothing_sent: None,
        retry: None,
    }
}

pub(super) fn compacting_plan(rig: &Rig) -> Value {
    rig.set_compaction_plane(Arc::new(ReadyCompaction));
    let mut plan = plan(true);
    plan["compaction_item"] = json!({"provider":COMPACTION,"preset":"default","params":{}});
    plan["composition"]["compaction"] = json!({"provider":COMPACTION});
    plan["composition"]["providers"]
        .as_array_mut()
        .unwrap()
        .push(json!({"provider":COMPACTION,"tools":[]}));
    plan["composition_digest"] = json!(cortexkit_role_tool_provider::catalog::composition_digest(
        &plan["composition"]
    )
    .unwrap());
    plan
}

struct ReadyCompaction;

#[async_trait]
impl broca_core::CompactionPlane for ReadyCompaction {
    async fn provider_capabilities(&self, provider: &str) -> broca_core::ProviderCapabilities {
        assert_eq!(provider, COMPACTION);
        broca_core::ProviderCapabilities::Declared(vec![])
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
        panic!("the fixture uses the current compaction contract")
    }

    async fn call_v2(
        &self,
        provider: &str,
        _: &BindIdentity,
        _: Option<&SessionScope>,
        method: &str,
        _: Value,
        _: u64,
    ) -> Result<Box<serde_json::value::RawValue>, broca_core::compaction_v2::runtime::CallError>
    {
        assert_eq!(provider, COMPACTION);
        let answer = match method {
            "compaction.setup" => "ready",
            "compaction.notice" => "received",
            "compaction.ride" => "nothing",
            _ => panic!("unexpected compaction method {method}"),
        };
        Ok(serde_json::value::to_raw_value(&json!({"answer":answer})).unwrap())
    }
}

pub(super) async fn read_entries(
    rig: &mut Rig,
    call_id: &str,
    status: &str,
    output: &str,
) -> Vec<u8> {
    rig.bind_compaction(8, COMPACTION).await;
    let reply = rig
        .request(
            8,
            json!({"method":"session.entries","params":{
                "select":{"by":"after"},"detail":"full"
            }}),
        )
        .await;
    assert_eq!(
        reply.header.ty,
        FrameType::Response,
        "{}",
        String::from_utf8_lossy(&reply.body)
    );
    let page: Value = serde_json::from_slice(&reply.body).unwrap();
    let entry = page["entries"]
        .as_array()
        .unwrap_or_else(|| panic!("no entries array: {page}"))
        .iter()
        .find(|entry| {
            entry["parts"]
                .as_array()
                .unwrap()
                .iter()
                .any(|part| part["call_id"] == call_id)
        })
        .unwrap_or_else(|| panic!("no tool part for {call_id}: {page}"));
    let parts = entry["parts"].as_array().unwrap();
    let part = parts
        .iter()
        .find(|part| part["call_id"] == call_id)
        .unwrap();
    assert_eq!(entry["role"], "assistant");
    assert_eq!(part["kind"], "tool");
    assert_eq!(part["input"], vectors()["model_arguments"]);
    assert_eq!(part["status"], status);
    assert_eq!(part["output"], output);
    assert_eq!(part["output_bytes"], output.len());
    assert!(part["tag"].is_u64(), "the tool part is numbered: {part}");
    for member in ["tool_route", "dispatched_to", "unsent_intent_key"] {
        assert!(
            part.get(member).is_none(),
            "unexpected member {member}: {part}"
        );
    }
    // The routing label belongs in the tool output, not in a separate text part.
    assert!(!parts.iter().any(|part| part["text"] == RAN_ON));
    reply.body.to_vec()
}

#[tokio::test]
async fn tool_routes_answered_results_keep_their_wire_shapes() {
    read_answer(PARTS).await;
    read_answer(ANSWERED_ERROR).await;
}

fn tool_result(reply: &Frame, call_id: &str) -> Value {
    result(reply)["messages"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|entry| entry["message"]["content"].as_array().unwrap())
        .find(|block| block["type"] == "tool_result" && block["tool_call_id"] == call_id)
        .unwrap_or_else(|| panic!("no tool result for {call_id}"))
        .clone()
}

pub(super) async fn read_answer(call_id: &str) -> [Vec<u8>; 3] {
    broca_protocol::serve_tool_routes_for_test();
    let mut rig = Rig::start(call_id).await;
    let transport = Arc::new(FedFixture::default());
    *rig.script.tool_plane.lock().unwrap() = Some(transport.clone());
    let v = vectors();
    rig.script.push(&[
        Step::Stream(vec![call(call_id, "read", v["model_arguments"].clone())]),
        Step::Text("done"),
    ]);
    let plan = compacting_plan(&rig);
    let run = send(&mut rig, plan, false).await;
    rig.wait_for_finished(1).await;
    assert_eq!(
        *transport.dispatched.lock().unwrap(),
        [(
            call_id.into(),
            REMOTE.into(),
            v["dispatch"]["arguments"].clone()
        )]
    );

    let default_read = rig
        .request(
            7,
            json!({"method":"session.read","params":{"include_display_facts":true}}),
        )
        .await;
    let (read, status, outcome, output) = if call_id == PARTS {
        let output = format!("{FIRST_TEXT}\n{SECOND_TEXT}\n{RAN_ON}");
        assert_eq!(
            tool_result(&default_read, call_id)["output"],
            json!({"kind":"text","text":output})
        );
        let blocks = rig.request(7, json!({"method":"session.read","params":{"include_display_facts":true,"media":"blocks"}})).await;
        assert_eq!(
            tool_result(&blocks, call_id)["output"],
            json!({"kind":"parts","parts":[
                {"kind":"text","text":FIRST_TEXT}, {"kind":"text","text":SECOND_TEXT}, {"kind":"text","text":RAN_ON}
            ]})
        );
        (blocks, "completed", "succeeded", output)
    } else {
        assert_eq!(call_id, ANSWERED_ERROR);
        let message = format!("{ERROR_MESSAGE}\n\n{RAN_ON}");
        assert_eq!(
            tool_result(&default_read, call_id)["output"],
            json!({
                "kind":"error","message":message,"module":REMOTE,"code":ERROR_CODE,"detail":ERROR_DETAIL
            })
        );
        let output =
            format!("{message}\nmodule: {REMOTE}\ncode: {ERROR_CODE}\ndetail: {ERROR_DETAIL}");
        (default_read, "error", "failed", output)
    };

    let calls = rig
        .request(
            7,
            json!({"method":"run.tool_calls","params":{"run_id":run}}),
        )
        .await;
    let called = &result(&calls)["calls"][0];
    assert_eq!(called["tool_call_id"], call_id);
    assert_eq!(called["outcome"], outcome);
    assert_eq!(called["args"], v["dispatch"]["arguments"]);
    assert_eq!(called["dispatched_to"], REMOTE);
    assert_eq!(called["tool_route"], v["read"]["tool_route"]);

    let entries = read_entries(&mut rig, call_id, status, &output).await;
    rig.finish().await;
    [read.body.to_vec(), calls.body.to_vec(), entries]
}

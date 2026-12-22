use std::sync::Arc;
use std::time::Duration;

use broca_protocol::{ContentBlock, ToolCall, ToolCallId};
use broca_session_store::record::Record;
use broca_subc::SubcToolPlane;
use serde_json::{json, Value};
use subc_protocol::FrameType;

use super::local_provider::{local_provider, MODULE, RUNNING};
use super::{result, Rig, Step};

const ACCEPTING: &str = include_str!(
    "../../../broca-subc/tests/fixtures/catalog-state-v1/catalog-list.accepting.reply.json"
);

#[tokio::test]
async fn catalog_restart_does_not_emit_tool_changed() {
    let mut rig = Rig::start("catalog-restart-no-tool-changed").await;
    // The old provider still accepts new tool routes and answers calls while draining.
    let mut catalog = RUNNING;
    let (conn, daemon) = local_provider(
        &rig.dir.join("catalog-connection.json"),
        move || std::mem::replace(&mut catalog, ACCEPTING),
        |call| {
            assert_eq!(call["name"], "read");
            (
                FrameType::Response,
                json!({"content":[{"type":"text","text":"reader still serving"}],"isError":false}),
            )
        },
    )
    .await;
    let listed = conn.catalog_list().await.unwrap();
    assert_eq!(listed[0].module_id, MODULE);
    assert!(listed[0].is_running());

    // The call has no module hint. If discovery loses the reader, it tries the wrong route.
    let plane = Arc::new(SubcToolPlane::new(conn, "not-the-reader"));
    *rig.script.tool_plane.lock().unwrap() = Some(plane);
    rig.script.push(&[
        Step::Stream(vec![ContentBlock::ToolCall(ToolCall {
            tool_call_id: ToolCallId("read-during-restart".into()),
            tool_name: "read".into(),
            input: json!({}).into(),
            thought_signature: None,
            provider_state: None,
        })]),
        Step::Text("done"),
    ]);
    let send = rig
        .send_with(
            "read-during-restart",
            "Read through the accepting drain",
            None,
            json!({"tools":[{"name":"read","description":"Read", "input_schema":{"type":"object"}}]}),
        )
        .await;
    result(&send);
    let records = rig.wait_for_finished(1).await;
    assert!(
        records.iter().any(|record| matches!(
            record,
            Record::ToolReply(reply) if !reply.result.is_error
                && matches!(&reply.result.output, broca_protocol::ToolOutput::Text { text }
                    if text == "reader still serving")
        )),
        "the restarting reader must actually answer the call"
    );
    let frames = rig
        .subscribe_collect_until(
            8,
            json!({"from":"start"}),
            Duration::from_millis(30),
            |frame| {
                serde_json::from_slice::<Value>(&frame.body)
                    .is_ok_and(|value| value["event"]["type"] == "run_finished")
            },
        )
        .await;
    let events: Vec<Value> = frames
        .iter()
        .filter_map(|frame| serde_json::from_slice(&frame.body).ok())
        .collect();
    assert!(events
        .iter()
        .any(|event| event["event"]["type"] == "tool_finished"));
    assert!(events
        .iter()
        .all(|event| event["event"]["type"] != "tool_changed"));
    rig.finish().await;
    daemon.abort();
    if let Err(error) = daemon.await {
        assert!(error.is_cancelled(), "catalog stand-in failed: {error}");
    }
}

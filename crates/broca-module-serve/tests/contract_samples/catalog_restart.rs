use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use broca_protocol::{ContentBlock, ToolCall, ToolCallId};
use broca_session_store::record::Record;
use broca_subc::{SubcConnection, SubcToolPlane};
use serde_json::{json, Value};
use subc_control::{ClientControlRequest, ClientControlResponse};
use subc_protocol::{Flags, Frame, FrameType, Priority, RouteTarget};
use subc_transport::connection_file::{ConnectionInfo, Endpoint, SCHEMA_VERSION};
use subc_transport::{read_frame, write_frame};
use tokio::net::TcpListener;

use super::{result, Rig, Step};

const RUNNING: &str = include_str!(
    "../../../broca-subc/tests/fixtures/catalog-state-v1/catalog-list.running.reply.json"
);
const ACCEPTING: &str = include_str!(
    "../../../broca-subc/tests/fixtures/catalog-state-v1/catalog-list.accepting.reply.json"
);

/// Answers the first list as running, then serves the accepting drain. The old provider can
/// still accept a bind and answer the same tool call; it does not serve a new tool catalog.
async fn accepting_daemon(path: &Path) -> (SubcConnection, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let key = vec![0x21; 32];
    let daemon_id = [0x33; 16];
    subc_transport::connection_file::write_atomic(
        path,
        &ConnectionInfo {
            schema: SCHEMA_VERSION,
            wire_version: None,
            endpoints: vec![Endpoint {
                host: "127.0.0.1".into(),
                port: listener.local_addr().unwrap().port(),
            }],
            key: key.clone(),
            daemon_id,
            pid: std::process::id(),
            daemon_ver: "catalog-restart-stand-in".into(),
        },
    )
    .unwrap();
    let task = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        subc_transport::authenticate_server(
            &mut socket,
            &key,
            &daemon_id,
            "catalog-restart-stand-in",
            broca_test_support::STAND_IN_AUTH_DEADLINE,
        )
        .await
        .unwrap();
        let mut catalog = RUNNING;
        while let Some(frame) = read_frame(&mut socket).await.unwrap() {
            let (ty, body) = match (frame.header.channel, frame.header.ty) {
                (0, FrameType::Ping) => (FrameType::Pong, vec![]),
                (0, FrameType::Request) => {
                    let request = serde_json::from_slice(&frame.body).unwrap();
                    let body = match request {
                        ClientControlRequest::CatalogList { .. } => {
                            std::mem::replace(&mut catalog, ACCEPTING)
                                .as_bytes()
                                .to_vec()
                        }
                        ClientControlRequest::RouteOpen { target, .. } => {
                            assert_eq!(
                                target,
                                RouteTarget::ToolProvider {
                                    module_id: "sample-reader".into()
                                }
                            );
                            serde_json::to_vec(&ClientControlResponse::RouteOpen {
                                route_channel: 10,
                                route_epoch: 1,
                                request_window: None,
                                watch_window: None,
                            })
                            .unwrap()
                        }
                        other => panic!("unexpected control request: {other:?}"),
                    };
                    (FrameType::Response, body)
                }
                (10, FrameType::Request) => {
                    let call: Value = serde_json::from_slice(&frame.body).unwrap();
                    assert_eq!(call["name"], "read");
                    let body = json!({"content":[{"type":"text","text":"reader still serving"}],"isError":false});
                    (FrameType::Response, serde_json::to_vec(&body).unwrap())
                }
                (10, FrameType::Goodbye) => continue,
                other => panic!("unexpected frame: {other:?}"),
            };
            let answer = Frame::build(
                ty,
                Flags::new(false, Priority::Interactive, false),
                frame.header.channel,
                frame.header.epoch,
                frame.header.corr,
                body,
            )
            .unwrap();
            write_frame(&mut socket, &answer).await.unwrap();
        }
    });
    let conn = SubcConnection::connect_with_consumer_identity(path, None)
        .await
        .unwrap();
    (conn, task)
}

#[tokio::test]
async fn catalog_restart_does_not_emit_tool_changed() {
    let mut rig = Rig::start("catalog-restart-no-tool-changed").await;
    let (conn, daemon) = accepting_daemon(&rig.dir.join("catalog-connection.json")).await;
    let listed = conn.catalog_list().await.unwrap();
    assert_eq!(listed[0].module_id, "sample-reader");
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

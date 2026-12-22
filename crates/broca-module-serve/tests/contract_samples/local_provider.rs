use std::path::Path;

use broca_subc::SubcConnection;
use serde_json::Value;
use subc_control::{ClientControlRequest, ClientControlResponse};
use subc_protocol::{Flags, Frame, FrameType, Priority, RouteTarget};
use subc_transport::connection_file::{ConnectionInfo, Endpoint, SCHEMA_VERSION};
use subc_transport::{read_frame, write_frame};
use tokio::net::TcpListener;

pub(super) const RUNNING: &str = include_str!(
    "../../../broca-subc/tests/fixtures/catalog-state-v1/catalog-list.running.reply.json"
);
pub(super) const MODULE: &str = "sample-reader";

pub(super) async fn local_provider(
    path: &Path,
    mut catalog: impl FnMut() -> &'static str + Send + 'static,
    mut tool: impl FnMut(Value) -> (FrameType, Value) + Send + 'static,
) -> (SubcConnection, tokio::task::JoinHandle<()>) {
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
            daemon_ver: "local-provider-stand-in".into(),
        },
    )
    .unwrap();
    let task = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        subc_transport::authenticate_server(
            &mut socket,
            &key,
            &daemon_id,
            "local-provider-stand-in",
            broca_test_support::STAND_IN_AUTH_DEADLINE,
        )
        .await
        .unwrap();
        while let Some(frame) = read_frame(&mut socket).await.unwrap() {
            let (ty, body) = match (frame.header.channel, frame.header.ty) {
                (0, FrameType::Ping) => (FrameType::Pong, vec![]),
                (0, FrameType::Request) => {
                    let request = serde_json::from_slice(&frame.body).unwrap();
                    let body = match request {
                        ClientControlRequest::CatalogList { .. } => catalog().as_bytes().to_vec(),
                        ClientControlRequest::RouteOpen { target, .. } => {
                            assert_eq!(
                                target,
                                RouteTarget::ToolProvider {
                                    module_id: MODULE.into()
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
                        _ => panic!("unexpected control request"),
                    };
                    (FrameType::Response, body)
                }
                (10, FrameType::Request) => {
                    let (ty, reply) = tool(serde_json::from_slice(&frame.body).unwrap());
                    (ty, serde_json::to_vec(&reply).unwrap())
                }
                (10, FrameType::Goodbye) => continue,
                other => panic!("unexpected frame channel/type: {other:?}"),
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

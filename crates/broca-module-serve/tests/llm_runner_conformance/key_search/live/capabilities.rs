use super::{caller_module_nonce, HarnessError, Live, Value, HARNESS, OWNER_MODULE};
use serde_json::json;
use std::time::Duration;
use subc_control::{ClientControlRequest, ClientControlResponse, ConsumerIdentity};
use subc_protocol::{Flags, Frame, FrameType, Priority};
use subc_transport::{authenticate_client, connection_file, read_frame, write_frame};

pub(super) async fn run_result(
    live: &Live,
    session: &str,
    run: &Value,
) -> Result<Value, HarnessError> {
    tokio::time::timeout(
        broca_test_support::EVENT_HANG_GUARD,
        read(live, session, run),
    )
    .await
    .map_err(|_| HarnessError::new("capable run.result route did not answer"))?
    .map_err(HarnessError::new)
}

async fn read(live: &Live, session: &str, run: &Value) -> Result<Value, String> {
    // The usual client doesn't send capabilities on management routes. Declare the capability
    // on a real bind rather than adding it to a request body the daemon never attests.
    let principal = format!("reserved:{OWNER_MODULE}");
    let (module, nonce) = caller_module_nonce(&principal, &live.owner_nonce)
        .map_err(|e| format!("route caller: {e:?}"))?
        .ok_or_else(|| "the fixture owner needs a launch nonce".to_owned())?;
    let open = ClientControlRequest::RouteOpen {
        target: subc_protocol::RouteTarget::ManagementSurface {
            module_id: "broca".into(),
        },
        identity: subc_protocol::BindIdentity::new(HARNESS, session),
        consumer_identity: Some(ConsumerIdentity {
            module_id: module.into(),
            launch_nonce: std::fs::read_to_string(nonce)
                .map_err(|e| e.to_string())?
                .trim()
                .into(),
        }),
        scope: None,
        role_versions: None,
        consumer_capabilities: Some(vec!["spend-keys-exhausted/v1".into()]),
        admission_facts: None,
        busy_refusals: None,
    };
    let connection = connection_file::read(&live.connection_file).map_err(|e| e.to_string())?;
    let endpoint = &connection.endpoints[0];
    let mut socket = tokio::net::TcpStream::connect((endpoint.host.as_str(), endpoint.port))
        .await
        .map_err(|e| e.to_string())?;
    authenticate_client(&mut socket, &connection, Duration::from_secs(10))
        .await
        .map_err(|e| e.to_string())?;
    let flags = Flags::new(false, Priority::Interactive, false);
    let frame = Frame::build(
        FrameType::Request,
        flags,
        0,
        0,
        1,
        serde_json::to_vec(&open).unwrap(),
    )
    .unwrap();
    write_frame(&mut socket, &frame)
        .await
        .map_err(|e| e.to_string())?;
    let reply = read_frame(&mut socket)
        .await
        .map_err(|e| e.to_string())?
        .ok_or_else(|| "connection closed during bind".to_owned())?;
    let response: ClientControlResponse = serde_json::from_slice(&reply.body).map_err(|_| {
        format!(
            "capable bind failed: {}",
            String::from_utf8_lossy(&reply.body)
        )
    })?;
    let ClientControlResponse::RouteOpen {
        route_channel,
        route_epoch,
        ..
    } = response
    else {
        return Err(format!("unexpected bind response: {response:?}"));
    };
    let frame = Frame::build(
        FrameType::Request,
        flags,
        route_channel,
        route_epoch,
        2,
        serde_json::to_vec(&json!({"method":"run.result","params":{"run_id":run}})).unwrap(),
    )
    .unwrap();
    write_frame(&mut socket, &frame)
        .await
        .map_err(|e| e.to_string())?;
    loop {
        let reply = read_frame(&mut socket)
            .await
            .map_err(|e| e.to_string())?
            .ok_or_else(|| "connection closed before run.result".to_owned())?;
        if reply.header.corr == 2 && reply.header.channel == route_channel {
            let mut answer: Value =
                serde_json::from_slice(&reply.body).map_err(|e| e.to_string())?;
            return answer
                .as_object_mut()
                .and_then(|object| object.remove("result"))
                .ok_or_else(|| format!("capable run.result failed: {answer}"));
        }
    }
}

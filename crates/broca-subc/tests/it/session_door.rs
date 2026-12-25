//! Fake ENGRAM session.offsets/admit/read replies and refusals over authenticated subc frames.
//! Wire provenance: ENGRAM commit 50d65fc70ccc3e0082eaf1bde882ffaf7b2c2bcd. Unlike the real daemon,
//! this loopback stub records consumer identity but does not verify a module launch nonce.

use std::{
    collections::VecDeque,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};

use broca_protocol::BindIdentity;
use broca_subc::{session_door::MAX_CALL_BYTES, SessionDoorClient, SubcConnection};
use serde_json::{json, Value};
use subc_control::{ClientControlRequest, ClientControlResponse, ConsumerIdentity};
use subc_protocol::{Flags, Frame, FrameType, Priority};
use subc_transport::{
    authenticate_server,
    connection_file::{self, ConnectionInfo, Endpoint, SCHEMA_VERSION},
    read_frame, write_frame,
};
use tokio::{
    net::{TcpListener, TcpStream},
    task::JoinHandle,
    time::{timeout, Instant},
};

const SESSION_REF: &str = "0123456789abcdef0123456789abcdef";
const CUT_ID: &str = "abcdef0123456789abcdef0123456789";
// SHA-256("abc"), independent of the client's decoding implementation.
const DIGEST: &str = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad";

enum Answer {
    Result(Value),
    Refuse(Value),
    Envelope(Value),
}

struct FakeDoor {
    file: PathBuf,
    server: JoinHandle<()>,
    opens: Arc<Mutex<Vec<Value>>>,
    requests: Arc<Mutex<Vec<(Instant, Value)>>>,
}

impl Drop for FakeDoor {
    fn drop(&mut self) {
        self.server.abort();
        let _ = std::fs::remove_file(&self.file);
    }
}

impl FakeDoor {
    async fn start(answers: Vec<Answer>) -> Self {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let file = broca_test_support::scratch_root().join(format!("door-stub-{port}.json"));
        let key = vec![0x5a; 32];
        let daemon_id = [0xa5; 16];
        connection_file::write_atomic(
            &file,
            &ConnectionInfo {
                schema: SCHEMA_VERSION,
                wire_version: None,
                endpoints: vec![Endpoint {
                    host: "127.0.0.1".into(),
                    port,
                }],
                key: key.clone(),
                daemon_id,
                pid: std::process::id(),
                daemon_ver: "fake-door".into(),
            },
        )
        .unwrap();
        let opens = Arc::new(Mutex::new(Vec::new()));
        let requests = Arc::new(Mutex::new(Vec::new()));
        let server_opens = opens.clone();
        let server_requests = requests.clone();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            authenticate_server(
                &mut stream,
                &key,
                &daemon_id,
                "fake-door",
                broca_test_support::STAND_IN_AUTH_DEADLINE,
            )
            .await
            .unwrap();
            let mut answers: VecDeque<_> = answers.into();
            while let Some(frame) = read_frame(&mut stream).await.unwrap() {
                match (frame.header.channel, frame.header.ty) {
                    (0, FrameType::Ping) => {
                        send(&mut stream, &frame, FrameType::Pong, Vec::new()).await
                    }
                    (0, FrameType::Request) => {
                        let value: Value = serde_json::from_slice(&frame.body).unwrap();
                        let control: ClientControlRequest =
                            serde_json::from_value(value.clone()).unwrap();
                        match control {
                            ClientControlRequest::RouteOpen { .. } => {
                                server_opens.lock().unwrap().push(value);
                                send(
                                    &mut stream,
                                    &frame,
                                    FrameType::Response,
                                    serde_json::to_vec(&ClientControlResponse::RouteOpen {
                                        route_channel: 10,
                                        route_epoch: 1,
                                        request_window: None,
                                        watch_window: None,
                                    })
                                    .unwrap(),
                                )
                                .await;
                            }
                            other => panic!("unexpected fake-door control: {other:?}"),
                        }
                    }
                    (_, FrameType::Request) => {
                        let value: Value = serde_json::from_slice(&frame.body).unwrap();
                        server_requests
                            .lock()
                            .unwrap()
                            .push((Instant::now(), value));
                        let (ty, body) =
                            match answers.pop_front().expect("unexpected extra door request") {
                                Answer::Result(result) => {
                                    (FrameType::Response, json!({"result": result}))
                                }
                                Answer::Envelope(body) => (FrameType::Response, body),
                                Answer::Refuse(error) => {
                                    // ENGRAM's agent_sync::error_body removes the refusal's `error`
                                    // field and uses it as code and message. Only the remaining fields
                                    // become detail, so a bare refusal must not grow a detail object.
                                    let mut fields = error.as_object().unwrap().clone();
                                    let code = fields
                                        .remove("error")
                                        .and_then(|value| value.as_str().map(str::to_owned))
                                        .unwrap_or_else(|| "unavailable".into());
                                    let body = subc_protocol::ErrorBody {
                                        message: code.clone(),
                                        code,
                                        detail: (!fields.is_empty())
                                            .then_some(Value::Object(fields)),
                                    };
                                    (FrameType::Error, serde_json::to_value(body).unwrap())
                                }
                            };
                        send(&mut stream, &frame, ty, serde_json::to_vec(&body).unwrap()).await;
                    }
                    (_, FrameType::Goodbye) => {}
                    (_, other) => panic!("unexpected fake-door frame: {other:?}"),
                }
            }
        });
        Self {
            file,
            server,
            opens,
            requests,
        }
    }

    async fn client(&self, supervised: bool) -> SessionDoorClient {
        let consumer = supervised.then(|| ConsumerIdentity {
            module_id: "broca".into(),
            launch_nonce: "fake-broca-launch".into(),
        });
        let conn = SubcConnection::connect_with_consumer_identity(&self.file, consumer)
            .await
            .unwrap();
        SessionDoorClient::new(
            Arc::new(conn),
            BindIdentity {
                harness: "broca".into(),
                project_root: PathBuf::from("/project"),
                session: "bound-session".into(),
            },
        )
    }

    fn sent(&self) -> Vec<Value> {
        assert!(
            !self.server.is_finished(),
            "fake-door server unexpectedly stopped"
        );
        self.requests
            .lock()
            .unwrap()
            .iter()
            .map(|(_, value)| value.clone())
            .collect()
    }
}

async fn send(stream: &mut TcpStream, request: &Frame, ty: FrameType, body: Vec<u8>) {
    let frame = Frame::build(
        ty,
        Flags::new(false, Priority::Interactive, false),
        request.header.channel,
        request.header.epoch,
        request.header.corr,
        body,
    )
    .unwrap();
    write_frame(stream, &frame).await.unwrap();
}

fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(5)
}
fn offsets(durable: u64, cloud: u64) -> Answer {
    Answer::Result(json!({"durableOffset": durable, "cloudOffset": cloud}))
}
fn read_reply() -> Value {
    json!({"bytes": "616263", "fromOffset": 0, "endOffset": 3, "streamEnd": 3, "digest": DIGEST})
}

#[tokio::test]
async fn offsets_opens_only_the_attested_internal_service_without_a_stream() {
    let door = FakeDoor::start(vec![offsets(7, 4)]).await;
    let client = door.client(true).await;
    let result = client.offsets(SESSION_REF, deadline()).await.unwrap();
    assert_eq!((result.durable_offset, result.cloud_offset), (7, 4));
    assert_eq!(
        door.sent(),
        vec![json!({"method": "session.offsets", "params": {"sessionRef": SESSION_REF}})]
    );
    let opens = door.opens.lock().unwrap();
    assert_eq!(opens.len(), 1);
    assert_eq!(
        opens[0]["target"],
        json!({"kind": "internal_service", "module_id": "engram", "service_id": "session-door"})
    );
    assert_eq!(
        opens[0]["consumer_identity"],
        json!({"module_id": "broca", "launch_nonce": "fake-broca-launch"})
    );
    assert!(opens[0].get("scope").is_none_or(Value::is_null));
}

#[tokio::test]
async fn direct_consumers_are_refused_before_opening_or_reading() {
    let door = FakeDoor::start(vec![]).await;
    let client = door.client(false).await;
    assert!(client
        .offsets(SESSION_REF, deadline())
        .await
        .unwrap_err()
        .message
        .contains("supervised"));
    assert!(door.opens.lock().unwrap().is_empty());
    assert!(door.sent().is_empty());
}

#[tokio::test]
async fn admit_chunks_at_the_broca_cap_and_resumes_from_the_durable_end() {
    // Literal lengths make this test independent of the client's cap constant.
    let log_bytes: Vec<u8> = (0..1_048_581).map(|index| (index % 256) as u8).collect();
    let door = FakeDoor::start(vec![
        offsets(2, 1),
        offsets(1_048_578, 5),
        offsets(1_048_581, 5),
        offsets(1_048_581, 5),
    ])
    .await;
    let client = door.client(true).await;
    let result = client
        .admit(SESSION_REF, &log_bytes, deadline())
        .await
        .unwrap();
    assert_eq!(result.durable_offset, log_bytes.len() as u64);
    assert_eq!(
        result.cloud_offset, 5,
        "durable admission is not cloud coverage"
    );
    client
        .admit(SESSION_REF, &log_bytes, deadline())
        .await
        .unwrap();
    let sent = door.sent();
    assert_eq!(
        sent.len(),
        4,
        "a repeat only reads offsets, never resends durable bytes"
    );
    assert_eq!(sent[1]["params"]["fromOffset"], 2);
    assert_eq!(sent[2]["params"]["fromOffset"], 1_048_578);
    for (request, expected) in [
        (&sent[1], &log_bytes[2..1_048_578]),
        (&sent[2], &log_bytes[1_048_578..]),
    ] {
        assert_eq!(request["method"], "session.admit");
        assert_eq!(request["params"].as_object().unwrap().len(), 3);
        assert_eq!(request["params"]["sessionRef"], SESSION_REF);
        let hex = request["params"]["bytes"].as_str().unwrap();
        assert!(hex.len() <= 2 * 1_048_576);
        assert!(serde_json::to_vec(request).unwrap().len() < 4 * 1024 * 1024);
        let decoded: Vec<_> = hex
            .as_bytes()
            .as_chunks::<2>()
            .0
            .iter()
            .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
            .collect();
        assert_eq!(decoded, expected);
    }
    assert_eq!(MAX_CALL_BYTES, 1_048_576);
}

#[tokio::test]
async fn admit_file_streams_one_mib_chunks_and_reuses_the_durable_prefix() {
    let bytes: Vec<u8> = (0..1_048_581).map(|index| (index % 251) as u8).collect();
    let door = FakeDoor::start(vec![
        offsets(2, 1),
        offsets(1_048_578, 5),
        offsets(1_048_581, 5),
        offsets(1_048_581, 5),
    ])
    .await;
    let client = door.client(true).await;
    let path = broca_test_support::scratch_root().join(format!(
        "door-export-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::write(&path, &bytes).unwrap();
    let coverage = client
        .admit_file(SESSION_REF, &path, deadline())
        .await
        .unwrap();
    assert_eq!(coverage.durable_offset, 1_048_581);
    client
        .admit_file(SESSION_REF, &path, deadline())
        .await
        .unwrap();
    let sent = door.sent();
    assert_eq!(sent.len(), 4);
    for (request, expected) in [
        (&sent[1], &bytes[2..1_048_578]),
        (&sent[2], &bytes[1_048_578..]),
    ] {
        assert_eq!(request["method"], "session.admit");
        let hex = request["params"]["bytes"].as_str().unwrap();
        assert!(hex.len() <= 2 * 1_048_576);
        let decoded: Vec<_> = hex
            .as_bytes()
            .as_chunks::<2>()
            .0
            .iter()
            .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
            .collect();
        assert_eq!(decoded, expected);
    }
    assert_eq!(sent[1]["params"]["fromOffset"], 2);
    assert_eq!(sent[2]["params"]["fromOffset"], 1_048_578);
    std::fs::remove_file(path).unwrap();
}

#[tokio::test]
async fn offset_mismatch_uses_expected_offset_and_a_fresh_cover() {
    let door = FakeDoor::start(vec![
        offsets(0, 0),
        Answer::Refuse(json!({"error": "offset_mismatch", "expectedOffset": 1})),
        offsets(2, 0),
        offsets(3, 0),
    ])
    .await;
    let client = door.client(true).await;
    client.admit(SESSION_REF, b"abc", deadline()).await.unwrap();
    assert_eq!(
        door.sent(),
        vec![
            json!({"method": "session.offsets", "params": {"sessionRef": SESSION_REF}}),
            json!({"method": "session.admit", "params": {"sessionRef": SESSION_REF, "fromOffset": 0, "bytes": "616263"}}),
            json!({"method": "session.offsets", "params": {"sessionRef": SESSION_REF}}),
            json!({"method": "session.admit", "params": {"sessionRef": SESSION_REF, "fromOffset": 2, "bytes": "63"}}),
        ]
    );
}

#[tokio::test]
async fn offset_mismatch_without_detail_is_unavailable_and_never_guessed() {
    let door = FakeDoor::start(vec![
        offsets(0, 0),
        Answer::Refuse(json!({"error": "offset_mismatch"})),
    ])
    .await;
    let client = door.client(true).await;
    let error = client
        .admit(SESSION_REF, b"abc", deadline())
        .await
        .unwrap_err();
    assert_eq!(error.door_code.as_deref(), Some("offset_mismatch"));
    assert_eq!(door.sent().len(), 2);
}

#[tokio::test]
async fn offset_mismatch_rejects_a_cover_behind_expected_offset() {
    let door = FakeDoor::start(vec![
        offsets(0, 0),
        Answer::Refuse(json!({"error": "offset_mismatch", "expectedOffset": 2})),
        offsets(1, 0),
    ])
    .await;
    let client = door.client(true).await;
    let error = client
        .admit(SESSION_REF, b"abc", deadline())
        .await
        .unwrap_err();
    assert_eq!(error.door_code.as_deref(), Some("offset_mismatch"));
    assert_eq!(door.sent().len(), 3);
}

#[tokio::test]
async fn lease_refusals_retry_with_increasing_backoff() {
    let door = FakeDoor::start(vec![
        offsets(0, 0),
        Answer::Refuse(json!({"error": "lease_unavailable"})),
        Answer::Refuse(json!({"error": "lease_acquiring"})),
        offsets(3, 0),
    ])
    .await;
    let client = door.client(true).await;
    client.admit(SESSION_REF, b"abc", deadline()).await.unwrap();
    let requests = door.requests.lock().unwrap();
    assert_eq!(requests.len(), 4);
    assert_eq!(requests[1].1, requests[2].1);
    assert_eq!(requests[2].1, requests[3].1);
    assert!(requests[2].0 - requests[1].0 >= Duration::from_millis(50));
    assert!(requests[3].0 - requests[2].0 >= Duration::from_millis(100));
}

#[tokio::test]
async fn retryable_cover_and_read_refusals_are_retried() {
    let door = FakeDoor::start(vec![
        Answer::Refuse(json!({"error": "lease_acquiring"})),
        offsets(3, 1),
        Answer::Refuse(json!({"error": "lease_unavailable"})),
        Answer::Result(read_reply()),
    ])
    .await;
    let client = door.client(true).await;
    client.offsets(SESSION_REF, deadline()).await.unwrap();
    let read = client
        .read(SESSION_REF, 0, 3, CUT_ID, deadline())
        .await
        .unwrap();
    assert_eq!(read.bytes, b"abc");
    let sent = door.sent();
    assert_eq!(sent.len(), 4);
    assert_eq!(sent[0], sent[1]);
    assert_eq!(sent[2], sent[3]);
}

#[tokio::test]
async fn lease_retry_deadline_is_bounded_and_names_the_code() {
    let door = FakeDoor::start(vec![Answer::Refuse(json!({"error": "lease_unavailable"}))]).await;
    let client = door.client(true).await;
    let error = timeout(
        Duration::from_secs(2),
        client.offsets(SESSION_REF, Instant::now() + Duration::from_millis(40)),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert_eq!(error.door_code.as_deref(), Some("lease_unavailable"));
    assert!(error.message.contains("deadline"));
    assert_eq!(door.sent().len(), 1);
}

#[tokio::test]
async fn terminal_door_refusals_are_unavailable_with_the_code_without_retry() {
    for code in [
        "record_too_large",
        "lease_held_elsewhere",
        "lease_not_writable",
        "cut_pending_handoff",
        "container_handed_off",
        "future_refusal",
    ] {
        let door =
            FakeDoor::start(vec![offsets(0, 0), Answer::Refuse(json!({"error": code}))]).await;
        let client = door.client(true).await;
        let error = client
            .admit(SESSION_REF, b"abc", deadline())
            .await
            .unwrap_err();
        assert_eq!(error.door_code.as_deref(), Some(code));
        assert!(error.to_string().contains("unavailable"));
        assert!(error.to_string().contains(code));
        assert_eq!(door.sent().len(), 2);
    }
}

#[tokio::test]
async fn read_limits_use_the_raw_byte_cap_before_opening_the_door() {
    let door = FakeDoor::start(vec![Answer::Result(json!({
        "bytes": "00".repeat(1_048_576), "fromOffset": 0,
        "endOffset": 1_048_576, "streamEnd": 1_048_576, "digest": DIGEST,
    }))])
    .await;
    let client = door.client(true).await;
    for limit in [0, 1_048_577] {
        let error = client
            .read(SESSION_REF, 0, limit, CUT_ID, deadline())
            .await
            .unwrap_err();
        assert!(error.message.contains("1..=1048576"));
        assert!(door.sent().is_empty());
        assert!(door.opens.lock().unwrap().is_empty());
    }
    let page = client
        .read(SESSION_REF, 0, 1_048_576, CUT_ID, deadline())
        .await
        .unwrap();
    assert_eq!(page.bytes.len(), 1_048_576);
    assert_eq!(page.end_offset, page.stream_end);
    assert_eq!(door.sent()[0]["params"]["limit"], 1_048_576);
}

#[tokio::test]
async fn record_too_large_is_never_retried_for_any_door_method() {
    for method in ["session.offsets", "session.admit", "session.read"] {
        let refusal = Answer::Refuse(json!({"error": "record_too_large", "cap": 1048576}));
        let answers = match method {
            "session.admit" => vec![offsets(0, 0), refusal, offsets(3, 0)],
            "session.read" => vec![refusal, Answer::Result(read_reply())],
            _ => vec![refusal, offsets(0, 0)],
        };
        let door = FakeDoor::start(answers).await;
        let client = door.client(true).await;
        let error = match method {
            "session.admit" => client
                .admit(SESSION_REF, b"abc", deadline())
                .await
                .unwrap_err(),
            "session.read" => client
                .read(SESSION_REF, 0, 3, CUT_ID, deadline())
                .await
                .unwrap_err(),
            _ => client.offsets(SESSION_REF, deadline()).await.unwrap_err(),
        };
        assert_eq!(error.door_code.as_deref(), Some("record_too_large"));
        assert!(error.to_string().contains("record_too_large"));
        assert_eq!(
            door.sent()
                .iter()
                .filter(|call| call["method"] == method)
                .count(),
            1
        );
    }
}

#[tokio::test]
async fn cut_bound_reads_use_the_shipped_digest_and_exact_page_fields() {
    let door = FakeDoor::start(vec![Answer::Result(json!({"bytes": "61", "fromOffset": 0, "endOffset": 1, "streamEnd": 3, "digest": DIGEST})), Answer::Result(json!({"bytes": "6263", "fromOffset": 1, "endOffset": 3, "streamEnd": 3, "digest": DIGEST}))]).await;
    let client = door.client(true).await;
    let first = client
        .read(SESSION_REF, 0, 1, CUT_ID, deadline())
        .await
        .unwrap();
    let last = client
        .read(SESSION_REF, first.end_offset, 2, CUT_ID, deadline())
        .await
        .unwrap();
    assert_eq!([first.bytes, last.bytes].concat(), b"abc");
    assert_eq!(first.digest, DIGEST);
    assert_eq!(last.digest, DIGEST);
    assert_eq!(last.end_offset, last.stream_end);
    assert_eq!(
        door.sent(),
        vec![
            json!({"method": "session.read", "params": {"sessionRef": SESSION_REF, "fromOffset": 0, "limit": 1, "cutId": CUT_ID}}),
            json!({"method": "session.read", "params": {"sessionRef": SESSION_REF, "fromOffset": 1, "limit": 2, "cutId": CUT_ID}}),
        ]
    );
}

#[tokio::test]
async fn cut_bound_read_without_digest_is_unavailable_not_importable() {
    let mut reply = read_reply();
    reply.as_object_mut().unwrap().remove("digest");
    let door = FakeDoor::start(vec![Answer::Result(reply)]).await;
    let client = door.client(true).await;
    let error = client
        .read(SESSION_REF, 0, 3, CUT_ID, deadline())
        .await
        .unwrap_err();
    assert!(error.message.contains("digest"));
    assert_eq!(door.sent().len(), 1);
}

#[tokio::test]
async fn malformed_read_ranges_hex_and_digests_are_unavailable() {
    for (field, value) in [
        ("fromOffset", json!(1)),
        ("endOffset", json!(2)),
        ("streamEnd", json!(2)),
        ("bytes", json!("abc")),
        ("bytes", json!("zzzzzz")),
        ("bytes", json!("6162")),
        ("digest", json!("short")),
        ("digest", json!("g".repeat(64))),
    ] {
        let mut reply = read_reply();
        reply[field] = value;
        let door = FakeDoor::start(vec![Answer::Result(reply)]).await;
        let client = door.client(true).await;
        client
            .read(SESSION_REF, 0, 3, CUT_ID, deadline())
            .await
            .unwrap_err();
        assert_eq!(door.sent().len(), 1);
    }
}

#[tokio::test]
async fn cut_not_ready_and_offset_out_of_range_preserve_the_door_code() {
    for error in [
        json!({"error": "not_found"}),
        json!({"error": "offset_out_of_range", "streamEnd": 3}),
    ] {
        let code = error["error"].as_str().unwrap().to_owned();
        let door = FakeDoor::start(vec![Answer::Refuse(error)]).await;
        let client = door.client(true).await;
        let error = client
            .read(SESSION_REF, 4, 3, CUT_ID, deadline())
            .await
            .unwrap_err();
        assert_eq!(error.door_code, Some(code));
        assert_eq!(door.sent().len(), 1);
    }
}

#[tokio::test]
async fn cover_cannot_claim_bytes_past_the_frozen_wal() {
    let door = FakeDoor::start(vec![offsets(4, 0)]).await;
    let client = door.client(true).await;
    let error = client
        .admit(SESSION_REF, b"abc", deadline())
        .await
        .unwrap_err();
    assert!(error.message.contains("endOffset"));
    assert_eq!(door.sent().len(), 1);
}

#[tokio::test]
async fn malformed_coverage_and_result_envelopes_are_unavailable() {
    for answer in [
        offsets(1, 2),
        Answer::Result(json!({"cloudOffset": 0})),
        Answer::Envelope(json!({"durableOffset": 0, "cloudOffset": 0})),
    ] {
        let door = FakeDoor::start(vec![answer]).await;
        let client = door.client(true).await;
        client.offsets(SESSION_REF, deadline()).await.unwrap_err();
        assert_eq!(door.sent().len(), 1);
    }
}

fn scratch_file(bytes: &[u8]) -> PathBuf {
    let path = broca_test_support::scratch_root().join(format!(
        "door-checked-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::write(&path, bytes).unwrap();
    path
}

/// A checked admission starts only at the durable end whose prefix the caller checked: a door
/// that is already past it holds bytes nobody compared with the file.
#[tokio::test]
async fn checked_file_admission_refuses_a_door_end_it_did_not_check() {
    let path = scratch_file(b"abc");
    let door = FakeDoor::start(vec![offsets(2, 0)]).await;
    let client = door.client(true).await;
    let error = client
        .admit_file_from(SESSION_REF, &path, 1, deadline())
        .await
        .unwrap_err();
    assert!(error.message.contains("moved"), "{error}");
    assert_eq!(error.door_code, None);
    assert_eq!(
        door.sent(),
        vec![json!({"method": "session.offsets", "params": {"sessionRef": SESSION_REF}})]
    );
    std::fs::remove_file(path).unwrap();
}

/// Another writer that moves the door's end while a checked admission runs stops it: the bytes
/// it added are unchecked. An unchecked admission resumes after them, as before.
#[tokio::test]
async fn checked_file_admission_stops_when_another_writer_moves_the_door() {
    let path = scratch_file(b"abc");
    let door = FakeDoor::start(vec![
        offsets(1, 0),
        Answer::Refuse(json!({"error": "offset_mismatch", "expectedOffset": 2})),
        offsets(2, 0),
    ])
    .await;
    let client = door.client(true).await;
    let error = client
        .admit_file_from(SESSION_REF, &path, 1, deadline())
        .await
        .unwrap_err();
    assert!(error.message.contains("moved"), "{error}");
    let sent = door.sent();
    assert_eq!(sent.len(), 3);
    assert_eq!(
        sent[1],
        json!({"method": "session.admit", "params": {"sessionRef": SESSION_REF, "fromOffset": 1, "bytes": "6263"}})
    );
    std::fs::remove_file(path).unwrap();
}

#[tokio::test]
async fn checked_file_admission_sends_only_past_the_checked_end() {
    let path = scratch_file(b"abc");
    let door = FakeDoor::start(vec![offsets(1, 0), offsets(3, 0)]).await;
    let client = door.client(true).await;
    let coverage = client
        .admit_file_from(SESSION_REF, &path, 1, deadline())
        .await
        .unwrap();
    assert_eq!(coverage.durable_offset, 3);
    assert_eq!(
        door.sent()[1],
        json!({"method": "session.admit", "params": {"sessionRef": SESSION_REF, "fromOffset": 1, "bytes": "6263"}})
    );
    std::fs::remove_file(path).unwrap();
}

/// `session.digest` names the end it hashes, retries a briefly unavailable door, and accepts
/// only a lowercase SHA-256 for exactly the range it asked about.
#[tokio::test]
async fn digest_asks_for_the_checked_end_and_validates_the_answer() {
    let door = FakeDoor::start(vec![
        Answer::Refuse(json!({"error": "unavailable"})),
        Answer::Result(json!({
            "end": 3, "digest": DIGEST, "floor": 0,
            "midstate": {"chaining": "0".repeat(64), "tail": ""},
        })),
    ])
    .await;
    let client = door.client(true).await;
    let digest = client.digest(SESSION_REF, 3, deadline()).await.unwrap();
    assert_eq!(
        (digest.end, digest.digest.as_str(), digest.floor),
        (3, DIGEST, 0)
    );
    let sent = door.sent();
    assert_eq!(sent.len(), 2);
    assert_eq!(sent[0], sent[1]);
    assert_eq!(
        sent[0],
        json!({"method": "session.digest", "params": {"sessionRef": SESSION_REF, "end": 3}})
    );
    for answer in [
        json!({"end": 2, "digest": DIGEST, "floor": 0}),
        json!({"end": 3, "digest": DIGEST.to_uppercase(), "floor": 0}),
        json!({"end": 3, "digest": "short", "floor": 0}),
        json!({"end": 3, "digest": DIGEST, "floor": 4}),
        json!({"end": 3, "digest": DIGEST}),
    ] {
        let door = FakeDoor::start(vec![Answer::Result(answer)]).await;
        let client = door.client(true).await;
        client.digest(SESSION_REF, 3, deadline()).await.unwrap_err();
    }
    for refusal in [
        json!({"error": "digest_unindexed"}),
        json!({"error": "below_floor", "floor": 2}),
        json!({"error": "offset_out_of_range", "streamEnd": 2}),
    ] {
        let code = refusal["error"].as_str().unwrap().to_owned();
        let door = FakeDoor::start(vec![Answer::Refuse(refusal)]).await;
        let client = door.client(true).await;
        let error = client.digest(SESSION_REF, 3, deadline()).await.unwrap_err();
        assert_eq!(error.door_code, Some(code));
        assert_eq!(door.sent().len(), 1);
    }
}

/// A plain read of the door's own stream carries no cut id and no digest, retries a briefly
/// unavailable door, and checks its range like a cut-bound read.
#[tokio::test]
async fn stream_reads_are_unbound_and_range_checked() {
    let door = FakeDoor::start(vec![
        Answer::Refuse(json!({"error": "unavailable"})),
        Answer::Result(json!({"bytes": "6263", "fromOffset": 1, "endOffset": 3, "streamEnd": 3})),
    ])
    .await;
    let client = door.client(true).await;
    let page = client
        .read_stream(SESSION_REF, 1, 1_048_576, deadline())
        .await
        .unwrap();
    assert_eq!(page.bytes, b"bc");
    assert_eq!((page.end_offset, page.stream_end), (3, 3));
    assert_eq!(
        door.sent()[1],
        json!({"method": "session.read", "params": {"sessionRef": SESSION_REF, "fromOffset": 1, "limit": 1_048_576}})
    );
    for answer in [
        json!({"bytes": "62", "fromOffset": 1, "endOffset": 3, "streamEnd": 3}),
        json!({"bytes": "6263", "fromOffset": 0, "endOffset": 3, "streamEnd": 3}),
        json!({"bytes": "zz63", "fromOffset": 1, "endOffset": 3, "streamEnd": 3}),
    ] {
        let door = FakeDoor::start(vec![Answer::Result(answer)]).await;
        let client = door.client(true).await;
        client
            .read_stream(SESSION_REF, 1, 1_048_576, deadline())
            .await
            .unwrap_err();
    }
    let door = FakeDoor::start(vec![]).await;
    let client = door.client(true).await;
    client
        .read_stream(SESSION_REF, 0, 1_048_577, deadline())
        .await
        .unwrap_err();
    assert!(door.sent().is_empty());
}

/// A stream that was discarded once begins at its floor. A reader of a cut goes there by itself,
/// and gets the digest state that the bytes before it left.
#[tokio::test]
async fn a_cut_is_read_from_its_floor() {
    let midstate = json!({"chaining": "0".repeat(64), "tail": "6162"});
    let page = |from: u64, bytes: &str| {
        json!({
            "bytes": bytes, "fromOffset": from, "endOffset": 4, "streamEnd": 4,
            "digest": DIGEST, "floor": 2, "midstate": midstate,
        })
    };
    let door = FakeDoor::start(vec![
        Answer::Refuse(json!({"error": "below_floor", "floor": 2})),
        Answer::Result(page(2, "6364")),
    ])
    .await;
    let client = door.client(true).await;
    let read = client.read_retained(SESSION_REF, "cut", deadline()).await;
    let read = read.unwrap();
    assert_eq!((read.from_offset, read.floor), (2, 2));
    assert_eq!(read.bytes, b"cd");
    assert_eq!(read.midstate.unwrap().tail, "6162");
    let from: Vec<_> = door
        .sent()
        .iter()
        .map(|sent| sent["params"]["fromOffset"].clone())
        .collect();
    assert_eq!(from, [0, 2]);

    // Any other refusal is the answer, and nothing is guessed from it.
    for refusal in [
        json!({"error": "below_floor"}),
        json!({"error": "cut_not_published", "floor": 2}),
    ] {
        let door = FakeDoor::start(vec![Answer::Refuse(refusal)]).await;
        let client = door.client(true).await;
        let read = client.read_retained(SESSION_REF, "cut", deadline()).await;
        read.unwrap_err();
        assert_eq!(door.sent().len(), 1);
    }
}

/// A copy that holds the stream only from an offset on is admitted from there, and never when the
/// door lacks what comes before.
#[tokio::test]
async fn a_copy_of_the_end_of_a_stream_is_admitted_at_its_offset() {
    let path = scratch_file(b"cde");
    let door = FakeDoor::start(vec![offsets(3, 0), offsets(5, 0)]).await;
    let client = door.client(true).await;
    client
        .admit_copy_from(SESSION_REF, &path, 2, 3, deadline())
        .await
        .unwrap();
    assert_eq!(
        door.sent()[1]["params"],
        json!({"sessionRef": SESSION_REF, "fromOffset": 3, "bytes": "6465"})
    );
    let door = FakeDoor::start(vec![]).await;
    let client = door.client(true).await;
    let refused = client.admit_copy_from(SESSION_REF, &path, 2, 1, deadline());
    refused.await.unwrap_err();
    assert!(door.sent().is_empty());
    std::fs::remove_file(path).unwrap();
}

#[tokio::test]
async fn a_discard_answers_where_the_stream_goes_on() {
    let door = FakeDoor::start(vec![
        Answer::Result(json!({"floor": 7})),
        Answer::Refuse(json!({"error": "trim_cut_reserved"})),
    ])
    .await;
    let client = door.client(true).await;
    assert_eq!(client.discard(SESSION_REF, deadline()).await.unwrap(), 7);
    assert_eq!(
        door.sent()[0],
        json!({"method": "session.discard", "params": {"sessionRef": SESSION_REF}})
    );
    let refused = client.discard(SESSION_REF, deadline()).await.unwrap_err();
    assert_eq!(refused.door_code.as_deref(), Some("trim_cut_reserved"));
}

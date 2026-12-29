use std::io;
use std::process::{Command, Output, Stdio};

use serde_json::{json, Value};
use subc_control::{ClientControlRequest, ClientControlResponse};
use subc_protocol::{Frame, FrameType, RouteTarget};
use subc_transport::connection_file::{ConnectionInfo, Endpoint, SCHEMA_VERSION};
use subc_transport::{read_frame, write_frame};
use tokio::net::{TcpListener, TcpStream};

fn session(args: &[&str]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_broca-session"));
    command.args(args).stdin(Stdio::null());
    command
}

fn closed_pipe() -> Stdio {
    let (reader, writer) = io::pipe().expect("create pipe");
    drop(reader);
    writer.into()
}

fn assert_exit(output: &Output, code: i32) {
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(code), "stderr: {stderr}");
    assert!(!stderr.contains("panicked"), "stderr: {stderr}");
}

#[test]
fn early_reader_keeps_clap_help_and_version_success() {
    for (flag, expected) in [
        ("--help", "Usage: broca-session"),
        ("--version", "broca-session "),
    ] {
        let visible = session(&[flag]).output().unwrap();
        assert_exit(&visible, 0);
        assert!(String::from_utf8_lossy(&visible.stdout).contains(expected));

        let closed = session(&[flag]).stdout(closed_pipe()).output().unwrap();
        assert_exit(&closed, 0);
        assert!(closed.stderr.is_empty());
    }
}

#[cfg(target_os = "linux")]
#[test]
fn clap_help_fails_when_stdout_is_full() {
    let full = std::fs::OpenOptions::new()
        .write(true)
        .open("/dev/full")
        .unwrap();
    let output = session(&["--help"])
        .stdout(Stdio::from(full))
        .output()
        .unwrap();
    assert_exit(&output, 1);
    assert!(String::from_utf8_lossy(&output.stderr).contains("output could not be written"));
}

#[test]
fn early_reader_keeps_an_unanswered_human_audits_exit_two() {
    // Missing identity prevents any connection or use of real credentials.
    let args = ["--subc", "unused", "credential-audit"];
    let visible = session(&args).output().unwrap();
    assert_exit(&visible, 2);
    assert!(
        String::from_utf8_lossy(&visible.stdout).contains("CREDENTIAL_AUDIT_DID_NOT_RUN exit=2")
    );

    let closed = session(&args).stdout(closed_pipe()).output().unwrap();
    assert_exit(&closed, 2);
    assert!(closed.stderr.is_empty());
}

#[test]
fn early_reader_is_a_delivery_error_for_an_unanswered_json_audit() {
    let args = ["--subc", "unused", "--json-events", "credential-audit"];
    let visible = session(&args).output().unwrap();
    assert_exit(&visible, 2);
    let event: serde_json::Value = serde_json::from_slice(&visible.stdout).unwrap();
    assert_eq!(event["event"], "credential_audit_did_not_run");

    let closed = session(&args).stdout(closed_pipe()).output().unwrap();
    assert_exit(&closed, 2);
    assert!(String::from_utf8_lossy(&closed.stderr).contains("output could not be written"));
}

const RAW_REPLY: &[u8] = b"{ \"result\": {\"state\":\"idle\"} }";

async fn reply(socket: &mut TcpStream, request: &Frame, kind: FrameType, body: Vec<u8>) {
    let response = Frame::build(
        kind,
        request.header.flags,
        request.header.channel,
        request.header.epoch,
        request.header.corr,
        body,
    )
    .unwrap();
    write_frame(socket, &response).await.unwrap();
}

async fn control(socket: &mut TcpStream, stream: &Frame, seq: u64, unit: Value) {
    let frame = json!({
        "kind": "control",
        "cursor": {"wal_seq": seq, "sub_index": 0},
        "unit": unit,
    });
    reply(
        socket,
        stream,
        FrameType::StreamData,
        frame.to_string().into_bytes(),
    )
    .await;
}

fn finished() -> Value {
    json!({"type":"run_finished", "run_id":"r1", "reason":"completed", "retries_used":0})
}

enum Reader {
    Connected,
    Closed,
    CloseAfterAttach,
}

async fn daemon_session(args: &[&str], reader: Reader, stderr: Stdio) -> (Output, Vec<Value>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let path =
        broca_test_support::scratch_root().join(format!("session-output-{}.json", addr.port()));
    let key = vec![0x21; 32];
    let daemon_id = [0x33; 16];
    subc_transport::connection_file::write_atomic(
        &path,
        &ConnectionInfo {
            schema: SCHEMA_VERSION,
            wire_version: None,
            endpoints: vec![Endpoint {
                host: addr.ip().to_string(),
                port: addr.port(),
            }],
            key: key.clone(),
            daemon_id,
            pid: std::process::id(),
            daemon_ver: "session-output-stand-in".into(),
        },
    )
    .unwrap();

    let mut cli = tokio::process::Command::from(session(&[
        "--subc",
        path.to_str().unwrap(),
        "--project-root",
        ".",
        "--session",
        "synthetic",
        "--bind-timeout-ms",
        "0",
    ]));
    let stdout = match reader {
        Reader::Closed => closed_pipe(),
        Reader::Connected | Reader::CloseAfterAttach => Stdio::piped(),
    };
    cli.args(args)
        .stdout(stdout)
        .stderr(stderr)
        .kill_on_drop(true);
    let mut child = cli.spawn().unwrap();
    let mut follow_stdout =
        matches!(reader, Reader::CloseAfterAttach).then(|| child.stdout.take().unwrap());
    let serve = async {
        let (mut socket, _) = listener.accept().await.unwrap();
        subc_transport::authenticate_server(
            &mut socket,
            &key,
            &daemon_id,
            "session-output-stand-in",
            broca_test_support::STAND_IN_AUTH_DEADLINE,
        )
        .await
        .unwrap();
        let mut channel = 10;
        let mut requests = Vec::new();
        let mut stream = None;
        while let Some(frame) = read_frame(&mut socket).await.unwrap() {
            let body = match (frame.header.channel, frame.header.ty) {
                (0, FrameType::Ping) => {
                    reply(&mut socket, &frame, FrameType::Pong, vec![]).await;
                    continue;
                }
                (0, FrameType::Request) => {
                    let request =
                        serde_json::from_slice::<ClientControlRequest>(&frame.body).unwrap();
                    let ClientControlRequest::RouteOpen { target, .. } = request else {
                        panic!("unexpected control request: {request:?}");
                    };
                    assert_eq!(
                        target,
                        RouteTarget::ManagementSurface {
                            module_id: "broca".into()
                        }
                    );
                    channel += 1;
                    serde_json::to_vec(&ClientControlResponse::RouteOpen {
                        route_channel: channel,
                        route_epoch: 1,
                        request_window: None,
                        watch_window: None,
                    })
                    .unwrap()
                }
                (_, FrameType::Goodbye) => continue,
                (_, FrameType::Request) => {
                    let request: Value = serde_json::from_slice(&frame.body).unwrap();
                    let body = match request["method"].as_str().unwrap() {
                        "run.status" | "fixture.raw" => RAW_REPLY.to_vec(),
                        "session.tag_map" => json!({"result":{"numbered":false,"rows":[]}})
                            .to_string()
                            .into_bytes(),
                        "session.send" => json!({"result":{"state":"active","run_id":"r1"}})
                            .to_string()
                            .into_bytes(),
                        "session.subscribe" => {
                            requests.push(request);
                            if args.contains(&"run") {
                                stream = Some(frame);
                            } else if let Some(stdout) = follow_stdout.take() {
                                // The child has printed BOUND and attached. Leave the stream
                                // open after one nonterminal event, so only output loss can stop it.
                                drop(stdout);
                                control(
                                    &mut socket,
                                    &frame,
                                    1,
                                    json!({"type":"run_started", "run_id":"r1"}),
                                )
                                .await;
                            } else {
                                control(&mut socket, &frame, 1, finished()).await;
                            }
                            continue;
                        }
                        method => panic!("unexpected management method: {method}"),
                    };
                    requests.push(request);
                    body
                }
                other => panic!("unexpected frame: {other:?}"),
            };
            reply(&mut socket, &frame, FrameType::Response, body).await;
            if frame.header.channel != 0 {
                if let Some(stream) = stream.take() {
                    control(
                        &mut socket,
                        &stream,
                        1,
                        json!({"type":"run_started", "run_id":"r1"}),
                    )
                    .await;
                    control(&mut socket, &stream, 2, json!({"type":"assistant_message", "message":{
                        "message_id":"m1", "content":[{"type":"text", "text":"synthetic answer"}]
                    }})).await;
                    control(&mut socket, &stream, 3, finished()).await;
                }
            }
        }
        requests
    };
    let (output, requests) = tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
        tokio::join!(child.wait_with_output(), serve)
    })
    .await
    .expect("CLI and stand-in finish before the hang guard");
    std::fs::remove_file(path).unwrap();
    (output.unwrap(), requests)
}

fn assert_delivery_error(output: &Output) {
    assert_exit(output, 1);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.starts_with("The output could not be written: "),
        "{stderr}"
    );
    assert_eq!(stderr.lines().count(), 1, "{stderr}");
}

#[tokio::test]
async fn human_status_reports_succeed_but_json_status_requires_its_reader() {
    for (args, json_events) in [
        (&["status"][..], false),
        (&["--json-events", "status"][..], true),
    ] {
        let (visible, requests) = daemon_session(args, Reader::Connected, Stdio::piped()).await;
        assert_exit(&visible, 0);
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0]["method"], "run.status");
        let text = String::from_utf8(visible.stdout).unwrap();
        if json_events {
            let events: Vec<Value> = text
                .lines()
                .map(|line| serde_json::from_str(line).unwrap())
                .collect();
            assert_eq!(events[0]["event"], "bound");
            assert_eq!(events[1], json!({"event": "status", "status": "Idle"}));
        } else {
            assert!(text.starts_with("BOUND module=broca "));
            assert!(text.ends_with("STATUS Idle\n"));
        }

        let (closed, closed_requests) = daemon_session(args, Reader::Closed, Stdio::piped()).await;
        if json_events {
            assert_delivery_error(&closed);
        } else {
            assert_exit(&closed, 0);
            assert!(closed.stderr.is_empty());
        }
        assert_eq!(closed_requests, requests);
    }
}

#[tokio::test]
async fn closed_pipe_does_not_skip_any_prompts_in_a_send() {
    let args = [
        "send",
        "--model",
        "fake/fake",
        "--send-id",
        "s",
        "--prompt",
        "first",
        "--prompt",
        "second",
    ];
    let (visible, requests) = daemon_session(&args, Reader::Connected, Stdio::piped()).await;
    assert_exit(&visible, 0);
    assert_eq!(requests.len(), 2);
    for (request, id) in requests.iter().zip(["s-1", "s-2"]) {
        assert_eq!(request["method"], "session.send");
        assert_eq!(request["params"]["send_id"], id);
    }
    let text = String::from_utf8(visible.stdout).unwrap();
    assert_eq!(
        text.lines()
            .filter(|line| *line == "SEND state=active run_id=r1")
            .count(),
        2
    );

    let (closed, closed_requests) = daemon_session(&args, Reader::Closed, Stdio::piped()).await;
    assert_delivery_error(&closed);
    assert_eq!(closed_requests, requests);
}

#[tokio::test]
async fn combined_run_requires_output_without_skipping_the_send() {
    let args = ["run", "--model", "fake/fake", "--prompt", "synthetic"];
    let (visible, requests) = daemon_session(&args, Reader::Connected, Stdio::piped()).await;
    assert_exit(&visible, 0);
    let methods: Vec<_> = requests
        .iter()
        .map(|req| req["method"].as_str().unwrap())
        .collect();
    assert_eq!(methods, ["session.subscribe", "session.send"]);
    let text = String::from_utf8(visible.stdout).unwrap();
    assert!(text.ends_with("FINAL_TEXT synthetic answer\n"), "{text}");

    let (closed, closed_requests) = daemon_session(&args, Reader::Closed, Stdio::piped()).await;
    assert_delivery_error(&closed);
    assert_eq!(closed_requests, requests);
}

#[tokio::test]
async fn a_pure_follower_can_stop_before_or_during_its_stream() {
    let args = ["--json-events", "subscribe"];
    let (visible, requests) = daemon_session(&args, Reader::Connected, Stdio::piped()).await;
    assert_exit(&visible, 0);
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0]["method"], "session.subscribe");
    let text = String::from_utf8(visible.stdout).unwrap();
    let observed: Value = serde_json::from_str(text.lines().last().unwrap()).unwrap();
    assert_eq!(observed["event"], "observed");
    assert_eq!(observed["runs_finished"], 1);

    let (closed, closed_requests) = daemon_session(&args, Reader::Closed, Stdio::piped()).await;
    assert_delivery_error(&closed);
    assert!(closed_requests.is_empty());

    let (interrupted, interrupted_requests) =
        daemon_session(&args, Reader::CloseAfterAttach, Stdio::piped()).await;
    assert_delivery_error(&interrupted);
    assert_eq!(interrupted_requests, requests);
}

#[tokio::test]
async fn raw_and_tag_map_bytes_are_required_even_without_json_events() {
    for (args, expected) in [
        (&["raw", "--op", "fixture.raw"][..], RAW_REPLY),
        (
            &["tag-map"][..],
            &b"{\"session\":\"synthetic\",\"rows\":[]}\n"[..],
        ),
    ] {
        let (visible, requests) = daemon_session(args, Reader::Connected, Stdio::piped()).await;
        assert_exit(&visible, 0);
        assert_eq!(requests.len(), 1);
        assert_eq!(visible.stdout, expected);
        if args[0] == "raw" {
            let metadata = String::from_utf8(visible.stderr).unwrap();
            assert!(metadata.starts_with(&format!("RAW bytes={} sha256=", RAW_REPLY.len())));
            assert!(metadata
                .lines()
                .nth(1)
                .unwrap()
                .starts_with("RAW elapsed_ms="));
        }

        let (closed, closed_requests) = daemon_session(args, Reader::Closed, Stdio::piped()).await;
        assert_delivery_error(&closed);
        assert_eq!(closed_requests, requests);
    }
}

#[tokio::test]
async fn raw_metadata_cannot_be_dropped_silently() {
    let (output, requests) = daemon_session(
        &["raw", "--op", "fixture.raw"],
        Reader::Connected,
        closed_pipe(),
    )
    .await;
    assert_exit(&output, 1);
    assert_eq!(requests.len(), 1);
    assert_eq!(output.stdout, RAW_REPLY);
}

use super::{result, FrameType, Rig, Step};
use broca_test_support::{wait_for, wait_until, EVENT_HANG_GUARD};
use rusqlite::{params, Connection, OpenFlags};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, fmt::Write, fs, path::Path};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};

type Samples = BTreeMap<String, Vec<u8>>;

const MODEL: &str = "gpt-4.1-mini";
const CREDENTIAL_ID: &str = "apikey:openai:run-reference-sample";
const VAULT_ID: &str = "vault-run-reference-sample";

struct Case<'a> {
    label: &'a str,
    channel: u16,
    session: &'a str,
    system: bool,
    terminal: &'a str,
    replies: &'a [bool],
}

async fn capture(rig: &mut Rig, case: &Case<'_>, mut send: Value, samples: &mut Samples) {
    send["send_id"] = json!(case.label);
    send["model"] = json!({"provider":"openai", "model":MODEL});
    let response = rig
        .request(
            case.channel,
            json!({"method":"session.send", "params":send}),
        )
        .await;
    assert_eq!(response.header.ty, FrameType::Response, "{response:?}");
    let sent = result(&response);
    assert_eq!(sent["state"], "active", "{sent}");
    let run_id = sent["run_id"].as_str().unwrap();
    wait_for(
        "sample's session to become idle",
        async {
            loop {
                let frame = rig
                    .request(case.channel, json!({"method":"run.status", "params":{}}))
                    .await;
                if result(&frame)["state"] == "idle" {
                    break;
                }
            }
        },
        || format!("run {run_id} did not finish"),
    )
    .await;

    let read = rig
        .request(
            case.channel,
            json!({"method":"session.read", "params":{
                "from_ordinal":1, "limit":500, "include_display_facts":true
            }}),
        )
        .await;
    assert_eq!(read.header.ty, FrameType::Response, "{read:?}");
    let page = result(&read);
    let entries: Vec<_> = page["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|entry| entry["run"]["run_id"] == run_id)
        .collect();
    let start = entries
        .iter()
        .find(|entry| entry["message"]["role"] != "system")
        .unwrap();
    let start_mid = start["mid"].as_str().expect("the first input has a mid");
    let system = case.system.then(|| {
        assert_eq!(entries[0]["message"]["role"], "system");
        &entries[0]["mid"]
    });
    let mut assistants = entries
        .iter()
        .filter(|entry| entry["message"]["role"] == "assistant");

    let db = rig.dir.join("store.db");
    let (started, ended, attempts) =
        wait_until("run reference sample outbox and export facts", || async {
            let rows = read_facts(&db, run_id);
            if rows.len() != case.replies.len() {
                return Err(format!(
                    "expected {} attempts for {run_id}, got {rows:?}",
                    case.replies.len()
                ));
            }
            let events = read_events(&db, run_id);
            let [started, ended] = events.try_into().map_err(|other: Vec<Vec<u8>>| {
                format!(
                    "expected two lifecycle bodies for {run_id}, got {}",
                    other.len()
                )
            })?;
            Ok((started, ended, rows))
        })
        .await;
    let started_body: Value = serde_json::from_slice(&started).unwrap();
    assert!(started.len() < 512);
    assert_eq!(started_body["run_id"], run_id);
    if case.label == "long-session" {
        assert!(started_body.get("session").is_none());
    } else {
        assert_eq!(started_body["session"], case.session);
    }
    assert_eq!(started_body["start_mid"], start_mid);
    assert_eq!(started_body.get("system_mid"), system);
    let ended_body: Value = serde_json::from_slice(&ended).unwrap();
    assert_eq!(ended_body["run_id"], run_id);
    assert_eq!(ended_body["terminal"], case.terminal);
    for (row, &has_reply) in attempts.iter().zip(case.replies) {
        let fact: Value = serde_json::from_str(row).unwrap();
        assert_eq!(fact["auth_selection"], CREDENTIAL_ID, "{fact}");
        assert_eq!(fact["resolved_credential_id"], VAULT_ID, "{fact}");
        assert_eq!(fact["charge_basis"], "metered_api", "{fact}");
        assert_eq!(
            fact["session"],
            json!({"harness":"broca","session":case.session})
        );
        if has_reply {
            let reply = assistants
                .next()
                .expect("a served attempt has a transcript entry");
            let mid = reply["mid"].as_str().expect("the stored reply has a mid");
            assert_eq!(fact["reply_mid"], mid, "{fact}");
        } else {
            assert!(fact.get("reply_mid").is_none(), "{fact}");
        }
    }
    assert!(
        assistants.next().is_none(),
        "some assistant entry had no serving attempt"
    );
    if case.label == "retry" {
        let refused: Value = serde_json::from_str(&attempts[0]).unwrap();
        let served: Value = serde_json::from_str(&attempts[1]).unwrap();
        assert_eq!(refused["outcome"], "http_error");
        assert_eq!(refused["http_status"], 503);
        assert_eq!(refused["step_id"], served["step_id"]);
        assert_ne!(refused["attempt_id"], served["attempt_id"]);
    }
    for (suffix, body) in [
        ("run.started.v1.json", started),
        ("run.ended.v1.json", ended),
        (
            "model_attempt.jsonl",
            (attempts.join("\n") + "\n").into_bytes(),
        ),
        ("session.read.reply.json", read.body),
    ] {
        samples.insert(format!("{}.{suffix}", case.label), body);
    }
}

fn read_facts(db: &Path, run_id: &str) -> Vec<String> {
    let db = Connection::open_with_flags(db, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    let mut query = db
        .prepare(
            "SELECT segment_json FROM export_facts WHERE run_id = ?1 \
        AND json_extract(segment_json,'$.kind') = 'model_attempt' ORDER BY export_seq",
        )
        .unwrap();
    query
        .query_map(params![run_id], |row| row.get(0))
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

fn read_events(db: &Path, run_id: &str) -> Vec<Vec<u8>> {
    let db = Connection::open_with_flags(db, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    let mut query = db
        .prepare("SELECT body FROM bus_event_outbox WHERE run_id = ?1 ORDER BY seq")
        .unwrap();
    query
        .query_map(params![run_id], |row| row.get(0))
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

#[tokio::test]
async fn run_reference_samples() {
    let mut rig = Rig::start_with_run_events().await;
    let _diagnostics = rig.failure_diagnostics();
    *rig.script.media_frozen.lock().unwrap() =
        Some(broca_provider::families::openai_chat_frozen_config(MODEL));
    *rig.script.auth_selection.lock().unwrap() = Some(broca_records::record::AuthSelection {
        billing_vault_facts: None,
        auth_method: None,
        credential_id: CREDENTIAL_ID.into(),
        account_ref: None,
        resolved_credential_id: Some(VAULT_ID.into()),
        vault_request: None,
        account_decision: None,
    });
    *rig.script.record_sample_attempts.lock().unwrap() = true;
    let mut samples = BTreeMap::new();

    rig.script.push(&[
        Step::Call("example-work"),
        Step::Text("The example tool finished."),
    ]);
    rig.bind_unscoped_session(8, "head:example").await;
    capture(
        &mut rig,
        &Case {
            label: "head-tool",
            channel: 8,
            session: "head:example",
            system: false,
            terminal: "completed",
            replies: &[true, true],
        },
        json!({"prompt":"Run the example tool.", "tools":[{
            "name":"work", "description":"Run an example tool", "input_schema":{"type":"object"}
        }]}),
        &mut samples,
    )
    .await;

    let long = "long-session-".repeat(34);
    for (label, channel, session, send) in [
        (
            "summary-first",
            9,
            "summary:example",
            json!({"system":"Summarize example chats.", "prompt":"Summarize the first example."}),
        ),
        (
            "summary-next",
            9,
            "summary:example",
            json!({"prompt":"Summarize the second example."}),
        ),
        (
            "idle-steer",
            10,
            "steer:example",
            json!({"prompt":"Start from this idle steer.", "delivery":"steer"}),
        ),
        (
            "long-session",
            11,
            long.as_str(),
            json!({"prompt":"A short message in a long-named chat."}),
        ),
    ] {
        if label != "summary-next" {
            rig.bind_unscoped_session(channel, session).await;
        }
        rig.script.push(&[Step::Text("Synthetic answer.")]);
        capture(
            &mut rig,
            &Case {
                label,
                channel,
                session,
                system: label == "summary-first",
                terminal: "completed",
                replies: &[true],
            },
            send,
            &mut samples,
        )
        .await;
    }

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    *rig.script.model_url.lock().unwrap() =
        Some(format!("http://{}", listener.local_addr().unwrap()));
    let provider = tokio::spawn(async move {
        respond(
            &listener,
            "503 Service Unavailable",
            "application/json",
            "{}",
            "Retry-After: 0\r\n",
        )
        .await;
        respond(&listener, "200 OK", "text/event-stream", concat!(
            "data: {\"id\":\"provider-reply\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"Synthetic answer after retry.\"},\"finish_reason\":\"stop\"}]}\n\n",
            "data: [DONE]\n\n",
        ), "").await;
        respond(
            &listener,
            "400 Bad Request",
            "application/json",
            r#"{"error":{"message":"Synthetic terminal error","type":"invalid_request_error"}}"#,
            "",
        )
        .await;
    });
    for (label, channel, terminal, replies) in [
        ("retry", 12, "completed", &[false, true][..]),
        ("no-reply", 13, "error", &[false][..]),
    ] {
        rig.bind_unscoped_session(channel, label).await;
        capture(
            &mut rig,
            &Case {
                label,
                channel,
                session: label,
                system: false,
                terminal,
                replies,
            },
            json!({"prompt":"Exercise the synthetic provider response."}),
            &mut samples,
        )
        .await;
    }
    wait_for("synthetic provider handles all requests", provider, || {
        "provider still waiting".into()
    })
    .await
    .unwrap();
    rig.finish().await;
    if std::env::var_os("BROCA_RECORD_RUN_REFERENCES").is_some() {
        write_samples(samples);
    }
}

async fn respond(
    listener: &TcpListener,
    status: &str,
    content_type: &str,
    body: &str,
    extra: &str,
) {
    let response = format!("HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\n{extra}Content-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
    let mut request = tokio::time::timeout(EVENT_HANG_GUARD, read_request(listener))
        .await
        .unwrap();
    request.write_all(response.as_bytes()).await.unwrap();
}

async fn read_request(listener: &TcpListener) -> TcpStream {
    let (mut stream, _) = listener.accept().await.unwrap();
    let mut request = Vec::new();
    let mut chunk = [0; 4096];
    let header_end = loop {
        let n = stream.read(&mut chunk).await.unwrap();
        assert_ne!(n, 0, "provider request closed before its headers");
        request.extend_from_slice(&chunk[..n]);
        if let Some(end) = request.windows(4).position(|bytes| bytes == b"\r\n\r\n") {
            break end + 4;
        }
    };
    let length: usize = std::str::from_utf8(&request[..header_end])
        .unwrap()
        .lines()
        .filter_map(|line| line.split_once(':'))
        .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
        .unwrap()
        .1
        .trim()
        .parse()
        .unwrap();
    while request.len() < header_end + length {
        let n = stream.read(&mut chunk).await.unwrap();
        assert_ne!(n, 0, "provider request closed before its body");
        request.extend_from_slice(&chunk[..n]);
    }
    stream
}

fn write_samples(mut samples: Samples) {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/samples/run-references-v1");
    samples.insert("README.md".into(), fs::read(dir.join("README.md")).unwrap());
    let mut sums = String::new();
    for (name, body) in samples {
        writeln!(sums, "{:x}  {name}", Sha256::digest(&body)).unwrap();
        if name != "README.md" {
            fs::write(dir.join(name), body).unwrap();
        }
    }
    fs::write(dir.join("SHA256SUMS"), sums).unwrap();
}

//! Records what readers see while a chat waits for a network, from the in-process module's serve
//! connection. The real provider transport waits; whether there is a network is the test's to say.
#![cfg(all(debug_assertions, feature = "test-clock"))]

mod delivery_rig;

use broca_provider::transport::ProviderHttpClient;
use delivery_rig::{result, Rig};
use regex::Regex;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use subc_protocol::{Frame, FrameType};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

const START: u64 = 1_800_000_000_000;
const RUN: &str = "sample-offline-run";
const ANSWER: &str = concat!(
    "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n",
    "data: {\"id\":\"sample\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"done\"},\"finish_reason\":\"stop\"}]}\n\n",
    "data: [DONE]\n\n",
);

fn folder() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/samples/broca-no-network-wait-v1")
}

fn updating() -> bool {
    std::env::var_os("BROCA_UPDATE_GOLDEN").is_some()
}

fn capture(name: &str, text: &str) {
    let path = folder().join(name);
    if updating() {
        std::fs::write(&path, text).unwrap();
    }
    assert_eq!(text, std::fs::read_to_string(path).unwrap(), "{name}");
}

/// Fixes what differs from run to run: ids, the cursor's digest and every reading of the clock.
/// The order and every other byte stay as they were sent.
fn fixed(frame: &Frame, run: &str, head: &Value) -> String {
    let incarnation = head["incarnation"].as_str().unwrap();
    let mut text = delivery_rig::normalize_cursor_digests(&frame.body, incarnation)
        .replace("@CURSOR_DIGEST@", "0000000000000000")
        .replace(run, RUN);
    for id in ["lineage_id", "incarnation"] {
        if let Some(id) = head[id].as_str() {
            text = text.replace(id, "00000000000000000000000000000001");
        }
    }
    let version = Regex::new(r#""history_version":\d+"#).unwrap();
    let text = version.replace_all(&text, r#""history_version":1"#);
    let time = Regex::new(r#"("[a-z_]+":)1[6-9]\d{11}\b"#).unwrap();
    time.replace_all(&text, format!("${{1}}{START}"))
        .into_owned()
}

/// The next frame of the subscription `corr` whose display event is of this `kind`.
async fn display(rig: &mut Rig, corr: u64, kind: &str) -> (Frame, Value) {
    loop {
        let frame = rig.reply_to(corr).await;
        assert_eq!(frame.header.ty, FrameType::StreamData);
        let mut body: Value = serde_json::from_slice(&frame.body).unwrap();
        if body["event"]["type"] == kind {
            return (frame, body["event"].take());
        }
    }
}

#[tokio::test]
async fn no_network_wait_reader_samples() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let network_is_back = Arc::new(AtomicBool::new(false));
    let mut rig = Rig::start("no-network-wait").await;
    std::fs::write(
        rig.dir.join("test-clock"),
        json!({"now_ms": START}).to_string(),
    )
    .unwrap();
    rig.enable_retention();
    *rig.script.model_url.lock().unwrap() =
        Some(format!("http://model.example:{}", address.port()));
    *rig.script.model_client.lock().unwrap() = Some(ProviderHttpClient::in_an_outage(
        network_is_back.clone(),
        address,
    ));

    // The step starts only once the subscription can show its wait.
    rig.script.hold_model(true);
    let sent = rig.send("offline", "synthetic question", None).await;
    let run = result(&sent)["run_id"].as_str().unwrap().to_owned();
    rig.wait_entered().await;
    rig.bind(8).await;
    let stream = rig.subscribe_open(8, json!({})).await;
    display(&mut rig, stream, "display_reset").await;
    rig.script.hold_model(false);

    let (begins, begun) = display(&mut rig, stream, "run_status").await;
    let status = rig
        .request(7, json!({"method":"run.status","params":{"run_id":run}}))
        .await;
    let head = rig
        .request(7, json!({"method":"session.head","params":{}}))
        .await;
    let (status_body, head_body) = (result(&status), result(&head));
    let awaits = &begun["awaits"];
    let since_ms = &awaits["since_ms"];
    assert!(since_ms.is_u64(), "{begun}");
    assert_eq!(
        *awaits,
        json!({
            "party": "runner", "reason": "no_network", "since_ms": since_ms,
            "message": {"text": "Waiting for the network.", "from": "runner"},
        })
    );
    assert_eq!(status_body["state"], "active");
    assert_eq!(status_body["awaits"], *awaits);
    assert_eq!(head_body["last_run_state"]["run_id"], run);
    assert_eq!(head_body["last_run_state"]["awaits"], *awaits);

    network_is_back.store(true, Ordering::SeqCst);
    // To the transport's next look for a network.
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(16)).await;
    tokio::time::resume();
    let (ends, ended) = display(&mut rig, stream, "run_status").await;
    assert!(ended.get("awaits").is_none(), "{ended}");

    // The request goes out after the wait, and the run ends as usual.
    let accepted = tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, listener.accept());
    let (mut socket, _) = accepted.await.expect("the request goes out").unwrap();
    let mut start = [0; 5];
    socket.read_exact(&mut start).await.unwrap();
    assert_eq!(&start, b"POST ");
    socket.write_all(ANSWER.as_bytes()).await.unwrap();
    let (mut rest, mut answered) = socket.into_split();
    let reads =
        tokio::spawn(async move { tokio::io::copy(&mut rest, &mut tokio::io::sink()).await });
    answered.shutdown().await.unwrap();
    rig.wait_for_finished(1).await;
    let _ = reads.await.unwrap();
    rig.finish().await;

    if updating() {
        std::fs::create_dir_all(folder()).unwrap();
    }
    for (name, frame) in [
        ("wait-begins.subscribe_frame.json", &begins),
        ("waiting.run_status.json", &status),
        ("waiting.session_head.json", &head),
        ("wait-ends.subscribe_frame.json", &ends),
    ] {
        capture(name, &fixed(frame, &run, &head_body));
    }
    let mut names: Vec<_> = std::fs::read_dir(folder())
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .filter(|name| name != "SHA256SUMS")
        .collect();
    names.sort();
    assert_eq!(names.len(), 5, "the four samples and the README: {names:?}");
    let sums: String = names
        .iter()
        .map(|name| {
            let bytes = std::fs::read(folder().join(name)).unwrap();
            format!("{:x}  {name}\n", Sha256::digest(bytes))
        })
        .collect();
    capture("SHA256SUMS", &sums);
}

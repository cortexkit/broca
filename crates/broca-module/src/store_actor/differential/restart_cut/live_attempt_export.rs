use super::*;
use broca_protocol::ModelHandle;
use broca_provider::families::anthropic_frozen_config;
use broca_provider::wire::{AuthHandle, RefusalFallbackConfig};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

#[path = "stopped_usage_tests.rs"]
mod stopped_usage_tests;

const SOURCE: &str = "claude-sonnet-4-6";
const FALLBACK: &str = "claude-haiku-4-5";

fn provider(url: &str) -> Box<dyn broca_core::Provider> {
    let mut source = anthropic_frozen_config(SOURCE);
    source.base_url = Some(url.into());
    let mut fallback = anthropic_frozen_config(FALLBACK);
    fallback.base_url = Some(url.into());
    source.refusal_fallback = Some(Box::new(RefusalFallbackConfig {
        model: ModelHandle::new("anthropic", FALLBACK),
        context_limit: None,
        frozen: fallback,
    }));
    broca_provider::live_provider(source, AuthHandle::None).unwrap()
}

async fn request_socket(listener: &TcpListener) -> TcpStream {
    let (mut socket, _) = listener.accept().await.unwrap();
    let mut request = Vec::new();
    let mut chunk = [0; 4096];
    let header_end = loop {
        let n = socket.read(&mut chunk).await.unwrap();
        assert_ne!(n, 0, "client closed before the request headers");
        request.extend_from_slice(&chunk[..n]);
        if let Some(end) = request.windows(4).position(|bytes| bytes == b"\r\n\r\n") {
            break end + 4;
        }
    };
    let headers = std::str::from_utf8(&request[..header_end]).unwrap();
    let length: usize = headers
        .lines()
        .find_map(|line| {
            let (key, value) = line.split_once(':')?;
            if key.eq_ignore_ascii_case("content-length") {
                Some(value.trim().parse().unwrap())
            } else {
                None
            }
        })
        .unwrap();
    while request.len() < header_end + length {
        let n = socket.read(&mut chunk).await.unwrap();
        assert_ne!(n, 0, "client closed before the request body");
        request.extend_from_slice(&chunk[..n]);
    }
    socket
}

fn sse(events: &[Value]) -> String {
    events
        .iter()
        .map(|event| {
            format!(
                "event: {}\ndata: {event}\n\n",
                event["type"].as_str().unwrap()
            )
        })
        .collect()
}

fn start(id: &str, model: &str) -> Value {
    serde_json::json!({"type":"message_start", "message":{"id":id,"model":model,"role":"assistant","content":[],"usage":{"input_tokens":20,"output_tokens":0}}})
}

fn done(reason: &str) -> [Value; 2] {
    [
        serde_json::json!({"type":"message_delta","delta":{"stop_reason":reason},"usage":{"output_tokens":3}}),
        serde_json::json!({"type":"message_stop"}),
    ]
}

async fn respond(listener: &TcpListener, body: &str) {
    let mut socket = request_socket(listener).await;
    let response = format!("HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
    socket.write_all(response.as_bytes()).await.unwrap();
}

#[tokio::test]
async fn live_provider_attempts_cover_every_share_through_retry_refusal_fallback_and_cut() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let (cut_started, cut_seen) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        let mut failure = request_socket(&listener).await;
        failure.write_all(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await.unwrap();
        drop(failure);
        let mut first = vec![
            start("synthetic-tool", SOURCE),
            serde_json::json!({"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"toolu_synthetic","name":"read","input":{}}}),
            serde_json::json!({"type":"content_block_stop","index":0}),
        ];
        first.extend(done("tool_use"));
        respond(&listener, &sse(&first)).await;
        let mut cut = request_socket(&listener).await;
        cut.write_all(
            format!(
                "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n{}",
                sse(&[start("synthetic-cut", SOURCE)])
            )
            .as_bytes(),
        )
        .await
        .unwrap();
        cut_started.send(()).unwrap();
        // Keep the connection open without a terminal event until the run's seal cuts it.
        let mut byte = [0];
        let _ = cut.read(&mut byte).await;
        let mut refusal = vec![start("synthetic-refusal", SOURCE)];
        refusal.extend(done("refusal"));
        respond(&listener, &sse(&refusal)).await;
        let mut fallback = vec![
            start("synthetic-answer", FALLBACK),
            serde_json::json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":"synthetic response"}}),
            serde_json::json!({"type":"content_block_stop","index":0}),
        ];
        fallback.extend(done("end_turn"));
        respond(&listener, &sse(&fallback)).await;
    });
    let unused_scripted_provider = || Cutting::new(0, Vec::new(), Vec::new());
    let original = Rig::at_with_provider(
        scratch_dir(),
        BindIdentity::new(
            "/synthetic/live-provider",
            "synthetic-harness",
            "synthetic-session",
        ),
        unused_scripted_provider(),
        None,
        Some(provider(&url)),
    )
    .await;
    let mut request = request("synthetic request");
    request.model = ModelHandle::new("anthropic", SOURCE);
    assert!(matches!(
        original.send(request).await,
        SendOutcome::Active { .. }
    ));
    broca_test_support::wait_for("the live model step to begin streaming", cut_seen, || {
        "no stream".into()
    })
    .await
    .unwrap();
    wait_for_attempt_rows(&original, 2).await;
    original.stop().await;
    assert!(attempts(&original)
        .await
        .iter()
        .any(|(_, attempt)| attempt.outcome == "sealed_in_flight"));
    let restarted = Rig::at_with_provider(
        original.snapshot_dir(true),
        original.key.clone(),
        unused_scripted_provider(),
        None,
        Some(provider(&url)),
    )
    .await;
    restarted.recover().await;
    restarted.ended().await;
    broca_test_support::wait_for(
        "the scripted live transport to send its fallback",
        server,
        || "server is still waiting for a request".into(),
    )
    .await
    .unwrap();
    let facts = attempt_facts(&restarted);
    assert_eq!(facts.len(), 5);
    assert_eq!(facts[0].outcome, "http_error");
    let mids = assistant_mids(&restarted).await;
    assert_eq!(mids.len(), 2);
    assert_eq!(facts[0].reply_mid, None);
    assert_eq!(facts[1].reply_mid.as_deref(), Some(mids[0].as_str()));
    assert_eq!(facts[2].reply_mid, None);
    assert_eq!(facts[3].reply_mid, None);
    assert_eq!(facts[4].reply_mid.as_deref(), Some(mids[1].as_str()));
    assert!(facts.iter().any(|fact| fact.outcome == "sealed_in_flight"));
    assert!(facts
        .iter()
        .any(|fact| fact.model == FALLBACK && fact.usage_by_model.is_some()));
    assert_run_end_bytes(&restarted, &export_rows(&restarted)).await;
    restarted.stop().await;
}

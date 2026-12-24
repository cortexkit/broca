use std::{sync::Arc, time::Duration};

use broca_core::OutputEvent;
use broca_protocol::{ControlUnit, DisplayEvent, RunId};
use broca_provider::{
    families::{openai_chat_frozen_config, OpenAiChat},
    wire::AuthHandle,
    LiveProvider,
};
use futures::FutureExt;
use serde_json::json;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    sync::mpsc,
};

use super::{
    actor_read, display_status, retry_actor, sample_retry_display, sample_retry_status,
    subscribe_actor,
};
use crate::{
    actor::SendKey,
    executor::{RunExecutor, StoreRunEnd, StoreRunJob},
    fanout::Delivery,
    store_actor::tests,
    store_reads::StoreReadRequest,
};

struct RealTransport {
    runner: tests::LoopExecutor,
    provider: LiveProvider<OpenAiChat>,
}

#[async_trait::async_trait]
impl RunExecutor for RealTransport {
    async fn execute_on_store(
        &self,
        job: StoreRunJob,
        out: mpsc::Sender<OutputEvent>,
    ) -> StoreRunEnd {
        self.runner
            .execute_with_provider(job, out, &self.provider, None)
            .await
    }
}

pub(super) async fn request(listener: &TcpListener) -> TcpStream {
    let (mut socket, _) = listener.accept().await.unwrap();
    let mut request = BufReader::new(&mut socket);
    let mut line = String::new();
    request.read_line(&mut line).await.unwrap();
    assert!(line.starts_with("POST "), "expected an HTTP POST: {line}");
    let mut content_length = None;
    loop {
        line.clear();
        assert_ne!(request.read_line(&mut line).await.unwrap(), 0);
        if line == "\r\n" {
            break;
        }
        if let Some((name, value)) = line.split_once(':') {
            if name.eq_ignore_ascii_case("content-length") {
                content_length = Some(value.trim().parse::<usize>().unwrap());
            }
        }
    }
    request
        .read_exact(&mut vec![0; content_length.unwrap()])
        .await
        .unwrap();
    socket
}

pub(super) async fn reply(mut socket: TcpStream, status: &str, headers: &str, body: &str) {
    let response = format!(
        "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n{headers}\r\n{body}",
        body.len()
    );
    socket.write_all(response.as_bytes()).await.unwrap();
}

async fn capture(name: &str, status_line: &str, reason: &str, delay_ms: u64) {
    const SUCCESS: &str = concat!(
        "data: {\"id\":\"synthetic\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"done\"},\"finish_reason\":null}]}\n\n",
        "data: {\"id\":\"synthetic\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n",
        "data: [DONE]\n\n",
    );

    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let mut frozen = openai_chat_frozen_config("gpt-test");
    frozen.base_url = Some(format!("http://{}", listener.local_addr().unwrap()));
    let executor = RealTransport {
        runner: tests::executor(Vec::new(), None),
        provider: LiveProvider::new(OpenAiChat, frozen, AuthHandle::None),
    };
    let (commands, served) = retry_actor(Arc::new(executor)).await;
    let mut submission = tests::request("hello");
    submission.model.provider_module_id = "openai".into();
    submission.model.model_id = "gpt-test".into();
    tests::send_with(&commands, "r1", submission, SendKey::Minted).await;

    let first = request(&listener).await;
    let mut events = subscribe_actor(&commands).await;
    let error = json!({"error": {"message": format!("Synthetic {name} response")}});
    reply(
        first,
        status_line,
        &format!("Content-Type: application/json\r\nRetry-After-Ms: {delay_ms}\r\n"),
        &error.to_string(),
    )
    .await;

    let started = display_status(&mut events).await;
    let DisplayEvent::RunStatus {
        awaits: Some(wait), ..
    } = &started
    else {
        panic!("{name}: expected the retry wait, got {started:?}");
    };
    assert_eq!(wait.next_ms, Some(wait.since_ms + delay_ms), "{name}");
    let status_request = || StoreReadRequest::RunStatus(RunId("r1".into()));
    let status = actor_read(&commands, status_request()).await;
    let head = actor_read(&commands, StoreReadRequest::Head).await;
    assert_eq!(status["state"], "active", "{name}");
    assert_eq!(status["awaits"], json!(wait), "{name}");
    assert_eq!(status["awaits"]["party"], "runner", "{name}");
    assert_eq!(status["awaits"]["reason"], reason, "{name}");
    assert_eq!(status["awaits"]["attempt"], 2, "{name}");
    assert_eq!(head["last_run_state"]["awaits"], status["awaits"], "{name}");
    sample_retry_status(name, &status, &head);
    sample_retry_display(&format!("{name}.subscribe.display.run_status"), &started, 4);

    assert!(listener.accept().now_or_never().is_none(), "{name}");
    tokio::time::advance(Duration::from_millis(delay_ms)).await;
    let cleared = display_status(&mut events).await;
    assert!(
        matches!(
            &cleared,
            DisplayEvent::RunStatus {
                awaits: None,
                reason: None,
                ..
            }
        ),
        "{name}: expected a cleared wait, got {cleared:?}"
    );
    assert!(actor_read(&commands, status_request())
        .await
        .get("awaits")
        .is_none());
    sample_retry_display(&format!("{name}.subscribe.display.cleared"), &cleared, 5);

    reply(
        request(&listener).await,
        "200 OK",
        "Content-Type: text/event-stream\r\n",
        SUCCESS,
    )
    .await;
    loop {
        if let Delivery::Control(event) = events.recv().await.unwrap() {
            if matches!(event.1, Some(ControlUnit::RunFinished { .. })) {
                break;
            }
        }
    }
    drop(commands);
    served.await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn capture_run_awaits_retry_reasons_from_http_transport() {
    if std::env::var_os("BROCA_RUN_AWAITS_SAMPLE_DIR").is_none() {
        return;
    }

    // Paused Tokio time would otherwise auto-advance while HTTP I/O is pending. A blocking
    // channel receive keeps time under the test's control and provides a wall-clock hang guard.
    let (release, hold) = std::sync::mpsc::channel::<()>();
    let mut clock_guard = tokio::task::spawn_blocking(move || {
        hold.recv_timeout(broca_test_support::EVENT_HANG_GUARD)
    });
    tokio::select! {
        biased;
        result = &mut clock_guard => panic!("retry capture exceeded the hang guard: {result:?}"),
        () = async {
            for (name, status, reason, delay_ms) in [
                ("rate-limited", "429 Too Many Requests", "rate_limited", 4_000),
                ("server-busy", "503 Service Unavailable", "server_busy", 4_000),
                ("provider-retry", "500 Internal Server Error", "provider_retry", 4_000),
                ("short-wait", "500 Internal Server Error", "provider_retry", 1_500),
            ] {
                capture(name, status, reason, delay_ms).await;
            }
        } => {}
    }
    release.send(()).unwrap();
    clock_guard.await.unwrap().unwrap();
}

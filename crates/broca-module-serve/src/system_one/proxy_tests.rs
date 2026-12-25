//! The three decision-model clients on a computer that has a proxy. The scenario runs in a process
//! of its own that sets the proxy variables itself, so the settings of the computer that runs the
//! tests never count.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use super::credential::NoCredential;
use super::openai_decisions::{OpenAiDecisions, MODEL};
use super::typesafe::TypeSafe;
use super::workers_ai::{WorkersAi, CLEF_MODEL_PATH};
use super::{ClassifierProvider, ProviderReply};

const CHILD: &str = "BROCA_SERVE_PROXY_TEST";

/// A proxy that keeps the first line of each request and answers all of them with this status.
async fn proxy(status: &'static str) -> (u16, Arc<Mutex<Vec<String>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&requests);
    tokio::spawn(async move {
        while let Ok((mut client, _)) = listener.accept().await {
            let mut head = Vec::new();
            while !head.ends_with(b"\r\n\r\n") {
                head.push(client.read_u8().await.unwrap());
            }
            let head = String::from_utf8(head).unwrap();
            seen.lock()
                .unwrap()
                .push(head.lines().next().unwrap().to_owned());
            let answer =
                format!("HTTP/1.1 {status}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
            let _ = client.write_all(answer.as_bytes()).await;
            // A request body that is still unread would make the close a reset.
            let _ = client.shutdown().await;
            let _ = client.read_to_end(&mut Vec::new()).await;
        }
    });
    (port, requests)
}

fn set_proxy(port: u16) {
    for variable in ["HTTPS_PROXY", "HTTP_PROXY"] {
        std::env::set_var(variable, format!("http://name:pass-word@127.0.0.1:{port}"));
    }
}

/// Each client for this host, whose name leads nowhere, with a request it accepts.
fn clients(scheme: &str) -> Vec<(Arc<dyn ClassifierProvider>, String)> {
    let base = format!("{scheme}://decisions.example/v1");
    let (base, limit) = (Some(base.as_str()), Duration::from_secs(30));
    let decision = serde_json::json!({"model": MODEL, "state": "evidence",
        "questions": {"q": {"type": "noul", "instructions": "Is it true?"}}});
    vec![
        (
            Arc::new(TypeSafe::new(base, Arc::new(NoCredential), limit).unwrap()),
            "{}".to_owned(),
        ),
        (
            Arc::new(OpenAiDecisions::new(base, Arc::new(NoCredential), limit).unwrap()),
            decision.to_string(),
        ),
        (
            Arc::new(WorkersAi::new(base, CLEF_MODEL_PATH, Arc::new(NoCredential), limit).unwrap()),
            "{}".to_owned(),
        ),
    ]
}

#[tokio::test]
async fn proxy_child() {
    if std::env::var_os(CHILD).is_none() {
        return;
    }
    let (port, requests) = proxy("200 OK").await;
    set_proxy(port);
    for (client, request) in clients("http") {
        let _ = client.call(request).await;
        let seen = std::mem::take(&mut *requests.lock().unwrap());
        assert_eq!(seen.len(), 1, "{seen:?}");
        assert!(
            seen[0].starts_with("POST http://decisions.example/v1/"),
            "{seen:?}"
        );
    }

    // A proxy that says no is named. Nothing reached the provider.
    let (port, requests) = proxy("403 Forbidden").await;
    set_proxy(port);
    let expected = format!("The proxy 127.0.0.1:{port} that is set on this computer refuses connections to decisions.example, or can't reach it itself.");
    for (client, request) in clients("https") {
        let ProviderReply::Unconnected(message) = client.call(request).await else {
            panic!("the proxy opens no connection");
        };
        assert!(message.starts_with(&expected), "{message}");
        assert!(!message.contains("pass-word"), "{message}");
    }
    assert_eq!(
        *requests.lock().unwrap(),
        ["CONNECT decisions.example:443 HTTP/1.1"; 3]
    );

    // An address with a typing error is no reason to connect directly. A direct connection would
    // fail too, but its text wouldn't blame the setting.
    for variable in ["HTTPS_PROXY", "HTTP_PROXY"] {
        std::env::set_var(variable, "http://name:pass-word@203.0.113.999:8080");
    }
    for (client, request) in clients("https") {
        let ProviderReply::Unconnected(message) = client.call(request).await else {
            panic!("there is no proxy to connect to");
        };
        assert!(
            message.starts_with("The proxy that is set on this computer can't be used: "),
            "{message}"
        );
        assert!(!message.contains("pass-word"), "{message}");
    }
}

#[test]
fn decision_models_go_through_the_proxy_and_name_one_that_refuses() {
    let mut child = std::process::Command::new(std::env::current_exe().unwrap());
    for proxy in ["http_proxy", "https_proxy", "all_proxy", "no_proxy"] {
        child
            .env_remove(proxy)
            .env_remove(proxy.to_ascii_uppercase());
    }
    let output = child
        .args(["--exact", "system_one::proxy_tests::proxy_child"])
        .args(["--nocapture", "--test-threads=1"])
        .env(CHILD, "1")
        .output()
        .unwrap();
    let text = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && text.contains("1 passed"),
        "{text}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

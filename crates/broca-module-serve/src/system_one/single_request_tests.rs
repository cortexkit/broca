//! Each decision provider's sender hands one request over per call: a dropped connection brings
//! no second one, and neither does a redirect.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use super::credential::NoCredential;
use super::openai_decisions::OpenAiDecisions;
use super::typesafe::TypeSafe;
use super::workers_ai::{WorkersAi, CLEF_MODEL_PATH};
use super::*;

/// Answers every request with `reply`, or closes the connection unanswered when it is empty.
async fn server(reply: String) -> (String, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let requests = Arc::new(AtomicUsize::new(0));
    let seen = requests.clone();
    tokio::spawn(async move {
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            let mut chunk = [0u8; 4096];
            // Every body sent here is one JSON object, so it ends where its braces close.
            while !request.ends_with(b"}") {
                let read = stream.read(&mut chunk).await.unwrap();
                assert_ne!(read, 0, "the request was cut");
                request.extend_from_slice(&chunk[..read]);
            }
            seen.fetch_add(1, Ordering::SeqCst);
            stream.write_all(reply.as_bytes()).await.unwrap();
        }
    });
    (base, requests)
}

#[tokio::test]
async fn a_sender_repeats_no_request_and_follows_no_redirect() {
    const BODY: &str =
        r#"{"model":"m","state":"s","questions":{"q":{"type":"noul","instructions":"i"}}}"#;
    for sender in ["typesafe", "openai", "workers-ai"] {
        for redirect in [false, true] {
            let (target, followed) = server(String::new()).await;
            let (base, requests) = server(if redirect {
                format!(
                    "HTTP/1.1 307 Moved\r\nLocation: {target}/\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                )
            } else {
                String::new()
            })
            .await;
            let (base, credential) = (Some(base.as_str()), Arc::new(NoCredential));
            let limit = Duration::from_secs(10);
            let provider: Arc<dyn ClassifierProvider> = match sender {
                "typesafe" => Arc::new(TypeSafe::new(base, credential, limit).unwrap()),
                "openai" => Arc::new(OpenAiDecisions::new(base, credential, limit).unwrap()),
                _ => Arc::new(WorkersAi::new(base, CLEF_MODEL_PATH, credential, limit).unwrap()),
            };
            provider.call(BODY.into()).await;
            assert_eq!(
                requests.load(Ordering::SeqCst),
                1,
                "{sender}, redirect {redirect}"
            );
            assert_eq!(followed.load(Ordering::SeqCst), 0, "{sender}");
        }
    }
}

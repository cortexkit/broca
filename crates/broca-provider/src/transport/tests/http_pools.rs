//! The connection pools of the provider client.

use crate::transport::build_provider_http_client;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

/// The computer slept with an idle connection open. The next request takes a new one, as the
/// provider has given up the old one by then.
#[tokio::test]
async fn a_request_after_a_sleep_takes_a_new_connection() {
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
        .await
        .unwrap();
    let url = format!("http://{}/", listener.local_addr().unwrap());
    let connections = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&connections);
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            counted.fetch_add(1, Ordering::SeqCst);
            tokio::spawn(async move {
                let mut request = Vec::new();
                while stream
                    .read_buf(&mut request)
                    .await
                    .is_ok_and(|read| read > 0)
                {
                    if request.ends_with(b"\r\n\r\n") {
                        request.clear();
                        let answer = b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\n\r\nok";
                        stream.write_all(answer).await.unwrap();
                    }
                }
            });
        }
    });
    for (decoding, journaled) in [(false, false), (true, false), (false, true), (true, true)] {
        connections.store(0, Ordering::SeqCst);
        let client = build_provider_http_client();
        let ask = || async {
            let request = client.for_model_host(decoding, journaled).get(&url);
            let answer = request.send().await.unwrap();
            assert_eq!(answer.text().await.unwrap(), "ok");
        };
        ask().await;
        ask().await;
        assert_eq!(
            connections.load(Ordering::SeqCst),
            1,
            "it is kept while awake"
        );
        broca_core::clock::pretend_sleep(Duration::from_secs(8 * 60 * 60));
        ask().await;
        ask().await;
        assert_eq!(connections.load(Ordering::SeqCst), 2);
    }
}

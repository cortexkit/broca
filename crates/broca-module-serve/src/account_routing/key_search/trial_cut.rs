use std::future::{pending, poll_fn, Future};
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::Poll;

pub(super) async fn after_enqueue<F: Future>(started: &AtomicBool, reply: F) -> F::Output {
    let Some(marker) = std::env::var_os("BROCA_TEST_HOOKS_KEY_SEARCH_ROUTING_CUT_V1") else {
        return reply.await;
    };
    let mut reply = std::pin::pin!(reply);
    let result = poll_fn(|cx| {
        let result = reply.as_mut().poll(cx);
        if started.load(Ordering::Acquire) {
            // The transport queued the exact stored request. Leave the answer unconsumed.
            Poll::Ready(None)
        } else {
            result.map(Some)
        }
    })
    .await;
    if let Some(result) = result {
        return result;
    }
    std::fs::write(marker, b"other-key request queued\n").expect("write the Routing cut marker");
    pending().await
}

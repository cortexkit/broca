//! What an open can and can't wait for once its time counts as `phase=open`.

use std::future::Future;
use std::pin::pin;
use std::task::Poll;

use super::*;

/// How often `work` was polled until it was done.
async fn polls<T>(work: impl Future<Output = T>) -> (T, usize) {
    let mut work = pin!(work);
    let mut polls = 0;
    std::future::poll_fn(move |cx| {
        polls += 1;
        match work.as_mut().poll(cx) {
            Poll::Ready(output) => Poll::Ready((output, polls)),
            Poll::Pending => Poll::Pending,
        }
    })
    .await
}

/// `StoreRuntime::open_actor` starts the clock of `phase=open` at its first poll, and nothing in
/// an open suspends. So a slow open is one long poll: it waits inside a system call, for a lock or
/// for the processor, never for its turn on a thread.
#[tokio::test]
async fn an_open_is_one_poll() {
    for class in StorageClass::ALL {
        let root = state_root(&format!("open-polls-{class}"));
        let stored = key(&root, "stored");
        create_in(&root, class, &stored).await;
        let runtime = runtime(&root).await;
        let (_, registry) = module(&root, Arc::clone(&runtime));
        for (key, create) in [(stored, None), (key(&root, "new"), Some(class))] {
            let handle = registry.handle();
            let open = runtime.open_actor(&key, 1, handle, Box::new(()), create, None);
            let (opened, polls) = polls(open).await;
            opened.map_err(|error| format!("{error:?}")).unwrap();
            assert_eq!(polls, 1, "{class} create={create:?}");
        }
    }
}

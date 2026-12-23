//! What an open can and can't wait for once its time counts as `phase=open`.

use std::future::Future;
use std::pin::pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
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

/// A task that a computing worker wakes isn't polled until that worker's poll ends, though
/// another worker is idle: each worker keeps the last task it woke to itself.
#[test]
fn a_task_woken_by_a_computing_worker_waits_for_its_poll() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .build()
        .unwrap();
    let (wake, woken) = tokio::sync::oneshot::channel::<()>();
    let ran = Arc::new(AtomicBool::new(false));
    let (waiting, is_waiting) = mpsc::channel();
    let open = rt.spawn({
        let ran = Arc::clone(&ran);
        async move {
            let mut woken = pin!(woken);
            std::future::poll_fn(|cx| {
                let polled = woken.as_mut().poll(cx);
                // Only now does the sender have a task to wake.
                if polled.is_pending() {
                    let _ = waiting.send(());
                }
                polled
            })
            .await
            .unwrap();
            ran.store(true, Ordering::SeqCst);
        }
    });
    is_waiting.recv().unwrap();
    let (release, released) = mpsc::channel::<()>();
    let (computing, is_computing) = mpsc::channel();
    let seal = rt.spawn(async move {
        wake.send(()).unwrap();
        computing.send(()).unwrap();
        released.recv().unwrap();
    });
    is_computing.recv().unwrap();
    // The other worker takes and finishes new work, so it is awake and idle.
    for _ in 0..100 {
        rt.block_on(async { tokio::spawn(async {}).await.unwrap() });
    }
    let early = ran.load(Ordering::SeqCst);
    release.send(()).unwrap();
    rt.block_on(async {
        seal.await.unwrap();
        open.await.unwrap();
    });
    assert!(!early, "the idle worker took the woken task");
}

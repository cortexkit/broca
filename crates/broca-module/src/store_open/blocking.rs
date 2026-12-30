//! Lets the module's other work go on while a stored session waits for the disk.

use tokio::runtime::{Handle, RuntimeFlavor};

/// Runs `work`, a change to a stored session with its flushes and renames, on this thread, before
/// it returns (see [`broca_session_store::backend::BlockingSection`]). On a worker of a
/// multi-thread runtime, tokio first hands the worker's other tasks to another thread, so a disk
/// that holds up a flush holds up only the session that waits for it. Everywhere else `work` just
/// runs: a current-thread runtime has no other thread for its tasks, and tokio panics when asked
/// for one.
pub(crate) fn section(work: &mut dyn FnMut()) {
    let multi_thread = Handle::try_current()
        .is_ok_and(|runtime| matches!(runtime.runtime_flavor(), RuntimeFlavor::MultiThread));
    if multi_thread {
        tokio::task::block_in_place(work);
    } else {
        work();
    }
}

#[cfg(all(test, feature = "test-clock"))]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use broca_records::session_storage::StorageClass;
    use broca_session_store::backend::{
        before_next_log_sync_for_test, SessionAddr, SessionBackend as _,
    };
    use broca_session_store::codec::Id128;
    use broca_session_store::keys::DeploymentKey;
    use broca_test_support::EVENT_HANG_GUARD;

    use crate::store_open::StoreRuntime;

    struct NoRuns;

    #[async_trait::async_trait]
    impl crate::executor::RunExecutor for NoRuns {}

    /// The flush of one task's append waits until another task has run, and the runtime has a
    /// single worker for both.
    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn another_task_goes_on_while_a_sessions_flush_is_held_up() {
        let root = broca_test_support::scratch_root()
            .join(format!("store-blocking-section-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        let runtime = StoreRuntime::open(
            &root,
            DeploymentKey::new(1, &[7; 32]),
            Arc::new(NoRuns),
            Duration::from_millis(100),
        )
        .await
        .unwrap();
        let backend = runtime.backend(StorageClass::Ordinary);

        let (at_flush, flush_reached) = tokio::sync::oneshot::channel();
        let (release, released) = std::sync::mpsc::channel();
        before_next_log_sync_for_test(StorageClass::Ordinary.store_root(&root), move || {
            let _ = at_flush.send(());
            released
                .recv_timeout(EVENT_HANG_GUARD)
                .map_err(std::io::Error::other)
        });
        // The worker runs spawned tasks only. This function runs on the test's own thread.
        let other = tokio::spawn(async move {
            flush_reached.await.unwrap();
            release.send(()).unwrap();
        });
        let append = tokio::spawn(async move {
            let (addr, log) = (SessionAddr("0123456789abcdef".into()), Id128([1; 16]));
            backend.write_head(&addr, b"head", None, 1).await.unwrap();
            backend.create_log(&addr, &log, 1).await.unwrap();
            backend.append_log(&addr, &log, b"abc", 0, 1, true).await
        });
        let end = append.await.unwrap();
        assert_eq!(end.expect("the other task released the flush"), 3);
        other.await.unwrap();
        drop(runtime);
        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn a_current_thread_runtime_runs_the_section_in_place() {
        let mut runs = 0;
        super::section(&mut || runs += 1);
        assert_eq!(runs, 1);
    }
}

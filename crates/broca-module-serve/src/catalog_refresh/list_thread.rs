//! The one thread that turns catalog pages into the list and the list into the serving index.
//!
//! malloc keeps a separate heap for each of several threads. When every poll ran on whichever
//! runtime thread was free, the index and the rows of successive lists were spread over ever more
//! of those heaps, and resident memory grew from poll to poll even though the same amount was
//! live. On one thread, each list reuses the memory the last one left.

use std::sync::mpsc::{channel, sync_channel, Sender};

type Job = Box<dyn FnOnce() + Send>;

/// The queue of that thread, which starts with the value and ends when it is dropped and its last job is done.
pub(super) struct ListThread(Sender<Job>);

impl ListThread {
    pub(super) fn start() -> Self {
        let (jobs, queue) = channel::<Job>();
        broca_owner_only::thread::spawn_named("model-list", move || {
            for job in queue {
                job();
            }
        })
        .expect("the system can start one more thread");
        Self(jobs)
    }

    /// Runs `work` on the thread and waits for it. Blocking; call it where a thread may block. A
    /// panic in `work` continues here and leaves the thread running.
    pub(super) fn run<R: Send + 'static>(&self, work: impl FnOnce() -> R + Send + 'static) -> R {
        let (done, result) = sync_channel(1);
        let job = Box::new(move || {
            let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(work));
            let _ = done.send(outcome);
        });
        self.0
            .send(job)
            .expect("the thread runs while its queue is open");
        match result.recv().expect("every job sends its outcome") {
            Ok(value) => value,
            Err(panic) => std::panic::resume_unwind(panic),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_job_runs_on_the_same_thread_even_after_one_panics() {
        let thread = ListThread::start();
        let first = thread.run(|| std::thread::current().id());
        assert_ne!(first, std::thread::current().id());
        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            thread.run(|| panic!("a bad list"))
        }));
        assert_eq!(
            panicked.unwrap_err().downcast_ref::<&str>(),
            Some(&"a bad list")
        );
        assert_eq!(thread.run(|| std::thread::current().id()), first);
    }
}

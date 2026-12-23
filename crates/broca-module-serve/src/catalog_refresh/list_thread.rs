//! The one thread that turns catalog pages into the list and the list into the serving index.
//!
//! malloc keeps a separate heap for each of several threads. When every poll ran on whichever
//! runtime thread was free, the index and the rows of successive lists were spread over ever more
//! of those heaps, and resident memory grew from poll to poll even though the same amount was
//! live. On one thread, each list reuses the memory the last one left.
//!
//! A refresh has a time limit and its work here can't be interrupted, so a refresh can end first,
//! for example while an install waits for a slow disk. Its work then finishes by itself, and
//! whatever it had still waiting in the queue is dropped unrun, so it holds up nothing later.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{channel, sync_channel, Receiver, Sender};
use std::sync::{Arc, Mutex};

/// The queue of that thread, which starts with the value and ends when it is dropped and its last
/// job is done.
pub(super) struct ListThread {
    jobs: Sender<Arc<Ticket>>,
    /// How many jobs have begun, so a test can wait until one holds the thread.
    #[cfg(test)]
    pub(super) begun: Arc<std::sync::atomic::AtomicUsize>,
}

struct Ticket {
    /// Taken by the thread when the job begins, or by the caller when it leaves before that.
    work: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    caller_left: AtomicBool,
}

/// Work for [`ListThread::run`].
pub(super) struct Job<R> {
    ticket: Arc<Ticket>,
    result: Receiver<std::thread::Result<R>>,
}

/// Whoever wants a job's result. Dropping it takes back work that has not begun.
pub(super) struct Caller(Arc<Ticket>);

impl Drop for Caller {
    fn drop(&mut self) {
        self.0.caller_left.store(true, Ordering::Release);
        let unrun = self.0.work.lock().unwrap().take();
        drop(unrun);
    }
}

pub(super) fn job<R: Send + 'static>(
    work: impl FnOnce() -> R + Send + 'static,
) -> (Caller, Job<R>) {
    let (done, result) = sync_channel(1);
    let ticket = Arc::new(Ticket {
        work: Mutex::new(Some(Box::new(move || {
            let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(work));
            let _ = done.send(outcome);
        }))),
        caller_left: AtomicBool::new(false),
    });
    (Caller(ticket.clone()), Job { ticket, result })
}

impl ListThread {
    pub(super) fn start() -> Self {
        let (jobs, queue) = channel::<Arc<Ticket>>();
        #[cfg(test)]
        let begun = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        #[cfg(test)]
        let count = begun.clone();
        broca_owner_only::thread::spawn_named("model-list", move || {
            for ticket in queue {
                let work = ticket.work.lock().unwrap().take();
                if let Some(work) = work {
                    #[cfg(test)]
                    count.fetch_add(1, Ordering::Relaxed);
                    work();
                }
            }
        })
        .expect("the system can start one more thread");
        Self {
            jobs,
            #[cfg(test)]
            begun,
        }
    }

    /// Runs `job` on the thread and waits for it. Blocking; call it where a thread may block. A
    /// panic in the job continues here and leaves the thread running. `None` means that the
    /// caller left, so nobody wants the result.
    pub(super) fn run<R>(&self, job: Job<R>) -> Option<R> {
        self.jobs
            .send(job.ticket.clone())
            .expect("the thread runs while its queue is open");
        match job.result.recv() {
            Ok(Ok(value)) if job.ticket.caller_left.load(Ordering::Acquire) => {
                // The refresh gave its memory back when it ended, before this job let go of its
                // own.
                drop(value);
                crate::memory_relief::note_late_free();
                None
            }
            Ok(Ok(value)) => Some(value),
            Ok(Err(panic)) => std::panic::resume_unwind(panic),
            // The caller took the work back before it began.
            Err(_) => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_job_runs_on_the_same_thread_even_after_one_panics() {
        let thread = ListThread::start();
        let on_thread = || {
            let (_caller, job) = job(|| std::thread::current().id());
            thread.run(job).unwrap()
        };
        let first = on_thread();
        assert_ne!(first, std::thread::current().id());
        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let (_caller, job) = job(|| panic!("a bad list"));
            thread.run::<()>(job)
        }));
        assert_eq!(
            panicked.unwrap_err().downcast_ref::<&str>(),
            Some(&"a bad list")
        );
        assert_eq!(on_thread(), first);
    }

    /// A caller that leaves gets nothing from its job. Work that has begun runs to its end, and
    /// work still in the queue is dropped at once, with whatever it holds, and never runs.
    #[test]
    fn a_caller_that_leaves_takes_back_only_work_that_has_not_begun() {
        let thread = ListThread::start();
        let (begin, begun) = channel();
        let (finish, finished) = channel::<()>();
        let (running, first) = job(move || {
            begin.send(()).unwrap();
            finished.recv().unwrap();
            7
        });
        let page = Arc::new(());
        let held = page.clone();
        let (waiting, second) = job(move || drop(held));
        std::thread::scope(|scope| {
            let first = scope.spawn(|| thread.run(first));
            begun.recv().unwrap();
            let second = scope.spawn(|| thread.run(second));
            drop(waiting);
            assert_eq!(Arc::strong_count(&page), 1);
            assert_eq!(second.join().unwrap(), None);
            drop(running);
            finish.send(()).unwrap();
            assert_eq!(first.join().unwrap(), None);
        });
        let (_caller, last) = job(|| 8);
        assert_eq!(thread.run(last), Some(8));
        assert_eq!(thread.begun.load(Ordering::Relaxed), 2);
    }
}

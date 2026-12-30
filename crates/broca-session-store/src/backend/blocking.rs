//! Where the store's waits for the disk run.
//!
//! A flush or a rename usually takes well under a millisecond, but a busy disk or the operating
//! system can hold one up for seconds. The backend's methods are async and do that work on the
//! thread that polls them. A host that polls many tasks on few threads would stop all of them
//! with it, so it can supply a section that lets its other tasks go on while the thread waits.
//! This crate names no async runtime: without such a section the work simply runs in place.

use super::{BackendError, LocalBackend};

/// Runs the closure it is given once, on the calling thread, and returns when it is done. What
/// it adds is up to the host: such as telling its runtime that the thread will wait.
pub type BlockingSection = fn(&mut dyn FnMut());

pub(super) fn in_place(work: &mut dyn FnMut()) {
    work();
}

impl LocalBackend {
    /// Runs every change that waits for the disk inside `section`: a head commit, an append with
    /// a barrier, and the writing or deleting of a log, an object or a setup part, each with all
    /// its flushes and renames as one section. Reads and an append without a barrier stay
    /// outside it.
    pub fn with_blocking_section(mut self, section: BlockingSection) -> Self {
        self.blocking_section = section;
        self
    }

    /// Runs `work`, one change with all its flushes and renames, in the host's section. A
    /// section can cost a hand-over between threads, so a change enters it once.
    pub(super) fn blocking<T>(
        &self,
        work: impl FnOnce() -> Result<T, BackendError>,
    ) -> Result<T, BackendError> {
        let mut work = Some(work);
        let mut done = None;
        (self.blocking_section)(&mut || {
            if let Some(work) = work.take() {
                done = Some(work());
            }
        });
        done.expect("a blocking section runs its closure before it returns")
    }
}

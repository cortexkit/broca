use std::io;
use std::path::Path;

use cortexkit_restore::{
    answer::{Clock, MonotonicClock, ProgressStatus, PROGRESS_INTERVAL_MS},
    folder::{FolderError, Restored},
    What,
};

use super::{io_stopped, CheckError, CheckResult, UndoEvidence, DAMAGED};

type Hook<'a> = dyn FnMut(&ProgressStatus) -> io::Result<()> + Send + 'a;

/// A counter for a single attempt. The caller advances it only for positive
/// amounts of completed work, whether bytes or completed steps.
pub struct WorkProgress<'a, C = MonotonicClock> {
    hook: &'a mut Hook<'a>,
    clock: C,
    what: What,
    done: u64,
    emitted_at: Option<u64>,
    marker: Option<(&'a Path, Restored)>,
}

impl<'a> WorkProgress<'a> {
    pub fn new(what: impl Into<What>, hook: &'a mut Hook<'a>) -> Self {
        Self::with_clock(what, hook, MonotonicClock::new())
    }
}

impl<'a, C: Clock> WorkProgress<'a, C> {
    /// Place and Undo report only to the caller's hook.
    pub fn with_clock(what: impl Into<What>, hook: &'a mut Hook<'a>, clock: C) -> Self {
        Self {
            hook,
            clock,
            what: what.into(),
            done: 0,
            emitted_at: None,
            marker: None,
        }
    }

    /// After confirmation at first start, add progress to the owned marker set.
    pub fn first_start(
        undo: &'a UndoEvidence<'_, '_>,
        what: impl Into<What>,
        hook: &'a mut Hook<'a>,
        clock: C,
    ) -> CheckResult<Self> {
        let markers = undo.inspect_markers()?;
        if !markers.restored || markers.refused {
            return Err(DAMAGED);
        }
        let root = undo.state_root();
        let marker = Restored::take(root)
            .map_err(|error| match error {
                FolderError::Io { .. } => CheckError::NotFinished,
                _ => DAMAGED,
            })?
            .ok_or(DAMAGED)?;
        let mut progress = Self::with_clock(what, hook, clock);
        progress.marker = Some((root, marker));
        Ok(progress)
    }

    /// Advances the counter; zero does not even sample the clock. An error
    /// from either output ends the attempt without writing a refusal.
    pub fn advance(&mut self, completed: u64) -> CheckResult<()> {
        if completed == 0 {
            return Ok(());
        }
        self.done = self
            .done
            .checked_add(completed)
            .ok_or(CheckError::NotFinished)?;
        let now = self.clock.now_ms();
        if self
            .emitted_at
            .is_some_and(|then| now.saturating_sub(then) < PROGRESS_INTERVAL_MS)
        {
            return Ok(());
        }
        if let Some((root, marker)) = &self.marker {
            marker
                .write_progress(self.done, None, self.what.clone())
                .map_err(|_| CheckError::NotFinished)?;
            broca_session_store::durable::sync_dir(root).map_err(io_stopped)?;
        }
        (self.hook)(&ProgressStatus::new(self.done, None, self.what.clone()))
            .map_err(io_stopped)?;
        self.emitted_at = Some(now);
        Ok(())
    }
}

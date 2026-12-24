//! A queued send whose run routing refused because it is having a saved reset used (see
//! `broca_core::saved_reset_wait`). The send stays queued and its run is asked for again at
//! the time routing named.
//!
//! The wait is the actor's, not the executor's: until a run's start is durable the actor serves
//! no command, and a person must be able to take the message back meanwhile. Nothing is
//! recorded. After a restart the queue drains as always, asks, and waits again.

use super::*;
use broca_core::saved_reset_wait::{ask_again_at, refusal_asks_again_at, LATEST_MS};

/// The queued send that waits. It holds the queue only while it is still the send that would
/// start first: once it is taken back, expired or superseded, or an interrupt goes ahead of
/// it, the wait means nothing.
pub(super) struct SavedResetWait {
    submission: broca_protocol::SubmissionId,
    first_refused_ms: u64,
    /// When the send's run is asked for again.
    ask_again_ms: u64,
}

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    /// Keeps the queued send `submission`, whose run was refused with `error`, waiting for a
    /// saved reset. False when it must end with the refusal instead: any other refusal, one
    /// that names no time, or a wait that has lasted too long.
    pub(super) fn waits_for_saved_reset(
        &mut self,
        submission: &broca_protocol::SubmissionId,
        error: &broca_core::RunError,
    ) -> bool {
        let earlier = self
            .saved_reset_wait
            .take()
            .filter(|wait| wait.submission == *submission);
        let broca_core::RunError::AccountSelectionRefused(refusal) = error else {
            return false;
        };
        let Some(named_ms) = refusal
            .routing_detail
            .as_deref()
            .and_then(|detail| refusal_asks_again_at(&refusal.routing_code, detail))
        else {
            return false;
        };
        let now = (self.now_ms)();
        let first_refused_ms = earlier.map_or(now, |wait| wait.first_refused_ms);
        let Some(ask_again_ms) = ask_again_at(first_refused_ms, now, named_ms) else {
            return false;
        };
        tracing::info!(
            target: "broca.store_actor",
            session = %self.key.session,
            submission_id = %submission.0,
            ask_again_ms,
            waited_ms = now.saturating_sub(first_refused_ms),
            "a queued send waits while routing has a saved reset used",
        );
        self.saved_reset_wait = Some(SavedResetWait {
            submission: submission.clone(),
            first_refused_ms,
            ask_again_ms,
        });
        true
    }

    /// Whether the queue must not drain yet: `first`, the send that would start, waits for its
    /// time.
    pub(super) fn saved_reset_holds(&self, first: &str) -> bool {
        self.saved_reset_wait
            .as_ref()
            .is_some_and(|wait| wait.submission.0 == first && (self.now_ms)() < wait.ask_again_ms)
    }

    /// When the waiting send's run is asked for again; `None` while the module stops, which
    /// starts no run. The actor waits for this time only while it has no run.
    pub(super) fn saved_reset_deadline(&self) -> Option<u64> {
        self.saved_reset_wait
            .as_ref()
            .filter(|_| !self.stopping && !self.is_accepting_drain())
            .map(|wait| wait.ask_again_ms)
    }

    /// The waiting send's timer ran out. The drain asks for its run again, unless the clock was
    /// set back meanwhile.
    pub(super) async fn wake_saved_reset(&mut self) {
        self.drain().await;
        // The drain can fail to start anything, as when an earlier write failed and an expired
        // send's end can't be written any more.
        // The next try is put off, so a time already past doesn't wake the actor at once again.
        let now = (self.now_ms)();
        if let Some(wait) = self
            .saved_reset_wait
            .as_mut()
            .filter(|_| self.run.is_none())
        {
            if wait.ask_again_ms <= now {
                wait.ask_again_ms = now.saturating_add(LATEST_MS);
            }
        }
    }

    /// Ends a wait whose send no longer starts first, and starts what does. Taking a queued send
    /// back drains nothing by itself, so without this the sends behind it would stay queued
    /// until something else drained the queue.
    pub(super) async fn settle_saved_reset_wait(&mut self) {
        if let Some(active) = &self.run {
            if active.started {
                self.saved_reset_wait = None;
            }
            return;
        }
        let Some(wait) = &self.saved_reset_wait else {
            return;
        };
        // An order that can't be read back is the drain's to end.
        if !matches!(self.first_to_drain().await, Ok(Some(first)) if first == wait.submission.0) {
            self.saved_reset_wait = None;
            self.drain().await;
        }
    }
}

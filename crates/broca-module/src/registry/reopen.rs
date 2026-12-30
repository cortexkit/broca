//! Opens a session again after its actor closed on a failed write.
//!
//! A full disk ends the actor of every session that writes then. What such a session still owes
//! (a run that was going, sends it had accepted) is recovered when it is opened, and nothing else
//! opens it: its subscribers only wait on a stream that stays silent, and the start of the next
//! process can be weeks away.

use std::time::Duration;

use super::{LineageKey, LineageRegistry, OpenError, RegistryHandle};

/// How long after the failed write the session is opened first. This wait and the ones after it
/// count the time that the computer sleeps: what was wrong had that time to be put right.
const FIRST: Duration = Duration::from_secs(60);
/// The longest time between two attempts while the session can't be opened.
const LONGEST: Duration = Duration::from_secs(10 * 60);

impl RegistryHandle {
    /// Opens the session after a while, and again until it opens. An open session that meets
    /// another failed write closes and comes here again. Whatever may pass is waited for
    /// ([`may_open_later`]).
    pub(crate) fn reopen_after_failed_write(&self, key: &LineageKey) {
        #[cfg(test)]
        self.inner
            .reopens
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let inner = std::sync::Arc::downgrade(&self.inner);
        let stopping = self.stopping_signal();
        let key = key.clone();
        #[cfg(test)]
        let mut wait = self.inner.reopen_after.get().copied().unwrap_or(FIRST);
        #[cfg(not(test))]
        let mut wait = FIRST;
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    _ = stopping.cancelled() => return,
                    _ = broca_core::clock::sleep(wait) => {}
                }
                let Some(inner) = inner.upgrade() else { return };
                let registry = LineageRegistry { inner };
                match Box::pin(registry.actor_for_mode(&key, None, None, true, None)).await {
                    Err(error) if may_open_later(&error) => wait = (wait * 2).min(LONGEST),
                    _ => return,
                }
            }
        });
    }
}

/// Whether a session that couldn't be opened with `error` may open later by itself. A repair can
/// take longer than an open waits for it, as when many sessions need one at once, and the
/// deployment key that the stored sessions are encrypted with can still have to load. A session
/// that is gone, or that a move or the module's stop holds, is left alone: whoever holds it decides
/// what becomes of it.
fn may_open_later(error: &OpenError) -> bool {
    match error {
        OpenError::Open(_)
        | OpenError::NeedsRecovery
        | OpenError::LeaseHeld(_)
        | OpenError::HistoryRewriting
        | OpenError::HistoryChanged => true,
        OpenError::Classified { class, .. } => *class == broca_protocol::ErrorClass::Transient,
        OpenError::SessionAddress(error) => matches!(
            error,
            broca_store::session_address::SessionAddressError::Unavailable(_)
        ),
        OpenError::SessionMoving { .. }
        | OpenError::SessionMoved { .. }
        | OpenError::SessionArchived { .. }
        | OpenError::SessionLeft
        | OpenError::Expired { .. }
        | OpenError::RetentionInvalid(_)
        | OpenError::SessionClassInvalid(_)
        | OpenError::ModuleStopping
        | OpenError::NotServedOnNewStorage { .. }
        | OpenError::UnknownSession => false,
    }
}

#[cfg(test)]
impl LineageRegistry {
    /// Opens a session this soon after a failed write, rather than after [`FIRST`].
    #[cfg(feature = "test-clock")]
    pub(crate) fn reopen_soon_for_test(&self) {
        let _ = self.inner.reopen_after.set(Duration::from_millis(50));
    }

    /// How many times a closed session was scheduled to be opened again.
    pub(crate) fn reopens_for_test(&self) -> usize {
        self.inner.reopens.load(std::sync::atomic::Ordering::SeqCst)
    }
}

#[cfg(test)]
#[path = "reopen_tests.rs"]
mod tests;

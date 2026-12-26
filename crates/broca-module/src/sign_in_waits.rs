//! The sessions whose run waits for a person to sign in again.
//!
//! An idle session closes after a few minutes, and nobody has to write to it for its run to go
//! on. So this remembers which sessions wait, open or closed, and has each of them look at its
//! sign-in again when the usable sign-ins change (see
//! [`LineageRegistry::sign_ins_changed`](crate::registry::LineageRegistry::sign_ins_changed)).
//! Nothing here is stored: a start opens every such session, which notes it here again.

use std::collections::HashSet;
use std::sync::{Mutex, PoisonError};

use tokio::sync::watch;

use crate::registry::LineageKey;

#[derive(Default)]
pub(crate) struct SignInWaits {
    waiting: Mutex<HashSet<LineageKey>>,
    changed: watch::Sender<()>,
}

impl SignInWaits {
    /// Notes whether the run of `session` waits for a sign-in.
    pub(crate) fn note(&self, session: &LineageKey, waits: bool) {
        let mut waiting = self.waiting.lock().unwrap_or_else(PoisonError::into_inner);
        if waits {
            waiting.insert(session.clone());
        } else {
            waiting.remove(session);
        }
    }

    /// The sessions that wait.
    pub(crate) fn waiting(&self) -> Vec<LineageKey> {
        let waiting = self.waiting.lock().unwrap_or_else(PoisonError::into_inner);
        waiting.iter().cloned().collect()
    }

    /// Tells the open sessions that the usable sign-ins changed.
    pub(crate) fn tell(&self) {
        self.changed.send_replace(());
    }

    pub(crate) fn changes(&self) -> watch::Receiver<()> {
        self.changed.subscribe()
    }
}

/// Returns once the usable sign-ins changed, and never without a registry to say so.
pub(crate) async fn changed(changes: &mut Option<watch::Receiver<()>>) {
    if let Some(changes) = changes {
        if changes.changed().await.is_ok() {
            return;
        }
    }
    std::future::pending().await
}

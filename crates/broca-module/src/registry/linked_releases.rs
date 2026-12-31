use std::collections::HashMap;
use std::sync::{Arc, Mutex, Weak};
use tokio_util::sync::CancellationToken;

use super::{LineageKey, RegistryHandle};

/// A pending release belongs to the chat, not to its evictable writer. Keep only a
/// weak reference so completed cleanup does not leave a live token in the registry.
#[derive(Default)]
pub(super) struct Sessions(Mutex<HashMap<LineageKey, Weak<CancellationToken>>>);

impl RegistryHandle {
    pub(crate) fn linked_release_signal(&self, key: &LineageKey) -> Arc<CancellationToken> {
        let mut sessions = self.inner.linked_releases.0.lock().unwrap();
        sessions.retain(|_, signal| signal.strong_count() > 0);
        if let Some(signal) = sessions.get(key).and_then(Weak::upgrade) {
            return signal;
        }
        let signal = Arc::new(CancellationToken::new());
        sessions.insert(key.clone(), Arc::downgrade(&signal));
        signal
    }

    pub(crate) fn cancel_linked_releases(&self, key: &LineageKey) {
        let signal = self.inner.linked_releases.0.lock().unwrap().remove(key);
        if let Some(signal) = signal.and_then(|signal| signal.upgrade()) {
            signal.cancel();
        }
    }
}

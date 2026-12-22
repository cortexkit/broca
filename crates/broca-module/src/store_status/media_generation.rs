use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, Mutex, Weak};

/// A session's media-cache generation, taken before a read loads a view or asks an actor.
#[derive(Clone)]
pub struct MediaReadGeneration(Arc<Mutex<bool>>);

impl fmt::Debug for MediaReadGeneration {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("MediaReadGeneration")
    }
}

impl MediaReadGeneration {
    /// Whether the session was neither deleted, moved nor restored since the read began.
    pub(crate) fn is_current(&self) -> bool {
        self.current(|| ()).is_some()
    }

    /// Runs one cache operation only while the generation is current. Eviction takes the
    /// same lock, so it either clears the operation's result or prevents it from being kept.
    pub(crate) fn current<R>(&self, operation: impl FnOnce() -> R) -> Option<R> {
        let current = self.0.lock().unwrap();
        (*current).then(operation)
    }
}

/// Only reads hold generations alive. New generations prune weak entries left by completed
/// reads, so addresses do not accumulate as chats expire or pass through the cache.
#[derive(Default)]
pub(super) struct MediaGenerations(Mutex<HashMap<String, Weak<Mutex<bool>>>>);

impl MediaGenerations {
    pub(super) fn begin(&self, addr: &str) -> MediaReadGeneration {
        let mut active = self.0.lock().unwrap();
        if let Some(current) = active.get(addr).and_then(Weak::upgrade) {
            return MediaReadGeneration(current);
        }
        active.retain(|_, current| current.strong_count() > 0);
        let current = Arc::new(Mutex::new(true));
        active.insert(addr.to_owned(), Arc::downgrade(&current));
        MediaReadGeneration(current)
    }

    pub(super) fn forget(&self, addr: &str, purge: impl FnOnce()) {
        let mut active = self.0.lock().unwrap();
        if let Some(stale) = active.remove(addr).and_then(|current| current.upgrade()) {
            *stale.lock().unwrap() = false;
        }
        // A new read must not obtain its generation before both of the old caches are empty.
        purge();
    }
}

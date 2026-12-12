//! In-memory facts about the canonical provider request, without retaining its body.

use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex},
};

pub type Digest = [u8; 32];

#[derive(Debug, PartialEq, Eq)]
pub struct RequestShape {
    pub leading: Digest,
    pub messages: Box<[Digest]>,
    pub first_history: usize,
    pub markers: Box<[usize]>,
    pub endings: Box<[usize]>,
    pub marker_route: bool,
}

/// A candidate's shape and the actual fallback route used to draw it, if any.
pub struct DraftedShape {
    pub shape: Arc<RequestShape>,
    pub routed_model: Option<broca_protocol::ModelHandle>,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Difference {
    pub at: usize,
    pub at_or_before_history: bool,
    pub endings_after: usize,
    pub history_marker_before: bool,
}

impl RequestShape {
    pub fn difference(&self, candidate: &Self) -> Option<Difference> {
        let at = if self.leading != candidate.leading {
            return Some(Difference {
                at: 0,
                at_or_before_history: true,
                endings_after: candidate.endings.len(),
                history_marker_before: false,
            });
        } else if let Some(at) = self
            .messages
            .iter()
            .zip(candidate.messages.iter())
            .position(|(old, new)| old != new)
        {
            at
        } else if self.messages.len() != candidate.messages.len() {
            self.messages.len().min(candidate.messages.len())
        } else {
            return None;
        };
        Some(Difference {
            at,
            at_or_before_history: at <= self.first_history.min(candidate.first_history),
            endings_after: candidate.endings.len()
                - candidate.endings.partition_point(|ending| *ending <= at),
            history_marker_before: self.markers.first().is_some_and(|marker| *marker < at),
        })
    }

    /// At run start, user messages and groups of tool results in the new input count toward the
    /// lookback limit even though they have not been appended to the session's transcript yet.
    pub fn rides(&self, candidate: &Self, input_endings: usize) -> bool {
        self.marker_route == candidate.marker_route
            && self.difference(candidate).is_some_and(|change| {
                change.at_or_before_history
                    || if self.marker_route {
                        !change.history_marker_before
                    } else {
                        change.endings_after.saturating_add(input_endings) >= 20
                    }
            })
    }

    /// Bytes owned by this shape, excluding the allocator's and shared pointer's bookkeeping.
    pub fn owned_bytes(&self) -> usize {
        size_of::<Self>()
            + size_of_val(self.messages.as_ref())
            + size_of_val(self.markers.as_ref())
            + size_of_val(self.endings.as_ref())
    }
}

/// A byte-bounded cache of request shapes, shared across sessions without keeping request bodies.
pub struct RequestShapeCache {
    max_bytes: usize,
    entries: Arc<Mutex<Entries>>,
}

type Key = ([u8; 16], Arc<str>);

#[derive(Default)]
struct Entries {
    shapes: HashMap<Key, CachedShape>,
    order: VecDeque<Key>,
    bytes: usize,
}

struct CachedShape {
    shape: Arc<RequestShape>,
    bytes: usize,
}

impl Default for RequestShapeCache {
    fn default() -> Self {
        Self::new(32 * 1024 * 1024)
    }
}

impl RequestShapeCache {
    pub fn new(max_bytes: usize) -> Self {
        Self {
            max_bytes,
            entries: Arc::default(),
        }
    }

    pub fn for_session(&self, incarnation: [u8; 16]) -> RequestShapes {
        RequestShapes {
            incarnation,
            max_bytes: self.max_bytes,
            entries: Arc::clone(&self.entries),
        }
    }
}

/// A session's handle into the process cache. A caller must name the durable attempt's body
/// digest: a render can fail to reach the provider or to be recorded.
#[derive(Clone)]
pub struct RequestShapes {
    incarnation: [u8; 16],
    max_bytes: usize,
    entries: Arc<Mutex<Entries>>,
}

impl Default for RequestShapes {
    fn default() -> Self {
        RequestShapeCache::default().for_session([0; 16])
    }
}

impl RequestShapes {
    pub fn remember(&self, digest: String, shape: Arc<RequestShape>) {
        // The map and eviction queue each own a key, sharing the digest allocation.
        let bytes =
            shape.owned_bytes() + 2 * size_of::<Key>() + size_of::<CachedShape>() + digest.len();
        if bytes > self.max_bytes {
            return;
        }
        let key = (self.incarnation, Arc::from(digest));
        let mut entries = self.entries.lock().unwrap();
        if let Some(replaced) = entries.shapes.remove(&key) {
            entries.bytes -= replaced.bytes;
            entries.order.retain(|queued| queued != &key);
        }
        while bytes > self.max_bytes - entries.bytes {
            let oldest = entries.order.pop_front().expect("counted cache entry");
            entries.bytes -= entries
                .shapes
                .remove(&oldest)
                .expect("queued cache entry")
                .bytes;
        }
        entries.bytes += bytes;
        entries.order.push_back(key.clone());
        entries.shapes.insert(key, CachedShape { shape, bytes });
    }

    pub fn get(&self, digest: &str) -> Option<Arc<RequestShape>> {
        let key = (self.incarnation, Arc::from(digest));
        let entries = self.entries.lock().unwrap();
        entries
            .shapes
            .get(&key)
            .map(|cached| Arc::clone(&cached.shape))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn shape(rows: usize) -> Arc<RequestShape> {
        Arc::new(RequestShape {
            leading: [0; 32],
            messages: vec![[0; 32]; rows].into_boxed_slice(),
            first_history: 0,
            markers: Box::default(),
            endings: Box::default(),
            marker_route: false,
        })
    }

    #[test]
    fn request_shape_cache_isolates_sessions_and_survives_handle_drop() {
        let cache = RequestShapeCache::default();
        let first = cache.for_session([1; 16]);
        let other = cache.for_session([2; 16]);
        first.remember("same body digest".into(), shape(1));
        first.remember("another body digest".into(), shape(2));
        assert!(other.get("same body digest").is_none());
        drop(first);

        let reopened = cache.for_session([1; 16]);
        assert_eq!(reopened.get("same body digest"), Some(shape(1)));
        assert_eq!(reopened.get("another body digest"), Some(shape(2)));
        assert!(reopened.get("unrecorded digest").is_none());
    }

    #[test]
    fn request_shape_cache_evicts_across_sessions_and_skips_oversized_shapes() {
        let cache = RequestShapeCache::new(1_024);
        let first = cache.for_session([1; 16]);
        let other = cache.for_session([2; 16]);
        let a = "1".repeat(64);
        let b = "2".repeat(64);
        let c = "3".repeat(64);
        first.remember(a.clone(), shape(8));
        other.remember(b.clone(), shape(8));
        assert_eq!(first.get(&a), Some(shape(8)));
        first.remember(a.clone(), shape(7));
        other.remember(c.clone(), shape(8));
        assert_eq!(first.get(&a), Some(shape(7)));
        assert!(other.get(&b).is_none());
        assert_eq!(other.get(&c), Some(shape(8)));

        other.remember(b.clone(), shape(32));
        assert!(other.get(&b).is_none());
        assert_eq!(first.get(&a), Some(shape(7)));
        assert_eq!(other.get(&c), Some(shape(8)));
    }
}

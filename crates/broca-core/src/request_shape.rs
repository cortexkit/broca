//! Facts about the canonical provider request, without retaining its body.

use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex},
};

use serde_json::{value::RawValue, Value};

pub type Digest = [u8; 32];

#[derive(Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct RequestShape {
    pub leading: Digest,
    #[serde(with = "message_digests")]
    pub messages: Box<[Digest]>,
    pub first_history: usize,
    pub markers: Box<[usize]>,
    pub endings: Box<[usize]>,
    pub marker_route: bool,
}

mod message_digests {
    use base64::{engine::general_purpose::STANDARD, Engine as _};
    use serde::{de, Deserialize, Deserializer, Serializer};

    use super::Digest;

    pub(super) fn serialize<S: Serializer>(rows: &[Digest], out: S) -> Result<S::Ok, S::Error> {
        // A single packed string avoids decoding thirty-two JSON numbers per message.
        out.serialize_str(&STANDARD.encode(rows.as_flattened()))
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        input: D,
    ) -> Result<Box<[Digest]>, D::Error> {
        let packed = <&str>::deserialize(input)?;
        let bytes = STANDARD.decode(packed).map_err(de::Error::custom)?;
        let (rows, remainder) = bytes.as_chunks::<32>();
        if !remainder.is_empty() {
            return Err(de::Error::custom("a message digest is not 32 bytes"));
        }
        Ok(rows.into())
    }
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
    history: Option<Arc<HistoryConfig>>,
    bytes: usize,
}

pub struct HeldRequestShape {
    pub shape: Arc<RequestShape>,
    pub history: Option<Arc<HistoryConfig>>,
}

pub struct HistoryConfig {
    attempt_seq: u64,
    pub render_config: Box<RawValue>,
}

impl HistoryConfig {
    fn owned_bytes(&self) -> usize {
        size_of::<Self>() + self.render_config.get().len()
    }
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
        let key = (self.incarnation, Arc::from(digest));
        let mut entries = self.entries.lock().unwrap();
        entries.replace(
            key,
            CachedShape {
                shape,
                history: None,
                bytes,
            },
            self.max_bytes,
        );
    }

    /// Two attempts can send identical bytes with different frozen settings. Associate the
    /// config with the attempt's ledger sequence as well as the body's digest.
    pub fn remember_history(&self, digest: &str, attempt_seq: u64, render_config: &Value) {
        // Keep only the frozen render configuration, in a form whose owned bytes are bounded.
        let Ok(config) = serde_json::value::to_raw_value(render_config) else {
            return;
        };
        let history = HistoryConfig {
            attempt_seq,
            render_config: config,
        };
        let key = (self.incarnation, Arc::from(digest));
        let mut entries = self.entries.lock().unwrap();
        let Some(cached) = entries.shapes.get(&key) else {
            return;
        };
        let bytes = cached.bytes
            - cached
                .history
                .as_deref()
                .map_or(0, HistoryConfig::owned_bytes)
            + history.owned_bytes();
        let shape = Arc::clone(&cached.shape);
        entries.replace(
            key,
            CachedShape {
                shape,
                history: Some(Arc::new(history)),
                bytes,
            },
            self.max_bytes,
        );
    }

    pub fn get(&self, digest: &str) -> Option<Arc<RequestShape>> {
        self.get_with_history(digest, None).map(|held| held.shape)
    }

    pub fn get_with_history(
        &self,
        digest: &str,
        attempt_seq: Option<u64>,
    ) -> Option<HeldRequestShape> {
        let key = (self.incarnation, Arc::from(digest));
        let entries = self.entries.lock().unwrap();
        let cached = entries.shapes.get(&key)?;
        let history = cached
            .history
            .as_ref()
            .filter(|history| Some(history.attempt_seq) == attempt_seq)
            .cloned();
        Some(HeldRequestShape {
            shape: Arc::clone(&cached.shape),
            history,
        })
    }
}

impl Entries {
    fn replace(&mut self, key: Key, cached: CachedShape, max_bytes: usize) {
        if cached.bytes > max_bytes {
            return;
        }
        if let Some(replaced) = self.shapes.remove(&key) {
            self.bytes -= replaced.bytes;
            self.order.retain(|queued| queued != &key);
        }
        while cached.bytes > max_bytes - self.bytes {
            let oldest = self.order.pop_front().expect("counted cache entry");
            self.bytes -= self
                .shapes
                .remove(&oldest)
                .expect("queued cache entry")
                .bytes;
        }
        self.bytes += cached.bytes;
        self.order.push_back(key.clone());
        self.shapes.insert(key, cached);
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

    #[test]
    fn request_shape_cache_matches_history_to_the_attempt_and_counts_its_config() {
        let cache = RequestShapeCache::new(1_024);
        let first = cache.for_session([1; 16]);
        let other = cache.for_session([2; 16]);
        first.remember("digest".into(), shape(4));
        other.remember("digest".into(), shape(4));
        let config = serde_json::json!({"model": "sent", "schema": "x".repeat(500)});
        first.remember_history("digest", 7, &config);
        let read = |seq| first.get_with_history("digest", Some(seq)).unwrap().history;
        assert_eq!(
            serde_json::from_str::<Value>(read(7).unwrap().render_config.get()).unwrap(),
            config
        );
        assert!(read(8).is_none());
        assert!(
            other.get("digest").is_none(),
            "the render config counts toward eviction"
        );

        first.remember("digest".into(), shape(4));
        assert!(read(7).is_none());
        first.remember_history("digest", 8, &Value::String("x".repeat(1_024)));
        assert!(read(8).is_none());
        assert_eq!(first.get("digest"), Some(shape(4)));
    }
}

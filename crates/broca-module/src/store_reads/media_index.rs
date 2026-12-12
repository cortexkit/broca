//! Position-checked metadata for media reads that need the stored view.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use broca_session_store::backend::SessionBackend;
use broca_session_store::session::{NamedMediaIndex, NamedMedium, Position, Session, SessionError};
use tokio::sync::OnceCell;

/// At most 64 sessions and 16 MiB of metadata. In-flight scans coalesce even when their
/// result is too large to retain; the caps apply to completed entries, not in-flight work.
#[derive(Default)]
pub(crate) struct MediaIndices(Mutex<State>);

const MAX_ENTRIES: usize = 64;
const MAX_BYTES: usize = 16 * 1024 * 1024;

#[derive(Clone, PartialEq, Eq, Hash)]
struct Key {
    addr: String,
    position: Position,
    incarnation: [u8; 16],
    history_version: u64,
}

impl Key {
    fn precedes_append(&self, later: &Self) -> bool {
        self.addr == later.addr
            && self.incarnation == later.incarnation
            && self.history_version == later.history_version
            // Every log replacement and recovery cut (including truncating a torn tail when
            // reopening the writer) advances the head version before changing its records.
            && self.position.version == later.position.version
            && self.position.log == later.position.log
            && self.position.len < later.position.len
    }
}

#[derive(Clone, Default)]
struct Indexed {
    next_seq: u64,
    index: NamedMediaIndex,
}

type Cell = Arc<OnceCell<Indexed>>;

struct Entry {
    cell: Cell,
    used: u64,
    bytes: Option<usize>,
    callers: usize,
}

#[derive(Default)]
struct State {
    entries: HashMap<Key, Entry>,
    bytes: usize,
    kept: usize,
    clock: u64,
    loads: u64,
    hits: u64,
    #[cfg(test)]
    full_builds: u64,
}

impl MediaIndices {
    pub(super) async fn get<B: SessionBackend>(
        &self,
        addr: &str,
        session: &Session<B>,
        sha256: &str,
    ) -> Result<Option<NamedMedium>, SessionError> {
        let key = Key {
            addr: addr.to_owned(),
            position: session.position(),
            incarnation: session.head().incarnation.0,
            history_version: session.head().history_version,
        };
        self.lookup(key, sha256, |base| async move {
            let next_seq = session.next_seq();
            if let Some(mut base) = base.filter(|base| base.next_seq <= next_seq) {
                if session.extend_named_media_index(&mut base.index, base.next_seq) {
                    base.next_seq = next_seq;
                    return Ok(base);
                }
            }
            #[cfg(test)]
            {
                self.0.lock().unwrap().full_builds += 1;
            }
            let index = session.named_media_index().await?;
            Ok(Indexed { next_seq, index })
        })
        .await
    }

    #[cfg(test)]
    pub(crate) fn full_builds(&self) -> u64 {
        self.0.lock().unwrap().full_builds
    }

    async fn lookup<E, F: std::future::Future<Output = Result<Indexed, E>>>(
        &self,
        key: Key,
        sha256: &str,
        scan: impl FnOnce(Option<Indexed>) -> F,
    ) -> Result<Option<NamedMedium>, E> {
        let cell = {
            let mut state = self.0.lock().unwrap();
            state.clock += 1;
            let used = state.clock;
            if let Some(entry) = state.entries.get_mut(&key) {
                entry.used = used;
                entry.callers += 1;
                let cell = Arc::clone(&entry.cell);
                state.hits += 1;
                cell
            } else {
                let cell = Cell::default();
                state.entries.insert(
                    key.clone(),
                    Entry {
                        cell: Arc::clone(&cell),
                        used,
                        bytes: None,
                        callers: 1,
                    },
                );
                cell
            }
        };
        let flight = Flight {
            cache: self,
            key,
            cell,
        };
        let index = flight
            .cell
            .get_or_try_init(|| async {
                let base = {
                    let mut state = self.0.lock().unwrap();
                    state.loads += 1;
                    state.entries.iter().find_map(|(key, entry)| {
                        (entry.bytes.is_some() && key.precedes_append(&flight.key))
                            .then(|| Arc::clone(&entry.cell))
                    })
                };
                scan(base.as_ref().and_then(|cell| cell.get().cloned())).await
            })
            .await?;
        let mut state = self.0.lock().unwrap();
        if let Some(entry) = state
            .entries
            .get_mut(&flight.key)
            .filter(|entry| entry.bytes.is_none() && Arc::ptr_eq(&entry.cell, &flight.cell))
        {
            let bytes = index.index.estimated_bytes()
                + flight.key.addr.capacity()
                + std::mem::size_of::<(Key, Entry)>()
                + std::mem::size_of::<OnceCell<Indexed>>();
            if bytes > MAX_BYTES {
                state.entries.remove(&flight.key);
            } else {
                let used = entry.used;
                entry.bytes = Some(bytes);
                state.kept += 1;
                state.bytes += bytes;
                state.keep_one(&flight.key, used);
                state.trim();
            }
        }
        Ok(index.index.get(sha256).cloned())
    }

    pub(crate) fn memory(&self) -> broca_wire::MemoryCache {
        let state = self.0.lock().unwrap();
        broca_wire::MemoryCache {
            entries: state.kept as u64,
            max_entries: MAX_ENTRIES as u64,
            counted_bytes: Some(state.bytes as u64),
            max_bytes: Some(MAX_BYTES as u64),
            estimated_bytes: state.bytes as u64,
            loads: Some(state.loads),
            hits: Some(state.hits),
            ..Default::default()
        }
    }
}

impl State {
    fn remove(&mut self, key: &Key) {
        if let Some(bytes) = self.entries.remove(key).and_then(|entry| entry.bytes) {
            self.kept -= 1;
            self.bytes -= bytes;
        }
    }

    /// Keep a newer completed position if an older concurrent scan finishes after it.
    fn keep_one(&mut self, completed: &Key, used: u64) {
        let previous = self.entries.iter().find_map(|(key, entry)| {
            (key.addr == completed.addr && key != completed && entry.bytes.is_some())
                .then(|| (key.clone(), entry.used))
        });
        if let Some((previous, previous_used)) = previous {
            if completed.precedes_append(&previous)
                || (!previous.precedes_append(completed) && previous_used > used)
            {
                self.remove(completed);
            } else {
                self.remove(&previous);
            }
        }
    }

    fn trim(&mut self) {
        while self.kept > MAX_ENTRIES || self.bytes > MAX_BYTES {
            let oldest = self
                .entries
                .iter()
                .filter(|(_, entry)| entry.bytes.is_some())
                .min_by_key(|(_, entry)| entry.used)
                .map(|(key, _)| key.clone());
            let Some(oldest) = oldest else { break };
            self.remove(&oldest);
        }
    }
}

/// Failed or cancelled scans keep nothing. A waiter can take over initialization, so only the
/// last caller can remove the unfilled cell.
struct Flight<'a> {
    cache: &'a MediaIndices,
    key: Key,
    cell: Cell,
}

impl Drop for Flight<'_> {
    fn drop(&mut self) {
        let mut state = self.cache.0.lock().unwrap();
        if let Some(entry) = state
            .entries
            .get_mut(&self.key)
            .filter(|entry| Arc::ptr_eq(&entry.cell, &self.cell))
        {
            entry.callers -= 1;
            if entry.callers == 0 && entry.bytes.is_none() {
                state.entries.remove(&self.key);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::pin::pin;

    use super::*;

    fn key(len: u64) -> Key {
        Key {
            addr: "the session".into(),
            position: Position {
                version: 1,
                log: broca_session_store::codec::Id128([1; 16]),
                len,
            },
            incarnation: [2; 16],
            history_version: 0,
        }
    }

    #[tokio::test]
    async fn concurrent_cold_media_index_misses_share_one_scan() {
        let cache = MediaIndices::default();
        let (release, scanning) = tokio::sync::oneshot::channel();
        let mut first = pin!(cache.lookup(key(10), "first digest", |_| async {
            scanning.await.unwrap();
            Ok::<_, ()>(Indexed::default())
        }));
        assert!(futures::poll!(first.as_mut()).is_pending());
        let second_scan = |_| std::future::pending::<Result<Indexed, ()>>();
        let mut second = pin!(cache.lookup(key(10), "second digest", second_scan));
        assert!(futures::poll!(second.as_mut()).is_pending());
        assert_eq!(cache.memory().loads, Some(1));
        assert_eq!(cache.memory().hits, Some(1));
        release.send(()).unwrap();
        assert_eq!(first.await, Ok(None));
        assert_eq!(second.await, Ok(None));
        assert_eq!(cache.memory().entries, 1);
    }

    #[tokio::test]
    async fn media_indices_evict_old_sessions_at_capacity() {
        let cache = MediaIndices::default();
        let scan = |_| async { Ok::<_, ()>(Indexed::default()) };
        for pos in 0..=MAX_ENTRIES {
            let mut session = key(pos as u64);
            if pos != 0 {
                session.addr = format!("session-{pos}");
            }
            cache.lookup(session, "digest", scan).await.unwrap();
        }
        assert_eq!(cache.memory().entries, MAX_ENTRIES as u64);
        assert_eq!(cache.memory().loads, Some((MAX_ENTRIES + 1) as u64));
        cache.lookup(key(0), "digest", scan).await.unwrap();
        assert_eq!(cache.memory().loads, Some((MAX_ENTRIES + 2) as u64));
    }

    #[tokio::test]
    async fn media_indices_do_not_extend_across_a_replacement_or_backwards() {
        let grown = key(12);
        let replaced_positions = [
            Key {
                position: Position {
                    version: 2,
                    ..grown.position
                },
                ..grown.clone()
            },
            Key {
                position: Position {
                    log: broca_session_store::codec::Id128([3; 16]),
                    ..grown.position
                },
                ..grown.clone()
            },
            Key {
                incarnation: [4; 16],
                ..grown.clone()
            },
            Key {
                history_version: 1,
                ..grown
            },
            key(9),
        ];
        for replaced in replaced_positions {
            let cache = MediaIndices::default();
            let cold = |base: Option<Indexed>| async move {
                assert!(base.is_none());
                Ok::<_, ()>(Indexed::default())
            };
            cache.lookup(key(10), "digest", cold).await.unwrap();
            cache.lookup(replaced, "digest", cold).await.unwrap();
            assert_eq!(cache.memory().entries, 1);
        }
    }
}

//! Position-checked metadata for media reads that need the stored view.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use broca_session_store::backend::SessionBackend;
use broca_session_store::session::{NamedMediaIndex, NamedMedium, Position, Session, SessionError};
use tokio::sync::OnceCell;

/// At most 64 session positions and 16 MiB of metadata. In-flight scans coalesce even when their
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

type Cell = Arc<OnceCell<NamedMediaIndex>>;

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
        self.lookup(key, sha256, session.named_media_index()).await
    }

    async fn lookup<E>(
        &self,
        key: Key,
        sha256: &str,
        scan: impl std::future::Future<Output = Result<NamedMediaIndex, E>>,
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
                self.0.lock().unwrap().loads += 1;
                scan.await
            })
            .await?;
        let mut state = self.0.lock().unwrap();
        if let Some(entry) = state
            .entries
            .get_mut(&flight.key)
            .filter(|entry| entry.bytes.is_none() && Arc::ptr_eq(&entry.cell, &flight.cell))
        {
            let bytes = index.estimated_bytes()
                + flight.key.addr.capacity()
                + std::mem::size_of::<(Key, Entry)>()
                + std::mem::size_of::<OnceCell<NamedMediaIndex>>();
            if bytes > MAX_BYTES {
                state.entries.remove(&flight.key);
            } else {
                entry.bytes = Some(bytes);
                state.kept += 1;
                state.bytes += bytes;
                state.trim();
            }
        }
        Ok(index.get(sha256).cloned())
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
    fn trim(&mut self) {
        while self.kept > MAX_ENTRIES || self.bytes > MAX_BYTES {
            let oldest = self
                .entries
                .iter()
                .filter(|(_, entry)| entry.bytes.is_some())
                .min_by_key(|(_, entry)| entry.used)
                .map(|(key, _)| key.clone());
            let Some(oldest) = oldest else { break };
            if let Some(entry) = self.entries.remove(&oldest) {
                self.kept -= 1;
                self.bytes -= entry.bytes.unwrap_or_default();
            }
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
        let mut first = pin!(cache.lookup(key(10), "first digest", async {
            scanning.await.unwrap();
            Ok::<_, ()>(NamedMediaIndex::default())
        }));
        assert!(futures::poll!(first.as_mut()).is_pending());
        let second_scan = std::future::pending::<Result<NamedMediaIndex, ()>>();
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
    async fn media_indices_reload_at_new_positions_and_evict_old_entries() {
        let cache = MediaIndices::default();
        let scan = || async { Ok::<_, ()>(NamedMediaIndex::default()) };
        for pos in 0..=MAX_ENTRIES {
            cache
                .lookup(key(pos as u64), "digest", scan())
                .await
                .unwrap();
        }
        assert_eq!(cache.memory().entries, MAX_ENTRIES as u64);
        assert_eq!(cache.memory().loads, Some((MAX_ENTRIES + 1) as u64));
        cache.lookup(key(0), "digest", scan()).await.unwrap();
        assert_eq!(cache.memory().loads, Some((MAX_ENTRIES + 2) as u64));
    }
}

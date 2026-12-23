//! Position-checked metadata for media reads that need the stored view: per session, the index
//! a scan of every record built, and the media index saved with the session's checkpoint.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use broca_session_store::backend::SessionBackend;
use broca_session_store::session::{NamedMediaIndex, NamedMedium, Position, Session, SessionError};
use tokio::sync::OnceCell;

use crate::store_status::MediaReadGeneration;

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
    import_log: Option<[u8; 16]>,
    /// The entry holds the index saved with the session, not one built from its records. Only a
    /// new checkpoint changes that index, and each checkpoint starts a new open log, so
    /// `position` then names the log alone and the entry outlives appends and writer reopens.
    saved: bool,
}

impl Key {
    fn of<B: SessionBackend>(addr: &str, session: &Session<B>) -> Self {
        Self {
            addr: addr.to_owned(),
            position: session.position(),
            incarnation: session.head().incarnation.0,
            history_version: session.head().history_version,
            // Publishing a staged import replaces the history without changing the incarnation.
            import_log: session
                .operations
                .imported_ids
                .as_ref()
                .map(|ids| ids.log.0),
            saved: false,
        }
    }

    fn of_saved<B: SessionBackend>(addr: &str, session: &Session<B>) -> Self {
        let key = Self::of(addr, session);
        Self {
            position: Position {
                version: 0,
                len: 0,
                ..key.position
            },
            saved: true,
            ..key
        }
    }

    fn precedes(&self, later: &Self) -> bool {
        self.addr == later.addr
            && self.saved == later.saved
            && self.incarnation == later.incarnation
            && (self.position.version < later.position.version
                || (self.position.version == later.position.version
                    && self.position.log == later.position.log
                    && self.position.len < later.position.len))
    }

    fn can_extend_to(&self, later: &Self) -> bool {
        self.precedes(later)
            && self.history_version == later.history_version
            && self.import_log == later.import_log
            && (self.position.log != later.position.log || self.position.len <= later.position.len)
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
    #[cfg(test)]
    saved_loads: u64,
}

impl MediaIndices {
    pub(crate) async fn get<B: SessionBackend>(
        &self,
        addr: &str,
        session: &Session<B>,
        sha256: &str,
        generation: &MediaReadGeneration,
    ) -> Result<Option<NamedMedium>, SessionError> {
        let key = Key::of(addr, session);
        let Some(flight) = generation.current(|| self.start_lookup(key)) else {
            // The caller can finish its snapshot read, but must not seed the restored history.
            super::media_timing::set_index(super::media_timing::MediaIndexOutcome::Kept);
            return session.named_media(sha256).await;
        };
        self.finish_lookup(flight, sha256, |base| async move {
            let next_seq = session.next_seq();
            if let Some((position, base)) = base {
                // The suffix read only validates reuse. If it fails, give a cold scan the
                // chance to answer and still return any error from that full scan.
                if let Ok(Some(index)) = session
                    .extend_named_media_index(
                        base.index,
                        base.next_seq,
                        position.log == session.position().log,
                    )
                    .await
                {
                    return Ok(Indexed { next_seq, index });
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

    /// The medium with digest `sha256` as the media index saved with the session names it, or
    /// `None` when that index can't say: the caller must then scan the records ([`Self::get`]).
    /// The index is loaded once per open log, however many callers wait for it.
    pub(crate) async fn saved<B: SessionBackend>(
        &self,
        addr: &str,
        session: &Session<B>,
        sha256: &str,
        generation: &MediaReadGeneration,
    ) -> Option<NamedMedium> {
        if !session.has_saved_named_media() {
            return None;
        }
        let flight = generation.current(|| self.start_lookup(Key::of_saved(addr, session)))?;
        let found = self
            .finish_lookup(flight, sha256, |_| async {
                #[cfg(test)]
                {
                    super::media_read_pause::at(super::media_read_pause::Phase::LoadingSaved).await;
                    self.0.lock().unwrap().saved_loads += 1;
                }
                // An index that is missing, damaged or of an unknown version is kept as an empty
                // one: it stays so until the next checkpoint, so reading it again tells nothing.
                Ok::<_, SessionError>(Indexed {
                    next_seq: session.next_seq(),
                    index: session.saved_named_media().await?.unwrap_or_default(),
                })
            })
            .await;
        // A session deleted or moved away while its index loaded gets no answer from it.
        let medium = found.ok().flatten().filter(|_| generation.is_current())?;
        super::media_timing::set_index(super::media_timing::MediaIndexOutcome::Saved);
        Some(medium)
    }

    #[cfg(test)]
    pub(crate) fn full_builds(&self) -> u64 {
        self.0.lock().unwrap().full_builds
    }

    #[cfg(test)]
    pub(crate) fn saved_loads(&self) -> u64 {
        self.0.lock().unwrap().saved_loads
    }

    fn start_lookup(&self, key: Key) -> Flight<'_> {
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
        Flight {
            cache: self,
            key,
            cell,
        }
    }

    async fn finish_lookup<E, F: std::future::Future<Output = Result<Indexed, E>>>(
        &self,
        flight: Flight<'_>,
        sha256: &str,
        scan: impl FnOnce(Option<(Position, Indexed)>) -> F,
    ) -> Result<Option<NamedMedium>, E> {
        let pre_filled = flight.cell.get().is_some();
        let built = std::sync::atomic::AtomicBool::new(false);
        let outcome = flight
            .cell
            .get_or_try_init(|| async {
                built.store(true, std::sync::atomic::Ordering::Relaxed);
                let base = {
                    let mut state = self.0.lock().unwrap();
                    state.loads += 1;
                    if state
                        .entries
                        .get(&flight.key)
                        .is_some_and(|entry| Arc::ptr_eq(&entry.cell, &flight.cell))
                    {
                        state.entries.iter().find_map(|(key, entry)| {
                            (entry.bytes.is_some() && key.can_extend_to(&flight.key))
                                .then(|| (key.position, Arc::clone(&entry.cell)))
                        })
                    } else {
                        // Eviction detached this flight. A later generation's index cannot
                        // be the base for a snapshot of the history before the eviction.
                        None
                    }
                };
                scan(base.and_then(|(position, cell)| Some((position, cell.get()?.clone())))).await
            })
            .await;
        {
            let outcome = if built.load(std::sync::atomic::Ordering::Relaxed) {
                super::media_timing::MediaIndexOutcome::Built
            } else if pre_filled {
                super::media_timing::MediaIndexOutcome::Kept
            } else {
                super::media_timing::MediaIndexOutcome::Waited
            };
            super::media_timing::set_index(outcome);
        }
        let index = outcome?;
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

    #[cfg(test)]
    async fn lookup<E, F: std::future::Future<Output = Result<Indexed, E>>>(
        &self,
        key: Key,
        sha256: &str,
        scan: impl FnOnce(Option<(Position, Indexed)>) -> F,
    ) -> Result<Option<NamedMedium>, E> {
        self.finish_lookup(self.start_lookup(key), sha256, scan)
            .await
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

    pub(crate) fn forget(&self, addr: &str) -> bool {
        let mut state = self.0.lock().unwrap();
        let keys: Vec<_> = state
            .entries
            .keys()
            .filter(|key| key.addr == addr)
            .cloned()
            .collect();
        let dropped = !keys.is_empty();
        for key in keys {
            state.remove(&key);
        }
        dropped
    }
}

impl State {
    fn remove(&mut self, key: &Key) {
        if let Some(bytes) = self.entries.remove(key).and_then(|entry| entry.bytes) {
            self.kept -= 1;
            self.bytes -= bytes;
        }
    }

    /// Keep a newer completed position if an older concurrent scan finishes after it. A session's
    /// saved index and the one built from its records are kept side by side.
    fn keep_one(&mut self, completed: &Key, used: u64) {
        let previous = self.entries.iter().find_map(|(key, entry)| {
            (key.addr == completed.addr
                && key.saved == completed.saved
                && key != completed
                && entry.bytes.is_some())
            .then(|| (key.clone(), entry.used))
        });
        if let Some((previous, previous_used)) = previous {
            if completed.precedes(&previous)
                || (!previous.precedes(completed) && previous_used > used)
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
            import_log: None,
            saved: false,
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
    async fn media_index_timing_reports_built_then_kept() {
        use super::super::media_timing;
        let cache = MediaIndices::default();
        let scan = |_| async { Ok::<_, ()>(Indexed::default()) };
        let untouched = media_timing::with_media_timing(true, async {
            media_timing::current().and_then(|timing| timing.index)
        })
        .await;
        assert_eq!(untouched, None);
        let built = media_timing::with_media_timing(true, async {
            cache.lookup(key(10), "digest", scan).await.unwrap();
            media_timing::current().and_then(|timing| timing.index)
        })
        .await;
        assert_eq!(built, Some(media_timing::MediaIndexOutcome::Built));
        let kept = media_timing::with_media_timing(true, async {
            cache.lookup(key(10), "digest", scan).await.unwrap();
            media_timing::current().and_then(|timing| timing.index)
        })
        .await;
        assert_eq!(kept, Some(media_timing::MediaIndexOutcome::Kept));
    }

    #[tokio::test]
    async fn media_index_timing_reports_waited_for_coalesced_build() {
        use super::super::media_timing;
        use std::sync::Arc;
        let cache = Arc::new(MediaIndices::default());
        let (started_tx, started_rx) = tokio::sync::oneshot::channel::<()>();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
        let started_tx = std::sync::Mutex::new(Some(started_tx));
        let first_cache = Arc::clone(&cache);
        let first = tokio::spawn(media_timing::with_media_timing(true, async move {
            first_cache
                .lookup(key(10), "first", |_| async {
                    started_tx.lock().unwrap().take().unwrap().send(()).unwrap();
                    release_rx.await.unwrap();
                    Ok::<_, ()>(Indexed::default())
                })
                .await
                .unwrap();
            media_timing::current().and_then(|timing| timing.index)
        }));
        started_rx.await.unwrap();
        let second_cache = Arc::clone(&cache);
        let second = tokio::spawn(media_timing::with_media_timing(true, async move {
            second_cache
                .lookup(key(10), "second", |_| async {
                    panic!("a coalesced read must not scan");
                    #[allow(unreachable_code)]
                    Ok::<_, ()>(Indexed::default())
                })
                .await
                .unwrap();
            media_timing::current().and_then(|timing| timing.index)
        }));
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        while cache.memory().hits != Some(1) {
            assert!(
                tokio::time::Instant::now() < deadline,
                "the second read never joined the in-flight build"
            );
            tokio::task::yield_now().await;
        }
        release_tx.send(()).unwrap();
        let (first, second) = tokio::join!(first, second);
        assert_eq!(first.unwrap(), Some(media_timing::MediaIndexOutcome::Built));
        assert_eq!(
            second.unwrap(),
            Some(media_timing::MediaIndexOutcome::Waited)
        );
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
    async fn media_indices_do_not_extend_across_a_lineage_change_or_backwards() {
        let grown = key(12);
        let replaced_positions = [
            Key {
                position: Position {
                    version: 2,
                    ..key(9).position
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
                import_log: Some([5; 16]),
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
            let cold = |base: Option<(Position, Indexed)>| async move {
                assert!(base.is_none());
                Ok::<_, ()>(Indexed::default())
            };
            cache.lookup(key(10), "digest", cold).await.unwrap();
            cache.lookup(replaced, "digest", cold).await.unwrap();
            assert_eq!(cache.memory().entries, 1);
        }
    }

    #[tokio::test]
    async fn media_indices_rebuild_when_the_cached_sequence_does_not_line_up() {
        use broca_session_store::backend::{MemoryBackend, SessionAddr};
        use broca_session_store::head::SessionTriple;
        use broca_session_store::keys::DeploymentKey;

        let settled = crate::store_status::SettledRuns::default();
        let cache = &settled.media_indices;
        let backend = MemoryBackend::default();
        let addr = SessionAddr("the-session".into());
        let triple = SessionTriple {
            project_root: "/project".into(),
            harness: "broca".into(),
            session: "session".into(),
        };
        let deployment = DeploymentKey::new(1, &[5; 32]);
        let mut writer =
            crate::chat_start::create(&backend, addr.clone(), triple.clone(), &deployment, false)
                .await
                .unwrap();
        assert!(writer.next_seq() > 0);
        let key = Key::of(&addr.0, &writer);
        cache
            .lookup(key, "digest", |_| async { Ok::<_, ()>(Indexed::default()) })
            .await
            .unwrap();

        writer.seal(None, 1_000).await.unwrap();
        let view = Session::view(&backend, addr.clone(), &triple, &deployment)
            .await
            .unwrap();
        // The seal can be proved, but the cached seq 0 cannot be found in its range.
        let generation = settled.media_generation(&addr.0);
        assert!(cache
            .get(&addr.0, &view, "digest", &generation)
            .await
            .unwrap()
            .is_none());
        assert_eq!(cache.full_builds(), 1);
        assert_eq!(cache.memory().entries, 1);
    }
}

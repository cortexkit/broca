use broca_core::compaction_v2::protocol::{
    part::{PartBody, ToolStatus},
    read::{Entry, Role},
};
use broca_session_store::{
    backend::{SessionAddr, SessionBackend},
    record::EnrollmentOverlayRef,
    session::Session,
};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

const RUNNING_LIMIT: usize = 64;
const SESSION_LIMIT: usize = 4096;

#[derive(Clone, PartialEq, Eq)]
pub(super) struct History {
    incarnation: [u8; 16],
    version: u64,
    enrollment: Option<EnrollmentOverlayRef>,
}

impl History {
    pub(super) fn of<B: SessionBackend>(session: &Session<B>) -> Self {
        Self {
            incarnation: session.head().incarnation.0,
            version: session.operations.history_version,
            // Moving onto the compaction contract can suppress old system messages without
            // changing the branch. The summary describes the entries as served after that overlay.
            enrollment: session
                .operations
                .enrolled
                .as_ref()
                .map(|enrolled| enrolled.overlay.clone()),
        }
    }
}

/// Entries a cut check can need from the sealed prefix even when no edit names them.
#[derive(Clone)]
pub(in crate::store_actor) struct SealedSummary {
    pub(super) history: History,
    /// Exclusive end. The last sealed entry is read with the window rather than summarized:
    /// a sealed tool call can read its result from the next message.
    pub(super) before: u64,
    /// `None` when the running entries do not fit. Check against the full transcript instead.
    running: Option<Vec<u64>>,
    last_visible: Option<u64>,
    last_non_system: Option<u64>,
}

/// Shared across actors. Closing an idle actor leaves its summary available for reopen.
#[derive(Default)]
pub(crate) struct SealedSummaryCache(Mutex<Cache>);

#[derive(Default)]
struct Cache {
    clock: u64,
    summaries: HashMap<SessionAddr, Cached>,
}

struct Cached {
    used: u64,
    summary: Arc<SealedSummary>,
}

impl SealedSummaryCache {
    pub(super) fn get(
        &self,
        address: &SessionAddr,
        history: &History,
        before: u64,
    ) -> Option<Arc<SealedSummary>> {
        let mut cache = self.0.lock().unwrap();
        let summary = &cache.summaries.get(address)?.summary;
        if summary.history != *history || summary.before > before {
            cache.summaries.remove(address);
            return None;
        }
        cache.clock += 1;
        let used = cache.clock;
        let cached = cache.summaries.get_mut(address).unwrap();
        cached.used = used;
        Some(Arc::clone(&cached.summary))
    }

    pub(super) fn put(&self, address: SessionAddr, summary: Arc<SealedSummary>) {
        let mut cache = self.0.lock().unwrap();
        if cache.summaries.len() == SESSION_LIMIT && !cache.summaries.contains_key(&address) {
            // Only eviction scans the table; finding or refreshing a hot summary does not.
            let oldest = cache
                .summaries
                .iter()
                .min_by_key(|(_, entry)| entry.used)
                .map(|(address, _)| address.clone())
                .unwrap();
            cache.summaries.remove(&oldest);
        }
        cache.clock += 1;
        let used = cache.clock;
        cache.summaries.insert(address, Cached { used, summary });
    }

    pub(crate) fn remove(&self, address: &SessionAddr) {
        self.0.lock().unwrap().summaries.remove(address);
    }

    #[cfg(test)]
    pub(super) fn contains(&self, address: &SessionAddr) -> bool {
        self.0.lock().unwrap().summaries.contains_key(address)
    }

    pub(super) fn forget_stale(&self, address: &SessionAddr, history: &History, before: u64) {
        let mut cache = self.0.lock().unwrap();
        if cache.summaries.get(address).is_some_and(|cached| {
            cached.summary.history != *history || cached.summary.before > before
        }) {
            cache.summaries.remove(address);
        }
    }
}

impl SealedSummary {
    pub(super) fn new(history: History, before: u64, entries: &[Entry]) -> Self {
        let mut summary = Self {
            history,
            before,
            running: Some(Vec::new()),
            last_visible: None,
            last_non_system: None,
        };
        summary.add(entries.iter().take_while(|entry| entry.ordinal < before));
        summary
    }

    pub(super) fn add<'a>(&mut self, entries: impl IntoIterator<Item = &'a Entry>) {
        for entry in entries {
            let mut visible = entry.parts.iter().filter(|part| !part.omitted).peekable();
            if visible.peek().is_some() {
                // The planner protects these original entries, not the last entries that
                // survive the view. Refusing their removal doesn't search for replacements.
                self.last_visible = Some(entry.ordinal);
                if entry.role != Role::System {
                    self.last_non_system = Some(entry.ordinal);
                }
            }
            if let Some(running) = &mut self.running {
                if visible.any(|part| {
                    matches!(&part.body, PartBody::Tool(tool) if !matches!(tool.status,
                        ToolStatus::Completed | ToolStatus::Error | ToolStatus::Denied))
                }) {
                    if running.len() == RUNNING_LIMIT {
                        self.running = None;
                    } else {
                        running.push(entry.ordinal);
                    }
                }
            }
        }
    }

    pub(super) fn ordinals(&self) -> Option<impl Iterator<Item = u64> + '_> {
        Some(
            self.running
                .as_ref()?
                .iter()
                .copied()
                .chain(self.last_visible)
                .chain(self.last_non_system),
        )
    }

    #[cfg(test)]
    pub(super) fn bytes(&self) -> usize {
        std::mem::size_of::<Self>()
            + self.running.as_ref().map_or(0, |ordinals| {
                ordinals.capacity() * std::mem::size_of::<u64>()
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cut_summary_cache_evicts_the_least_recently_used_session() {
        let cache = SealedSummaryCache::default();
        let history = History {
            incarnation: [0; 16],
            version: 1,
            enrollment: None,
        };
        let addr = |i| SessionAddr(format!("{i:016x}"));
        let summary = Arc::new(SealedSummary::new(history.clone(), 42, &[]));
        for i in 0..SESSION_LIMIT {
            cache.put(addr(i), Arc::clone(&summary));
        }
        assert!(cache.get(&addr(0), &history, 42).is_some());
        cache.put(addr(SESSION_LIMIT), Arc::clone(&summary));
        assert!(cache.get(&addr(1), &history, 42).is_none());
        assert!(cache.get(&addr(0), &history, 42).is_some());
        assert!(cache.get(&addr(SESSION_LIMIT), &history, 42).is_some());
        assert_eq!(cache.0.lock().unwrap().summaries.len(), SESSION_LIMIT);
    }
}

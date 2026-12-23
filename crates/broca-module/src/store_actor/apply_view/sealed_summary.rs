use broca_core::compaction_v2::protocol::{
    part::{PartBody, ToolStatus},
    read::Role,
};
use broca_protocol::content::{ContentBlock, Role as StoredRole};
use broca_session_store::{
    backend::{SessionAddr, SessionBackend},
    record::EnrollmentOverlayRef,
    session::{Session, StoredEntry},
};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

use super::summary_files::SummaryFiles;

pub(super) const RUNNING_LIMIT: usize = 64;
const SESSION_LIMIT: usize = 4096;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct History {
    pub(super) incarnation: [u8; 16],
    pub(super) version: u64,
    pub(super) enrollment: Option<EnrollmentOverlayRef>,
}

impl History {
    /// Names the history that replaces this one.
    #[cfg(test)]
    pub(super) fn replaced(&mut self) {
        self.version += 1;
    }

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
#[derive(Debug, Clone, PartialEq)]
pub(in crate::store_actor) struct SealedSummary {
    pub(super) history: History,
    /// Exclusive end. The last sealed entry is read with the window rather than summarized:
    /// a sealed tool call can read its result from the next message.
    pub(super) before: u64,
    /// `None` when the running entries do not fit. Check against the full transcript instead.
    pub(super) running: Option<Vec<u64>>,
    pub(super) last_visible: Option<u64>,
    pub(super) last_non_system: Option<u64>,
    /// The newest summarized message that has an id, and its id, which tells whether a summary
    /// read back from disk still fits (see `summary_files`).
    pub(super) newest: Option<(u64, String)>,
}

/// Shared across actors. Closing an idle actor leaves its summary available for reopen.
#[derive(Default)]
pub(crate) struct SealedSummaryCache {
    cache: Mutex<Cache>,
    /// Where the summaries of long histories are kept for the next start.
    files: Option<Arc<SummaryFiles>>,
    /// How many messages the builds beside the actors have read.
    #[cfg(test)]
    pub(in crate::store_actor) read_by_builds: std::sync::atomic::AtomicU64,
}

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
    /// A cache that also keeps the summaries of long histories on disk under `state_root`.
    pub(crate) fn kept_under(state_root: &std::path::Path) -> Self {
        Self {
            files: Some(Arc::new(SummaryFiles::under(state_root))),
            ..Self::default()
        }
    }

    pub(in crate::store_actor) fn files(&self) -> Option<&Arc<SummaryFiles>> {
        self.files.as_ref()
    }

    pub(super) fn get(
        &self,
        address: &SessionAddr,
        history: &History,
        before: u64,
    ) -> Option<Arc<SealedSummary>> {
        let mut cache = self.cache.lock().unwrap();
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

    /// Keeps `summary`, just built or extended.
    pub(super) fn put(&self, address: SessionAddr, summary: Arc<SealedSummary>) {
        if let Some(files) = &self.files {
            // The actor reads a shorter history again itself (see `build`).
            if summary.before > super::build::SUMMARIZED_INLINE {
                files.save(address.clone(), Arc::clone(&summary));
            }
        }
        let mut cache = self.cache.lock().unwrap();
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

    /// Forgets the session at `address`, which was deleted, moved away or archived.
    pub(crate) fn forget(&self, address: &SessionAddr) {
        self.remove(address);
        if let Some(files) = &self.files {
            files.remove(address);
        }
    }

    pub(crate) fn remove(&self, address: &SessionAddr) {
        self.cache.lock().unwrap().summaries.remove(address);
    }

    #[cfg(test)]
    pub(in crate::store_actor) fn contains(&self, address: &SessionAddr) -> bool {
        self.cache.lock().unwrap().summaries.contains_key(address)
    }

    pub(super) fn forget_stale(&self, address: &SessionAddr, history: &History, before: u64) {
        let mut cache = self.cache.lock().unwrap();
        if cache.summaries.get(address).is_some_and(|cached| {
            cached.summary.history != *history || cached.summary.before > before
        }) {
            cache.summaries.remove(address);
        }
    }
}

impl SealedSummary {
    /// A summary of nothing yet, for a session whose first message has number `first`.
    pub(super) fn new(history: History, first: u64) -> Self {
        Self {
            history,
            before: first,
            running: Some(Vec::new()),
            last_visible: None,
            last_non_system: None,
            newest: None,
        }
    }

    pub(super) fn add(&mut self, stored: &StoredEntry) -> Result<(), String> {
        let (visible, system, running) = if let Some(visible) = plain_text_visibility(stored) {
            (visible, stored.message.role == StoredRole::System, false)
        } else {
            let entry = crate::store_entries::project(stored)?;
            let mut visible = entry.parts.iter().filter(|part| !part.omitted).peekable();
            (
                visible.peek().is_some(),
                entry.role == Role::System,
                visible.any(|part| {
                    matches!(&part.body, PartBody::Tool(tool) if !matches!(tool.status,
                        ToolStatus::Completed | ToolStatus::Error | ToolStatus::Denied))
                }),
            )
        };
        if let Some(facts) = &stored.state.facts {
            match &mut self.newest {
                Some((ordinal, mid)) => {
                    *ordinal = stored.ordinal;
                    mid.clone_from(&facts.mid);
                }
                none => *none = Some((stored.ordinal, facts.mid.clone())),
            }
        }
        if visible {
            // The planner protects these original entries, not the last entries that
            // survive the view. Refusing their removal doesn't search for replacements.
            self.last_visible = Some(stored.ordinal);
            if !system {
                self.last_non_system = Some(stored.ordinal);
            }
        }
        if let Some(ordinals) = self.running.as_mut().filter(|_| running) {
            if ordinals.len() == RUNNING_LIMIT {
                self.running = None;
            } else {
                ordinals.push(stored.ordinal);
            }
        }
        Ok(())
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
            + self.newest.as_ref().map_or(0, |(_, mid)| mid.capacity())
    }
}

/// A nonempty text block becomes a visible part even if cleaning empties its text. A tool
/// result alone adds no part. If there's a tool call or metadata to decode, use the normal
/// projection so the summary sees the same output status and errors as a full read.
fn plain_text_visibility(entry: &StoredEntry) -> Option<bool> {
    let facts = entry.state.facts.as_ref()?;
    facts.written_at_ms?;
    if facts.marks.is_some() || facts.generated_under.is_some() || !entry.state.delivered.is_empty()
    {
        return None;
    }
    let mut visible = false;
    for block in &entry.message.content {
        match block {
            ContentBlock::Text { text } | ContentBlock::TextWithState { text, .. } => {
                visible |= !text.is_empty();
            }
            ContentBlock::ToolResult(_) => {}
            _ => return None,
        }
    }
    Some(visible)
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
        let summary = Arc::new(SealedSummary::new(history.clone(), 1));
        for i in 0..SESSION_LIMIT {
            cache.put(addr(i), Arc::clone(&summary));
        }
        assert!(cache.get(&addr(0), &history, 42).is_some());
        cache.put(addr(SESSION_LIMIT), Arc::clone(&summary));
        assert!(cache.get(&addr(1), &history, 42).is_none());
        assert!(cache.get(&addr(0), &history, 42).is_some());
        assert!(cache.get(&addr(SESSION_LIMIT), &history, 42).is_some());
        assert_eq!(cache.cache.lock().unwrap().summaries.len(), SESSION_LIMIT);
    }
}

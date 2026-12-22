//! Where the reads of unfinished runs' statuses got to in their records.
//!
//! A run's status is worked out from every record of the run, in order. Callers ask for it again
//! and again while the run goes on: whoever waits for it polls `run.status` or `send.status`, and
//! each page of an app asks for `session.head`. Each answer used to walk the run from its start,
//! so a long run's status cost more at every step, and once a compaction cut had moved the
//! run's start into sealed history, each answer read all of it back from storage. A walk only
//! ever goes forward, so what it came to is kept here, and the next read goes on with the records
//! written since.
//!
//! **Kept true.** A walk is kept under the session's incarnation and history version and the
//! writer that wrote the records (the head's generation), with the last record it walked. Under
//! one writer and one history version a session's records are only ever added to: a seal moves
//! them and keeps their seqs, a revert moves the history version, and a session deleted and
//! created again has another incarnation. A caller's read makes every record durable before it
//! is walked, and an unsynced tail a failed writer leaves is another generation's. A read of the
//! session at an earlier point than the walk (`KeptWalks::get`) walks the run itself.
//!
//! **Bounded** by [`KeptWalks::CAPACITY`] sessions, one run each (only a session's latest run is
//! unfinished), and [`KeptWalks::MAX_WALK_BYTES`] for each walk: one that holds more is not kept.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use broca_session_store::codec::Id128;

use super::{RunWalk, SettledKey};

#[cfg(test)]
thread_local! {
    /// How many records this thread's status reads walked.
    pub(super) static WALKED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// The walks of unfinished runs, by session address.
#[derive(Default)]
pub(crate) struct KeptWalks(Mutex<Kept>);

#[derive(Default)]
struct Kept {
    walks: HashMap<String, KeptWalk>,
    clock: u64,
}

struct KeptWalk {
    key: SettledKey,
    /// The writer whose records were walked.
    generation: Id128,
    /// The seq of the last record walked.
    through: u64,
    walked: Arc<RunWalk>,
    bytes: usize,
    used: u64,
}

impl KeptWalks {
    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.0.lock().expect("kept walks").walks.len()
    }

    /// How many sessions' walks are kept, the least recently used forgotten first: the sessions
    /// with a run going on that callers ask about.
    pub(crate) const CAPACITY: usize = 256;

    /// The most one walk may hold. What it holds is the run's frozen render config, its usage by
    /// model and the calls of its latest step, a few kilobytes: only a run with many undelivered
    /// steers or held calls comes near this.
    pub(crate) const MAX_WALK_BYTES: usize = 64 * 1024;

    fn lock(&self) -> std::sync::MutexGuard<'_, Kept> {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// The walk kept of the run `key` names, whose records `generation` wrote, with the seq of
    /// the last record it walked, for a read of the session up to but not including `next_seq`.
    pub(super) fn get(
        &self,
        key: &SettledKey,
        generation: Id128,
        next_seq: u64,
    ) -> Option<(Arc<RunWalk>, u64)> {
        let mut kept = self.lock();
        kept.clock += 1;
        let clock = kept.clock;
        let walk = kept.walks.get_mut(&key.0)?;
        if walk.key != *key || walk.generation != generation || walk.through >= next_seq {
            return None;
        }
        walk.used = clock;
        Some((Arc::clone(&walk.walked), walk.through))
    }

    /// Keeps `walked`, the walk of the run `key` names through the record at `through`, unless
    /// the same run's walk is kept further on.
    pub(super) fn keep(&self, key: &SettledKey, generation: Id128, through: u64, walked: &RunWalk) {
        let bytes = walked.heap_bytes();
        let mut kept = self.lock();
        if kept.walks.get(&key.0).is_some_and(|walk| {
            walk.key == *key && walk.generation == generation && walk.through >= through
        }) {
            return;
        }
        if bytes > Self::MAX_WALK_BYTES {
            kept.walks.remove(&key.0);
            return;
        }
        if !kept.walks.contains_key(&key.0) && kept.walks.len() == Self::CAPACITY {
            let oldest = kept
                .walks
                .iter()
                .min_by_key(|(_, walk)| walk.used)
                .map(|(addr, _)| addr.clone());
            if let Some(oldest) = oldest {
                kept.walks.remove(&oldest);
            }
        }
        kept.clock += 1;
        let used = kept.clock;
        kept.walks.insert(
            key.0.clone(),
            KeptWalk {
                key: key.clone(),
                generation,
                through,
                walked: Arc::new(walked.clone()),
                bytes,
                used,
            },
        );
    }

    /// Forgets the walk of the session at `addr`: its run ended.
    pub(super) fn forget(&self, addr: &str) {
        self.lock().walks.remove(addr);
    }

    /// What the kept walks hold, as they were measured when kept.
    pub(super) fn bytes(&self) -> usize {
        self.lock()
            .walks
            .values()
            .map(|walk| std::mem::size_of::<KeptWalk>() + walk.bytes)
            .sum()
    }
}

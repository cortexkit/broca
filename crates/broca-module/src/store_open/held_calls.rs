//! What stored sessions say about calls their providers hold, kept while they stay where they were
//! read.
//!
//! The late-results puller asks every few seconds for as long as a provider works on a call, which
//! can be hours, and an answer the session's actor doesn't hold in memory replays the open log and
//! may go on into sealed history. A session waiting for the call writes nothing meanwhile, so each
//! of those answers was the same.
//!
//! **Kept true.** An answer is kept under the position it was read at and the calls it was asked
//! for. A position names one head version and one length of one log, and neither changes once
//! written, so a read there gives the same answer again. Failures aren't kept.
//!
//! **Bounded** by [`SESSIONS`], one answer each, and [`MAX_BYTES`] over all of them, the ones asked
//! for least recently forgotten first.

use std::sync::{Arc, Mutex};

use broca_session_store::session::Position;

use crate::late_results_puller::HeldCallRecords;

const SESSIONS: usize = 64;
const MAX_BYTES: usize = 8 * 1024 * 1024;

struct Kept {
    addr: String,
    at: Position,
    call_keys: Vec<String>,
    held: Arc<HeldCallRecords>,
    bytes: usize,
}

/// The kept answers, the ones asked for most recently last.
#[derive(Default)]
pub(super) struct KeptHeldCalls(Mutex<Vec<Kept>>);

impl KeptHeldCalls {
    fn lock(&self) -> std::sync::MutexGuard<'_, Vec<Kept>> {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub(super) fn get(
        &self,
        addr: &str,
        at: Position,
        call_keys: &[String],
    ) -> Option<Arc<HeldCallRecords>> {
        let mut kept = self.lock();
        let index = kept.iter().position(|kept| kept.addr == addr)?;
        if kept[index].at != at || kept[index].call_keys != call_keys {
            return None;
        }
        let entry = kept.remove(index);
        let held = Arc::clone(&entry.held);
        kept.push(entry);
        Some(held)
    }

    pub(super) fn keep(
        &self,
        addr: String,
        at: Position,
        call_keys: &[String],
        held: &Arc<HeldCallRecords>,
    ) {
        let bytes = held.held_bytes();
        let mut kept = self.lock();
        kept.retain(|kept| kept.addr != addr);
        if bytes > MAX_BYTES {
            return;
        }
        kept.push(Kept {
            addr,
            at,
            call_keys: call_keys.to_vec(),
            held: Arc::clone(held),
            bytes,
        });
        while kept.len() > SESSIONS || kept.iter().map(|kept| kept.bytes).sum::<usize>() > MAX_BYTES
        {
            kept.remove(0);
        }
    }
}

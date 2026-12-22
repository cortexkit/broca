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

#[cfg(test)]
mod tests {
    use super::*;
    use broca_session_store::codec::Id128;

    fn at(len: u64) -> Position {
        Position {
            version: 1,
            log: Id128([7; 16]),
            len,
        }
    }

    fn held(bytes: usize) -> Arc<HeldCallRecords> {
        Arc::new(HeldCallRecords::of_foreign(vec!["x".repeat(bytes)]))
    }

    /// The same session at the same position gives another answer for other calls.
    #[test]
    fn an_answer_serves_only_the_calls_and_the_position_it_was_read_for() {
        let kept = KeptHeldCalls::default();
        let (one, two) = (["a".to_owned()], ["a".to_owned(), "b".to_owned()]);
        kept.keep("s".into(), at(1), &one, &held(1));
        assert!(kept.get("s", at(1), &one).is_some());
        assert!(kept.get("s", at(1), &two).is_none());
        assert!(kept.get("s", at(2), &one).is_none());
        assert!(kept.get("t", at(1), &one).is_none());
    }

    /// The answer asked for least recently goes first, and one that alone is too large isn't kept.
    #[test]
    fn kept_answers_stay_within_their_number_and_bytes() {
        let kept = KeptHeldCalls::default();
        let calls = ["a".to_owned()];
        for session in 0..SESSIONS {
            kept.keep(session.to_string(), at(1), &calls, &held(1));
        }
        assert!(kept.get("0", at(1), &calls).is_some());
        kept.keep("one more".into(), at(1), &calls, &held(1));
        assert!(kept.get("0", at(1), &calls).is_some());
        assert!(kept.get("1", at(1), &calls).is_none());
        assert_eq!(kept.lock().len(), SESSIONS);

        for session in ["large", "larger"] {
            kept.keep(session.into(), at(1), &calls, &held(MAX_BYTES * 3 / 5));
        }
        assert!(kept.get("large", at(1), &calls).is_none());
        assert!(kept.get("larger", at(1), &calls).is_some());
        assert!(kept.lock().iter().map(|kept| kept.bytes).sum::<usize>() <= MAX_BYTES);

        kept.keep("larger".into(), at(2), &calls, &held(MAX_BYTES + 1));
        assert!(kept.get("larger", at(1), &calls).is_none());
        assert!(kept.get("larger", at(2), &calls).is_none());
    }
}

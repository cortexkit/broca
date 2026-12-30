//! What stored sessions say about calls their providers hold, kept while they stay where they were
//! read.
//!
//! The late-results puller asks every few seconds for as long as a provider works on a call, which
//! can be hours, and an answer the session's actor doesn't hold in memory replays the open log and
//! may go on into sealed history. A session waiting for the call writes nothing meanwhile, so each
//! of those answers was the same.
//!
//! **Kept true.** An answer is kept under the position it was read at, with the calls it was read
//! for. A position names one head version and one length of one log, and neither changes once
//! written, so a read there gives the same answer again. Failures aren't kept.
//!
//! **One answer for all who ask.** Each provider's puller asks for its own calls, and the sweep of
//! old registrations asks for the calls of its page. So an answer serves any of the calls it was
//! read for, and a read for one more call goes over all of them: with one answer for each set of
//! calls, two providers of one session would each forget the other's.
//!
//! **Bounded** by [`MAX_BYTES`] over all of them, the ones asked for least recently forgotten first.
//! The puller asks for every session in the same order each round, so a bound that is one session
//! too small would forget each answer just before it is asked for again. That is why
//! [`SESSIONS`] is far above the number of sessions that wait for a call at once, and why an
//! answer holds only what is asked about its calls (see `HeldCallRecords`).

use std::sync::{Arc, Mutex};

use broca_session_store::session::Position;

use crate::late_results_puller::HeldCallRecords;

/// Answers so small that their bytes would never add up still end somewhere.
const SESSIONS: usize = 10_000;
const MAX_BYTES: usize = 8 * 1024 * 1024;

struct Kept {
    addr: String,
    at: Position,
    /// Every call the answer was read for, also those it knows nothing about.
    call_keys: Vec<String>,
    held: Arc<HeldCallRecords>,
    bytes: usize,
}

#[derive(Default)]
struct Answers {
    /// The ones asked for most recently last.
    kept: std::collections::VecDeque<Kept>,
    /// The bytes of all of them.
    bytes: usize,
}

impl Answers {
    fn take(&mut self, index: usize) -> Option<Kept> {
        let taken = self.kept.remove(index)?;
        self.bytes -= taken.bytes;
        Some(taken)
    }

    fn put(&mut self, kept: Kept) {
        self.bytes += kept.bytes;
        self.kept.push_back(kept);
    }

    fn position(&self, addr: &str) -> Option<usize> {
        self.kept.iter().position(|kept| kept.addr == addr)
    }
}

/// The kept answers.
#[derive(Default)]
pub(super) struct KeptHeldCalls(Mutex<Answers>);

impl KeptHeldCalls {
    fn lock(&self) -> std::sync::MutexGuard<'_, Answers> {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// The answer kept at `at`, if it was read for all of `call_keys`. Otherwise the calls to read
    /// there together: `call_keys` and those the kept answer was read for, so that the new answer
    /// serves everybody who asks.
    pub(super) fn get(
        &self,
        addr: &str,
        at: Position,
        call_keys: &[String],
    ) -> Result<Arc<HeldCallRecords>, Vec<String>> {
        let mut answers = self.lock();
        let kept = answers
            .position(addr)
            .filter(|index| answers.kept[*index].at == at)
            .and_then(|index| answers.take(index));
        let Some(kept) = kept else {
            return Err(call_keys.to_vec());
        };
        let more: Vec<&String> = call_keys
            .iter()
            .filter(|key| !kept.call_keys.contains(key))
            .collect();
        let answer = if more.is_empty() {
            Ok(Arc::clone(&kept.held))
        } else {
            Err(kept.call_keys.iter().chain(more).cloned().collect())
        };
        answers.put(kept);
        answer
    }

    pub(super) fn keep(
        &self,
        addr: String,
        at: Position,
        call_keys: &[String],
        held: &Arc<HeldCallRecords>,
    ) {
        let keys = call_keys.iter().map(|key| key.capacity()).sum::<usize>();
        let bytes = held.held_bytes() + keys;
        let mut answers = self.lock();
        if let Some(index) = answers.position(&addr) {
            answers.take(index);
        }
        if bytes > MAX_BYTES {
            return;
        }
        answers.put(Kept {
            addr,
            at,
            call_keys: call_keys.to_vec(),
            held: Arc::clone(held),
            bytes,
        });
        while answers.kept.len() > SESSIONS || answers.bytes > MAX_BYTES {
            answers.take(0);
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

    fn calls(names: &[&str]) -> Vec<String> {
        names.iter().map(|name| (*name).to_owned()).collect()
    }

    /// An answer says nothing about a call it wasn't read for, nor about the session elsewhere.
    #[test]
    fn an_answer_serves_only_the_calls_and_the_position_it_was_read_for() {
        let kept = KeptHeldCalls::default();
        let (one, two) = (calls(&["a"]), calls(&["a", "b"]));
        kept.keep("s".into(), at(1), &one, &held(1));
        assert!(kept.get("s", at(1), &one).is_ok());
        assert_eq!(kept.get("s", at(1), &two).unwrap_err(), two);
        assert_eq!(kept.get("s", at(2), &one).unwrap_err(), one);
        assert_eq!(kept.get("t", at(1), &one).unwrap_err(), one);
        assert!(kept.get("s", at(1), &one).is_ok());
    }

    /// Two providers that hold calls of one session each ask for their own, round after round.
    /// The second read covers both, so no later round reads.
    #[test]
    fn askers_for_different_calls_of_a_session_share_an_answer() {
        let kept = KeptHeldCalls::default();
        let mut reads = Vec::new();
        for _ in 0..3 {
            for asked in [calls(&["a", "b"]), calls(&["c"]), calls(&["b", "a"])] {
                if let Err(keys) = kept.get("s", at(1), &asked) {
                    kept.keep("s".into(), at(1), &keys, &held(1));
                    reads.push(keys);
                }
            }
        }
        assert_eq!(reads, [calls(&["a", "b"]), calls(&["a", "b", "c"])]);
    }

    /// The puller asks for all sessions in one order, round after round. Every round after the
    /// first finds each answer, also when more chats wait than fit a small list.
    #[test]
    fn every_answer_of_many_waiting_chats_is_found_again_in_the_next_round() {
        let kept = KeptHeldCalls::default();
        let calls = ["a".to_owned()];
        for round in 0..3 {
            for session in 0..500 {
                let addr = session.to_string();
                let found = kept.get(&addr, at(1), &calls).is_ok();
                assert_eq!(found, round > 0, "round {round}, session {session}");
                if !found {
                    kept.keep(addr, at(1), &calls, &held(1));
                }
            }
        }
    }

    /// The answer asked for least recently goes first, and one that alone is too large isn't kept.
    #[test]
    fn kept_answers_stay_within_their_bytes() {
        let kept = KeptHeldCalls::default();
        let calls = ["a".to_owned()];
        let quarter = |session: &str| {
            kept.keep(session.into(), at(1), &calls, &held(MAX_BYTES / 4 - 1_000));
        };
        for session in ["0", "1", "2", "3"] {
            quarter(session);
        }
        assert!(kept.get("0", at(1), &calls).is_ok());
        quarter("one more");
        assert!(kept.get("0", at(1), &calls).is_ok());
        assert!(kept.get("1", at(1), &calls).is_err());
        assert!(kept.get("2", at(1), &calls).is_ok());

        for session in ["large", "larger"] {
            kept.keep(session.into(), at(1), &calls, &held(MAX_BYTES * 3 / 5));
        }
        assert!(kept.get("large", at(1), &calls).is_err());
        assert!(kept.get("larger", at(1), &calls).is_ok());
        let counted = |kept: &KeptHeldCalls| {
            let answers = kept.lock();
            let sum = answers.kept.iter().map(|kept| kept.bytes).sum::<usize>();
            assert_eq!(answers.bytes, sum);
            sum
        };
        assert!(counted(&kept) <= MAX_BYTES);

        kept.keep("larger".into(), at(2), &calls, &held(MAX_BYTES + 1));
        assert!(kept.get("larger", at(1), &calls).is_err());
        assert!(kept.get("larger", at(2), &calls).is_err());
        assert_eq!(counted(&kept), 0);
    }
}

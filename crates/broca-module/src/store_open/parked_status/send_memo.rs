use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use broca_protocol::BindIdentity;
use broca_session_store::held::HeldBytes;
use broca_wire::{MemoryCache, ParkedSendStatusCounts};

use crate::store_reads::StoreReadRequest;

const MAX_ENTRIES: usize = 1024;
const MAX_BYTES: usize = 2 * 1024 * 1024;

#[derive(Clone, PartialEq, Eq, Hash)]
struct Key {
    session: BindIdentity,
    run_id: Option<String>,
    send_id: String,
    operation: u8,
}

impl Key {
    fn of(session: &BindIdentity, request: &StoreReadRequest) -> Option<Self> {
        let (run, send, operation) = match request {
            StoreReadRequest::SendStatus {
                assigned, send_id, ..
            } => (assigned.as_ref(), send_id.clone(), 0),
            StoreReadRequest::RunStatus(run) => (Some(run), String::new(), 1),
            StoreReadRequest::RunStatusReply(run) => (Some(run), String::new(), 2),
            // Authorization projects fewer fields than status. Its receipts must not
            // satisfy a later status lookup that expects those omitted fields.
            StoreReadRequest::AuthorizationRead(access) => match (&access.send, &access.run) {
                (Some((run, send)), _) => (run.as_ref(), send.clone(), 3),
                (None, run) => (Some(run.as_ref()?), String::new(), 4),
            },
            _ => return None,
        };
        Some(Self {
            session: session.clone(),
            run_id: run.map(|run| run.0.clone()),
            send_id: send,
            operation,
        })
    }

    fn heap_bytes(&self) -> usize {
        self.session.project_root.capacity()
            + self.session.harness.capacity()
            + self.session.session.capacity()
            + self.run_id.heap_bytes()
            + self.send_id.heap_bytes()
    }
}

struct Entry<T> {
    bytes: usize,
    used: u64,
    facts: Arc<T>,
}

/// Indexed receipts and small record ranges at the enclosing cache's verified position. The
/// actual reply, including sender resolution and ownership, is always computed at read time.
pub(super) struct SendMemo<T> {
    entries: HashMap<Key, Entry<T>>,
    order: BTreeMap<u64, Key>,
    clock: u64,
    bytes: usize,
    hits: u64,
    misses: u64,
}

impl<T> Default for SendMemo<T> {
    fn default() -> Self {
        Self {
            entries: HashMap::new(),
            order: BTreeMap::new(),
            clock: 0,
            bytes: 0,
            hits: 0,
            misses: 0,
        }
    }
}

impl<T> SendMemo<T> {
    pub(super) fn get(
        &mut self,
        session: &BindIdentity,
        request: &StoreReadRequest,
        position_matches: bool,
    ) -> Option<Arc<T>> {
        position_matches
            .then(|| Key::of(session, request))
            .flatten()
            .and_then(|key| {
                let entry = self.entries.get_mut(&key)?;
                self.clock += 1;
                let used = std::mem::replace(&mut entry.used, self.clock);
                let (_, key) = self
                    .order
                    .remove_entry(&used)
                    .expect("each send reply has an order key");
                self.order.insert(self.clock, key);
                Some(Arc::clone(&entry.facts))
            })
    }

    pub(super) fn count(&mut self, hit: bool) {
        if hit {
            self.hits += 1;
        } else {
            self.misses += 1;
        }
    }

    pub(super) fn keep(
        &mut self,
        session: &BindIdentity,
        request: &StoreReadRequest,
        facts: T,
        fact_bytes: usize,
    ) {
        let Some(key) = Key::of(session, request) else {
            return;
        };
        let bytes = std::mem::size_of::<(Key, Entry<T>)>()
            + std::mem::size_of::<(u64, Key)>()
            + 2 * key.heap_bytes()
            + 2 * std::mem::size_of::<usize>()
            + fact_bytes;
        if bytes > MAX_BYTES {
            return;
        }
        self.clock += 1;
        if let Some(old) = self.entries.insert(
            key.clone(),
            Entry {
                bytes,
                used: self.clock,
                facts: Arc::new(facts),
            },
        ) {
            self.order.remove(&old.used);
            self.bytes -= old.bytes;
        }
        self.order.insert(self.clock, key);
        self.bytes += bytes;
        while self.entries.len() > MAX_ENTRIES || self.bytes > MAX_BYTES {
            let (_, oldest) = self
                .order
                .pop_first()
                .expect("an over-cap cache has entries");
            let old = self
                .entries
                .remove(&oldest)
                .expect("each order key has a send reply");
            self.bytes -= old.bytes;
        }
    }

    pub(super) fn remove_session(&mut self, session: &BindIdentity) {
        self.entries.retain(|key, entry| {
            if &key.session == session {
                self.order.remove(&entry.used);
                self.bytes -= entry.bytes;
                false
            } else {
                true
            }
        });
    }

    pub(super) fn memory(&self) -> ParkedSendStatusCounts {
        ParkedSendStatusCounts {
            hits: self.hits,
            misses: self.misses,
            held: MemoryCache {
                entries: self.entries.len() as u64,
                max_entries: MAX_ENTRIES as u64,
                estimated_bytes: self.bytes as u64,
                counted_bytes: Some(self.bytes as u64),
                max_bytes: Some(MAX_BYTES as u64),
                ..Default::default()
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parked_send_memo_evicts_by_size_and_drops_all_replies_at_a_moved_position() {
        let key = BindIdentity::new("/repo", "broca", "first");
        let other = BindIdentity::new("/repo", "broca", "second");
        let mut memo = SendMemo::default();
        let request = |send_id| StoreReadRequest::SendStatus {
            assigned: None,
            send_id,
            principal: None,
            include_replaced: false,
            recheck_access: false,
        };
        let short = request("short".into());
        memo.keep(&key, &short, (), 0);
        for n in 0..(MAX_BYTES / (8 * 1024)) {
            memo.keep(
                &key,
                &request(format!("{n}-{}", "x".repeat(8 * 1024))),
                (),
                0,
            );
        }
        let memory = memo.memory().held;
        assert!(memory.counted_bytes.unwrap() <= MAX_BYTES as u64);
        assert!((1..MAX_ENTRIES as u64).contains(&memory.entries));
        assert!(
            memo.get(&key, &short, true).is_none(),
            "oldest reply was evicted"
        );
        let oversized = request("oversized".into());
        memo.keep(&key, &oversized, (), MAX_BYTES);
        assert!(
            memo.get(&key, &oversized, true).is_none(),
            "one request cannot take the entire cache"
        );
        memo.keep(&other, &short, (), 0);
        memo.remove_session(&key);
        assert_eq!(memo.memory().held.entries, 1);
        assert!(memo.get(&other, &short, true).is_some());
    }
}

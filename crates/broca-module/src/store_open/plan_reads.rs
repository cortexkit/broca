//! Position-checked projections of the two reads that describe a session's plan.

use std::collections::HashMap;
use std::mem::size_of;
use std::sync::{Arc, Mutex};

use broca_protocol::BindIdentity;
use broca_records::session_storage::StorageClass;
use broca_session_loop::parts::Parts;
use broca_session_store::backend::SessionBackend;
use broca_session_store::head::Residence;
use broca_session_store::session::{Position, Session};
use broca_wire::MemoryCache;

use crate::store_plan_change::BaselineFacts;
use crate::store_plan_view::{self, Error};
use crate::store_reads::{StoreReadReply, StoreReadRequest};

use super::StoreRuntime;

const MAX_ENTRIES: usize = 1024;
const MAX_BYTES: usize = 8 * 1024 * 1024;
const MAX_REPLY_BYTES: usize = 512 * 1024;

#[derive(Clone)]
enum PlanView {
    Ready(Arc<[u8]>),
    NoPlan,
    TooLarge,
}

#[derive(Clone, Default)]
struct Facts {
    plan: Option<PlanView>,
    baseline: Option<Arc<[u8]>>,
}

impl Facts {
    fn reply(&self, request: &StoreReadRequest) -> Option<StoreReadReply> {
        match request {
            StoreReadRequest::PlanView => {
                Some(StoreReadReply::PlanView(match self.plan.as_ref()? {
                    PlanView::Ready(bytes) => Ok(serde_json::from_slice(bytes).ok()?),
                    PlanView::NoPlan => Err(Error::NoPlan),
                    PlanView::TooLarge => Err(Error::TooLarge),
                }))
            }
            StoreReadRequest::Baseline => Some(StoreReadReply::Baseline(Ok(
                serde_json::from_slice(self.baseline.as_ref()?).ok()?,
            ))),
            _ => None,
        }
    }

    fn bytes(&self) -> usize {
        let size = |bytes: &Arc<[u8]>| bytes.len() + 2 * size_of::<usize>();
        self.baseline.as_ref().map_or(0, size)
            + match &self.plan {
                Some(PlanView::Ready(bytes)) => size(bytes),
                _ => 0,
            }
    }
}

struct Entry {
    class: StorageClass,
    at: Position,
    facts: Facts,
    bytes: usize,
    used: u64,
}

#[derive(Default)]
struct Kept {
    entries: HashMap<BindIdentity, Entry>,
    bytes: usize,
    clock: u64,
}

/// Keeps only verified replies or caller-independent facts. Errors from reading storage or
/// setup parts are not kept: those parts can become readable without changing the log.
#[derive(Default)]
pub(crate) struct PlanReads(Mutex<Kept>);

impl PlanReads {
    pub(super) fn has(&self, key: &BindIdentity) -> bool {
        self.0.lock().unwrap().entries.contains_key(key)
    }

    fn get(&self, key: &BindIdentity, class: StorageClass, at: Position) -> Option<Facts> {
        let mut kept = self.0.lock().unwrap();
        kept.clock += 1;
        let used = kept.clock;
        let entry = kept
            .entries
            .get_mut(key)
            .filter(|entry| entry.class == class && entry.at == at)?;
        entry.used = used;
        Some(entry.facts.clone())
    }

    pub(super) fn reply(
        &self,
        key: &BindIdentity,
        class: StorageClass,
        at: Position,
        request: &StoreReadRequest,
    ) -> Option<StoreReadReply> {
        self.get(key, class, at)?.reply(request)
    }

    /// Remember a successful read from the actor or from the fallback view, including when a
    /// setup part that was previously unreadable has become available at the same position.
    pub(crate) fn observe<B: SessionBackend>(
        &self,
        key: &BindIdentity,
        class: StorageClass,
        session: &Session<B>,
        reply: &StoreReadReply,
    ) {
        if !matches!(
            reply,
            StoreReadReply::PlanView(_) | StoreReadReply::Baseline(_)
        ) || !can_keep(session)
        {
            return;
        }
        let at = session.position();
        let old = self.get(key, class, at).unwrap_or_default();
        let mut facts = Facts::default();
        match reply {
            StoreReadReply::Baseline(Ok(baseline)) if old.baseline.is_none() => {
                facts.baseline = encode_baseline(baseline.as_deref());
            }
            StoreReadReply::PlanView(plan) if old.plan.is_none() => {
                facts.plan = encode_plan(plan);
            }
            _ => {}
        }
        if facts.plan.is_some() || facts.baseline.is_some() {
            self.keep(key, class, at, facts);
        }
    }

    /// Learn from session state already validated by replay or by the actor, never from a head
    /// alone. A queued send that can expire may require opening even when the log doesn't change.
    pub(crate) async fn learn<B: SessionBackend>(
        &self,
        key: &BindIdentity,
        class: StorageClass,
        session: &Session<B>,
        parts: &dyn Parts,
        closing: bool,
    ) {
        if !can_keep(session) {
            return;
        }
        let at = session.position();
        let old = self.get(key, class, at).unwrap_or_default();
        let mut facts = Facts::default();
        if old.baseline.is_none() {
            facts.baseline = crate::store_plan_change::baseline(session, parts)
                .ok()
                .and_then(|facts| encode_baseline(facts.as_ref()));
        }
        if old.plan.is_none() {
            let built = if closing {
                use futures::FutureExt as _;
                // A writer may have dropped old ledger records or message content. Do not
                // read the whole open log to fill a cache before releasing the actor slot.
                let memory = session.in_memory();
                let reply = store_plan_view::build(session, parts).now_or_never();
                reply.filter(|_| !memory.refused())
            } else {
                Some(store_plan_view::build(session, parts).await)
            };
            facts.plan = built.as_ref().and_then(encode_plan);
        }
        if facts.plan.is_some() || facts.baseline.is_some() {
            self.keep(key, class, at, facts);
        }
    }

    fn keep(&self, key: &BindIdentity, class: StorageClass, at: Position, mut facts: Facts) {
        let mut kept = self.0.lock().unwrap();
        if let Some(old) = kept.entries.remove(key) {
            kept.bytes -= old.bytes;
            if old.class == class && old.at == at {
                facts.plan = old.facts.plan.or(facts.plan);
                facts.baseline = old.facts.baseline.or(facts.baseline);
            }
        }
        let key = key.clone();
        let bytes = size_of::<(BindIdentity, Entry)>()
            + key.project_root.capacity()
            + key.harness.capacity()
            + key.session.capacity()
            + facts.bytes();
        if bytes > MAX_BYTES {
            return;
        }
        kept.clock += 1;
        let used = kept.clock;
        kept.entries.insert(
            key,
            Entry {
                class,
                at,
                facts,
                bytes,
                used,
            },
        );
        kept.bytes += bytes;
        while kept.bytes > MAX_BYTES || kept.entries.len() > MAX_ENTRIES {
            let oldest = kept
                .entries
                .iter()
                .min_by_key(|(_, entry)| entry.used)
                .expect("an over-cap cache has entries")
                .0
                .clone();
            kept.bytes -= kept
                .entries
                .remove(&oldest)
                .expect("the oldest entry is kept")
                .bytes;
        }
    }

    pub(crate) fn memory(&self) -> MemoryCache {
        let kept = self.0.lock().unwrap();
        MemoryCache {
            entries: kept.entries.len() as u64,
            max_entries: MAX_ENTRIES as u64,
            counted_bytes: Some(kept.bytes as u64),
            max_bytes: Some(MAX_BYTES as u64),
            estimated_bytes: (kept.bytes
                + (kept.entries.capacity() - kept.entries.len())
                    * size_of::<(BindIdentity, Entry)>()) as u64,
            ..Default::default()
        }
    }
}

fn can_keep<B: SessionBackend>(session: &Session<B>) -> bool {
    matches!(session.head().residence, Residence::Local(()))
        && !crate::store_actor::recovery_changes_reads(&session.operations)
        && !session
            .operations
            .queue
            .iter()
            .any(|pending| super::recovery::opening_drains(pending, None))
}

/// Store exact-length buffers so the size cap counts the payload, not a JSON estimate of
/// a larger object graph. Only keep values that the reply type reads back without changing bytes.
fn bounded_json(value: &impl serde::Serialize) -> Option<Vec<u8>> {
    let bytes = serde_json::to_vec(value).ok()?;
    (bytes.len() <= MAX_REPLY_BYTES).then_some(bytes)
}

fn checked_decode<T: serde::Serialize + serde::de::DeserializeOwned>(bytes: &[u8]) -> Option<T> {
    let restored: T = serde_json::from_slice(bytes).ok()?;
    (serde_json::to_vec(&restored).ok()? == bytes).then_some(restored)
}

fn encode_plan(reply: &Result<broca_wire::plan_view::PlanViewResponse, Error>) -> Option<PlanView> {
    match reply {
        Ok(reply) => {
            let bytes = bounded_json(reply)?;
            checked_decode::<broca_wire::plan_view::PlanViewResponse>(&bytes)?;
            Some(PlanView::Ready(bytes.into()))
        }
        Err(Error::NoPlan) => Some(PlanView::NoPlan),
        Err(Error::TooLarge) => Some(PlanView::TooLarge),
        Err(Error::Serve(_)) => None,
    }
}

fn encode_baseline(facts: Option<&BaselineFacts>) -> Option<Arc<[u8]>> {
    let bytes = bounded_json(&facts)?;
    let restored: Option<BaselineFacts> = checked_decode(&bytes)?;
    if let (Some(facts), Some(restored)) = (facts, restored) {
        // These are inputs to the owner check and the installed cache declarer, not wire fields.
        if restored.first_run != facts.first_run || restored.first_config != facts.first_config {
            return None;
        }
    }
    Some(bytes.into())
}

impl StoreRuntime {
    pub(super) async fn read_parked_plan(
        &self,
        registry: &crate::LineageRegistry,
        key: &BindIdentity,
        class: StorageClass,
        checked_at: Option<Position>,
        request: &StoreReadRequest,
    ) -> Option<(StoreReadReply, Position)> {
        if registry.slot_state(key).is_some() || !self.plan_reads.has(key) {
            return None;
        }
        // Expiry may have checked retention at a specific cut. Do not serve facts from
        // any other cut, even if a writer has advanced the session since that check.
        let at = match checked_at {
            Some(at) => at,
            None => Session::stored_position(
                &self.backend(class),
                &broca_session_store::backend::SessionAddr(broca_core::session_addr(key)),
                self.deployment(),
            )
            .await
            .ok()??,
        };
        if registry.slot_state(key).is_some() {
            return None;
        }
        Some((self.plan_reads.reply(key, class, at, request)?, at))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plan_reads_enforce_both_cache_caps_and_the_exact_cut() {
        let kept = PlanReads::default();
        let first = BindIdentity::new("/repo", "runner", "first");
        let at = Position {
            version: 1,
            log: broca_session_store::codec::Id128([0; 16]),
            len: 20,
        };
        let class = StorageClass::Ordinary;
        let small = Facts {
            plan: Some(PlanView::NoPlan),
            baseline: None,
        };
        kept.keep(&first, class, at, small.clone());
        assert!(kept.get(&first, StorageClass::Durable, at).is_none());
        assert!(kept
            .get(
                &first,
                class,
                Position {
                    len: at.len + 1,
                    ..at
                }
            )
            .is_none());
        for n in 0..MAX_ENTRIES {
            kept.keep(
                &BindIdentity::new("/repo", "runner", n.to_string()),
                class,
                at,
                small.clone(),
            );
        }
        assert!(kept.get(&first, class, at).is_none());
        assert_eq!(kept.memory().entries, MAX_ENTRIES as u64);

        let kept = PlanReads::default();
        let big = Facts {
            plan: Some(PlanView::Ready(vec![b'x'; MAX_REPLY_BYTES].into())),
            baseline: None,
        };
        kept.keep(&first, class, at, big.clone());
        for n in 0..(MAX_BYTES / MAX_REPLY_BYTES) {
            kept.keep(
                &BindIdentity::new("/repo", "runner", n.to_string()),
                class,
                at,
                big.clone(),
            );
        }
        let memory = kept.memory();
        assert!(kept.get(&first, class, at).is_none());
        assert!(memory.counted_bytes.unwrap() <= MAX_BYTES as u64);
        assert_eq!(memory.entries, (MAX_BYTES / MAX_REPLY_BYTES - 1) as u64);
    }
}

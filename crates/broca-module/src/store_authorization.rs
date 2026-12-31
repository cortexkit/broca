//! Authorization facts of closed sessions, independent of the display head and whole view.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, MutexGuard};

use broca_core::{FirstEpisodeV1, SessionOwnershipV1};
use broca_protocol::BindIdentity;
use broca_records::{
    record::{FrozenFetchOutcome, FrozenPlan},
    session_storage::StorageClass,
};
use broca_session_loop::{owner, parts::Parts, plan};
use broca_session_store::{
    backend::SessionBackend,
    fold::operations::Operations,
    head::Residence,
    held::{serde_heap_bytes, HeldBytes},
    session::{Position, Session},
};
use serde_json::Value;

use crate::reader_admission::{self, ReadPolicy};
use crate::store_reads::{StoreReadReply, StoreReadRequest};

mod payer;
pub(crate) use payer::PayerFacts;

const MAX_ENTRIES: usize = 4096;
// Budget 8 KiB each for 1,024 closed sessions. Most entries are smaller; sessions with many
// principals, senders or readers can still exceed the budget for one entry.
const MAX_BYTES: usize = 8 * 1024 * 1024;
// Rebuild ownership for large plans from the ledger rather than retaining their full plans.
const MAX_FULL_OWNERSHIP_BYTES: usize = 8 * 1024;

#[derive(Default)]
pub(crate) struct AuthorizationCache(Mutex<Kept>);

#[derive(Default)]
struct Kept {
    entries: HashMap<BindIdentity, Entry>,
    order: BTreeMap<u64, BindIdentity>,
    clock: u64,
    bytes: usize,
}

struct Entry {
    class: StorageClass,
    position: Position,
    facts: Arc<AuthorizationFacts>,
    bytes: usize,
    used: u64,
}

pub(crate) struct AuthorizationFacts {
    ownership: Option<OwnershipChecks>,
    full_ownership: Option<SessionOwnershipV1>,
    read_policy: Option<ReadPolicy>,
    payer: Option<PayerFacts>,
}

/// Ownership as the authorization checks see it, without the first episode's tools or plan JSON.
#[derive(Debug, Clone, Default)]
pub struct OwnershipChecks {
    pub(crate) owner: SessionOwnershipV1,
    pub(crate) has_first_episode: bool,
    pub(crate) pending_import: Option<broca_session_store::codec::Id128>,
    pub(crate) first_plan_identity: Option<String>,
    pub(crate) requires_hooks: bool,
    pub(crate) requires_approval: bool,
    // Upload authorization uses the first plan's senders; interrupt grants follow the
    // effective senders, which a plan refresh can change.
    pub(crate) first_senders: Vec<String>,
    pub(crate) interrupt_senders: Vec<String>,
    /// Whether the session's records may have lost who owns it (see [`owner_lost`]).
    pub(crate) owner_lost: bool,
}

/// The refusal of whoever needs the owner of a session that may have lost it. It passes: the next
/// send starts the session's first run, whose sender owns it.
pub(crate) const OWNER_UNKNOWN: &str = "broca could not check who owns this session. Try again.";

/// Whether the ledger folded into `operations` may have lost who owns its session: a repair of
/// its log couldn't rule out lost ledger records, no run ever started and nobody opened it with a
/// plan. A run's start is synced before anything follows it, so this is what a power cut during
/// a session's first write can leave. An import counts as a run and records its owner.
pub(crate) fn may_have_lost_owner(operations: &Operations) -> bool {
    operations.unattributed_risk
        && operations.owner.episodes == 0
        && operations.owner.opened_plan.is_none()
}

/// Whether `session` holds messages of somebody its records no longer name. By its records it is
/// a session nobody has started, which everybody may read. The message that says that a repair
/// lost records is broca's own and doesn't count.
pub(crate) fn owner_lost<B: SessionBackend>(session: &Session<B>) -> bool {
    use broca_protocol::content::Role;
    let conversation = &session.conversation;
    may_have_lost_owner(&session.operations)
        && (conversation.placed > conversation.messages.len() as u64
            || conversation
                .messages
                .iter()
                .zip(&conversation.entries)
                .any(|(message, entry)| {
                    let native = entry.facts.as_ref().is_some_and(|facts| facts.native);
                    !(native && message.role() == Role::User)
                }))
}

impl OwnershipChecks {
    pub(crate) fn from_fold(ownership: SessionOwnershipV1, operations: &Operations) -> Self {
        Self {
            pending_import: operations.pending_import_generation(),
            ..Self::project(ownership)
        }
    }

    /// These checks, for an operation that only the session's owner may ask for.
    pub(crate) fn with_known_owner(self) -> Result<Self, crate::registry::OpenError> {
        if self.owner_lost {
            return Err(crate::registry::OpenError::Classified {
                reason: OWNER_UNKNOWN.into(),
                class: broca_protocol::ErrorClass::Transient,
            });
        }
        Ok(self)
    }

    pub(crate) fn project(ownership: SessionOwnershipV1) -> Self {
        let first = ownership.first_episode.as_ref();
        let opened = ownership
            .latest_manifest
            .as_ref()
            .map(|plan| plan.frozen_plan());
        let frozen = opened
            .as_ref()
            .or_else(|| first.and_then(|first| first.plan.as_deref()));
        let first_senders = frozen
            .map(|frozen| {
                broca_core::admission::plan_senders(&frozen.plan)
                    .into_iter()
                    .map(|sender| sender.module)
                    .collect()
            })
            .unwrap_or_default();
        let plan = frozen
            .and_then(|frozen| serde_json::from_str::<Value>(frozen.plan.as_json_text()).ok());
        let transforms = plan
            .as_ref()
            .and_then(|plan| plan.get("step_transform_items"))
            .and_then(Value::as_array);
        let requires_approval = transforms.is_some_and(|items| {
            items.iter().any(|item| {
                item.get("subscriptions")
                    .and_then(Value::as_array)
                    .is_some_and(|subscriptions| {
                        subscriptions.iter().any(|subscription| {
                            subscription.get("phase").and_then(Value::as_str) == Some("approve")
                        })
                    })
            })
        });
        let mut owner = ownership.for_owner_access();
        owner.reservation = ownership.reservation.clone();
        Self {
            owner,
            has_first_episode: first.is_some(),
            pending_import: None,
            first_plan_identity: frozen.map(|frozen| frozen.plan_identity.clone()),
            requires_hooks: transforms.is_some_and(|items| !items.is_empty()),
            requires_approval,
            first_senders,
            interrupt_senders: ownership
                .effective_senders()
                .into_iter()
                .filter(|sender| sender.interrupt)
                .map(|sender| sender.module)
                .collect(),
            owner_lost: false,
        }
    }

    fn heap_bytes(&self) -> usize {
        serde_heap_bytes(&self.owner)
            + self.first_plan_identity.heap_bytes()
            + self.first_senders.heap_bytes()
            + self.interrupt_senders.heap_bytes()
    }
}

impl AuthorizationFacts {
    pub(crate) fn payer(&self) -> Option<&PayerFacts> {
        self.payer.as_ref()
    }

    pub(crate) fn read_policy(&self) -> Option<&ReadPolicy> {
        self.read_policy.as_ref()
    }

    pub(crate) fn reply(
        &self,
        session: &str,
        request: &StoreReadRequest,
    ) -> Option<StoreReadReply> {
        match request {
            StoreReadRequest::AuthorizationOwnership => {
                Some(StoreReadReply::AuthorizationOwnership(Ok(self
                    .full_ownership
                    .as_ref()?
                    .clone())))
            }
            StoreReadRequest::AuthorizationChecks => Some(StoreReadReply::AuthorizationChecks(Ok(
                Box::new(self.ownership.as_ref()?.clone()),
            ))),
            StoreReadRequest::LinkedScope => Some(StoreReadReply::LinkedScope(
                crate::registry::linked_scope::linked_scope(
                    self.payer.as_ref()?.binding.as_ref(),
                    self.ownership.as_ref()?.owner.scope.as_ref(),
                ),
            )),
            StoreReadRequest::AuthorizationRead(access) => {
                let policy = self.read_policy.as_ref()?;
                let decision = reader_admission::decide(session, policy, access, None)?;
                Some(StoreReadReply::AuthorizationRead(decision))
            }
            _ => None,
        }
    }

    fn estimated_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
            + 2 * std::mem::size_of::<usize>()
            + self
                .ownership
                .as_ref()
                .map_or(0, OwnershipChecks::heap_bytes)
            + self.read_policy.as_ref().map_or(0, ReadPolicy::heap_bytes)
            + self.full_ownership.as_ref().map_or(0, ownership_bytes)
            + self.payer.as_ref().map_or(0, PayerFacts::heap_bytes)
    }
}

impl AuthorizationCache {
    fn lock(&self) -> MutexGuard<'_, Kept> {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub(crate) fn get(
        &self,
        key: &BindIdentity,
        class: StorageClass,
        position: Position,
    ) -> Option<Arc<AuthorizationFacts>> {
        let mut kept = self.lock();
        kept.clock += 1;
        let clock = kept.clock;
        let (_, entry) = kept.entries.get_key_value(key).filter(|(bound, entry)| {
            bound.project_root.as_os_str() == key.project_root.as_os_str()
                && entry.class == class
                && entry.position == position
        })?;
        let facts = Arc::clone(&entry.facts);
        let used = std::mem::replace(&mut kept.entries.get_mut(key)?.used, clock);
        let (_, key) = kept
            .order
            .remove_entry(&used)
            .expect("each entry has an order key");
        kept.order.insert(clock, key);
        Some(facts)
    }

    /// Learn from a verified closed view or a durable actor at the point it closes. An
    /// unreadable setup part can become readable later without a write; never cache that error.
    pub(crate) fn learn<B: SessionBackend>(
        &self,
        key: &BindIdentity,
        class: StorageClass,
        session: &Session<B>,
        parts: &dyn Parts,
        first: Option<&FirstEpisodeV1>,
    ) {
        self.learn_session(key, class, session, parts, first, true);
    }

    pub(crate) fn learn_view<B: SessionBackend>(
        &self,
        key: &BindIdentity,
        class: StorageClass,
        session: &Session<B>,
        parts: &dyn Parts,
    ) {
        self.learn_session(key, class, session, parts, None, false);
    }

    fn learn_session<B: SessionBackend>(
        &self,
        key: &BindIdentity,
        class: StorageClass,
        session: &Session<B>,
        parts: &dyn Parts,
        first: Option<&FirstEpisodeV1>,
        writer: bool,
    ) {
        if matches!(session.head().residence, Residence::Local(())) {
            self.learn_fold(
                key,
                (class, session.position()),
                &session.operations,
                parts,
                first,
                writer.then(|| PayerFacts::new(session.head(), &session.operations)),
            );
        }
    }

    pub(crate) fn learn_fold(
        &self,
        key: &BindIdentity,
        (class, position): (StorageClass, Position),
        operations: &Operations,
        parts: &dyn Parts,
        first: Option<&FirstEpisodeV1>,
        payer: Option<PayerFacts>,
    ) -> Arc<AuthorizationFacts> {
        // Whether the owner was lost depends on the session's messages, which this fold lacks.
        // Nothing is learned then, so each check reads the session itself.
        if may_have_lost_owner(operations) {
            return Arc::new(AuthorizationFacts {
                ownership: None,
                full_ownership: None,
                read_policy: None,
                payer: None,
            });
        }
        let previous = self.get(key, class, position);
        if let Some(facts) = previous.as_ref().filter(|facts| {
            facts.full_ownership.is_some()
                && facts.read_policy.is_some()
                && (payer.is_none() || facts.payer.is_some())
        }) {
            return Arc::clone(facts);
        }
        let full_ownership = previous
            .as_ref()
            .and_then(|facts| facts.full_ownership.clone())
            .or_else(|| ownership(operations, parts, first).ok());
        let facts = AuthorizationFacts {
            payer: payer.or_else(|| previous.as_ref().and_then(|facts| facts.payer.clone())),
            ownership: previous
                .as_ref()
                .and_then(|facts| facts.ownership.clone())
                .or_else(|| {
                    full_ownership
                        .clone()
                        .map(|owner| OwnershipChecks::from_fold(owner, operations))
                }),
            full_ownership,
            read_policy: previous
                .as_ref()
                .and_then(|facts| facts.read_policy.clone())
                .or_else(|| {
                    reader_admission::read_policy_from_fold(
                        &broca_core::session_addr(key),
                        operations,
                        parts,
                    )
                    .ok()
                }),
        };
        let facts = Arc::new(facts);
        if facts.ownership.is_some() || facts.read_policy.is_some() {
            self.keep(key, class, position, Arc::clone(&facts));
        }
        facts
    }

    fn keep(
        &self,
        key: &BindIdentity,
        class: StorageClass,
        position: Position,
        mut facts: Arc<AuthorizationFacts>,
    ) {
        let key_bytes = Self::key_bytes(key);
        if facts.full_ownership.as_ref().is_some_and(|owner| {
            std::mem::size_of::<SessionOwnershipV1>() + ownership_bytes(owner)
                > MAX_FULL_OWNERSHIP_BYTES
                || key_bytes + facts.estimated_bytes() > MAX_BYTES
        }) {
            facts = Arc::new(AuthorizationFacts {
                ownership: facts.ownership.clone(),
                full_ownership: None,
                read_policy: facts.read_policy.clone(),
                payer: facts.payer.clone(),
            });
        }
        let facts =
            if key_bytes + facts.estimated_bytes() > MAX_BYTES && facts.read_policy.is_some() {
                // An oversized ownership summary need not displace the smaller read policy.
                Arc::new(AuthorizationFacts {
                    ownership: None,
                    full_ownership: None,
                    read_policy: facts.read_policy.clone(),
                    payer: None,
                })
            } else {
                facts
            };
        let bytes = key_bytes + facts.estimated_bytes();
        if bytes > MAX_BYTES {
            return;
        }
        let mut kept = self.lock();
        kept.clock += 1;
        let used = kept.clock;
        // HashMap::insert retains the old key when path equality normalizes two spellings.
        if let Some(old) = kept.entries.remove(key) {
            kept.order.remove(&old.used);
            kept.bytes -= old.bytes;
        }
        kept.entries.insert(
            key.clone(),
            Entry {
                class,
                position,
                facts,
                bytes,
                used,
            },
        );
        kept.order.insert(used, key.clone());
        kept.bytes += bytes;
        while kept.entries.len() > MAX_ENTRIES || kept.bytes > MAX_BYTES {
            let (_, oldest) = kept
                .order
                .pop_first()
                .expect("an over-cap cache has entries");
            let old = kept
                .entries
                .remove(&oldest)
                .expect("each order key has an entry");
            kept.bytes -= old.bytes;
        }
    }

    fn key_bytes(key: &BindIdentity) -> usize {
        let key_bytes =
            key.project_root.capacity() + key.harness.capacity() + key.session.capacity();
        2 * key_bytes
            + std::mem::size_of::<(BindIdentity, Entry)>()
            + std::mem::size_of::<(u64, BindIdentity)>()
    }

    pub(crate) fn memory(&self) -> broca_wire::MemoryCache {
        let kept = self.lock();
        broca_wire::MemoryCache {
            entries: kept.entries.len() as u64,
            max_entries: MAX_ENTRIES as u64,
            counted_bytes: Some(kept.bytes as u64),
            max_bytes: Some(MAX_BYTES as u64),
            estimated_bytes: kept.bytes as u64,
            ..Default::default()
        }
    }
}

fn ownership(
    operations: &Operations,
    parts: &dyn Parts,
    first: Option<&FirstEpisodeV1>,
) -> Result<SessionOwnershipV1, String> {
    let Some(first) = first.filter(|first| {
        operations.owner.opened_plan.is_none()
            && !operations.owner.awaiting_import_admission()
            && operations
                .owner
                .first_start
                .as_ref()
                .is_some_and(|start| start.run_id == first.run_id.0)
    }) else {
        return owner::ownership_with_plan(operations, parts);
    };
    // The actor already resolved the immutable first start. Share its frozen plan rather
    // than building another copy from the setup parts. Sender grants still follow refreshes.
    let mut ownership = owner::ownership(&operations.owner)?;
    ownership.first_episode = Some(first.clone());
    if plan::refreshed(operations) {
        ownership.session_change_recorded = true;
        ownership.sender_admission = Some(broca_core::admission::SenderAdmissionV1 {
            version: 1,
            accepted_senders: Some(plan::senders(operations, parts)?),
        });
    }
    Ok(ownership)
}

fn ownership_bytes(owner: &SessionOwnershipV1) -> usize {
    serde_heap_bytes(owner)
        + owner
            .first_episode
            .as_ref()
            .and_then(|episode| episode.plan.as_deref())
            .map_or(0, frozen_plan_bytes)
}

/// The bytes of the frozen first plan, which `FirstEpisodeV1` skips during serialization.
pub(crate) fn frozen_plan_bytes(plan: &FrozenPlan) -> usize {
    2 * std::mem::size_of::<usize>()
        + std::mem::size_of_val(plan)
        + plan.plan.as_json_text().len()
        + plan.plan_identity.heap_bytes()
        + plan.composition_digest.heap_bytes()
        + plan.fetches.capacity() * std::mem::size_of::<broca_records::record::FrozenFetch>()
        + plan
            .fetches
            .iter()
            .map(|fetch| {
                fetch.provider.heap_bytes()
                    + match &fetch.outcome {
                        FrozenFetchOutcome::Answered { catalog_digest } => {
                            catalog_digest.heap_bytes()
                        }
                        FrozenFetchOutcome::Absent { reason } => reason.heap_bytes(),
                    }
            })
            .sum::<usize>()
}

#[cfg(test)]
#[path = "store_authorization_tests.rs"]
mod tests;

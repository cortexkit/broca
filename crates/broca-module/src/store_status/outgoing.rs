//! Evidence of messages that a replacement chat might have no receipt for.
//! Only a verified outgoing history can supply it. A match is a reason to
//! refuse a retry, never proof that the message ran or was delivered.

use super::{principal_of, receipt_sender, start_sender, Record, SessionBackend, StatusError};
use broca_protocol::BindPrincipal;
use broca_records::floor::OPENING_AGENT_ID_FEATURE;
use broca_session_store::head::{Head, SessionTriple};
use broca_session_store::session::SessionView;
use broca_session_store::OpeningAgentId;
use sha2::{Digest, Sha256};
use std::sync::Arc;

mod matching;
mod snapshot;
pub(crate) use matching::declared_senders;
pub use matching::{SenderList, UndeterminedSender};
pub(crate) use snapshot::{replacement_history, HistoryOrigin};
pub use snapshot::{CheckpointError, Selected, Snapshot};

fn incomplete() -> StatusError {
    StatusError::Damaged("the outgoing chat cannot account for all its message IDs".into())
}

pub(crate) fn requires_opening_name(head: &Head) -> bool {
    head.features
        .iter()
        .any(|name| name == OPENING_AGENT_ID_FEATURE)
}

/// The opening name at the same verified cut as a live receipt lookup.
pub enum StoredName {
    Legacy,
    Known(OpeningAgentId),
    MissingRequired,
}

impl StoredName {
    pub(crate) fn at(head: &Head, name: Option<&OpeningAgentId>) -> Self {
        match name {
            Some(name) => Self::Known(name.clone()),
            None if requires_opening_name(head) => Self::MissingRequired,
            None => Self::Legacy,
        }
    }

    pub(crate) fn known(&self) -> Option<&OpeningAgentId> {
        match self {
            Self::Known(name) => Some(name),
            _ => None,
        }
    }
}

/// A batch for a single verified chat, or a single selected name from a snapshot.
/// It contains neither raw send IDs nor message content.
pub struct Fingerprints {
    name: Name,
    // A collected batch starts with the reference entries, followed by any agent entries.
    agent: Option<(OpeningAgentId, usize)>,
    entries: Arc<Vec<[u8; 32]>>,
    #[cfg(test)]
    counts: Option<Arc<snapshot::Counts>>,
}

#[derive(Clone, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) struct SessionReference(String);

impl SessionReference {
    fn of(chat: &SessionTriple) -> Self {
        Self(broca_wire::agent_data::session_ref(
            &chat.harness,
            "",
            &chat.session,
        ))
    }
}

#[derive(Eq, Ord, PartialEq, PartialOrd)]
enum Name {
    SessionRef(SessionReference),
    AgentId(OpeningAgentId),
}

#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
enum NameRef<'a> {
    SessionRef(&'a SessionReference),
    AgentId(&'a OpeningAgentId),
}

impl Name {
    fn as_ref(&self) -> NameRef<'_> {
        match self {
            Self::SessionRef(reference) => NameRef::SessionRef(reference),
            Self::AgentId(id) => NameRef::AgentId(id),
        }
    }
}

fn fingerprint(
    name: NameRef<'_>,
    sender: &BindPrincipal,
    id: &str,
) -> Result<[u8; 32], StatusError> {
    if matches!(sender, BindPrincipal::Unknown(_)) {
        return Err(incomplete());
    }
    let owner = sender.canonical_owner_string();
    let (domain, identity): (&[u8], &str) = match name {
        NameRef::SessionRef(reference) => (b"broca/outgoing-send/session-ref/v1\0", &reference.0),
        NameRef::AgentId(id) => (b"broca/outgoing-send/agent-id/v1\0", id.as_str()),
    };
    let mut hash = Sha256::new();
    hash.update(domain);
    for field in [identity, &owner, id] {
        hash.update((field.len() as u64).to_le_bytes());
        hash.update(field.as_bytes());
    }
    Ok(hash.finalize().into())
}

impl Fingerprints {
    /// The caller holds the replacement lock until it has checked the source
    /// files again and either saved the entire batch or abandoned the swap.
    pub async fn collect<B: SessionBackend>(chat: &SessionView<B>) -> Result<Self, StatusError> {
        let opening = chat.operations.owner.opening_agent_id.as_ref();
        if opening.is_none() && requires_opening_name(chat.head()) {
            return Err(incomplete());
        }
        let mut batch = Collector::new(&chat.head().triple, opening);
        let mut result = Ok(());
        chat.visit_complete_ledger(|record| {
            if result.is_ok() {
                result = batch.note(record);
            }
        })
        .await?;
        result?;
        batch.finish()
    }

    pub fn entries(&self) -> &[[u8; 32]] {
        &self.entries
    }

    /// Check an authorized sender under the batch's names. A match does not establish
    /// that the message ran or was delivered.
    pub fn contains(&self, sender: &BindPrincipal, id: &str) -> Result<bool, StatusError> {
        let contains = |name, entries: &[[u8; 32]]| {
            let digest = fingerprint(name, sender, id)?;
            #[cfg(test)]
            if let Some(counts) = &self.counts {
                counts.fingerprint();
            }
            Ok(entries.binary_search(&digest).is_ok())
        };
        if let Some((agent, split)) = &self.agent {
            Ok(contains(self.name.as_ref(), &self.entries[..*split])?
                || contains(NameRef::AgentId(agent), &self.entries[*split..])?)
        } else {
            contains(self.name.as_ref(), &self.entries)
        }
    }
}

struct Collector<'a> {
    reference: SessionReference,
    agent: Option<&'a OpeningAgentId>,
    entries: Vec<[u8; 32]>,
    agent_entries: Vec<[u8; 32]>,
    order: Option<(String, Option<BindPrincipal>)>,
    // A queued message may start after other messages have been accepted. Keep
    // only pending IDs, not earlier requests or copies of their contents.
    queued: std::collections::HashMap<String, Option<String>>,
}

impl<'a> Collector<'a> {
    fn new(chat: &SessionTriple, agent: Option<&'a OpeningAgentId>) -> Self {
        Self {
            reference: SessionReference::of(chat),
            agent,
            entries: Vec::new(),
            agent_entries: Vec::new(),
            order: None,
            queued: Default::default(),
        }
    }

    fn note(&mut self, record: &Record) -> Result<(), StatusError> {
        match record {
            Record::RecoveryCut(cut) if cut.unattributed_risk => return Err(incomplete()),
            Record::Event(event)
                if event
                    .body
                    .as_ref()
                    .and_then(|b| b.get("send_id"))
                    .is_some_and(|v| !v.is_null()) =>
            {
                // There is no verified sender mapping for this legacy event.
                return Err(incomplete());
            }
            Record::RunStart(start) if start.seeded != Some(true) => {
                // A queued run has an earlier receipt. Its executing principal may
                // be the chat owner rather than the module that sent the message.
                let queued = start
                    .submission_id
                    .as_ref()
                    .and_then(|id| self.queued.remove(id));
                if let Some(original) = queued {
                    if start.send_id.is_some() && start.send_id != original {
                        return Err(incomplete());
                    }
                } else if let Some(id) = start.send_id.as_deref() {
                    self.add(principal_of(start_sender(start))?, id)?;
                }
            }
            Record::DeliveryOrdered(order) => {
                if self.order.is_some() {
                    return Err(incomplete());
                }
                self.order = Some((
                    order.submission_id.clone(),
                    principal_of(order.sent_by.as_ref())?,
                ));
            }
            Record::QueuedSend(send) => {
                let delegated = match self.order.take() {
                    Some((submission, sender)) if submission == send.submission_id => sender,
                    Some(_) => return Err(incomplete()),
                    None => None,
                };
                if let Some(id) = send.send_id.as_deref() {
                    let receipt = send.receipt.as_ref().map(|value| value.parse());
                    let sender = delegated.or(principal_of(receipt_sender(receipt.as_ref()))?);
                    self.add(sender, id)?;
                }
                if self
                    .queued
                    .insert(send.submission_id.clone(), send.send_id.clone())
                    .is_some()
                {
                    return Err(incomplete());
                }
            }
            Record::Retraction(send) => {
                self.queued.remove(&send.submission_id);
            }
            Record::Delivery(send) => {
                self.queued.remove(&send.submission_id);
            }
            Record::SendEnded(send) => {
                self.queued.remove(&send.submission_id);
            }
            Record::Steer(steer) => {
                if let Some(receipt) = &steer.receipt {
                    let receipt = receipt.parse();
                    let fields = receipt.as_object().ok_or_else(incomplete)?;
                    if let Some(id) = fields.get("send_id").filter(|v| !v.is_null()) {
                        self.add(
                            principal_of(receipt_sender(Some(&receipt)))?,
                            id.as_str().ok_or_else(incomplete)?,
                        )?;
                    }
                }
            }
            _ => {}
        }
        Ok(())
    }

    fn add(&mut self, sender: Option<BindPrincipal>, id: &str) -> Result<(), StatusError> {
        let sender = sender.ok_or_else(incomplete)?;
        self.entries.push(fingerprint(
            NameRef::SessionRef(&self.reference),
            &sender,
            id,
        )?);
        if let Some(agent) = self.agent {
            self.agent_entries
                .push(fingerprint(NameRef::AgentId(agent), &sender, id)?);
        }
        Ok(())
    }

    fn finish(mut self) -> Result<Fingerprints, StatusError> {
        if self.order.is_some() {
            return Err(incomplete());
        }
        self.entries.sort_unstable();
        self.entries.dedup();
        let agent = self.agent.map(|agent| (agent.clone(), self.entries.len()));
        self.agent_entries.sort_unstable();
        self.agent_entries.dedup();
        self.entries.append(&mut self.agent_entries);
        Ok(Fingerprints {
            name: Name::SessionRef(self.reference),
            agent,
            entries: Arc::new(self.entries),
            #[cfg(test)]
            counts: None,
        })
    }
}

#[cfg(test)]
pub(crate) mod tests;

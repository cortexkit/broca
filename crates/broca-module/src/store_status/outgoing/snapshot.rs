use super::{Fingerprints, Name, NameRef, OpeningAgentId, SessionReference, SessionTriple};
use broca_session_store::codec::Id128;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::num::NonZeroU128;
use std::sync::{Arc, OnceLock};

mod checkpoint;
mod union;
pub use checkpoint::CheckpointError;

type DigestBytes = [u8; 32];

struct Group {
    key: DigestBytes,
    entries: Arc<Vec<DigestBytes>>,
    selected: OnceLock<Arc<Fingerprints>>,
}

impl Group {
    fn new(key: DigestBytes, entries: Arc<Vec<DigestBytes>>) -> Self {
        Self {
            key,
            entries,
            selected: OnceLock::new(),
        }
    }
}

fn group_key(name: NameRef<'_>) -> DigestBytes {
    let (kind, identity) = match name {
        NameRef::SessionRef(reference) => (1, reference.0.as_str()),
        NameRef::AgentId(id) => (2, id.as_str()),
    };
    let mut hash = Sha256::new();
    hash.update(b"broca/outgoing-group/v1\0");
    hash.update([kind]);
    hash.update((identity.len() as u64).to_le_bytes());
    hash.update(identity.as_bytes());
    hash.finalize().into()
}

/// Immutable evidence from verified outgoing histories, grouped by typed name.
/// The attaching caller must ensure those histories belong to the runtime's state root.
pub struct Snapshot {
    groups: Vec<Group>,
    unknown_addresses: Vec<DigestBytes>,
    exchange: NonZeroU128,
    expired: bool,
    #[cfg(test)]
    counts: Arc<Counts>,
}

/// The distinct nonempty groups for a chat's reference and its stored and incoming names.
pub struct Selected(pub(super) [Option<Arc<Fingerprints>>; 3]);

#[cfg(test)]
impl Default for Snapshot {
    fn default() -> Self {
        Self::new([])
    }
}

impl Selected {
    pub(super) fn groups(&self) -> impl Iterator<Item = &Fingerprints> + Clone {
        self.0.iter().flatten().map(Arc::as_ref)
    }
}

impl Snapshot {
    #[cfg(test)]
    pub(crate) fn new(batches: impl IntoIterator<Item = Fingerprints>) -> Self {
        Self::for_exchange(NonZeroU128::MIN, batches)
    }

    /// The identity comes from the verified exchange receipt. Each Restore and Undo has
    /// its own identity, unchanged across repeated starts of that same exchange.
    pub fn for_exchange(
        exchange: NonZeroU128,
        batches: impl IntoIterator<Item = Fingerprints>,
    ) -> Self {
        let mut grouped: BTreeMap<DigestBytes, Vec<DigestBytes>> = BTreeMap::new();
        for batch in batches
            .into_iter()
            .filter(|batch| !batch.entries.is_empty())
        {
            let mut entries = Arc::unwrap_or_clone(batch.entries);
            if let Some((agent, split)) = batch.agent {
                grouped
                    .entry(group_key(NameRef::AgentId(&agent)))
                    .or_default()
                    .extend(entries.drain(split..));
            }
            grouped
                .entry(group_key(batch.name.as_ref()))
                .or_default()
                .append(&mut entries);
        }
        Self::from_groups(
            exchange,
            grouped
                .into_iter()
                .map(|(key, mut entries)| {
                    entries.sort_unstable();
                    entries.dedup();
                    Group::new(key, Arc::new(entries))
                })
                .collect(),
        )
    }

    /// Once the send list is gone, retain the exchange ID for later chat histories, not for send checks.
    pub fn for_expired_exchange(exchange: NonZeroU128) -> Self {
        Self {
            expired: true,
            ..Self::from_groups(exchange, Vec::new())
        }
    }

    fn from_groups(exchange: NonZeroU128, groups: Vec<Group>) -> Self {
        Self {
            exchange,
            groups,
            unknown_addresses: Vec::new(),
            expired: false,
            #[cfg(test)]
            counts: Arc::new(Counts::default()),
        }
    }

    /// Evidence for first sends only: a discarded chat was permanently closed, so its backed-up
    /// send IDs could not be enumerated. Existing chats never consult this set.
    pub fn with_unknown_addresses<'a>(
        mut self,
        addresses: impl IntoIterator<Item = &'a str>,
    ) -> Self {
        self.unknown_addresses = addresses.into_iter().map(address_key).collect();
        self.unknown_addresses.sort_unstable();
        self.unknown_addresses.dedup();
        self
    }

    pub(crate) fn unknown_address(&self, address: impl FnOnce() -> String) -> bool {
        !self.unknown_addresses.is_empty()
            && self
                .unknown_addresses
                .binary_search(&address_key(&address()))
                .is_ok()
    }

    /// The nonzero identity carried by the checkpoint, including when there are no receipts.
    pub fn exchange_id(&self) -> NonZeroU128 {
        self.exchange
    }

    /// Only a replaced reference can have issued a run ID at this address. An unrelated
    /// chat must still use its ordinary history, even if the same agent created it.
    pub(crate) fn covers_reference(&self, chat: &SessionTriple) -> bool {
        if self.is_empty() {
            return false;
        }
        let reference = SessionReference::of(chat);
        self.lookup(NameRef::SessionRef(&reference)).is_some()
    }

    pub(crate) fn renews_history(&self, chat: &SessionTriple) -> bool {
        // The short pointer no longer tells which addresses were displaced. Use the exchange
        // for every new creation rather than let a reused address acquire its old history.
        self.expired || self.covers_reference(chat)
    }

    /// Retrying a refused first send must get the same history ID even if the runner
    /// discarded the empty chat. A different exchange, address or deletion generation
    /// starts a new history. Use the address being created, not the outgoing folder.
    pub(crate) fn history_for_creation(&self, chat: &SessionTriple, generation: u64) -> Id128 {
        replacement_history(self.exchange, chat, HistoryOrigin::Created { generation })
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.groups.is_empty()
    }

    #[cfg(test)]
    pub(crate) fn select(&self, chat: &SessionTriple) -> Option<Arc<Fingerprints>> {
        let Selected([reference, _, _]) = self.select_names(chat, None, None);
        reference
    }

    /// Augment the actor's stable selection for just one request. The result is never cached.
    pub(crate) fn with_incoming(
        &self,
        base: &Selected,
        stored: Option<&OpeningAgentId>,
        incoming: Option<&OpeningAgentId>,
    ) -> Option<Selected> {
        if self.is_empty() {
            return None;
        }
        let incoming = incoming.filter(|id| Some(*id) != stored)?;
        #[cfg(test)]
        self.counts.selections.fetch_add(1, Relaxed);
        let group = self.find(NameRef::AgentId(incoming))?;
        Some(Selected([
            base.0[0].clone(),
            base.0[1].clone(),
            Some(group),
        ]))
    }

    /// Select only the requested names, without copying entries or scanning histories.
    pub fn select_names(
        &self,
        chat: &SessionTriple,
        stored: Option<&OpeningAgentId>,
        incoming: Option<&OpeningAgentId>,
    ) -> Selected {
        if self.is_empty() {
            return Selected([None, None, None]);
        }
        #[cfg(test)]
        self.counts.selections.fetch_add(1, Relaxed);
        let reference = SessionReference::of(chat);
        Selected([
            self.find(NameRef::SessionRef(&reference)),
            stored.and_then(|id| self.find(NameRef::AgentId(id))),
            incoming
                .filter(|id| Some(*id) != stored)
                .and_then(|id| self.find(NameRef::AgentId(id))),
        ])
    }

    fn find(&self, name: NameRef<'_>) -> Option<Arc<Fingerprints>> {
        let group = self.lookup(name)?;
        let selected = group.selected.get_or_init(|| {
            Arc::new(Fingerprints {
                name: match name {
                    NameRef::SessionRef(reference) => Name::SessionRef(reference.clone()),
                    NameRef::AgentId(id) => Name::AgentId(id.clone()),
                },
                agent: None,
                entries: Arc::clone(&group.entries),
                #[cfg(test)]
                counts: Some(Arc::clone(&self.counts)),
            })
        });
        (selected.name.as_ref() == name).then(|| Arc::clone(selected))
    }

    fn lookup(&self, name: NameRef<'_>) -> Option<&Group> {
        #[cfg(test)]
        self.counts.group_key_hashes.fetch_add(1, Relaxed);
        let key = group_key(name);
        let index = self
            .groups
            .binary_search_by_key(&key, |group| group.key)
            .ok()?;
        Some(&self.groups[index])
    }

    /// Actual batch selections and fingerprints computed for membership, in that order.
    #[cfg(test)]
    pub(crate) fn counts(&self) -> (usize, usize) {
        (
            self.counts.selections.load(Relaxed),
            self.counts.fingerprints.load(Relaxed),
        )
    }

    #[cfg(test)]
    pub(crate) fn group_key_hashes(&self) -> usize {
        self.counts.group_key_hashes.load(Relaxed)
    }
}

fn address_key(address: &str) -> DigestBytes {
    let mut hash = Sha256::new();
    hash.update(b"broca/outgoing-unknown-address/v1\0");
    hash.update(address.as_bytes());
    hash.finalize().into()
}

pub(crate) enum HistoryOrigin {
    Installed,
    Created { generation: u64 },
}

pub(crate) fn replacement_history(
    exchange: NonZeroU128,
    chat: &SessionTriple,
    origin: HistoryOrigin,
) -> Id128 {
    let mut hash = Sha256::new();
    match origin {
        HistoryOrigin::Installed => {
            // Only one chat per address is installed by an exchange. Keep that identity
            // distinct from every later creation at the same address, even generation zero.
            hash.update(b"broca/installed-address/v1\0");
            hash.update(exchange.get().to_be_bytes());
        }
        HistoryOrigin::Created { generation } => {
            hash.update(b"broca/replaced-address/v1\0");
            hash.update(exchange.get().to_be_bytes());
            hash.update(generation.to_be_bytes());
        }
    }
    for field in [&chat.project_root, &chat.harness, &chat.session] {
        hash.update((field.len() as u64).to_be_bytes());
        hash.update(field.as_bytes());
    }
    Id128(hash.finalize()[..16].try_into().unwrap())
}

#[test]
fn creation_after_an_installed_chat_is_deleted_uses_a_separate_history_domain() {
    let exchange = NonZeroU128::MIN;
    let chat = SessionTriple {
        project_root: "/project".into(),
        harness: "broca".into(),
        session: "chat".into(),
    };
    let installed = replacement_history(exchange, &chat, HistoryOrigin::Installed);
    let snapshot = Snapshot::for_exchange(exchange, []);
    for generation in [0, 1, u64::MAX] {
        assert_ne!(installed, snapshot.history_for_creation(&chat, generation));
    }
}

#[cfg(test)]
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

#[cfg(test)]
#[derive(Default)]
pub(super) struct Counts {
    selections: AtomicUsize,
    fingerprints: AtomicUsize,
    group_key_hashes: AtomicUsize,
}

#[cfg(test)]
impl Counts {
    pub(super) fn fingerprint(&self) {
        self.fingerprints.fetch_add(1, Relaxed);
    }
}

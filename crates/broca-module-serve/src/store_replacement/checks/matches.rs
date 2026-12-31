use std::collections::BTreeSet;
use std::fs::Metadata;
use std::path::Path;

use broca_records::session_storage::StorageClass;
use broca_session_store::backend::{BackendError, LocalBackend, SessionAddr};
use broca_session_store::head::{self, StoppedHeadPreview};
use broca_store::replacement_index::{BindClassification, ClassifyError};
use cortexkit_restore::answer::codes;

use super::{
    checked_state, checked_type, head_refusal, index_error, metadata, occupied, open_index,
    read_current_head, record_keys, scan_heads, storage_parents, stored_head, triple_bind,
    walk_stopped_heads, CheckError, CheckResult, IndexScope, KeyRequirements, StateRootLock,
    ADDRESS_IN_USE, NO_DESTINATION,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ChatMatch {
    New,
    ProvisionalMatch,
}

/// A stopped inspection, not authorization to replace a chat. A provisional match means the
/// same original chat lineage, not that the backup came from this computer. A copy backed up
/// elsewhere can match even after the histories diverge. Repair that replaces history mints a
/// new physical incarnation for that history, so an older backup is refused. Encrypted head
/// fields are unauthenticated claims.
#[derive(Debug, Eq, PartialEq)]
pub struct ChatMatchInspection {
    /// Ordered by address.
    pub addresses: Vec<(SessionAddr, ChatMatch)>,
    pub keys: KeyRequirements,
}

const IN_USE: CheckError = CheckError::Refused(ADDRESS_IN_USE);
const HERE_UNREADABLE: CheckError = CheckError::Refused(codes::HERE_UNREADABLE);

/// Inspect a verified entry under the held state-root lock, without keys, repairs or writes.
/// With [`IndexScope::MatchedRun`] the caller must already have matched the journal and receipt.
pub fn inspect_chat_matches(
    lock: &StateRootLock,
    entry: &Path,
    format: Option<u64>,
    scope: IndexScope<'_>,
) -> CheckResult<ChatMatchInspection> {
    let state = checked_state(lock, format, scope)?;
    let mut incoming = walk_stopped_heads(
        entry,
        CheckError::Refused(codes::FOLDER_UNREADABLE),
        |_| Ok(()),
        |addr, preview| (addr, preview),
    )?
    .published;
    incoming.sort_by(|(a, _), (b, _)| a.cmp(b));
    let mut references = BTreeSet::new();
    let mut binds = Vec::with_capacity(incoming.len());
    for (_, preview) in &incoming {
        let bind = triple_bind(&preview.triple);
        if !references.insert(broca_core::agent_session_ref(&bind)) {
            return Err(IN_USE);
        }
        binds.push(bind);
    }

    let current = durable_current_heads(state, &incoming)?;
    for ((addr, _), bind) in incoming.iter().zip(&binds) {
        if occupied(state, addr, bind)? {
            return Err(IN_USE);
        }
    }

    let mut keys = KeyRequirements::default();
    let root = StorageClass::Durable.store_root(state);
    let backend = LocalBackend::for_state_root(&root, state);
    for (addr, preview) in &incoming {
        if current.contains(addr) {
            let path = root.join("heads").join(&addr.0).join("head");
            if !checked_type(&path, Metadata::is_file, NO_DESTINATION)? {
                return Err(HERE_UNREADABLE);
            }
            let bytes = read_current_head(&backend, addr, HERE_UNREADABLE)?;
            let local = head::preview_stopped(&bytes)
                .map_err(|error| head_refusal(error, HERE_UNREADABLE))?;
            if !same_lineage(preview, &local) {
                return Err(IN_USE);
            }
            record_keys(&mut keys, local.cipher, local.deployment_ids);
        }
    }

    let reservations = open_index(state, scope)?
        .map(|index| index.classify_binds(&binds))
        .transpose()
        .map_err(|error| match error {
            ClassifyError::DuplicateRequest => IN_USE,
            ClassifyError::Index(error) => index_error(error),
        })?;
    let mut addresses = Vec::with_capacity(incoming.len());
    for (addr, preview) in incoming {
        let reservation = match &reservations {
            Some(results) => *results.get(&addr).ok_or(CheckError::NotFinished)?,
            None => BindClassification::Unreserved,
        };
        let status = match (current.contains(&addr), reservation) {
            (true, BindClassification::Unreserved | BindClassification::Exact) => {
                ChatMatch::ProvisionalMatch
            }
            (false, BindClassification::Unreserved) => ChatMatch::New,
            (_, BindClassification::Conflict) | (false, BindClassification::Exact) => {
                return Err(IN_USE);
            }
        };
        record_keys(&mut keys, preview.cipher, preview.deployment_ids);
        addresses.push((addr, status));
    }

    if scan_heads(state, StorageClass::ALL, |backend, root, heads, addr| {
        if addresses
            .binary_search_by(|(candidate, _)| candidate.cmp(addr))
            .is_ok()
        {
            return Ok(false);
        }
        competing_head(backend, root, heads, addr, &references)
    })? {
        return Err(IN_USE);
    }
    Ok(ChatMatchInspection { addresses, keys })
}

fn durable_current_heads(
    state: &Path,
    incoming: &[(SessionAddr, StoppedHeadPreview)],
) -> CheckResult<BTreeSet<SessionAddr>> {
    let parents = storage_parents(state, &["heads", "logs", "objects", "retained"])?;
    let mut current = BTreeSet::new();
    let mut durable_footprint = BTreeSet::new();
    for (parent, class, _) in &parents {
        if *class != StorageClass::Durable {
            for (addr, _) in incoming {
                if metadata(&parent.join(&addr.0))?.is_some() {
                    return Err(IN_USE);
                }
            }
        }
    }
    for (parent, class, name) in parents {
        if class != StorageClass::Durable {
            continue;
        }
        for (addr, _) in incoming {
            let path = parent.join(&addr.0);
            let Some(entry) = metadata(&path)? else {
                continue;
            };
            durable_footprint.insert(addr);
            if name == "heads" {
                // A link or file at the address is itself a footprint, not a head directory.
                if !entry.is_dir() || broca_owner_only::is_reparse(&entry) {
                    return Err(IN_USE);
                }
                // Only establish presence here. A move fence can refuse before we validate the file.
                if metadata(&path.join("head"))?.is_some() {
                    current.insert(addr.clone());
                }
            }
        }
    }
    if durable_footprint
        .into_iter()
        .any(|addr| !current.contains(addr))
    {
        return Err(IN_USE);
    }
    Ok(current)
}

fn same_lineage(incoming: &StoppedHeadPreview, local: &StoppedHeadPreview) -> bool {
    incoming.is_local
        && local.is_local
        && incoming.triple == local.triple
        && incoming.session_id == local.session_id
        && incoming.incarnation == local.incarnation
        && incoming.cipher == local.cipher
}

fn competing_head(
    backend: &LocalBackend,
    root: &Path,
    heads: &Path,
    addr: &SessionAddr,
    references: &BTreeSet<String>,
) -> CheckResult<bool> {
    let path = heads.join(&addr.0);
    if !checked_type(&path, Metadata::is_dir, NO_DESTINATION)?
        || !checked_type(&path.join("head"), Metadata::is_file, NO_DESTINATION)?
    {
        return Ok(false);
    }
    // A misplaced current head can still claim the incoming name. Recovery, by contrast,
    // only accepts a name that belongs at the address where it found the stored head.
    match backend.read_stored_head(addr) {
        Ok(Some((bytes, _))) => {
            if let Ok(triple) = head::stored_triple(&bytes) {
                let bind = triple_bind(&triple);
                if references.contains(&broca_core::agent_session_ref(&bind)) {
                    return Ok(true);
                }
                if broca_core::session_addr(&bind) == addr.0 {
                    return Ok(false);
                }
            }
        }
        Ok(None) | Err(BackendError::Corrupt(_)) => {}
        Err(_) => return Err(CheckError::NotFinished),
    }
    Ok(stored_head(backend, root, heads, addr)?
        .is_some_and(|(bind, _)| references.contains(&broca_core::agent_session_ref(&bind))))
}

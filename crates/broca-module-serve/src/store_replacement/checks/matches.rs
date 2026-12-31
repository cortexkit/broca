use std::collections::BTreeSet;
use std::fs::Metadata;
use std::path::Path;

use broca_protocol::BindIdentity;
use broca_records::{move_fence, session_storage::StorageClass};
use broca_session_store::backend::{BackendError, LocalBackend, SessionAddr};
use broca_session_store::codec::hex;
use broca_session_store::head::{self, Residence, StoppedHeadPreview};
use broca_store::replacement_index::{BindClassification, ClassifyError};
use cortexkit_restore::answer::codes;

use super::super::ADDRESS_IN_USE;
use super::{
    checked_state, checked_type, head_refusal, index_error, metadata, move_pending,
    move_read_error, open_index, read_current_head, record_keys, scan_heads, storage_parents,
    stored_head, triple_bind, walk_stopped_heads, CheckError, CheckResult, IndexScope,
    KeyRequirements, StateRootLock, NO_DESTINATION,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ChatMatch {
    New,
    #[cfg(test)]
    ProvisionalMatch,
    Kept,
    Replaced,
    Reserved,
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
#[cfg(test)]
pub fn inspect_chat_matches(
    lock: &StateRootLock,
    entry: &Path,
    format: Option<u64>,
    scope: IndexScope<'_>,
) -> CheckResult<ChatMatchInspection> {
    classify(lock, entry, format, scope, Mode::Inspect)
}

#[derive(Clone, Copy)]
enum Mode {
    Strict,
    #[cfg(test)]
    Inspect,
    Restore {
        this_computer: bool,
    },
}

pub(in super::super) fn checked_set(
    lock: &StateRootLock,
    entry: &Path,
    format: Option<u64>,
    scope: IndexScope<'_>,
    this_computer: Option<bool>,
) -> CheckResult<super::super::CheckedSet> {
    let mode = this_computer.map_or(Mode::Strict, |this_computer| Mode::Restore {
        this_computer,
    });
    let inspection = classify(lock, entry, format, scope, mode)?;
    let mut set = super::super::CheckedSet {
        addresses: Vec::with_capacity(inspection.addresses.len()),
        kept: Vec::new(),
        replaced: Vec::new(),
        reserved: Vec::new(),
        keys: inspection.keys,
    };
    for (addr, status) in inspection.addresses {
        match status {
            ChatMatch::Kept => set.kept.push(addr.clone()),
            ChatMatch::Replaced => set.replaced.push(addr.clone()),
            ChatMatch::Reserved => set.reserved.push(addr.clone()),
            _ => {}
        }
        set.addresses.push(addr);
    }
    Ok(set)
}

fn classify(
    lock: &StateRootLock,
    entry: &Path,
    format: Option<u64>,
    scope: IndexScope<'_>,
    mode: Mode,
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
    if matches!(mode, Mode::Strict) && !current.is_empty() {
        return Err(IN_USE);
    }

    let reservations = open_index(state, scope)?
        .map(|index| index.classify_binds(&binds))
        .transpose()
        .map_err(|error| match error {
            ClassifyError::DuplicateRequest => IN_USE,
            ClassifyError::Index(error) => index_error(error),
        })?;
    let mut addresses = Vec::with_capacity(incoming.len());
    let mut keys = KeyRequirements::default();
    let root = StorageClass::Durable.store_root(state);
    let backend = LocalBackend::for_state_root(&root, state);
    for ((addr, preview), bind) in incoming.into_iter().zip(&binds) {
        let reservation = match &reservations {
            Some(results) => *results.get(&addr).ok_or(CheckError::NotFinished)?,
            None => BindClassification::Unreserved,
        };
        let pending = move_pending(state, &addr, bind)?;
        #[cfg(test)]
        if matches!(mode, Mode::Inspect)
            && (pending || move_fence::has_moved(state, &addr.0).map_err(move_read_error)?)
        {
            return Err(IN_USE);
        }
        let status = match (current.contains(&addr), reservation) {
            (true, BindClassification::Unreserved | BindClassification::Exact) => {
                let path = root.join("heads").join(&addr.0).join("head");
                if !checked_type(&path, Metadata::is_file, NO_DESTINATION)? {
                    return Err(HERE_UNREADABLE);
                }
                let bytes = read_current_head(&backend, &addr, HERE_UNREADABLE)?;
                let local = head::preview_stopped(&bytes)
                    .map_err(|error| head_refusal(error, HERE_UNREADABLE))?;
                if !same_lineage(&preview, &local) {
                    return Err(IN_USE);
                }
                match mode {
                    Mode::Strict => return Err(IN_USE),
                    #[cfg(test)]
                    Mode::Inspect => {
                        if !preview.is_local || !local.is_local || preview.cipher != local.cipher {
                            return Err(IN_USE);
                        }
                        record_keys(&mut keys, local.cipher, local.deployment_ids);
                        ChatMatch::ProvisionalMatch
                    }
                    Mode::Restore { this_computer } => {
                        disposition(state, &addr, &preview, &local, pending, this_computer)?
                    }
                }
            }
            (false, BindClassification::Unreserved) => {
                if pending
                    || (!matches!(mode, Mode::Restore { .. })
                        && move_fence::has_moved(state, &addr.0).map_err(move_read_error)?)
                {
                    return Err(IN_USE);
                }
                ChatMatch::New
            }
            (false, BindClassification::Exact)
                if matches!(mode, Mode::Restore { .. }) && !pending =>
            {
                ChatMatch::Reserved
            }
            (_, BindClassification::Conflict) | (false, BindClassification::Exact) => {
                return Err(IN_USE);
            }
        };
        if status != ChatMatch::Kept {
            record_keys(&mut keys, preview.cipher, preview.deployment_ids);
        }
        addresses.push((addr, status));
    }

    if scan_heads(state, StorageClass::ALL, |backend, root, heads, addr| {
        if addresses
            .binary_search_by(|(candidate, _)| candidate.cmp(addr))
            .is_ok()
        {
            return Ok(false);
        }
        competing_head(
            backend,
            root,
            heads,
            addr,
            &references,
            !matches!(mode, Mode::Strict),
        )
    })? {
        return Err(IN_USE);
    }
    Ok(ChatMatchInspection { addresses, keys })
}

fn disposition(
    state: &Path,
    addr: &SessionAddr,
    incoming: &StoppedHeadPreview,
    local: &StoppedHeadPreview,
    pending: bool,
    this_computer: bool,
) -> CheckResult<ChatMatch> {
    if matches!(
        local.residence,
        Residence::Creating(_) | Residence::Recovering(_)
    ) {
        return Err(HERE_UNREADABLE);
    }
    if pending || matches!(local.residence, Residence::Moving(_)) {
        return if this_computer {
            Err(IN_USE)
        } else {
            Ok(ChatMatch::Kept)
        };
    }
    let closed = closed_here(state, addr, local)?;
    let backup_closed = matches!(
        incoming.residence,
        Residence::Moved(_) | Residence::Archived(_)
    );
    Ok(match (this_computer, closed, backup_closed) {
        (true, true, _) | (true, false, false) | (false, true, false) => ChatMatch::Replaced,
        _ => ChatMatch::Kept,
    })
}

pub(super) fn closed_here(
    state: &Path,
    addr: &SessionAddr,
    local: &StoppedHeadPreview,
) -> CheckResult<bool> {
    let incarnation = hex(&local.incarnation.0);
    let history = local.history_identity.map(|history| hex(&history.0));
    Ok(matches!(
        local.residence,
        Residence::Moved(_) | Residence::Archived(_)
    ) || move_fence::matching_moved(state, &addr.0, &incarnation, history.as_deref())
        .map_err(move_read_error)?
        .is_some()
        || move_fence::left::matching(state, &addr.0, &incarnation, history.as_deref())
            .map_err(move_read_error)?
            .is_some())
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
    incoming.triple == local.triple
        && incoming.session_id == local.session_id
        && incoming.incarnation == local.incarnation
}

fn competing_head(
    backend: &LocalBackend,
    root: &Path,
    heads: &Path,
    addr: &SessionAddr,
    references: &BTreeSet<String>,
    recognize_misplaced: bool,
) -> CheckResult<bool> {
    let claims_name =
        |bind: &BindIdentity| references.contains(&broca_core::agent_session_ref(bind));
    let stored_claims_name =
        || Ok(stored_head(backend, root, heads, addr)?.is_some_and(|(bind, _)| claims_name(&bind)));
    if !recognize_misplaced {
        // Without a restore plan, trust only the last readable version at the head's own address;
        // a misplaced current payload does not prove which chat lives there.
        return stored_claims_name();
    }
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
                if claims_name(&bind) {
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
    stored_claims_name()
}

//! Offline preparation of a private replacement copy of the durable session class.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fs::{self, Metadata};
use std::io;
use std::path::Path;
use std::sync::Arc;

use broca_protocol::BindIdentity;
use broca_records::floor::{
    self, FEATURE_FLOOR_FILENAME, KNOWN_FEATURES, RESTORE_BOUNDARY_FEATURE,
    ROUTING_ADMISSION_FEATURE,
};
use broca_records::part_names::is_address;
use broca_records::session_storage::StorageClass;
use broca_session_store::backend::{BackendError, LocalBackend, SessionAddr, Version};
use broca_session_store::codec::{DecodeErrorKind, Id128};
use broca_session_store::durable;
use broca_session_store::head::{self, EarlierPart, Head, HeadError, Residence, SessionTriple};
use broca_session_store::keys::{DeploymentKey, UnwrapError};
use broca_session_store::session::PartRef;

use super::{left::PART_STORE, RootParts};

mod earlier;
mod history;
mod moving;
mod repair;
mod settlement;

pub use history::HistoryExchange;

const MARKER: &str = "preparing-replacement";
const USED_MARKER: &str = "preparing-replacement.used";
const MARKER_BODY: &[u8] = b"broca-replacement/v1\n";

/// Progress in the private copy, not a claim about ownership or readiness to serve.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Progress {
    HeadChecked {
        addr: SessionAddr,
    },
    /// One page of a distinct earlier part. `first` and `last` are inclusive ordinals.
    PartPageRead {
        part: PartRef,
        first: u64,
        last: u64,
    },
    /// A local chat was closed and its new restore boundary was checked on disk.
    Completed {
        addr: SessionAddr,
    },
}

/// Facts for publication, not authority to serve the chats.
#[derive(PartialEq, Eq)]
pub struct Prepared {
    pub chats: BTreeMap<SessionAddr, PreparedChat>,
    /// Requirements from the final chat heads, not from the state root as a whole.
    pub required_features: BTreeSet<String>,
    /// Other stores' distinct references, left verbatim for a joint restore check.
    pub unverified_parts: Vec<EarlierPart>,
}

impl std::fmt::Debug for Prepared {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // The metadata includes project paths and opaque references from other stores.
        f.debug_struct("Prepared")
            .field("chat_count", &self.chats.len())
            .field("required_features", &self.required_features)
            .field("unverified_part_count", &self.unverified_parts.len())
            .finish()
    }
}

#[derive(PartialEq, Eq)]
pub struct PreparedChat {
    pub session_id: Id128,
    pub triple: SessionTriple,
    pub residence: Residence,
    pub earlier: Vec<EarlierPart>,
    pub features: Vec<String>,
    pub outcome: Outcome,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    /// A fenced chat was checked and left unchanged.
    Fenced,
    /// The current history survived. A report is present if the root's format marker was
    /// installed or the session head was republished.
    Kept { repair: Option<RepairReport> },
    /// History was cut or rolled back to an older version.
    Repaired(RepairReport),
}

/// Content-free history positions from before and after repair, before opening a writer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RepairReport {
    pub from: Version,
    pub to: Version,
    /// The new published version, or `None` if only a root format marker was installed.
    pub written: Option<Version>,
    pub cut: Option<RepairCut>,
    pub before: HistoryPosition,
    pub after: HistoryPosition,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HistoryPosition {
    pub history_version: u64,
    pub last_ordinal: u64,
    pub log: Id128,
    /// Physical length including a torn tail, if present.
    pub open_log_len: u64,
}

/// The cut on the selected version's log. Record sequences and byte positions are not ordinals.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RepairCut {
    pub log: Id128,
    pub record: u64,
    pub first_cut: u64,
    pub at: u64,
    pub was: u64,
}

/// A category of preparation failure. No variant carries a path or stored data.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PrepareError {
    MissingKey,
    UnsupportedFormat,
    BadInput,
    UnrestorableChat,
    Io(io::ErrorKind),
    InterruptedProgress,
}

impl std::fmt::Display for PrepareError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::MissingKey => {
                "A deployment key needed to prepare the replacement is unavailable."
            }
            Self::UnsupportedFormat => "The replacement uses an unsupported session format.",
            Self::BadInput => "The replacement copy or its address list is invalid.",
            Self::UnrestorableChat => "A chat in the replacement cannot be restored.",
            Self::Io(_) => "An I/O error prevented preparation of the replacement.",
            Self::InterruptedProgress => "The replacement progress callback stopped preparation.",
        })
    }
}

impl std::error::Error for PrepareError {}

impl From<io::Error> for PrepareError {
    fn from(error: io::Error) -> Self {
        Self::Io(error.kind())
    }
}

impl From<BackendError> for PrepareError {
    fn from(error: BackendError) -> Self {
        match error {
            BackendError::Io(error) => error.into(),
            _ => Self::UnrestorableChat,
        }
    }
}

/// Prepare the durable class in a detached copy; this does not accept a chat for service or
/// settle external ownership. Before serving a chat, the caller must verify that no local move
/// or archive prevents serving it and confirm with the coordinator which computer owns it.
///
/// The caller must pass a private `working_root`, already checked for links throughout, at a
/// state-root path this process has never used, even if an old copy at that path was deleted.
/// Nothing else may mutate the copy during preparation, including progress callbacks.
/// The process remembers which format requirements it wrote to disk by absolute path.
/// Discard the whole copy after an error; a retry must use a fresh path.
///
/// `addresses` must be the exact, sorted, unique list of published durable heads. `deployment`
/// is read-only and must carry the complete grant set: every key the backup names, whether
/// loaded or not. `at_ms` is the fixed preparation time. `progress` runs synchronously and
/// can stop preparation by returning an error.
pub async fn prepare<E>(
    working_root: &Path,
    addresses: &[SessionAddr],
    deployment: Arc<DeploymentKey>,
    at_ms: u64,
    progress: impl FnMut(Progress) -> Result<(), E>,
) -> Result<Prepared, PrepareError> {
    prepare_copy(
        Source::Backup,
        working_root,
        addresses,
        deployment,
        at_ms,
        progress,
    )
    .await
}

/// Prepare just the backup chats in a working class that also holds private copies of
/// local part sources. Those sources are readable but are never settled or rewritten.
pub async fn prepare_place<E>(
    working_root: &Path,
    addresses: &[SessionAddr],
    deployment: Arc<DeploymentKey>,
    at_ms: u64,
    progress: impl FnMut(Progress) -> Result<(), E>,
) -> Result<Prepared, PrepareError> {
    prepare_copy(
        Source::Place,
        working_root,
        addresses,
        deployment,
        at_ms,
        progress,
    )
    .await
}

/// Resolve the installed chats' earlier parts, and every retained chat's references into a
/// replaced history, using the files that will become live.
pub async fn check_place_parts<E>(
    class_root: &Path,
    installed: &[SessionAddr],
    replaced: &[SessionAddr],
    deployment: &DeploymentKey,
    mut progress: impl FnMut(Progress) -> Result<(), E>,
) -> Result<(), PrepareError> {
    earlier::check_place(class_root, installed, replaced, deployment, &mut progress).await
}

/// Prepare the original local files for Undo, with the same requirements as [`prepare`].
/// Unlike a move in a backup, the local move may have completed on the other computer.
/// Keep the chat closed under the original move ID until the coordinator confirms its home.
pub async fn prepare_undo<E>(
    working_root: &Path,
    addresses: &[SessionAddr],
    deployment: Arc<DeploymentKey>,
    at_ms: u64,
    progress: impl FnMut(Progress) -> Result<(), E>,
) -> Result<Prepared, PrepareError> {
    prepare_copy(
        Source::Original,
        working_root,
        addresses,
        deployment,
        at_ms,
        progress,
    )
    .await
}

enum Source {
    Backup,
    Place,
    Original,
}

async fn prepare_copy<E>(
    source: Source,
    working_root: &Path,
    addresses: &[SessionAddr],
    deployment: Arc<DeploymentKey>,
    at_ms: u64,
    mut progress: impl FnMut(Progress) -> Result<(), E>,
) -> Result<Prepared, PrepareError> {
    check_marker(working_root)?;
    let class_root = working_root.join(StorageClass::Durable.store_dir());
    let place = matches!(source, Source::Place);
    let heads = check_heads(&class_root, addresses, &deployment, !place, &mut progress)?;
    let named_parts =
        earlier::check(&class_root, &heads, &deployment, place, &mut progress).await?;
    let parts = RootParts::new(&class_root, working_root, Arc::clone(&deployment));
    let mut trials = BTreeMap::new();
    for (addr, (head, version)) in &heads {
        if matches!(source, Source::Backup | Source::Place)
            && matches!(head.residence, Residence::Moving(_))
            && !named_parts.contains(addr)
        {
            let backend = LocalBackend::for_state_root(&class_root, working_root);
            if let Some(evidence) =
                moving::trial(&backend, addr, head, *version, &deployment, &parts, at_ms).await
            {
                trials.insert(addr.clone(), evidence);
            }
        }
    }
    consume_marker(working_root)?;

    let settled = settle_locals(
        working_root,
        &heads,
        &trials,
        &deployment,
        &parts,
        at_ms,
        &mut progress,
    )
    .await?;
    // The references were readable before repair. They must still name the same incarnations.
    earlier::open_each(&class_root, &heads, &deployment, place, async |_| Ok(())).await?;
    finish(working_root, heads, settled)
}

async fn settle_locals<E>(
    working_root: &Path,
    heads: &BTreeMap<SessionAddr, (Head, Version)>,
    trials: &BTreeMap<SessionAddr, moving::MoveTrialEvidence>,
    deployment: &DeploymentKey,
    parts: &RootParts,
    at_ms: u64,
    progress: &mut impl FnMut(Progress) -> Result<(), E>,
) -> Result<BTreeMap<SessionAddr, (Head, Outcome)>, PrepareError> {
    let class_root = working_root.join(StorageClass::Durable.store_dir());
    let mut settled = BTreeMap::new();
    for (addr, (head, version)) in heads {
        let trial = trials.get(addr);
        if trial.is_none() && !matches!(head.residence, Residence::Local(())) {
            continue;
        }
        let checked = {
            // The session backend retains open log files. Drop it before the next address.
            let backend = LocalBackend::for_state_root(&class_root, working_root);
            let aborted;
            let local = if let Some(evidence) = trial {
                aborted =
                    moving::abort(&backend, addr, head, *version, deployment, evidence).await?;
                &aborted
            } else {
                head
            };
            let outcome = repair::check_local(&backend, addr, local, deployment, at_ms).await?;
            let version = if let Some(evidence) = trial {
                #[cfg(test)]
                tests::moving::after_local_check(outcome);
                moving::check_writer(&backend, addr, local, deployment, evidence, outcome)?
            } else {
                backend
                    .read_stored_head(addr)?
                    .ok_or(PrepareError::UnrestorableChat)?
                    .1
            };
            // Opening the writer and each feature it adds can publish another head.
            version
                .checked_add(1 + KNOWN_FEATURES.len() as u64)
                .ok_or(PrepareError::UnrestorableChat)?;
            let head = settlement::settle(&backend, addr, local, deployment, parts, at_ms).await?;
            (head, outcome)
        };
        settled.insert(addr.clone(), checked);
        progress(Progress::Completed { addr: addr.clone() })
            .map_err(|_| PrepareError::InterruptedProgress)?;
    }
    Ok(settled)
}

fn finish(
    working_root: &Path,
    heads: BTreeMap<SessionAddr, (Head, Version)>,
    mut settled: BTreeMap<SessionAddr, (Head, Outcome)>,
) -> Result<Prepared, PrepareError> {
    // The process can still remember a feature a callback removed. Read the floor once all
    // callbacks have returned, without raising it again.
    let disk_floor = floor::read_floor(&working_root.join(FEATURE_FLOOR_FILENAME))?;
    let mut prepared = Prepared {
        chats: BTreeMap::new(),
        required_features: BTreeSet::new(),
        unverified_parts: Vec::new(),
    };
    let mut unverified = HashSet::new();
    for (addr, (original, _)) in heads {
        let (head, outcome) = if let Some((head, outcome)) = settled.remove(&addr) {
            check_settled_floor(&disk_floor, &original.features, &head.features)?;
            (head, outcome)
        } else {
            (original, Outcome::Fenced)
        };
        let earlier = head.earlier.map_or_else(Vec::new, |earlier| earlier.parts);
        for part in &earlier {
            if part.store != PART_STORE && unverified.insert(part.clone()) {
                prepared.unverified_parts.push(part.clone());
            }
        }
        prepared
            .required_features
            .extend(head.features.iter().cloned());
        prepared.chats.insert(
            addr,
            PreparedChat {
                session_id: head.session_id,
                triple: head.triple,
                residence: head.residence,
                earlier,
                features: head.features,
                outcome,
            },
        );
    }
    Ok(prepared)
}

fn check_settled_floor(
    disk_floor: &BTreeSet<String>,
    original: &[String],
    final_features: &[String],
) -> Result<(), PrepareError> {
    if !disk_floor.contains(RESTORE_BOUNDARY_FEATURE)
        || final_features.iter().any(|name| {
            (name == ROUTING_ADMISSION_FEATURE || !original.contains(name))
                && !disk_floor.contains(name)
        })
    {
        return Err(PrepareError::UnrestorableChat);
    }
    Ok(())
}

fn consume_marker(root: &Path) -> Result<(), PrepareError> {
    let marker = root.join(MARKER);
    durable::sync_file(&marker)?;
    fs::rename(&marker, root.join(USED_MARKER))?;
    durable::sync_dir(root)?;
    Ok(())
}

fn check_marker(root: &Path) -> Result<(), PrepareError> {
    if metadata(&root.join(USED_MARKER))?.is_some() {
        return Err(PrepareError::BadInput);
    }
    let marker = root.join(MARKER);
    if !metadata(&marker)?
        .is_some_and(|meta| meta.is_file() && meta.len() == MARKER_BODY.len() as u64)
        || fs::read(marker)? != MARKER_BODY
    {
        return Err(PrepareError::BadInput);
    }
    Ok(())
}

fn metadata(path: &Path) -> Result<Option<Metadata>, PrepareError> {
    match fs::symlink_metadata(path) {
        Ok(meta) if broca_owner_only::is_reparse(&meta) => Err(PrepareError::BadInput),
        Ok(meta) => Ok(Some(meta)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

fn published_addresses(class_root: &Path) -> Result<Vec<SessionAddr>, PrepareError> {
    if !metadata(class_root)?.is_some_and(|meta| meta.is_dir()) {
        return Err(PrepareError::BadInput);
    }
    let heads = class_root.join("heads");
    match metadata(&heads)? {
        None => return Ok(Vec::new()),
        Some(meta) if meta.is_dir() => {}
        Some(_) => return Err(PrepareError::BadInput),
    }

    let mut addresses = Vec::new();
    for entry in fs::read_dir(heads)? {
        let entry = entry?;
        let name = entry
            .file_name()
            .into_string()
            .map_err(|_| PrepareError::BadInput)?;
        if name == ".DS_Store" && metadata(&entry.path())?.is_some_and(|meta| meta.is_file()) {
            continue;
        }
        if !is_address(&name) || !metadata(&entry.path())?.is_some_and(|meta| meta.is_dir()) {
            return Err(PrepareError::BadInput);
        }
        match metadata(&entry.path().join("head"))? {
            // Kept versions do not make a deleted or never-published session current.
            None => {}
            Some(meta) if meta.is_file() => addresses.push(SessionAddr(name)),
            Some(_) => return Err(PrepareError::BadInput),
        }
    }
    addresses.sort();
    Ok(addresses)
}

fn check_heads<E>(
    class_root: &Path,
    addresses: &[SessionAddr],
    deployment: &DeploymentKey,
    exact: bool,
    progress: &mut impl FnMut(Progress) -> Result<(), E>,
) -> Result<BTreeMap<SessionAddr, (Head, Version)>, PrepareError> {
    if addresses.iter().any(|addr| !is_address(&addr.0))
        || addresses.windows(2).any(|pair| pair[0] >= pair[1])
        || (exact && published_addresses(class_root)? != addresses)
    {
        return Err(PrepareError::BadInput);
    }

    let backend = LocalBackend::new(class_root);
    let mut heads = BTreeMap::new();
    let mut references = BTreeSet::new();
    for addr in addresses {
        let (bytes, version) = backend
            .read_stored_head(addr)?
            .ok_or(PrepareError::UnrestorableChat)?;
        let (head, _) = head::open(&bytes, deployment).map_err(classify_head_error)?;
        check_features(&head)?;

        // The triple identifies the old chat; the project folder need not exist here.
        let bind = BindIdentity::new(
            &head.triple.project_root,
            &head.triple.harness,
            &head.triple.session,
        );
        if bind.validate_keyable().is_err() || broca_core::session_addr(&bind) != addr.0 {
            return Err(PrepareError::UnrestorableChat);
        }
        if !references.insert(broca_core::agent_session_ref(&bind)) {
            return Err(PrepareError::BadInput);
        }
        match head.residence {
            Residence::Creating(_) | Residence::Recovering(_) => {
                return Err(PrepareError::UnrestorableChat);
            }
            Residence::Local(_)
            | Residence::Moving(_)
            | Residence::Moved(_)
            | Residence::Archived(_) => {}
        }

        heads.insert(addr.clone(), (head, version));
        progress(Progress::HeadChecked { addr: addr.clone() })
            .map_err(|_| PrepareError::InterruptedProgress)?;
    }
    Ok(heads)
}

fn check_features(head: &Head) -> Result<(), PrepareError> {
    if head
        .features
        .iter()
        .any(|name| !KNOWN_FEATURES.contains(&name.as_str()))
    {
        return Err(PrepareError::UnsupportedFormat);
    }
    Ok(())
}

fn classify_head_error(error: HeadError) -> PrepareError {
    match error {
        HeadError::NoKey | HeadError::NotLoaded | HeadError::Unwrap(UnwrapError::NotLoaded) => {
            PrepareError::MissingKey
        }
        HeadError::Format(version) if version > head::HEAD_FORMAT => {
            PrepareError::UnsupportedFormat
        }
        HeadError::UnsupportedFeature(_) => PrepareError::UnsupportedFormat,
        HeadError::Decode(error)
            if matches!(
                error.kind,
                DecodeErrorKind::MustUnderstand { .. } | DecodeErrorKind::UnknownVariant(_)
            ) =>
        {
            PrepareError::UnsupportedFormat
        }
        _ => PrepareError::UnrestorableChat,
    }
}

#[cfg(test)]
mod tests;

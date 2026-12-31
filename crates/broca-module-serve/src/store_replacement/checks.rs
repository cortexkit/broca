use std::collections::BTreeSet;
use std::fs::{self, Metadata};
use std::io;
use std::path::{Path, PathBuf};

use broca_protocol::BindIdentity;
use broca_records::{move_fence, part_names::is_address, session_storage::StorageClass};
use broca_session_store::backend::{BackendError, LocalBackend, SessionAddr};
use broca_session_store::codec::DecodeErrorKind;
use broca_session_store::head::{self, HeadError, SessionTriple, StoppedHeadPreview};
use broca_session_store::keys::Cipher;
use broca_store::replacement_index::{self, IndexError};
use cortexkit_restore::answer::codes;

use super::evidence::return_record::refuse_pending_return;
use super::{
    check_format, check_restore_run, CheckError, CheckResult, KeyRequirements, StateRootLock,
    ADDRESS_IN_USE,
};

mod matches;
pub use matches::{inspect_chat_matches, ChatMatch, ChatMatchInspection};

/// Select which on-disk state permits reading the index.
#[derive(Clone, Copy, Debug)]
pub enum IndexScope<'a> {
    /// There must be no sentinel. This also checks the index files before SQLite opens them.
    Preview,
    /// The caller holds the root lock and has already matched the receipt and journal to this
    /// run. The index opener additionally requires the exact sentinel. There is no fallback.
    MatchedRun(&'a str),
}

/// Validate the incoming addresses and check their local addresses and names, without writes.
pub fn check_locked_typed(
    lock: &StateRootLock,
    entry: &Path,
    format: Option<u64>,
    scope: IndexScope<'_>,
) -> CheckResult<Vec<SessionAddr>> {
    checked_set(lock, entry, format, scope).map(|set| set.addresses)
}

pub(super) fn checked_set(
    lock: &StateRootLock,
    entry: &Path,
    format: Option<u64>,
    scope: IndexScope<'_>,
) -> CheckResult<super::CheckedSet> {
    let state = checked_state(lock, format, scope)?;
    let mut keys = super::KeyRequirements::default();
    let incoming: Vec<_> = incoming_heads(
        entry,
        &mut keys,
        CheckError::Refused(codes::FOLDER_UNREADABLE),
        |_| Ok(()),
    )?
    .published
    .into_iter()
    .map(|chat| {
        let bind = chat.bind();
        (chat.addr, bind)
    })
    .collect();
    let mut references = BTreeSet::new();
    let mut addresses = Vec::new();
    if occupied_addresses(state, &incoming)? {
        return Err(CheckError::Refused(ADDRESS_IN_USE));
    }
    for (addr, bind) in incoming {
        if !references.insert(broca_core::agent_session_ref(&bind))
            || occupied(state, &addr, &bind)?
        {
            return Err(CheckError::Refused(ADDRESS_IN_USE));
        }
        addresses.push(addr);
    }
    if local_names(state, &references, scope)? {
        return Err(CheckError::Refused(ADDRESS_IN_USE));
    }
    addresses.sort();
    Ok(super::CheckedSet { addresses, keys })
}

fn checked_state<'a>(
    lock: &'a StateRootLock,
    format: Option<u64>,
    scope: IndexScope<'_>,
) -> CheckResult<&'a Path> {
    if let IndexScope::MatchedRun(run) = scope {
        check_restore_run(run)?;
    }
    check_format(format).map_err(|error| CheckError::Refused(error.code()))?;
    lock.path().parent().ok_or(NO_DESTINATION)
}

#[derive(PartialEq, Eq)]
pub(super) struct IncomingHead {
    pub addr: SessionAddr,
    pub triple: SessionTriple,
}

impl IncomingHead {
    pub fn bind(&self) -> BindIdentity {
        triple_bind(&self.triple)
    }
}

fn triple_bind(triple: &SessionTriple) -> BindIdentity {
    BindIdentity::new(&triple.project_root, &triple.harness, &triple.session)
}

#[derive(Default, PartialEq, Eq)]
pub(super) struct IncomingHeads {
    pub published: Vec<IncomingHead>,
    /// `None` is a missing `heads` directory, not an empty one.
    pub headless: Option<Vec<SessionAddr>>,
}

pub(super) fn incoming_heads(
    entry: &Path,
    keys: &mut KeyRequirements,
    unreadable: CheckError,
    check_path: impl FnMut(&Path) -> CheckResult<()>,
) -> CheckResult<IncomingHeads> {
    let walked = walk_stopped_heads(entry, unreadable, check_path, |addr, preview| {
        record_keys(keys, preview.cipher, preview.deployment_ids);
        IncomingHead {
            addr,
            triple: preview.triple,
        }
    })?;
    Ok(IncomingHeads {
        published: walked.published,
        headless: walked.headless,
    })
}

fn record_keys(keys: &mut KeyRequirements, cipher: Cipher, alternatives: Vec<u16>) {
    if cipher == Cipher::XChaCha20Poly1305 {
        keys.insert(alternatives);
    }
}

pub(super) struct WalkedHeads<T> {
    pub published: Vec<T>,
    pub headless: Option<Vec<SessionAddr>>,
}

pub(super) fn walk_stopped_heads<T>(
    entry: &Path,
    unreadable: CheckError,
    mut check_path: impl FnMut(&Path) -> CheckResult<()>,
    mut project: impl FnMut(SessionAddr, StoppedHeadPreview) -> T,
) -> CheckResult<WalkedHeads<T>> {
    let source = LocalBackend::new(entry);
    let heads = entry.join("heads");
    if !checked_type(entry, Metadata::is_dir, unreadable)? {
        return Err(unreadable);
    }
    // An empty directory need not have travelled. No heads means no chats to install.
    if !checked_type(&heads, Metadata::is_dir, unreadable)? {
        return Ok(WalkedHeads {
            published: Vec::new(),
            headless: None,
        });
    }
    check_path(&heads)?;
    let mut published = Vec::new();
    let mut headless = Vec::new();
    for dir in fs::read_dir(heads)? {
        let dir = dir?;
        let path = dir.path();
        let name = dir.file_name();
        if name == ".DS_Store" && checked_type(&path, Metadata::is_file, unreadable)? {
            continue;
        }
        let name = name.into_string().map_err(|_| unreadable)?;
        if !is_address(&name) || !checked_type(&path, Metadata::is_dir, unreadable)? {
            return Err(unreadable);
        }
        check_path(&path)?;
        let addr = SessionAddr(name);
        // A missing current head is not evidence that an older version is still live.
        let current = path.join("head");
        if !checked_type(&current, Metadata::is_file, unreadable)? {
            headless.push(addr);
            continue;
        }
        check_path(&current)?;
        let bytes = read_current_head(&source, &addr, unreadable)?;
        let preview =
            head::preview_stopped(&bytes).map_err(|error| head_refusal(error, unreadable))?;
        // The folder may not even exist on this system. It identifies the original
        // conversation, not the place where a new turn should run.
        let bind = triple_bind(&preview.triple);
        let valid = bind.validate_keyable().is_ok() && broca_core::session_addr(&bind) == addr.0;
        let chat = project(addr, preview);
        if !valid {
            return Err(unreadable);
        }
        published.push(chat);
    }
    Ok(WalkedHeads {
        published,
        headless: Some(headless),
    })
}

pub(super) fn read_current_head(
    source: &LocalBackend,
    addr: &SessionAddr,
    unreadable: CheckError,
) -> CheckResult<Vec<u8>> {
    source
        .read_stored_head(addr)
        .map_err(|error| match error {
            BackendError::Corrupt(_) => unreadable,
            _ => CheckError::NotFinished,
        })?
        .map(|(bytes, _)| bytes)
        .ok_or(unreadable)
}

pub(super) fn head_refusal(error: HeadError, unreadable: CheckError) -> CheckError {
    match error {
        HeadError::Format(version) if version > head::HEAD_FORMAT => {
            CheckError::Refused(codes::UPDATE_REQUIRED)
        }
        HeadError::UnsupportedFeature(_) => CheckError::Refused(codes::UPDATE_REQUIRED),
        HeadError::Decode(error) => decode_refusal(error.kind, unreadable),
        _ => unreadable,
    }
}

pub(super) fn decode_refusal(kind: DecodeErrorKind, unreadable: CheckError) -> CheckError {
    match kind {
        DecodeErrorKind::MustUnderstand { .. } | DecodeErrorKind::UnknownVariant(_) => {
            CheckError::Refused(codes::UPDATE_REQUIRED)
        }
        _ => unreadable,
    }
}

impl From<io::Error> for CheckError {
    fn from(_: io::Error) -> Self {
        Self::NotFinished
    }
}

fn metadata(path: &Path) -> io::Result<Option<Metadata>> {
    match fs::symlink_metadata(path) {
        Ok(meta) => Ok(Some(meta)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

pub(super) fn checked_type(
    path: &Path,
    is_type: impl FnOnce(&Metadata) -> bool,
    wrong_type: CheckError,
) -> CheckResult<bool> {
    match metadata(path)? {
        Some(meta) if is_type(&meta) && !broca_owner_only::is_reparse(&meta) => Ok(true),
        Some(_) => Err(wrong_type),
        None => Ok(false),
    }
}

const NO_DESTINATION: CheckError = CheckError::Refused(codes::NO_DESTINATION);

pub(super) fn check_lock_path(state: &Path) -> CheckResult<()> {
    let found = metadata(state).map_err(|error| match error.kind() {
        io::ErrorKind::NotADirectory => NO_DESTINATION,
        _ => CheckError::NotFinished,
    })?;
    if found.is_some() {
        // The state root itself may link to a directory, but not to a missing target.
        match fs::metadata(state) {
            Ok(meta) if meta.is_dir() => {}
            Ok(_) => return Err(NO_DESTINATION),
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
                ) =>
            {
                return Err(NO_DESTINATION);
            }
            Err(error) => return Err(error.into()),
        }
    }
    checked_type(
        &state.join(crate::state_root_lock::LOCK_FILE),
        Metadata::is_file,
        NO_DESTINATION,
    )?;
    Ok(())
}

fn occupied_addresses(state: &Path, incoming: &[(SessionAddr, BindIdentity)]) -> CheckResult<bool> {
    // A folder without a head may be in the middle of deletion or publication. Any kind
    // of entry there conflicts; an unreadable location is not proof of absence either.
    for (parent, _, _) in storage_parents(state, &["heads", "logs", "objects"])? {
        for (addr, _) in incoming {
            if metadata(&parent.join(&addr.0))?.is_some() {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

fn storage_parents<'a>(
    state: &Path,
    names: &[&'a str],
) -> CheckResult<Vec<(PathBuf, StorageClass, &'a str)>> {
    let mut parents = Vec::new();
    for class in StorageClass::ALL {
        let root = class.store_root(state);
        if checked_type(&root, Metadata::is_dir, NO_DESTINATION)? {
            for &name in names {
                let path = root.join(name);
                if checked_type(&path, Metadata::is_dir, NO_DESTINATION)? {
                    parents.push((path, class, name));
                }
            }
        }
    }
    Ok(parents)
}

fn move_read_error(error: io::Error) -> CheckError {
    match error.kind() {
        io::ErrorKind::InvalidData => CheckError::Refused(codes::HERE_UNREADABLE),
        _ => CheckError::NotFinished,
    }
}

pub(super) fn occupied(
    state: &Path,
    address: &SessionAddr,
    bind: &BindIdentity,
) -> CheckResult<bool> {
    let fence = state.join("session-store-moves/fences").join(&address.0);
    for kind in ["moving", "moved"] {
        if metadata(&fence.with_extension(kind))?.is_some() {
            return Ok(true);
        }
    }
    let names = broca_module::store_open::names_in_moves(bind);
    for name in &names {
        if move_fence::cut_fence(state, name)
            .map_err(move_read_error)?
            .is_some()
        {
            return Ok(true);
        }
    }
    Ok(
        !move_fence::waiting_imports(state, &names.each_ref().map(String::as_str))
            .map_err(move_read_error)?
            .is_empty()
            || move_fence::hold::read_hold(state, &address.0)
                .map_err(move_read_error)?
                .is_some(),
    )
}

fn index_error(error: IndexError) -> CheckError {
    match error {
        IndexError::Io => CheckError::NotFinished,
        IndexError::InvalidRun => CheckError::Refused(codes::RUN_UNKNOWN),
        IndexError::UnsafeIndexFile => NO_DESTINATION,
        IndexError::SentinelMismatch | IndexError::UnreadableIndex => {
            CheckError::Refused(codes::HERE_UNREADABLE)
        }
    }
}

fn local_names(
    state: &Path,
    references: &BTreeSet<String>,
    scope: IndexScope<'_>,
) -> CheckResult<bool> {
    if let Some(index) = open_index(state, scope)? {
        if index
            .holds_any_ref(references.iter().map(String::as_str))
            .map_err(index_error)?
        {
            return Ok(true);
        }
    }
    // An older index can say it is complete while a newer local chat owns the name.
    stored_names(state, references)
}

fn open_index(
    state: &Path,
    scope: IndexScope<'_>,
) -> CheckResult<Option<replacement_index::ReadOnlyIndex>> {
    match scope {
        IndexScope::Preview => replacement_index::open_preview(state),
        IndexScope::MatchedRun(run) => replacement_index::open_read_only(state, run),
    }
    .map_err(index_error)
}

fn stored_names(state: &Path, references: &BTreeSet<String>) -> CheckResult<bool> {
    scan_names(state, references, StorageClass::ALL)
}

/// A stopped or running runner can answer what a restore would remove. It
/// never deletes a chat, but it must distinguish a missing store from damage.
pub(super) fn check_here(state: &Path) -> CheckResult<()> {
    check_lock_path(state)?;
    refuse_pending_return(state)?;
    scan_names(state, &BTreeSet::new(), [StorageClass::Durable])?;
    Ok(())
}

fn scan_names(
    state: &Path,
    references: &BTreeSet<String>,
    classes: impl IntoIterator<Item = StorageClass>,
) -> CheckResult<bool> {
    scan_heads(state, classes, |backend, root, heads, addr| {
        let named = stored_head(backend, root, heads, addr)?;
        Ok(named
            .is_some_and(|(bind, _)| references.contains(&broca_core::agent_session_ref(&bind))))
    })
}

fn scan_heads(
    state: &Path,
    classes: impl IntoIterator<Item = StorageClass>,
    mut competes: impl FnMut(&LocalBackend, &Path, &Path, &SessionAddr) -> CheckResult<bool>,
) -> CheckResult<bool> {
    for class in classes {
        let root = class.store_root(state);
        let heads = root.join("heads");
        if !checked_type(&root, Metadata::is_dir, NO_DESTINATION)?
            || !checked_type(&heads, Metadata::is_dir, NO_DESTINATION)?
        {
            continue;
        }
        let backend = LocalBackend::for_state_root(&root, state);
        for addr in backend
            .session_folders()
            .map_err(|_| CheckError::NotFinished)?
        {
            if competes(&backend, &root, &heads, &addr)? {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

pub(super) fn stored_head(
    backend: &LocalBackend,
    root: &Path,
    heads: &Path,
    addr: &SessionAddr,
) -> CheckResult<Option<(BindIdentity, Vec<u8>)>> {
    let path = heads.join(&addr.0);
    let head_present = || -> CheckResult<bool> {
        Ok(checked_type(root, Metadata::is_dir, NO_DESTINATION)?
            && checked_type(heads, Metadata::is_dir, NO_DESTINATION)?
            && checked_type(&path, Metadata::is_dir, NO_DESTINATION)?
            && checked_type(&path.join("head"), Metadata::is_file, NO_DESTINATION)?)
    };
    if !head_present()? {
        return Ok(None);
    }
    let named = |bytes: &[u8]| {
        let triple = head::stored_triple(bytes).ok()?;
        let bind = BindIdentity::new(triple.project_root, triple.harness, triple.session);
        (broca_core::session_addr(&bind) == addr.0).then_some(bind)
    };
    match backend.read_stored_head(addr) {
        Ok(None) => return Ok(None),
        Ok(Some((bytes, _))) => {
            if let Some(bind) = named(&bytes) {
                return Ok(Some((bind, bytes)));
            }
        }
        Err(BackendError::Corrupt(_)) => {}
        Err(_) => return Err(CheckError::NotFinished),
    }

    // The address and identity never change between versions. Use the newest readable
    // version that names this address; a missing head, unlike damage, never reaches here.
    let versions = path.join("v");
    let damaged = CheckError::Refused(codes::HERE_UNREADABLE);
    if !head_present()? {
        return Ok(None);
    }
    if !checked_type(&versions, Metadata::is_dir, NO_DESTINATION)? {
        return Err(damaged);
    }
    let mut read_failed = false;
    for version in backend
        .head_versions(addr)
        .map_err(|_| CheckError::NotFinished)?
        .into_iter()
        .rev()
    {
        // Check the parents again before passing a version path to the backend.
        if !head_present()? {
            return Ok(None);
        }
        if !checked_type(&versions, Metadata::is_dir, NO_DESTINATION)? {
            break;
        }
        match checked_type(
            &versions.join(version.to_string()),
            Metadata::is_file,
            NO_DESTINATION,
        ) {
            Ok(true) => {}
            Ok(false) => continue,
            Err(CheckError::NotFinished) => {
                read_failed = true;
                continue;
            }
            Err(error) => return Err(error),
        }
        match backend.read_head_version(addr, version) {
            Ok(Some(bytes)) => {
                if let Some(bind) = named(&bytes) {
                    return Ok(Some((bind, bytes)));
                }
            }
            Ok(None) | Err(BackendError::Corrupt(_)) => {}
            Err(_) => read_failed = true,
        }
    }
    Err(if read_failed {
        CheckError::NotFinished
    } else {
        damaged
    })
}

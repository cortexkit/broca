//! Preflight and private preparation for bringing a backup to a replacement computer.
//! Preflight never opens a writer, and preparation neither installs nor activates a chat.

use std::path::Path;
use std::sync::Arc;

use broca_module::store_open::replacement::{self, PrepareError, Prepared, Progress};
use broca_records::floor::SESSIONS_FORMAT;
use broca_session_store::backend::SessionAddr;
use broca_session_store::keys::DeploymentKey;
use cortexkit_restore::answer::codes;

use crate::state_root_lock::{self, StateRootLock, StateRootLockError};

pub mod candidate;
mod checks;
mod closed;
pub mod command;
mod diagnosis;
pub mod evidence;
pub mod exchange;
pub mod handoff;
pub mod intent;
mod keeping;
pub mod paths;
pub mod place;
mod projection;
pub mod referenced_setup;
pub mod start;
mod tree;
mod undo;

#[cfg(test)]
mod transaction_tests;

pub(crate) use checks::here_since;
pub use checks::{check_locked_typed, IndexScope};
#[cfg(test)]
use checks::{inspect_chat_matches, ChatMatch, ChatMatchInspection};
#[doc(hidden)]
pub use diagnosis::{doctor_kept_returns, doctor_marker, doctor_restore, DoctorMarker};
pub use keeping::sweep_exchanges;

/// A conclusive refusal or a check that could not finish. Neither carries local data.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CheckError {
    Refused(&'static str),
    NotFinished,
}

pub type CheckResult<T> = Result<T, CheckError>;

// Advertise the query only in a release whose release-manifest.json also declares restore.
pub(crate) const RESTORE_DECLARED: bool = false;

const ADDRESS_IN_USE: &str = "chat_address_in_use";
const CHAT_MOVED_SINCE: &str = "chat_moved_since";
const CHAT_DELETION_UNFINISHED: &str = "chat_deletion_unfinished";
const NEWER_RESTORE: &str = "newer_restore";

/// Validate a restore ID before querying the service or touching either folder.
pub fn check_restore_run(run: &str) -> CheckResult<()> {
    if (1..=64).contains(&run.len())
        && run
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
    {
        Ok(())
    } else {
        Err(CheckError::Refused(codes::RUN_UNKNOWN))
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum Refusal {
    InUse,
    UpdateRequired,
    FolderUnreadable,
    HereUnreadable,
    AddressInUse,
}

impl Refusal {
    pub fn code(&self) -> &'static str {
        match self {
            Self::InUse => "in_use",
            Self::UpdateRequired => "update_required",
            Self::FolderUnreadable => "folder_unreadable",
            Self::HereUnreadable => "here_unreadable",
            Self::AddressInUse => ADDRESS_IN_USE,
        }
    }
}

impl From<CheckError> for Refusal {
    fn from(error: CheckError) -> Self {
        match error {
            CheckError::Refused(codes::IN_USE) => Self::InUse,
            CheckError::Refused(codes::UPDATE_REQUIRED) => Self::UpdateRequired,
            CheckError::Refused(codes::FOLDER_UNREADABLE) => Self::FolderUnreadable,
            CheckError::Refused(ADDRESS_IN_USE) => Self::AddressInUse,
            _ => Self::HereUnreadable,
        }
    }
}

/// The lock is also needed during placement. A separate `--check` process cannot reserve
/// these addresses for a later invocation: that invocation has to check again.
#[derive(Debug)]
pub struct Checked {
    _lock: StateRootLock,
    pub addresses: Vec<SessionAddr>,
    kept: Vec<SessionAddr>,
    replaced: Vec<SessionAddr>,
    reserved: Vec<SessionAddr>,
}

/// Addresses verified at first start. The set does not hold or reserve the state-root lock.
#[derive(Debug)]
pub struct CheckedSet {
    addresses: Vec<SessionAddr>,
    kept: Vec<SessionAddr>,
    replaced: Vec<SessionAddr>,
    reserved: Vec<SessionAddr>,
    keys: KeyRequirements,
}

/// Each encrypted head needs one of its listed deployment keys. Plain heads need none.
pub type KeyRequirements = std::collections::BTreeSet<Vec<u16>>;

impl CheckedSet {
    pub fn addresses(&self) -> &[SessionAddr] {
        &self.addresses
    }

    fn installed(&self) -> impl Iterator<Item = &SessionAddr> {
        self.addresses
            .iter()
            .filter(|addr| self.kept.binary_search(addr).is_err())
    }

    fn matches(&self, binding: &evidence::TransactionBinding) -> bool {
        self.addresses == binding.addresses
            && self.kept == binding.kept
            && self.replaced == binding.replaced
            && self.reserved == binding.reserved
    }
}

impl Checked {
    fn new(lock: StateRootLock, set: CheckedSet) -> Self {
        Self {
            _lock: lock,
            addresses: set.addresses,
            kept: set.kept,
            replaced: set.replaced,
            reserved: set.reserved,
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum RecheckError {
    Preflight(Refusal),
    AddressSetChanged,
}

/// `entry` is the verified portable filetree resolved by the handoff reader, not the
/// directory containing restore.json. That reader checks the entry digest and rejects links.
/// The optional format belongs to this entry at its capture, not to the newest backup.
pub fn check(state: &Path, entry: &Path, format: Option<u64>) -> Result<Checked, Refusal> {
    check_typed(state, entry, format).map_err(Refusal::from)
}

/// Check a verified entry against an unmarked state root without opening a store writer.
/// Acquiring the lock may create its file and the state root.
pub fn check_typed(state: &Path, entry: &Path, format: Option<u64>) -> CheckResult<Checked> {
    check_entry_typed(state, entry, format, None)
}

fn check_entry_typed(
    state: &Path,
    entry: &Path,
    format: Option<u64>,
    this_computer: Option<bool>,
) -> CheckResult<Checked> {
    check_format(format).map_err(|error| CheckError::Refused(error.code()))?;
    checks::check_lock_path(state)?;
    let lock = acquire_transaction_lock(state)?;
    checks::check_lock_path(state)?;
    let set = checks::checked_set(&lock, entry, format, IndexScope::Preview, this_computer)?;
    Ok(Checked::new(lock, set))
}

fn acquire_transaction_lock(state: &Path) -> CheckResult<StateRootLock> {
    state_root_lock::acquire(state).map_err(|error| match error {
        StateRootLockError::Held { .. } => CheckError::Refused(codes::IN_USE),
        StateRootLockError::Drive { .. } => CheckError::Refused(codes::NO_DESTINATION),
        StateRootLockError::Io { .. } => CheckError::NotFinished,
    })
}

/// Repeat the preflight against the locked state root and require the exact sorted address
/// list returned by [`check`] while the daemon was stopped. Pass the same verified `entry`
/// and `format` as that check. Call before [`StateRootLock::hold_until_exit`] consumes the
/// lock; this function borrows it and never acquires another one.
pub fn recheck_for_first_start(
    lock: &StateRootLock,
    entry: &Path,
    format: Option<u64>,
    expected: &[SessionAddr],
) -> Result<CheckedSet, RecheckError> {
    recheck_for_first_start_typed(lock, entry, format, expected, IndexScope::Preview).map_err(
        |error| match error {
            TypedRecheckError::Check(error) => RecheckError::Preflight(error.into()),
            TypedRecheckError::AddressSetChanged => RecheckError::AddressSetChanged,
        },
    )
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TypedRecheckError {
    Check(CheckError),
    AddressSetChanged,
}

/// Repeat the collision check under the startup lock and compare the placed address set.
pub fn recheck_for_first_start_typed(
    lock: &StateRootLock,
    entry: &Path,
    format: Option<u64>,
    expected: &[SessionAddr],
    scope: IndexScope<'_>,
) -> Result<CheckedSet, TypedRecheckError> {
    let checked =
        checks::checked_set(lock, entry, format, scope, None).map_err(TypedRecheckError::Check)?;
    if checked.addresses() != expected {
        return Err(TypedRecheckError::AddressSetChanged);
    }
    Ok(checked)
}

fn recheck_placement(
    lock: &StateRootLock,
    staged: &place::Staged,
    binding: &evidence::TransactionBinding,
) -> CheckResult<CheckedSet> {
    let checked = checks::checked_set(
        lock,
        &staged.entry,
        staged.format,
        IndexScope::MatchedRun(&binding.run),
        Some(staged.handoff.this_computer),
    )?;
    if !checked.matches(binding) {
        return Err(CheckError::Refused(codes::HERE_UNREADABLE));
    }
    Ok(checked)
}

/// Prepare the rechecked set in a private, link-free working copy, not the installed root.
/// Each attempt needs a fresh path, and `deployment` must carry the backup's complete grant
/// set, including unloaded keys. See [`replacement::prepare`] for the working-copy requirements.
pub async fn prepare<E>(
    checked: &CheckedSet,
    working_root: &Path,
    deployment: Arc<DeploymentKey>,
    at_ms: u64,
    progress: impl FnMut(Progress) -> Result<(), E>,
) -> Result<Prepared, PrepareError> {
    let installed: Vec<_> = checked.installed().cloned().collect();
    replacement::prepare(working_root, &installed, deployment, at_ms, progress).await
}

fn check_format(format: Option<u64>) -> Result<(), Refusal> {
    if format.is_some_and(|n| n > SESSIONS_FORMAT) {
        Err(Refusal::UpdateRequired)
    } else {
        Ok(())
    }
}

#[cfg(test)]
mod tests;

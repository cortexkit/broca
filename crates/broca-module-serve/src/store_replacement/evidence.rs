//! Durable transaction evidence. Startup can read a staged return under the
//! state-root lock without the restore service. Installing a backup or staging
//! its undo still requires the service to confirm the current step.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use broca_module::store_status::outgoing::Snapshot;
use broca_session_store::durable::sync_dir;
use cortexkit_restore::answer::codes;

use super::{check_restore_run, handoff::Placement, CheckError, CheckResult, StateRootLock};

mod digest;
mod files;
pub(super) mod kept_return;
mod markers;
mod model;
mod progress;
pub(super) mod return_owner;
pub(super) mod return_record;
mod send_checkpoint;
pub(super) mod send_pointer;
mod staged_return;
mod undo_folder;

pub use digest::{digest_file, digest_tree, DigestTree, TreeKind};
pub use markers::MarkerFiles;
pub use model::{
    validate_pair, ClosedHead, ExchangeIntent, ExchangeState, Journal, JournalPhase, MovedFile,
    Receipt, RecordedFloors, TerminalResidence, TransactionBinding, UndoDisposition, UndoState,
};
pub use progress::WorkProgress;
pub use send_checkpoint::{
    OutgoingSendInventory, SendCheckpointDirection, SendCheckpointExchange,
    SendCheckpointPredecessor, SendCheckpointSeal, VerifiedSendCheckpoint,
};
pub(super) use staged_return::has_restore_sentinel;
pub use staged_return::{read_staged_return, ReturnDirection, StagedReturn};
pub use undo_folder::{UndoEvidence, UndoFolder};

use files::{is_real_dir, metadata, read_bounded, Bounded, Record};

pub const PRIVATE_PREFIX: &str = "restore-transaction-";
pub const JOURNAL_NAME: &str = "journal.json";
pub const JOURNAL_TEMP: &str = "journal.tmp";
pub const RECEIPT_NAME: &str = "receipt.json";
pub const RECEIPT_TEMP: &str = "receipt.tmp";
pub const PREVIOUS_NAME: &str = "previous";
#[cfg(test)]
pub const TAKEN_BACK_NAME: &str = "taken-back";
pub const SENTINEL_NAME: &str = "state-format";
pub(super) const SENTINEL_PREFIX: &str = "broca-restore-pending/v1:";
pub(super) const SENTINEL_TEMP: &str = "state-format.tmp";
const DAMAGED: CheckError = CheckError::Refused(codes::HERE_UNREADABLE);
const UNSAFE_PATH: CheckError = CheckError::Refused(codes::NO_DESTINATION);

fn io_stopped(_: io::Error) -> CheckError {
    CheckError::NotFinished
}

fn lock_root(lock: &StateRootLock) -> CheckResult<&Path> {
    lock.path().parent().ok_or(UNSAFE_PATH)
}

/// Load the published send checkpoint after the replacement hook, before chat startup.
pub fn load_send_checkpoint(lock: &StateRootLock) -> CheckResult<Option<Snapshot>> {
    #[cfg(test)]
    super::transaction_tests::at("before startup send checkpoint load")?;
    read_send_checkpoint(lock_root(lock)?)
}

pub(super) fn read_send_checkpoint(root: &Path) -> CheckResult<Option<Snapshot>> {
    // Both exchange and expiry write the pointer under the serving state lock.
    // A self-consistent older pointer and its matching list cannot be distinguished here:
    // there is no second authority to consult, and the live chats can already have changed.
    send_pointer::read(root)?
        .map(|pointer| pointer.snapshot(root))
        .transpose()
}

/// A state root and run under the held lock. Constructing this only binds paths;
/// mutation also needs a confirmed service step or a committed local return decision.
pub struct Evidence<'a> {
    lock: &'a StateRootLock,
    run: &'a str,
    resolved_root: PathBuf,
}

/// Undo can distinguish our damaged journal from foreign evidence, which is
/// returned as a refusal rather than a recoverable journal state.
pub enum JournalRead {
    Absent,
    Damaged,
    Present(Box<Journal>),
}

impl<'a> Evidence<'a> {
    pub fn new(lock: &'a StateRootLock, run: &'a str) -> CheckResult<Self> {
        check_restore_run(run)?;
        let resolved_root = fs::canonicalize(lock_root(lock)?).map_err(io_stopped)?;
        Ok(Self {
            lock,
            run,
            resolved_root,
        })
    }

    pub fn root(&self) -> &Path {
        &self.resolved_root
    }

    pub fn private_dir(&self) -> PathBuf {
        self.root().join(format!("{PRIVATE_PREFIX}{}", self.run))
    }

    /// Root ancestors may be links, but they must still resolve to the root we bound.
    fn check_root(&self) -> CheckResult<()> {
        if fs::canonicalize(lock_root(self.lock)?).map_err(io_stopped)? != self.resolved_root {
            return Err(UNSAFE_PATH);
        }
        Ok(())
    }

    fn check_binding(&self, binding: &TransactionBinding) -> CheckResult<()> {
        if binding.run != self.run
            || binding.destination != lock_root(self.lock)?
            || binding.resolved_destination != self.root()
        {
            return Err(DAMAGED);
        }
        Ok(())
    }

    fn own_private_exists(&self) -> CheckResult<bool> {
        match metadata(&self.private_dir())? {
            Some(meta) if is_real_dir(&meta) => Ok(true),
            Some(_) => Err(UNSAFE_PATH),
            None => Ok(false),
        }
    }

    /// Read-only check: no other nonempty transaction folder may coexist.
    pub fn check_private_folder(&self) -> CheckResult<()> {
        self.check_root()?;
        self.own_private_exists()?;
        if active_in(self.root())?.is_some_and(|run| run != self.run) {
            return Err(DAMAGED);
        }
        Ok(())
    }

    pub(super) fn ensure_private_dir(&self) -> CheckResult<PathBuf> {
        self.check_private_folder()?;
        let path = self.private_dir();
        let exists = self.own_private_exists()?;
        if exists && fs::canonicalize(&path).map_err(io_stopped)?.file_name() != path.file_name() {
            // On a case-insensitive volume a differently named leftover may alias this path.
            // Only an empty directory may be replaced to give the new transaction its own name.
            fs::remove_dir(&path).map_err(io_stopped)?;
            broca_owner_only::create_dir(&path).map_err(io_stopped)?;
        } else if !exists {
            broca_owner_only::create_dir(&path).map_err(io_stopped)?;
        }
        #[cfg(test)]
        super::transaction_tests::at("before private directory root sync")?;
        sync_dir(self.root()).map_err(io_stopped)?;
        Ok(path)
    }

    /// Remove only an empty real directory for this run; never remove its contents.
    pub fn remove_empty_private_dir(&self) -> CheckResult<()> {
        self.check_private_folder()?;
        if self.own_private_exists()? {
            fs::remove_dir(self.private_dir()).map_err(io_stopped)?;
        }
        sync_dir(self.root()).map_err(io_stopped)
    }

    pub fn inspect_journal(&self) -> CheckResult<JournalRead> {
        self.check_private_folder()?;
        let path = self.private_dir().join(JOURNAL_NAME);
        match files::read_record::<Journal>(&path)? {
            Record::Absent => Ok(JournalRead::Absent),
            Record::Present(journal) => {
                if journal.binding.run != self.run {
                    return Err(DAMAGED);
                }
                if self.check_binding(&journal.binding).is_err() || journal.validate().is_err() {
                    return Ok(JournalRead::Damaged);
                }
                Ok(JournalRead::Present(Box::new(journal)))
            }
            Record::Damaged => {
                if files::read_run(&path)?.is_some_and(|run| run != self.run) {
                    return Err(DAMAGED);
                }
                Ok(JournalRead::Damaged)
            }
        }
    }

    pub fn read_journal(&self) -> CheckResult<Option<Box<Journal>>> {
        match self.inspect_journal()? {
            JournalRead::Absent => Ok(None),
            JournalRead::Damaged => Err(DAMAGED),
            JournalRead::Present(journal) => Ok(Some(journal)),
        }
    }

    /// Is the exact sentinel for this run present? Any other content or type is foreign.
    pub fn sentinel(&self) -> CheckResult<bool> {
        self.check_root()?;
        let path = self.root().join(SENTINEL_NAME);
        match read_bounded(&path, SENTINEL_PREFIX.len() + 64)? {
            Bounded::Absent => Ok(false),
            Bounded::Bytes(bytes) if bytes == self.sentinel_text().as_bytes() => Ok(true),
            _ => Err(DAMAGED),
        }
    }

    fn sentinel_text(&self) -> String {
        format!("{SENTINEL_PREFIX}{}", self.run)
    }

    /// Publish only a complete sentinel, without replacing an earlier one.
    /// The temporary and committed names may both survive a crash at publication.
    pub fn ensure_sentinel(&self) -> CheckResult<()> {
        self.check_private_folder()?;
        let temp = self.private_dir().join(SENTINEL_TEMP);
        if !self.sentinel()? {
            self.ensure_private_dir()?;
            files::write_temp(&temp, self.sentinel_text().as_bytes())?;
            #[cfg(test)]
            super::transaction_tests::at("before sentinel link")?;
            match fs::hard_link(&temp, self.root().join(SENTINEL_NAME)) {
                Ok(()) => (),
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                    if !self.sentinel()? {
                        return Err(CheckError::NotFinished);
                    }
                }
                Err(_) => return Err(CheckError::NotFinished),
            }
            #[cfg(test)]
            super::transaction_tests::at("after sentinel link")?;
        }
        #[cfg(test)]
        super::transaction_tests::at("before sentinel root sync")?;
        sync_dir(self.root()).map_err(io_stopped)?;
        #[cfg(test)]
        super::transaction_tests::at("after sentinel root sync")?;
        if files::regular(&temp)? {
            files::remove_regular(&temp)?;
            #[cfg(test)]
            super::transaction_tests::at("after sentinel temp unlink")?;
            sync_dir(&self.private_dir()).map_err(io_stopped)?;
        }
        #[cfg(test)]
        super::transaction_tests::at("after sentinel sync")?;
        Ok(())
    }

    pub fn remove_sentinel(&self) -> CheckResult<()> {
        if self.sentinel()? {
            fs::remove_file(self.root().join(SENTINEL_NAME)).map_err(io_stopped)?;
            #[cfg(test)]
            super::transaction_tests::at("after sentinel unlink")?;
        }
        sync_dir(self.root()).map_err(io_stopped)
    }
}

/// Discover an interrupted transaction at startup without touching empty leftovers.
pub fn active_transaction(lock: &StateRootLock) -> CheckResult<Option<String>> {
    active_in(lock_root(lock)?)
}

fn active_in(root: &Path) -> CheckResult<Option<String>> {
    let mut active = None;
    for entry in fs::read_dir(root).map_err(io_stopped)? {
        let entry = entry.map_err(io_stopped)?;
        let name = entry.file_name();
        let Some(run) = name
            .as_encoded_bytes()
            .strip_prefix(PRIVATE_PREFIX.as_bytes())
        else {
            continue;
        };
        let run = std::str::from_utf8(run).map_err(|_| DAMAGED)?;
        check_restore_run(run).map_err(|_| DAMAGED)?;
        let meta = fs::symlink_metadata(entry.path()).map_err(io_stopped)?;
        if !is_real_dir(&meta) {
            return Err(UNSAFE_PATH);
        }
        if let Some(item) = fs::read_dir(entry.path()).map_err(io_stopped)?.next() {
            item.map_err(io_stopped)?;
            if active.replace(run.to_owned()).is_some() {
                return Err(DAMAGED);
            }
        }
    }
    Ok(active)
}

#[cfg(test)]
mod tests;

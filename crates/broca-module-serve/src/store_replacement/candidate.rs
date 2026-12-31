//! Prepare a replacement durable class without opening a writer on the live root.

use std::collections::BTreeMap;
#[cfg(test)]
use std::future::Future;
#[cfg(test)]
use std::io;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use broca_module::store_open::replacement::{HistoryExchange, PrepareError, Prepared};
use broca_records::session_storage::StorageClass;
use broca_session_store::backend::{LocalBackend, SessionAddr};
use broca_session_store::durable::{sync, sync_dir};
use broca_session_store::keys::DeploymentKey;
use cortexkit_restore::answer::codes;

use super::evidence::{
    digest_tree, validate_pair, Evidence, ExchangeState, Journal, JournalPhase, TreeKind, UndoState,
};
use super::paths::{real_dir, require_same_volume};
use super::place::verify_stage;
use super::referenced_setup::{self, SetupError};
use super::tree::{copy_filtered, create_dir, create_file};
use super::{
    recheck_placement, CheckError, CheckResult, CheckedSet, KeyRequirements, StateRootLock,
};

mod attempts;
mod checked_place;
mod checkpoint;
mod import;
mod missing;
mod outgoing;
mod returning;

#[cfg(test)]
pub use checked_place::prepare_checked_place;
pub use checked_place::{prepare_place_exchange, PreparedPlace, StagedPlaceCheckpoint};
#[cfg(test)]
pub use returning::prepare_return;
#[cfg(test)]
pub(super) use returning::PAUSE_AFTER_PREPARE;
pub use returning::{prepare_return_exchange, PreparedReturn, StagedReturnCheckpoint};

#[cfg(test)]
mod tests;

const DAMAGED: CheckError = CheckError::Refused(codes::HERE_UNREADABLE);
const BAD_INPUT: CheckError = CheckError::Refused(codes::FOLDER_UNREADABLE);
const STOPPED: CheckError = CheckError::NotFinished;
const NEEDS_RECOVERY_KEY: CheckError = CheckError::Refused("needs_recovery_key");
const PREPARING_MARKER: &str = "preparing-replacement";
const PREPARING_BODY: &[u8] = b"broca-replacement/v1\n";

type FileList = BTreeMap<String, String>;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum KeyStatus {
    /// The vault answered for every grant; an unloaded key is unavailable for recovery.
    Settled,
    NotSettled,
}

pub struct PreparationKeys {
    /// Carries every known grant, including unloaded keys. A key that opens a head need not be
    /// the key that opens its setup files.
    pub deployment: Arc<DeploymentKey>,
    pub status: KeyStatus,
    /// Affirmative vault evidence, separate from the completeness of granted-key reads.
    pub absent: crate::store_key::restore::ConfirmedAbsent,
}

/// A detached durable class and the source bytes it was built from, not authority to install it.
pub struct Candidate {
    name: String,
    path: PathBuf,
    live: PathBuf,
    old_files: Option<FileList>,
    candidate_files: FileList,
    closed: Vec<super::evidence::ClosedHead>,
    installed: Vec<SessionAddr>,
    prepared: Prepared,
}

pub struct SourceDigests {
    pub candidate_digest: String,
    pub old_digest: Option<String>,
}

impl Candidate {
    /// The checked child name to record in the exchange intent.
    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn prepared(&self) -> &Prepared {
        &self.prepared
    }

    pub(super) fn closed(&self) -> &[super::evidence::ClosedHead] {
        &self.closed
    }

    pub(super) fn installed(&self) -> &[SessionAddr] {
        &self.installed
    }

    /// Under the same lock, after syncing both classes, compare the actual files with the
    /// read-time lists. These same passes supply the digests for the exchange intent.
    pub fn check_sources(
        &self,
        mut worked: impl FnMut(u64) -> CheckResult<()>,
    ) -> CheckResult<SourceDigests> {
        let original_present = self.old_files.is_some();
        check_original(&self.live, original_present)?;
        if !real_dir(self.path.parent().ok_or(DAMAGED)?)? {
            return Err(STOPPED);
        }
        let candidate =
            digest_tree(&self.path, TreeKind::Class, &mut worked).map_err(|_| STOPPED)?;
        check_original(&self.live, original_present)?;
        if candidate.files != self.candidate_files {
            return Err(STOPPED);
        }
        let old_digest = if let Some(expected) = &self.old_files {
            let old = digest_tree(&self.live, TreeKind::Class, &mut worked);
            check_original(&self.live, true)?;
            let old = old.map_err(|_| STOPPED)?;
            if old.files != *expected {
                return Err(STOPPED);
            }
            Some(old.sha256)
        } else {
            None
        };
        Ok(SourceDigests {
            candidate_digest: candidate.sha256,
            old_digest,
        })
    }
}

/// After a matching Start confirmation, and after resetting any cancelled intent, prepare
/// a new candidate. The caller handles conclusive refusals and keeps the lock through intent.
/// This function writes only in the private folder and never writes a refusal marker.
#[cfg(test)]
pub async fn prepare_candidate<K>(
    lock: &StateRootLock,
    evidence: &Evidence<'_>,
    journal: &Journal,
    at_ms: u64,
    keys: impl FnOnce(KeyRequirements) -> K,
    mut worked: impl FnMut(u64) -> CheckResult<()>,
) -> CheckResult<Candidate>
where
    K: Future<Output = io::Result<PreparationKeys>>,
{
    let mut worked = |amount| worked(amount).map_err(|_| STOPPED);
    check_placed(lock, evidence, journal)?;
    let mut builder = CandidateBuilder::begin(lock, evidence, journal, &mut worked)?;
    let keys = keys(builder.take_requirements()?).await?;
    builder.finish(keys, at_ms, None, &mut worked).await
}

struct CandidateBuilder {
    checked: CheckedSet,
    attempt: attempts::Attempt,
    working: PathBuf,
    private: PathBuf,
    live: PathBuf,
    old_files: Option<FileList>,
    working_files: FileList,
}

impl CandidateBuilder {
    fn begin(
        lock: &StateRootLock,
        evidence: &Evidence<'_>,
        journal: &Journal,
        worked: &mut impl FnMut(u64) -> CheckResult<()>,
    ) -> CheckResult<Self> {
        let stage = verify_stage(evidence, journal, &mut *worked)?;
        let live = StorageClass::Durable.store_root(evidence.root());
        let original_present = journal.binding.original_present;
        check_original(&live, original_present)?;
        if original_present {
            require_same_volume(evidence.root(), &live)?;
        }
        let checked = recheck_placement(lock, &stage, &journal.binding)?;

        let private = evidence.private_dir();
        require_same_volume(evidence.root(), &private)?;
        let attempt = attempts::begin(&private)?;
        let working = StorageClass::Durable.store_root(&attempt.work);
        let installed: Vec<_> = checked.installed().map(|addr| addr.0.as_str()).collect();
        let from_backup = |path: &str| {
            address_in_path(path).is_none_or(|addr| installed.binary_search(&addr).is_ok())
        };
        let mut working_files = copy_filtered(
            &stage.entry,
            &working,
            TreeKind::Entry,
            true,
            from_backup,
            &mut *worked,
        )
        .map_err(stage_copy_error)?;
        if !stage
            .files
            .iter()
            .filter(|(path, _)| from_backup(path))
            .eq(&working_files)
        {
            return Err(DAMAGED);
        }
        let old_files = if original_present {
            let old = digest_tree(&live, TreeKind::Class, &mut *worked)?.files;
            let stays = local_files(&checked);
            // Backup histories can refer to an earlier part of a chat that stays. Its private
            // copy supplies those reads, but never receives repair or a history update.
            let source_files = |path: &str| {
                path.is_empty()
                    || (stays(path)
                        && !path.ends_with("/.DS_Store")
                        && matches!(path.split('/').next(), Some("heads" | "logs" | "objects")))
            };
            let copied = copy_filtered(
                &live,
                &working,
                TreeKind::Class,
                false,
                source_files,
                &mut *worked,
            )?;
            if !old
                .iter()
                .filter(|(path, _)| source_files(path))
                .eq(&copied)
            {
                return Err(STOPPED);
            }
            working_files.extend(copied);
            Some(old)
        } else {
            None
        };
        if digest_tree(&working, TreeKind::Entry, &mut *worked)?.files != working_files {
            return Err(DAMAGED);
        }
        check_original(&live, original_present)?;
        write_preparing_marker(&attempt.work, worked)?;
        Ok(Self {
            checked,
            attempt,
            working,
            private,
            live,
            old_files,
            working_files,
        })
    }

    fn take_requirements(&mut self) -> CheckResult<KeyRequirements> {
        #[cfg(test)]
        super::transaction_tests::at(super::transaction_tests::REQUEST_PREPARATION_KEYS)?;
        Ok(std::mem::take(&mut self.checked.keys))
    }

    async fn finish(
        self,
        keys: PreparationKeys,
        at_ms: u64,
        exchange: Option<HistoryExchange<'_>>,
        worked: &mut impl FnMut(u64) -> CheckResult<()>,
    ) -> CheckResult<Candidate> {
        let Self {
            checked,
            attempt,
            working,
            private,
            live,
            old_files,
            working_files,
        } = self;
        let PreparationKeys {
            deployment,
            status,
            absent,
        } = keys;
        let installed: Vec<_> = checked.installed().cloned().collect();
        let backend = LocalBackend::new(&working);
        let marked = missing::addresses(&backend, &installed, &absent)?;
        let readable: Vec<_> = installed
            .iter()
            .filter(|addr| !marked.contains(*addr))
            .cloned()
            .collect();
        let mut prepared = broca_module::store_open::replacement::prepare_place(
            &attempt.work,
            &readable,
            Arc::clone(&deployment),
            at_ms,
            |_| worked(1),
        )
        .await
        .map_err(|error| prepare_error(error, status))?;
        if !prepared.unverified_parts.is_empty() {
            return Err(BAD_INPUT);
        }
        if !prepared.chats.keys().eq(&readable) {
            return Err(DAMAGED);
        }
        if let Some(exchange) = exchange {
            prepared
                .renew_histories(&attempt.work, &deployment, exchange, |_, _, _, _| {
                    #[cfg(test)]
                    super::transaction_tests::at("settle installed history")?;
                    worked(1)
                })
                .await
                .map_err(|error| prepare_error(error, status))?;
        }
        let setup = referenced_setup::collect(
            &attempt.work,
            &prepared,
            Arc::clone(&deployment),
            &mut *worked,
        )
        .await
        .map_err(|error| setup_error(error, status))?;
        let mut selected = import::Selection::read(&working, &installed, setup, worked)?;
        selected.mark_opaque(&working, &marked, &working_files, worked)?;

        let path = private.join(&attempt.candidate);
        check_original(&live, old_files.is_some())?;
        let mut candidate_files = if let Some(old) = &old_files {
            let stays = local_files(&checked);
            let copied = copy_filtered(&live, &path, TreeKind::Class, true, &stays, &mut *worked)?;
            if !old.iter().filter(|(path, _)| stays(path)).eq(&copied) {
                return Err(STOPPED);
            }
            copied
        } else {
            create_dir(&path)?;
            sync_dir(&private)?;
            FileList::new()
        };
        selected
            .transfer(&working, &path, &deployment, &mut candidate_files, worked)
            .map_err(|error| setup_error(error, status))?;
        let candidate_read_error = |error| {
            // A private file changed after it was selected. That calls for a fresh attempt,
            // not a refusal claiming the same bytes were already damaged in the backup.
            match digest_tree(&path, TreeKind::Class, |_| Ok(())) {
                Ok(actual) if actual.files == candidate_files => error,
                _ => STOPPED,
            }
        };
        broca_module::store_open::replacement::check_place_parts(
            &path,
            &installed,
            &checked.replaced,
            &deployment,
            |_| worked(1),
        )
        .await
        .map_err(|error| candidate_read_error(prepare_error(error, status)))?;
        let closed =
            super::closed::heads(&path, Some(&deployment)).map_err(candidate_read_error)?;
        check_original(&live, old_files.is_some())?;
        Ok(Candidate {
            name: attempt.candidate,
            path,
            live,
            old_files,
            candidate_files,
            closed,
            installed,
            prepared,
        })
    }
}

fn local_files(checked: &CheckedSet) -> impl Fn(&str) -> bool + '_ {
    let replaced: Vec<_> = checked
        .replaced
        .iter()
        .map(|addr| addr.0.as_str())
        .collect();
    move |path| address_in_path(path).is_none_or(|addr| replaced.binary_search(&addr).is_err())
}

fn address_in_path(path: &str) -> Option<&str> {
    let (group, tail) = path.split_once('/')?;
    matches!(group, "heads" | "logs" | "objects" | "retained")
        .then(|| tail.split('/').next().unwrap_or(tail))
}

fn check_placed(
    lock: &StateRootLock,
    evidence: &Evidence<'_>,
    journal: &Journal,
) -> CheckResult<()> {
    if !matches!(journal.phase, JournalPhase::Placed)
        || lock.path().parent() != Some(journal.binding.destination.as_path())
        || !evidence.sentinel()?
    {
        return Err(DAMAGED);
    }
    let committed = evidence.read_journal()?.ok_or(DAMAGED)?;
    if committed.phase != JournalPhase::Placed
        || committed.binding != journal.binding
        || committed.original != journal.original
    {
        return Err(DAMAGED);
    }
    let undo = evidence.undo(&journal.binding.undo)?;
    let receipt = undo.read_receipt()?.ok_or(DAMAGED)?;
    validate_pair(&receipt, Some(journal))?;
    if receipt.undo_state != UndoState::None
        || !matches!(receipt.exchange, ExchangeState::NotStarted { .. })
    {
        return Err(DAMAGED);
    }
    let markers = undo.inspect_markers()?;
    if !markers.restored || markers.refused {
        return Err(DAMAGED);
    }
    Ok(())
}

fn check_original(live: &Path, expected: bool) -> CheckResult<()> {
    if real_dir(live)? != expected {
        return Err(DAMAGED);
    }
    Ok(())
}

fn write_preparing_marker(
    root: &Path,
    worked: &mut impl FnMut(u64) -> CheckResult<()>,
) -> CheckResult<()> {
    let mut marker = create_file(&root.join(PREPARING_MARKER))?;
    marker.write_all(PREPARING_BODY)?;
    sync(&marker)?;
    sync_dir(root)?;
    worked(1)
}

fn stage_copy_error(error: CheckError) -> CheckError {
    match error {
        CheckError::Refused(_) => DAMAGED,
        CheckError::NotFinished => error,
    }
}

fn missing_key(status: KeyStatus) -> CheckError {
    match status {
        KeyStatus::Settled => NEEDS_RECOVERY_KEY,
        KeyStatus::NotSettled => STOPPED,
    }
}

fn prepare_error(error: PrepareError, status: KeyStatus) -> CheckError {
    match error {
        PrepareError::MissingKey => missing_key(status),
        PrepareError::UnsupportedFormat => CheckError::Refused(codes::UPDATE_REQUIRED),
        PrepareError::BadInput | PrepareError::UnrestorableChat => BAD_INPUT,
        PrepareError::Io(_) | PrepareError::InterruptedProgress => STOPPED,
    }
}

fn setup_error(error: SetupError, status: KeyStatus) -> CheckError {
    match error {
        SetupError::KeyUnavailable => missing_key(status),
        SetupError::Check(error) => error,
    }
}

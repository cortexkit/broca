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
use broca_session_store::durable::{sync, sync_dir};
use broca_session_store::keys::DeploymentKey;
use cortexkit_restore::answer::codes;

use super::evidence::{
    digest_tree, validate_pair, Evidence, ExchangeState, Journal, JournalPhase, TreeKind, UndoState,
};
use super::paths::{real_dir, require_same_volume};
use super::place::verify_stage;
use super::referenced_setup::{self, SetupError};
use super::tree::{copy_tree, create_dir, create_file};
use super::{
    recheck_for_first_start_typed, CheckError, CheckResult, CheckedSet, IndexScope,
    KeyRequirements, StateRootLock, TypedRecheckError,
};

mod attempts;
mod checked_place;
mod checkpoint;
mod import;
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
}

/// A detached durable class and the source bytes it was built from, not authority to install it.
pub struct Candidate {
    name: String,
    path: PathBuf,
    live: PathBuf,
    old_files: Option<FileList>,
    candidate_files: FileList,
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
    original_present: bool,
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
        let checked = recheck_for_first_start_typed(
            lock,
            &stage.entry,
            stage.format,
            &journal.binding.addresses,
            IndexScope::MatchedRun(&journal.binding.run),
        )
        .map_err(|error| match error {
            TypedRecheckError::AddressSetChanged => DAMAGED,
            TypedRecheckError::Check(error) => error,
        })?;

        let private = evidence.private_dir();
        require_same_volume(evidence.root(), &private)?;
        let attempt = attempts::begin(&private)?;
        let working = StorageClass::Durable.store_root(&attempt.work);
        copy_tree(&stage.entry, &working, TreeKind::Entry, &mut *worked)
            .map_err(stage_copy_error)?;
        let copied_digest = digest_tree(&working, TreeKind::Entry, &mut *worked)
            .map_err(stage_copy_error)?
            .sha256;
        if stage.handoff.entries[0].digest.as_ref() != Some(&copied_digest) {
            return Err(DAMAGED);
        }
        write_preparing_marker(&attempt.work, worked)?;
        Ok(Self {
            checked,
            attempt,
            working,
            private,
            live,
            original_present,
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
            original_present,
        } = self;
        let PreparationKeys { deployment, status } = keys;
        let mut prepared = super::prepare(
            &checked,
            &attempt.work,
            Arc::clone(&deployment),
            at_ms,
            |_| worked(1),
        )
        .await
        .map_err(|error| prepare_error(error, status))?;
        if !prepared.unverified_parts.is_empty() {
            return Err(BAD_INPUT);
        }
        if !prepared.chats.keys().eq(checked.addresses()) {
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
        let selected = import::Selection::read(&working, checked.addresses(), setup, worked)?;

        let path = private.join(&attempt.candidate);
        check_original(&live, original_present)?;
        let old_files = if original_present {
            let copied = copy_tree(&live, &path, TreeKind::Class, &mut *worked);
            check_original(&live, true)?;
            Some(copied?)
        } else {
            create_dir(&path)?;
            sync_dir(&private)?;
            None
        };
        let mut candidate_files = old_files.clone().unwrap_or_default();
        selected
            .transfer(&working, &path, &deployment, &mut candidate_files, worked)
            .map_err(|error| setup_error(error, status))?;
        check_original(&live, original_present)?;
        Ok(Candidate {
            name: attempt.candidate,
            path,
            live,
            old_files,
            candidate_files,
            prepared,
        })
    }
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

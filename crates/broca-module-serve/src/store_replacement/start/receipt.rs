use std::path::Path;

use broca_session_store::durable::sync_dir;
use cortexkit_restore::folder::{FolderError, Restored};

use super::super::check_restore_run;
use super::super::evidence::{Receipt, TransactionBinding};
use super::super::handoff::MODULE;
use super::super::paths::check_paths;
use super::{
    CheckError, CheckResult, Evidence, StateRootLock, UndoEvidence, UndoState, DAMAGED, UNSAFE_PATH,
};

pub(super) fn checked_undo<'a, 'lock>(
    evidence: &'a Evidence<'lock>,
    binding: &'a TransactionBinding,
) -> CheckResult<UndoEvidence<'a, 'lock>> {
    let paths = check_paths(&binding.destination, &binding.undo, None)?;
    let undo = evidence.undo(&binding.undo)?;
    if paths.destination != binding.resolved_destination
        || paths.undo != binding.resolved_undo
        || paths.destination != evidence.root()
        || paths.undo != undo.path()
    {
        return Err(UNSAFE_PATH);
    }
    Ok(undo)
}

/// A pending marker can locate the receipt when the journal is unreadable.
/// The receipt can block a refusal during Undo; it cannot authorize installation.
pub(super) fn refuse_without_journal(
    lock: &StateRootLock,
    active: Option<&str>,
) -> CheckResult<()> {
    let destination = lock.path().parent().ok_or(UNSAFE_PATH)?;
    let marker = Restored::take(destination)
        .map_err(|error| match error {
            FolderError::Io { .. } => CheckError::NotFinished,
            _ => DAMAGED,
        })?
        .ok_or(DAMAGED)?;
    let run = marker.handoff.restore_run.as_deref().ok_or(DAMAGED)?;
    check_restore_run(run)?;
    if marker.handoff.module != MODULE || active.is_some_and(|active| active != run) {
        return Err(DAMAGED);
    }
    let path = Path::new(marker.handoff.undo.as_deref().ok_or(DAMAGED)?);
    let evidence = Evidence::new(lock, run)?;
    let paths = check_paths(destination, path, None)?;
    let undo = evidence.undo(path)?;
    if paths.destination != evidence.root() || paths.undo != undo.path() {
        return Err(DAMAGED);
    }
    let saved = undo.read_receipt()?.ok_or(DAMAGED)?;
    refuse(&evidence, &undo, &saved, super::codes::HERE_UNREADABLE)
}

pub(super) fn refuse(
    evidence: &Evidence<'_>,
    undo: &UndoEvidence<'_, '_>,
    saved: &Receipt,
    code: &'static str,
) -> CheckResult<()> {
    let refusal = CheckError::Refused(code);
    let current = match undo.read_receipt() {
        Ok(Some(current)) => current,
        Err(CheckError::NotFinished) => return Err(CheckError::NotFinished),
        _ => return Err(refusal),
    };
    if current.binding == saved.binding && current.undo_state == UndoState::None {
        match undo.inspect_markers() {
            Ok(markers) if markers.restored && !markers.refused => {
                Restored::refuse_in(evidence.root(), code).map_err(|_| CheckError::NotFinished)?;
                sync_dir(evidence.root())?;
            }
            Err(CheckError::NotFinished) => return Err(CheckError::NotFinished),
            _ => (),
        }
    }
    Err(refusal)
}

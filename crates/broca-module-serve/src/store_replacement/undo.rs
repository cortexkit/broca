//! Revert a stopped store using a current Undo step and its committed receipt.

use std::io;
use std::path::Path;

use broca_session_store::durable::sync_dir;
use cortexkit_restore::{
    answer::{codes, ProgressStatus},
    call::Call,
    run::{Phase, RestoreRunReply},
};

use super::command::UndoOutcome;
use super::evidence::return_record::{ReturnEvidence, ReturnPhase};
use super::evidence::{
    Evidence, ExchangeState, JournalRead, UndoDisposition, UndoState, WorkProgress, JOURNAL_NAME,
};
use super::exchange::{self, CheckedWriter, ProjectionDirection};
use super::handoff::{call_run, destination_path, MODULE};
use super::paths::{check_paths, metadata, real_dir, require_same_volume, UNSAFE_PATH};
use super::{acquire_transaction_lock, CheckError, CheckResult};

pub(super) mod cleanup;
mod layout;
mod preflight;
mod stage;

#[cfg(test)]
mod tests;

#[cfg(test)]
#[path = "transaction_tests/undo_driver.rs"]
pub(super) mod transaction_driver;

const DAMAGED: CheckError = CheckError::Refused(codes::HERE_UNREADABLE);
const CHANGED: CheckError = CheckError::Refused(codes::PLAN_CHANGED);
const UNKNOWN: CheckError = CheckError::Refused(codes::RUN_UNKNOWN);

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Mode {
    Immediate,
    Stage,
}

/// Confirm the current Undo step before opening either folder. Decide under the
/// lock whether to finish Undo synchronously or stage the return for startup.
pub(super) async fn with_answer(
    mode: Mode,
    call: &Call,
    project: impl AsyncFnOnce(
        &Path,
        CheckedWriter<'_>,
        ProjectionDirection,
        &mut dyn FnMut(u64) -> CheckResult<()>,
    ) -> CheckResult<()>,
    hook: &mut (dyn FnMut(&ProgressStatus) -> io::Result<()> + Send),
    answer: impl AsyncFnOnce() -> CheckResult<RestoreRunReply>,
) -> CheckResult<UndoOutcome> {
    with_room_check(mode, call, project, hook, answer, |root, bytes| {
        if fs2::available_space(root)? < bytes {
            return Err(CheckError::Refused(codes::NO_ROOM));
        }
        Ok(())
    })
    .await
}

pub(super) async fn with_room_check(
    mode: Mode,
    call: &Call,
    project: impl AsyncFnOnce(
        &Path,
        CheckedWriter<'_>,
        ProjectionDirection,
        &mut dyn FnMut(u64) -> CheckResult<()>,
    ) -> CheckResult<()>,
    hook: &mut (dyn FnMut(&ProgressStatus) -> io::Result<()> + Send),
    answer: impl AsyncFnOnce() -> CheckResult<RestoreRunReply>,
    room: impl FnOnce(&Path, u64) -> CheckResult<()>,
) -> CheckResult<UndoOutcome> {
    let run = call_run(call)?;
    let folder = call.undo_folder().ok_or(UNKNOWN)?;
    #[cfg(test)]
    super::transaction_tests::at(super::transaction_tests::CONFIRM_RESTORE_STEP)?;
    let reply = answer().await?;
    let (_, step) = reply.verify_step_for(run, MODULE).map_err(|_| UNKNOWN)?;
    if step.phase != Phase::Undo {
        return Err(UNKNOWN);
    }
    if step.undo.as_deref() != Some(folder) {
        return Err(CHANGED);
    }
    let requested = destination_path(step).map_err(CheckError::Refused)?;
    let paths = check_paths(&requested, folder, None)?;
    // Nothing in a missing state root could belong to this transaction. Do not
    // take a lock that would create the root just to remove an uncommitted temp.
    if !real_dir(&paths.destination)? {
        cleanup::without_state_root(&paths.undo)?;
        return Ok(UndoOutcome::Completed);
    }

    let destination = crate::state_root::follow_link(requested.clone());
    let lock = acquire_transaction_lock(&destination)?;
    if check_paths(&requested, folder, None)? != paths
        || crate::state_root::follow_link(requested) != destination
    {
        return Err(UNSAFE_PATH);
    }
    let evidence = Evidence::new(&lock, run)?;
    let undo = evidence.undo(folder)?;
    if evidence.root() != paths.destination || undo.path() != paths.undo {
        return Err(UNSAFE_PATH);
    }
    let local_return = match mode {
        Mode::Immediate => {
            evidence.check_private_folder()?;
            evidence.refuse_return_names()?;
            ReturnEvidence::Absent
        }
        Mode::Stage => evidence.inspect_return()?,
    };
    let check_plan = |receipt: &super::evidence::Receipt| {
        if reply.plan_sha256.as_ref() != Some(&receipt.binding.plan_sha256)
            || step
                .document_sha256
                .as_ref()
                .is_some_and(|digest| digest != &receipt.binding.document_sha256)
        {
            return Err(CHANGED);
        }
        Ok(())
    };
    if let ReturnEvidence::Present(record) = &local_return {
        if matches!(record.phase, ReturnPhase::Complete { .. }) {
            check_plan(&record.receipt)?;
            undo.check_receipt(&record.receipt)?;
            return Ok(UndoOutcome::Completed);
        }
    }
    let saved = undo.inspect()?;
    let private = evidence.private_dir();
    if real_dir(&private)? {
        require_same_volume(evidence.root(), &private)?;
    }
    let sentinel = evidence.sentinel()?;
    let checked_receipt = match &local_return {
        ReturnEvidence::Present(record) => Some(&record.receipt),
        _ => saved.receipt.as_ref(),
    };
    let Some(receipt) = checked_receipt else {
        if matches!(local_return, ReturnEvidence::LoneTemp) {
            return Err(DAMAGED);
        }
        undo.remove_uncommitted_receipt()?;
        if !saved.temporary {
            sync_dir(undo.path())?;
        }
        return Ok(UndoOutcome::Completed);
    };
    check_plan(receipt)?;
    let mut progress = WorkProgress::new("undoing the restore", hook);
    let mut worked = |amount| progress.advance(amount);
    let endpoints = layout::Endpoints::new(evidence.root(), undo.path());
    let staged = stage::Stage::new(&evidence, &undo, &endpoints);
    if let ReturnEvidence::Present(record) = local_return {
        if matches!(record.phase, ReturnPhase::Exchanging(_)) {
            evidence.check_exchanging_return(&record)?;
            undo.check_receipt(&record.receipt)?;
            if saved
                .receipt
                .as_ref()
                .is_some_and(|receipt| *receipt != record.receipt)
            {
                return Err(DAMAGED);
            }
            return Ok(UndoOutcome::Staged);
        }
        staged.replay(&record, saved.receipt.as_ref(), &mut worked)?;
        return Ok(UndoOutcome::Staged);
    }
    let mut receipt = saved.receipt.ok_or(DAMAGED)?;
    let lone_temp = matches!(local_return, ReturnEvidence::LoneTemp);
    if lone_temp && receipt.undo_state != UndoState::None {
        return Err(DAMAGED);
    }
    if mode == Mode::Stage
        && matches!(receipt.undo_state, UndoState::Undoing(disposition) if takes_back(disposition))
    {
        // Staging publishes its decision before changing the service receipt.
        // Without a local decision, only a completed return can explain this receipt.
        return if evidence.has_kept_return(&receipt.binding.plan_sha256)? {
            Ok(UndoOutcome::Completed)
        } else {
            Err(DAMAGED)
        };
    }
    undo.inspect_markers()?;
    let journal = inspect_journal(&evidence)?;
    if mode == Mode::Stage {
        evidence.check_return_candidate_names(&receipt)?;
    }
    let (disposition, resuming) = match receipt.undo_state {
        UndoState::Undone(_) => {
            if sentinel {
                // An interruption could have left the committed receipt rename unsynced.
                sync_dir(undo.path())?;
                evidence.remove_sentinel()?;
            }
            return Ok(UndoOutcome::Completed);
        }
        UndoState::Undoing(disposition) => {
            sync_dir(undo.path())?;
            (disposition, true)
        }
        UndoState::None => {
            let disposition =
                endpoints.choose(&evidence, &receipt, saved.previous, &journal, &mut worked)?;
            if mode == Mode::Stage && takes_back(disposition) {
                staged.fresh(&receipt, disposition, &mut worked, room)?;
                return Ok(UndoOutcome::Staged);
            }
            if lone_temp {
                return Err(DAMAGED);
            }
            receipt.undo_state = UndoState::Undoing(disposition);
            undo.write_receipt(&receipt)?;
            #[cfg(test)]
            tests::at(tests::Cut::Undoing)?;
            (disposition, false)
        }
    };

    if !matches!(receipt.exchange, ExchangeState::NotStarted { .. }) {
        endpoints.revert(
            &evidence,
            &undo,
            &receipt,
            disposition,
            resuming,
            &mut worked,
        )?;
        exchange::reconcile(
            &evidence,
            &receipt,
            ProjectionDirection::Reverted,
            project,
            &mut worked,
        )
        .await?;
    }
    cleanup::remove_evidence(&evidence, &undo)?;
    receipt.undo_state = UndoState::Undone(disposition);
    undo.write_receipt(&receipt)?;
    #[cfg(test)]
    tests::at(tests::Cut::Undone)?;
    evidence.remove_sentinel()?;
    Ok(UndoOutcome::Completed)
}

fn takes_back(disposition: UndoDisposition) -> bool {
    matches!(
        disposition,
        UndoDisposition::TakeBack | UndoDisposition::TakeBackAndReturn
    )
}

fn inspect_journal(evidence: &Evidence<'_>) -> CheckResult<JournalRead> {
    let path = evidence.private_dir().join(JOURNAL_NAME);
    if metadata(&path)?.is_some_and(|meta| !meta.is_file() || broca_owner_only::is_reparse(&meta)) {
        // A wrong-type journal cannot prove that no rename ran. Never open it;
        // cleanup unlinks it without letting it select a path to touch.
        return Ok(JournalRead::Damaged);
    }
    evidence.inspect_journal()
}

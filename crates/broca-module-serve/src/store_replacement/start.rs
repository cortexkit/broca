//! Confirm and complete a pending replacement under the existing startup lock.

use std::future::Future;
use std::num::NonZeroU128;
use std::path::Path;
use std::time::Duration;
use std::{fs, io};

use cortexkit_restore::answer::{codes, Clock, MonotonicClock, ProgressStatus};
use cortexkit_restore::folder::{Restored, PROGRESS_NAME, REFUSED_NAME, RESTORED_NAME};

use crate::module_connection::ModuleConnection;

use super::candidate::{prepare_place_exchange, PreparationKeys};
use super::evidence::return_record::ReturnEvidence;
use super::evidence::{
    active_transaction, validate_pair, Evidence, Journal, JournalPhase, JournalRead,
    SendCheckpointPredecessor, SendCheckpointSeal, UndoEvidence, UndoState, WorkProgress,
    JOURNAL_TEMP, SENTINEL_NAME,
};
use super::exchange::{self, CheckedWriter, ProjectionDirection};
use super::intent::{record_intent, reset_cancelled_intent};
use super::paths::{metadata, require_same_volume, UNSAFE_PATH};
use super::{checks::check_lock_path, CheckError, CheckResult, StateRootLock};

mod finish;
mod receipt;
mod returning;

#[cfg(test)]
mod tests;

#[cfg(test)]
#[path = "transaction_tests/start_driver.rs"]
pub(super) mod transaction_driver;

const DAMAGED: CheckError = CheckError::Refused(codes::HERE_UNREADABLE);

/// Process an interrupted restore before ordinary store startup, using the existing
/// service registration and lock. Success also covers a root with nothing to restore.
/// The caller supplies the vault access and projection reconciliation; no work from
/// the backup is activated here.
pub async fn start<K: Future<Output = io::Result<PreparationKeys>>>(
    lock: &StateRootLock,
    connection: &ModuleConnection,
    timeout: Duration,
    at_ms: u64,
    keys: impl FnOnce(super::KeyRequirements) -> K,
    project: impl AsyncFnOnce(
        &Path,
        CheckedWriter<'_>,
        ProjectionDirection,
        &mut dyn FnMut(u64) -> CheckResult<()>,
    ) -> CheckResult<()>,
    hook: &mut (dyn FnMut(&ProgressStatus) -> io::Result<()> + Send),
) -> CheckResult<()> {
    start_with(
        lock,
        at_ms,
        keys,
        project,
        hook,
        MonotonicClock::new(),
        async |journal: &Journal| {
            journal
                .placement
                .check_at_start_typed(connection, lock, &journal.original, timeout)
                .await
        },
    )
    .await
}

async fn start_with<K: Future<Output = io::Result<PreparationKeys>>>(
    lock: &StateRootLock,
    at_ms: u64,
    keys: impl FnOnce(super::KeyRequirements) -> K,
    project: impl AsyncFnOnce(
        &Path,
        CheckedWriter<'_>,
        ProjectionDirection,
        &mut dyn FnMut(u64) -> CheckResult<()>,
    ) -> CheckResult<()>,
    hook: &mut (dyn FnMut(&ProgressStatus) -> io::Result<()> + Send),
    clock: impl Clock,
    mut confirm: impl AsyncFnMut(&Journal) -> CheckResult<Restored>,
) -> CheckResult<()> {
    let root = lock.path().parent().ok_or(UNSAFE_PATH)?;
    check_lock_path(root)?;
    let active = active_transaction(lock)?;
    if let Some(run) = &active {
        let evidence = Evidence::new(lock, run)?;
        match evidence.inspect_return()? {
            ReturnEvidence::Present(record) => {
                return returning::finish(lock, &evidence, *record, at_ms, keys, project).await;
            }
            ReturnEvidence::LoneTemp => return Err(DAMAGED),
            ReturnEvidence::Absent => (),
        }
    }
    if metadata(&root.join(REFUSED_NAME))?.is_some() {
        return Err(DAMAGED);
    }
    let marker_present = metadata(&root.join(RESTORED_NAME))?.is_some();
    let sentinel_present = metadata(&root.join(SENTINEL_NAME))?.is_some();
    let Some(run) = active else {
        return if marker_present {
            receipt::refuse_without_journal(lock, None)
        } else if !sentinel_present {
            Ok(())
        } else {
            // Restore and the retired store format share a marker filename. Only a
            // confirmed non-restore format belongs to the ordinary format refusal
            // that runs next, before any database opens. Uncertain evidence stays fenced.
            match super::doctor_marker(root)? {
                Some(super::DoctorMarker::UnsupportedFormat) => Ok(()),
                _ => Err(DAMAGED),
            }
        };
    };
    let evidence = Evidence::new(lock, &run)?;
    require_same_volume(evidence.root(), &evidence.private_dir())?;
    evidence.refuse_return_names()?;
    let journal = match evidence.inspect_journal()? {
        JournalRead::Present(journal) => journal,
        JournalRead::Absent
            if !marker_present
                && !sentinel_present
                && only_first_journal_temp(&evidence.private_dir())?
                && metadata(&root.join(PROGRESS_NAME))?.is_none() =>
        {
            return Ok(());
        }
        JournalRead::Absent | JournalRead::Damaged if marker_present => {
            return receipt::refuse_without_journal(lock, Some(&run));
        }
        JournalRead::Absent | JournalRead::Damaged => return Err(DAMAGED),
    };

    if !marker_present && !sentinel_present {
        match journal.phase {
            JournalPhase::Placing => return Ok(()),
            JournalPhase::Complete(_) => return finish::acknowledged(&evidence, &journal),
            _ => (),
        }
    }

    // Check the committed Undo decision before requiring phase or sentinel evidence.
    let undo = receipt::checked_undo(&evidence, &journal.binding)?;
    let saved = undo.read_receipt()?.ok_or(DAMAGED)?;
    if saved.undo_state != UndoState::None || saved.binding != journal.binding {
        return Err(DAMAGED);
    }
    let markers = undo.inspect_markers()?;
    if markers.refused {
        return Err(DAMAGED);
    }

    let pending = async {
        undo.inspect()?;
        validate_pair(&saved, Some(&journal))?;
        let sentinel = evidence.sentinel()?;
        if !markers.restored || (!sentinel && !matches!(journal.phase, JournalPhase::Complete(_))) {
            return Err(DAMAGED);
        }
        if journal.phase == JournalPhase::Placing {
            return Err(DAMAGED);
        }
        #[cfg(test)]
        super::transaction_tests::at(super::transaction_tests::CONFIRM_RESTORE_STEP)?;
        let marker = confirm(&journal).await?;
        if let JournalPhase::Complete(intent) = &journal.phase {
            evidence.check_place_checkpoint(&journal.binding, intent)?;
            if !evidence.check_send_pointer(&intent.send_checkpoint)? {
                return Err(DAMAGED);
            }
            return finish::acknowledge(&evidence, &undo, &journal, &marker);
        }
        let mut progress = WorkProgress::first_start(&undo, "restoring the store", hook, clock)?;
        let mut worked = |amount| progress.advance(amount);
        let last_gate = async |journal: &Journal| {
            #[cfg(test)]
            super::transaction_tests::at(super::transaction_tests::CONFIRM_RESTORE_STEP)?;
            confirm(journal).await.map(drop)
        };
        let mut journal = match journal.phase {
            JournalPhase::Placed => {
                reset_cancelled_intent(&evidence)?;
                let pointer = evidence.clean_send_checkpoints(&undo)?;
                let exchange = draw_exchange_id(pointer.iter().map(|pointer| {
                    (
                        pointer.exchange(),
                        pointer.seal().and_then(SendCheckpointSeal::previous_id),
                    )
                }))?;
                #[cfg(test)]
                super::transaction_tests::at("place exchange ID drawn")?;
                let previous = pointer
                    .as_ref()
                    .map(|pointer| {
                        evidence
                            .reopen_send_predecessor(pointer)
                            .map_err(|_| DAMAGED)
                    })
                    .transpose()?;
                let mut progress_failed = false;
                let prepared = prepare_place_exchange(
                    lock,
                    &evidence,
                    &journal,
                    exchange,
                    at_ms,
                    keys,
                    |amount| worked(amount).inspect_err(|_| progress_failed = true),
                )
                .await;
                // A failed progress write stops before intent. The marker recheck can also
                // report the failed progress path as damaged, but it does not make the failure final.
                if progress_failed {
                    return Err(CheckError::NotFinished);
                }
                let prepared = prepared?;
                let predecessor = previous.as_ref().map_or(
                    SendCheckpointPredecessor::FirstExchange,
                    SendCheckpointPredecessor::Previous,
                );
                let staged = prepared.stage_checkpoint(exchange, predecessor)?;
                let compared =
                    record_intent(&evidence, staged.candidate(), staged.seal(), &mut worked)?;
                exchange::install(lock, compared, at_ms, last_gate, project, worked).await?
            }
            JournalPhase::Exchanging(_) => {
                exchange::resume(lock, &evidence, at_ms, last_gate, project, worked).await?
            }
            _ => return Err(DAMAGED),
        };
        #[cfg(test)]
        tests::at(tests::Cut::ReceiptComplete)?;
        let JournalPhase::Exchanging(intent) = journal.phase else {
            return Err(DAMAGED);
        };
        journal.phase = JournalPhase::Complete(intent);
        undo.write_journal(&journal)?;
        #[cfg(test)]
        tests::at(tests::Cut::JournalComplete)?;
        finish::acknowledge(&evidence, &undo, &journal, &marker)
    }
    .await;

    match pending {
        Ok(()) => finish::cleanup(&evidence),
        Err(CheckError::Refused(code)) => receipt::refuse(&evidence, &undo, &saved, code),
        Err(error) => Err(error),
    }
}

fn draw_exchange_id(
    reserved: impl IntoIterator<Item = (NonZeroU128, Option<NonZeroU128>)> + Clone,
) -> CheckResult<NonZeroU128> {
    choose_exchange_id(reserved, || {
        let mut bytes = [0; 16];
        getrandom::fill(&mut bytes).map_err(|_| CheckError::NotFinished)?;
        Ok(u128::from_be_bytes(bytes))
    })
}

fn choose_exchange_id(
    reserved: impl IntoIterator<Item = (NonZeroU128, Option<NonZeroU128>)> + Clone,
    mut draw: impl FnMut() -> CheckResult<u128>,
) -> CheckResult<NonZeroU128> {
    loop {
        let Some(id) = NonZeroU128::new(draw()?) else {
            continue;
        };
        if !reserved
            .clone()
            .into_iter()
            .any(|(exchange, previous)| exchange == id || previous == Some(id))
        {
            return Ok(id);
        }
    }
}

fn only_first_journal_temp(private: &Path) -> CheckResult<bool> {
    // The first journal write can stop before its rename, leaving no committed
    // journal. Only the folder layout matters; never open the temporary file.
    let mut entries = fs::read_dir(private)?;
    let Some(entry) = entries.next().transpose()? else {
        return Ok(false);
    };
    if entry.file_name() != JOURNAL_TEMP || entries.next().transpose()?.is_some() {
        return Ok(false);
    }
    let meta = fs::symlink_metadata(entry.path())?;
    Ok(meta.is_file() && !broca_owner_only::is_reparse(&meta))
}

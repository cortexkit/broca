//! Install a checked durable class under the startup lock. Start owns confirmation
//! on entry, refusal markers, and acknowledgment; exchange owns the final gate.

use broca_records::session_storage::StorageClass;
use cortexkit_restore::answer::codes;

use super::evidence::{validate_pair, Evidence, ExchangeState, Journal, JournalPhase};
use super::intent::{restore_floors, verify_floors, ComparedIntent};
use super::paths::{check_paths, UNSAFE_PATH};
use super::place::verify_stage;
use super::{recheck_placement, CheckError, CheckResult, StateRootLock};

mod layout;
mod projection;

pub(super) use projection::reconcile_return;
pub use projection::{project_chats, reconcile, CheckedWriter, ProjectionDirection};

use layout::{Endpoints, Layout, Rename};
use projection::check_receipt;

const DAMAGED: CheckError = CheckError::Refused(codes::HERE_UNREADABLE);

/// Install immediately after recording the intent and comparing both classes.
/// The caller already confirmed Start on entry; `confirm_start` must ask again
/// using the journal's `Placement` and saved document. Returns the exchanging
/// journal after committing the completed receipt, without acknowledging Start.
pub async fn install(
    lock: &StateRootLock,
    compared: ComparedIntent<'_, '_>,
    at_ms: u64,
    confirm_start: impl AsyncFnOnce(&Journal) -> CheckResult<()>,
    project: impl AsyncFnOnce(
        &std::path::Path,
        CheckedWriter<'_>,
        ProjectionDirection,
        &mut dyn FnMut(u64) -> CheckResult<()>,
    ) -> CheckResult<()>,
    worked: impl FnMut(u64) -> CheckResult<()>,
) -> CheckResult<Box<Journal>> {
    let (evidence, journal) = compared.into_parts();
    exchange(
        lock,
        evidence,
        journal,
        (true, at_ms),
        confirm_start,
        project,
        worked,
    )
    .await
}

/// Resume after a fresh Start confirmation on entry. Repeat `confirm_start`
/// only if the disk layout shows that neither rename ran. Never prepare again.
pub async fn resume(
    lock: &StateRootLock,
    evidence: &Evidence<'_>,
    at_ms: u64,
    confirm_start: impl AsyncFnOnce(&Journal) -> CheckResult<()>,
    project: impl AsyncFnOnce(
        &std::path::Path,
        CheckedWriter<'_>,
        ProjectionDirection,
        &mut dyn FnMut(u64) -> CheckResult<()>,
    ) -> CheckResult<()>,
    worked: impl FnMut(u64) -> CheckResult<()>,
) -> CheckResult<Box<Journal>> {
    let journal = evidence.read_journal()?.ok_or(DAMAGED)?;
    exchange(
        lock,
        evidence,
        journal,
        (false, at_ms),
        confirm_start,
        project,
        worked,
    )
    .await
}

async fn exchange(
    lock: &StateRootLock,
    evidence: &Evidence<'_>,
    journal: Box<Journal>,
    (freshly_compared, at_ms): (bool, u64),
    confirm_start: impl AsyncFnOnce(&Journal) -> CheckResult<()>,
    project: impl AsyncFnOnce(
        &std::path::Path,
        CheckedWriter<'_>,
        ProjectionDirection,
        &mut dyn FnMut(u64) -> CheckResult<()>,
    ) -> CheckResult<()>,
    mut worked: impl FnMut(u64) -> CheckResult<()>,
) -> CheckResult<Box<Journal>> {
    let JournalPhase::Exchanging(intent) = &journal.phase else {
        return Err(DAMAGED);
    };
    let binding = &journal.binding;
    if lock.path().parent() != Some(&binding.destination) {
        return Err(UNSAFE_PATH);
    }
    let paths = check_paths(&binding.destination, &binding.undo, None)?;
    let undo = evidence.undo(&binding.undo)?;
    if paths.destination != binding.resolved_destination || paths.undo != binding.resolved_undo {
        return Err(UNSAFE_PATH);
    }
    require_sentinel(evidence)?;
    evidence.check_private_folder()?;
    let saved = undo.inspect()?;
    let mut receipt = saved.receipt.ok_or(DAMAGED)?;
    validate_pair(&receipt, Some(&journal))?;
    check_receipt(evidence, &undo, &receipt)?;
    let markers = undo.inspect_markers()?;
    if !markers.restored || markers.refused {
        return Err(DAMAGED);
    }
    if !freshly_compared {
        restore_floors(evidence, &intent.floors)?;
    }

    let endpoints = Endpoints {
        live: StorageClass::Durable.store_root(evidence.root()),
        candidate: evidence.private_dir().join(&intent.candidate),
        previous: undo.path().join(super::evidence::PREVIOUS_NAME),
    };
    let layout = endpoints.layout(evidence.root(), binding.original_present)?;
    let complete = matches!(receipt.exchange, ExchangeState::Complete(_));
    if (complete && layout != Layout::Installed) || (freshly_compared && layout != Layout::Unmoved)
    {
        return Err(DAMAGED);
    }

    let mut worked = |amount| worked(amount).map_err(|_| CheckError::NotFinished);
    // Only the last collision check needs the staged entry. Never read or resolve
    // the external handoff folder, including on a resume after it was deleted.
    let staged = if layout == Layout::Unmoved {
        Some(verify_stage(evidence, &journal, &mut worked)?)
    } else {
        None
    };
    if !freshly_compared {
        endpoints.compare(layout, intent, &mut worked)?;
    }
    let installed_class = if layout == Layout::Installed {
        &endpoints.live
    } else {
        &endpoints.candidate
    };
    if super::closed::heads(installed_class, None)? != intent.closed_at_place
        || super::closed::marks(evidence.root(), |_| true)? != intent.moved_at_place
    {
        return Err(DAMAGED);
    }
    if let Some(staged) = staged {
        check_receipt(evidence, &undo, &receipt)?;
        recheck_placement(lock, &staged, binding)?;
        confirm_start(&journal).await?;
    }

    evidence.check_place_checkpoint(binding, intent)?;
    let published = evidence.check_send_pointer(&intent.send_checkpoint)?;
    if complete && !published {
        return Err(DAMAGED);
    }

    let before_rename = || {
        check_receipt(evidence, &undo, &receipt)?;
        if super::closed::marks(evidence.root(), |_| true)? != intent.moved_at_place {
            return Err(DAMAGED);
        }
        verify_floors(evidence, &intent.floors)
    };
    if !complete {
        invalidate_part_names(evidence.root())?;
    }
    if binding.original_present && layout == Layout::Unmoved {
        endpoints.rename(evidence.root(), Rename::SaveOriginal, before_rename)?;
    } else if binding.original_present && !freshly_compared && !complete {
        // An interruption may have left either parent sync unfinished after the rename.
        endpoints.sync_parents(Rename::SaveOriginal)?;
    }
    if layout != Layout::Installed {
        endpoints.rename(evidence.root(), Rename::Install, before_rename)?;
    } else if !complete {
        endpoints.sync_parents(Rename::Install)?;
    }

    verify_floors(evidence, &intent.floors)?;
    check_receipt(evidence, &undo, &receipt)?;
    if !complete {
        reconcile(
            evidence,
            &receipt,
            ProjectionDirection::Installed,
            project,
            &mut worked,
        )
        .await?;
        #[cfg(test)]
        tests::at(tests::Cut::AfterCallback)?;
        evidence.check_place_checkpoint(binding, intent)?;
        evidence.publish_send_pointer(&intent.send_checkpoint, at_ms)?;
        evidence.clean_send_checkpoints(&undo)?;
        receipt.exchange = ExchangeState::Complete(intent.clone());
        undo.write_receipt(&receipt)?;
        #[cfg(test)]
        tests::at(tests::Cut::AfterReceipt)?;
    }
    Ok(journal)
}

/// Even an interrupted exchange can install a head that names a part absent from the index.
pub(super) fn invalidate_part_names(root: &std::path::Path) -> CheckResult<()> {
    #[cfg(test)]
    super::transaction_tests::at("before invalidating part names")?;
    broca_records::part_names::invalidate(root)?;
    #[cfg(test)]
    super::transaction_tests::at("part names invalidated")?;
    Ok(())
}

fn require_sentinel(evidence: &Evidence<'_>) -> CheckResult<()> {
    if evidence.sentinel()? {
        Ok(())
    } else {
        Err(DAMAGED)
    }
}

#[cfg(test)]
mod tests;

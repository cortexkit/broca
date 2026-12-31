use std::path::Path;

use broca_store::{replacement_index, SqliteStore};

use super::super::evidence::{
    return_record::ReturnRecord, Evidence, ExchangeState, Receipt, UndoEvidence, UndoState,
};
use super::{require_sentinel, CheckError, CheckResult, DAMAGED};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProjectionDirection {
    Installed,
    Reverted,
}

/// A writer opener lent to the projection callback while the state-root lock
/// is held. It only opens the existing index under this transaction's sentinel.
pub struct CheckedWriter<'a> {
    root: &'a Path,
    receipt: &'a Receipt,
}

impl CheckedWriter<'_> {
    pub fn open(&self) -> Result<Option<SqliteStore>, replacement_index::IndexError> {
        replacement_index::open_writer(self.root, &self.receipt.binding.run)
    }
}

/// Refresh the local index and protect earlier messages after installation or undo.
/// Both the index and the addresses that undo may retire come from the same receipt.
pub async fn project_chats(
    state: &Path,
    writer: CheckedWriter<'_>,
    direction: ProjectionDirection,
    worked: &mut dyn FnMut(u64) -> CheckResult<()>,
) -> CheckResult<()> {
    if state != writer.root
        || !matches!(
            (direction, writer.receipt.undo_state),
            (ProjectionDirection::Installed, UndoState::None)
                | (ProjectionDirection::Reverted, UndoState::Undoing(_))
        )
    {
        return Err(DAMAGED);
    }
    let db = writer.open().map_err(|_| CheckError::NotFinished)?;
    super::super::projection::rebuild(state, db.as_ref(), writer.receipt, worked)
}

pub(in crate::store_replacement) async fn reconcile_return(
    evidence: &Evidence<'_>,
    record: &ReturnRecord,
    project: impl AsyncFnOnce(
        &Path,
        CheckedWriter<'_>,
        ProjectionDirection,
        &mut dyn FnMut(u64) -> CheckResult<()>,
    ) -> CheckResult<()>,
) -> CheckResult<()> {
    check_direction(&record.receipt, ProjectionDirection::Reverted)?;
    reconcile_checked(
        evidence,
        &record.receipt,
        ProjectionDirection::Reverted,
        project,
        &mut |_| Ok(()),
        true,
        || evidence.check_exchanging_return(record),
    )
    .await
}

/// After the class has been installed or returned, reconcile the projections with
/// the heads now on disk. The caller must have confirmed Start or Undo and
/// checked the rename layout. Never take the sentinel away to open the index.
pub async fn reconcile(
    evidence: &Evidence<'_>,
    receipt: &Receipt,
    direction: ProjectionDirection,
    project: impl AsyncFnOnce(
        &Path,
        CheckedWriter<'_>,
        ProjectionDirection,
        &mut dyn FnMut(u64) -> CheckResult<()>,
    ) -> CheckResult<()>,
    worked: &mut dyn FnMut(u64) -> CheckResult<()>,
) -> CheckResult<()> {
    check_direction(receipt, direction)?;
    let undo = evidence.undo(&receipt.binding.undo)?;
    reconcile_checked(evidence, receipt, direction, project, worked, false, || {
        same_receipt(evidence, &undo, receipt)
    })
    .await
}

fn check_direction(receipt: &Receipt, direction: ProjectionDirection) -> CheckResult<()> {
    match (direction, &receipt.exchange, receipt.undo_state) {
        (ProjectionDirection::Installed, ExchangeState::Exchanging(_), UndoState::None)
        | (
            ProjectionDirection::Reverted,
            ExchangeState::Exchanging(_) | ExchangeState::Complete(_),
            UndoState::Undoing(_),
        ) => Ok(()),
        _ => Err(DAMAGED),
    }
}

async fn reconcile_checked(
    evidence: &Evidence<'_>,
    receipt: &Receipt,
    direction: ProjectionDirection,
    project: impl AsyncFnOnce(
        &Path,
        CheckedWriter<'_>,
        ProjectionDirection,
        &mut dyn FnMut(u64) -> CheckResult<()>,
    ) -> CheckResult<()>,
    worked: &mut dyn FnMut(u64) -> CheckResult<()>,
    check_on_failure: bool,
    check: impl Fn() -> CheckResult<()>,
) -> CheckResult<()> {
    check()?;
    let writer = CheckedWriter {
        root: evidence.root(),
        receipt,
    };
    let mut stopped = false;
    let mut progress = |amount| {
        if stopped || worked(amount).is_err() {
            stopped = true;
            Err(CheckError::NotFinished)
        } else {
            Ok(())
        }
    };
    #[cfg(test)]
    super::super::transaction_tests::at("reconcile restore projections")?;
    let result = project(evidence.root(), writer, direction, &mut progress).await;
    let failed = stopped || result.is_err();
    if !failed || check_on_failure {
        check()?;
    }
    if failed {
        return Err(CheckError::NotFinished);
    }
    Ok(())
}

pub(super) fn check_receipt(
    evidence: &Evidence<'_>,
    undo: &UndoEvidence<'_, '_>,
    receipt: &Receipt,
) -> CheckResult<()> {
    if receipt.undo_state != UndoState::None {
        return Err(DAMAGED);
    }
    same_receipt(evidence, undo, receipt)
}

fn same_receipt(
    evidence: &Evidence<'_>,
    undo: &UndoEvidence<'_, '_>,
    expected: &Receipt,
) -> CheckResult<()> {
    require_sentinel(evidence)?;
    let receipt = undo.read_receipt()?.ok_or(DAMAGED)?;
    if receipt.binding != expected.binding
        || receipt.exchange != expected.exchange
        || receipt.undo_state != expected.undo_state
        || receipt.storage != expected.storage
        || receipt.handoff_folder != expected.handoff_folder
    {
        return Err(DAMAGED);
    }
    Ok(())
}

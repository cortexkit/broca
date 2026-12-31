use std::fs;
use std::path::{Path, PathBuf};

use broca_session_store::durable::sync_dir;

use super::files::{self, is_real_dir, is_regular, metadata, Record};
use super::model::validate_exchange_transition;
use super::{
    io_stopped, validate_pair, CheckResult, Evidence, ExchangeState, Journal, MarkerFiles, Receipt,
    UndoDisposition, UndoState, DAMAGED, JOURNAL_NAME, JOURNAL_TEMP, PREVIOUS_NAME, RECEIPT_NAME,
    RECEIPT_TEMP, TAKEN_BACK_NAME, UNSAFE_PATH,
};

/// A checked listing. Temporary bytes are not evidence, even when they decode.
pub struct UndoFolder {
    pub receipt: Option<Receipt>,
    pub temporary: bool,
    pub previous: bool,
    pub taken_back: bool,
}

/// An undo folder supplied by the caller, not selected by a record on disk.
pub struct UndoEvidence<'a, 'lock> {
    state: &'a Evidence<'lock>,
    path: &'a Path,
    resolved: PathBuf,
}

impl<'lock> Evidence<'lock> {
    /// Bind an undo path from the matching service step or checked placement.
    /// The caller checks volume identity before this folder can be used.
    pub fn undo<'a>(&'a self, path: &'a Path) -> CheckResult<UndoEvidence<'a, 'lock>> {
        #[cfg(test)]
        super::super::transaction_tests::at(
            super::super::transaction_tests::RESOLVE_SERVICE_FOLDER,
        )?;
        self.check_root()?;
        if !path.is_absolute() || !metadata(path)?.is_some_and(|meta| is_real_dir(&meta)) {
            return Err(UNSAFE_PATH);
        }
        let resolved = fs::canonicalize(path).map_err(io_stopped)?;
        if resolved.starts_with(self.root()) || self.root().starts_with(&resolved) {
            return Err(UNSAFE_PATH);
        }
        Ok(UndoEvidence {
            state: self,
            path,
            resolved,
        })
    }
}

impl UndoEvidence<'_, '_> {
    pub fn path(&self) -> &Path {
        &self.resolved
    }

    pub(super) fn state_root(&self) -> &Path {
        self.state.root()
    }

    fn check_path(&self) -> CheckResult<()> {
        self.state.check_root()?;
        if !metadata(self.path)?.is_some_and(|meta| is_real_dir(&meta))
            || fs::canonicalize(self.path).map_err(io_stopped)? != self.resolved
        {
            return Err(UNSAFE_PATH);
        }
        Ok(())
    }

    pub(in crate::store_replacement) fn check_receipt(&self, receipt: &Receipt) -> CheckResult<()> {
        receipt.validate()?;
        self.state.check_binding(&receipt.binding)?;
        if receipt.binding.undo != self.path || receipt.binding.resolved_undo != self.resolved {
            return Err(DAMAGED);
        }
        Ok(())
    }

    /// Read the committed receipt only. This also serves acknowledged cleanup,
    /// which checks for an undo decision without relying on the folder listing.
    pub fn read_receipt(&self) -> CheckResult<Option<Receipt>> {
        self.check_path()?;
        match files::read_record::<Receipt>(&self.path().join(RECEIPT_NAME))? {
            Record::Present(receipt) => {
                self.check_receipt(&receipt)?;
                Ok(Some(receipt))
            }
            Record::Absent => Ok(None),
            Record::Damaged => Err(DAMAGED),
        }
    }

    /// Refuse unexpected entries without opening either class in the undo folder.
    pub fn inspect(&self) -> CheckResult<UndoFolder> {
        let receipt = self.read_receipt()?;
        let mut layout = UndoFolder {
            receipt,
            temporary: false,
            previous: false,
            taken_back: false,
        };
        let (allow_previous, allow_taken_back) = layout
            .receipt
            .as_ref()
            .map_or((false, false), allowed_saved_classes);
        for item in fs::read_dir(self.path()).map_err(io_stopped)? {
            let item = item.map_err(io_stopped)?;
            let meta = fs::symlink_metadata(item.path()).map_err(io_stopped)?;
            match item.file_name().to_str() {
                Some(".DS_Store" | RECEIPT_NAME) if is_regular(&meta) => (),
                Some(RECEIPT_TEMP) if is_regular(&meta) => layout.temporary = true,
                Some(PREVIOUS_NAME) if allow_previous && is_real_dir(&meta) => {
                    layout.previous = true;
                }
                Some(TAKEN_BACK_NAME) if allow_taken_back && is_real_dir(&meta) => {
                    layout.taken_back = true;
                }
                _ => return Err(DAMAGED),
            }
        }
        Ok(layout)
    }

    pub fn inspect_markers(&self) -> CheckResult<MarkerFiles> {
        let receipt = self.read_receipt()?;
        self.state.inspect_marker_files(receipt.as_ref())
    }

    /// Commit the receipt before the associated journal update. A new receipt
    /// cannot adopt a temporary-only attempt; Undo must clear that attempt first.
    pub fn write_receipt(&self, receipt: &Receipt) -> CheckResult<()> {
        self.check_receipt(receipt)?;
        self.state.check_private_folder()?;
        let layout = self.inspect()?;
        if let Some(committed) = &layout.receipt {
            if committed.binding != receipt.binding
                || committed.storage != receipt.storage
                || committed.handoff_folder != receipt.handoff_folder
            {
                return Err(DAMAGED);
            }
            if !allowed_undo_transition(committed, receipt) {
                return Err(DAMAGED);
            }
        } else {
            if layout.temporary
                || !matches!(receipt.exchange, ExchangeState::NotStarted { floors: None })
                || receipt.undo_state != UndoState::None
                || super::active_in(self.state.root())?.is_some()
                || self.state.sentinel()?
            {
                return Err(DAMAGED);
            }
            self.state.check_new_markers()?;
        }
        if receipt.undo_state == UndoState::None {
            let journal = self.state.read_journal()?;
            validate_pair(receipt, journal.as_deref())?;
            if let Some(committed) = &layout.receipt {
                validate_exchange_transition(
                    &committed.exchange,
                    &receipt.exchange,
                    journal.as_deref().map(|journal| &journal.phase),
                )?;
            }
        }
        files::write_record(self.path(), RECEIPT_NAME, RECEIPT_TEMP, receipt)
    }

    /// Reject mismatched evidence before writing. There has to be a committed
    /// receipt in this very undo folder, not merely a receipt object from a caller.
    pub fn write_journal(&self, journal: &Journal) -> CheckResult<()> {
        let receipt = self.inspect()?.receipt.ok_or(DAMAGED)?;
        if receipt.undo_state != UndoState::None {
            return Err(DAMAGED);
        }
        validate_pair(&receipt, Some(journal))?;
        if let Some(committed) = self.state.read_journal()? {
            if committed.binding != journal.binding || committed.original != journal.original {
                return Err(DAMAGED);
            }
        }
        let private = self.state.ensure_private_dir()?;
        files::write_record(&private, JOURNAL_NAME, JOURNAL_TEMP, journal)
    }

    /// Only for a confirmed Undo with no state-root artifacts or committed receipt.
    pub fn remove_uncommitted_receipt(&self) -> CheckResult<()> {
        let layout = self.inspect()?;
        self.state.check_private_folder()?;
        if layout.receipt.is_some()
            || super::active_in(self.state.root())?.is_some()
            || self.state.sentinel()?
        {
            return Err(DAMAGED);
        }
        self.state.check_new_markers()?;
        if layout.temporary {
            files::remove_regular(&self.path().join(RECEIPT_TEMP))?;
            sync_dir(self.path()).map_err(io_stopped)?;
        }
        Ok(())
    }
}

fn allowed_undo_transition(committed: &Receipt, next: &Receipt) -> bool {
    use UndoState::*;
    match (committed.undo_state, next.undo_state) {
        (None, None) => true,
        (None, Undoing(_)) => committed.exchange == next.exchange,
        (Undoing(a), Undoing(b) | Undone(b)) | (Undone(a), Undone(b)) => {
            a == b && committed.exchange == next.exchange
        }
        _ => false,
    }
}

fn allowed_saved_classes(receipt: &Receipt) -> (bool, bool) {
    use UndoDisposition::*;
    match receipt.undo_state {
        UndoState::None => (
            receipt.binding.original_present
                && !matches!(receipt.exchange, ExchangeState::NotStarted { .. }),
            false,
        ),
        UndoState::Undoing(disposition) => (
            matches!(disposition, ReturnPrevious | TakeBackAndReturn),
            matches!(disposition, TakeBack | TakeBackAndReturn),
        ),
        UndoState::Undone(disposition) => {
            (false, matches!(disposition, TakeBack | TakeBackAndReturn))
        }
    }
}

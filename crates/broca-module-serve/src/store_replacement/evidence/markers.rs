use cortexkit_restore::folder::{MAX_DOCUMENT_BYTES, PROGRESS_NAME, REFUSED_NAME, RESTORED_NAME};
use serde::Deserialize;

use super::files::{metadata, read_bounded, regular, Bounded};
use super::{CheckResult, Evidence, ExchangeState, Receipt, UndoState, DAMAGED, JOURNAL_NAME};

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct MarkerFiles {
    pub restored: bool,
    pub refused: bool,
    pub progress: bool,
}

impl Evidence<'_> {
    /// A new Place cannot adopt any of the three marker files.
    pub fn check_new_markers(&self) -> CheckResult<()> {
        self.inspect_marker_files(None).map(drop)
    }

    pub(in crate::store_replacement) fn inspect_marker_files(
        &self,
        receipt: Option<&Receipt>,
    ) -> CheckResult<MarkerFiles> {
        self.check_private_folder()?;
        let markers = MarkerFiles {
            restored: regular(&self.root().join(RESTORED_NAME))?,
            refused: regular(&self.root().join(REFUSED_NAME))?,
            progress: regular(&self.root().join(PROGRESS_NAME))?,
        };
        if !markers.restored && !markers.refused && !markers.progress {
            return Ok(markers);
        }
        let receipt = receipt.ok_or(DAMAGED)?;
        if markers.restored {
            #[derive(Deserialize)]
            struct MarkerRun {
                restore_run: String,
            }
            if let Bounded::Bytes(bytes) =
                read_bounded(&self.root().join(RESTORED_NAME), MAX_DOCUMENT_BYTES)?
            {
                // Look at the run even if a different handoff field is damaged.
                if serde_json::from_slice::<MarkerRun>(&bytes)
                    .is_ok_and(|marker| marker.restore_run != self.run)
                {
                    return Err(DAMAGED);
                }
            }
        }
        let owned = match receipt.undo_state {
            UndoState::Undoing(_) => true,
            UndoState::Undone(_) => false,
            UndoState::None => {
                !matches!(receipt.exchange, ExchangeState::Complete(_))
                    || markers.restored
                    || metadata(&self.private_dir().join(JOURNAL_NAME))?.is_some()
            }
        };
        if owned {
            Ok(markers)
        } else {
            Err(DAMAGED)
        }
    }
}

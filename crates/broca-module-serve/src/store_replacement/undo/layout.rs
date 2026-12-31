use std::path::{Path, PathBuf};

use broca_records::session_storage::StorageClass;
use broca_session_store::durable::sync_dir;
use cortexkit_restore::answer::codes;

use super::super::evidence::{
    digest_tree, ExchangeIntent, ExchangeState, JournalPhase, Receipt, TreeKind, UndoDisposition,
    UndoEvidence, PREVIOUS_NAME,
};
use super::{
    metadata, real_dir, require_same_volume, CheckError, CheckResult, Evidence, JournalRead,
    DAMAGED,
};

pub(super) struct Endpoints {
    pub(super) live: PathBuf,
    pub(super) previous: PathBuf,
}

impl Endpoints {
    pub fn new(root: &Path, undo: &Path) -> Self {
        Self {
            live: StorageClass::Durable.store_root(root),
            previous: undo.join(PREVIOUS_NAME),
        }
    }

    pub fn choose(
        &self,
        evidence: &Evidence<'_>,
        receipt: &Receipt,
        previous: bool,
        journal: &JournalRead,
        worked: &mut impl FnMut(u64) -> CheckResult<()>,
    ) -> CheckResult<UndoDisposition> {
        use UndoDisposition::*;
        let root = evidence.root();
        let original = receipt.binding.original_present;
        let disposition = match &receipt.exchange {
            ExchangeState::NotStarted { .. } => Ok(Leave),
            ExchangeState::Complete(_) => match (original, present(root, &self.live)?, previous) {
                (true, true, true) => Ok(TakeBackAndReturn),
                (false, true, false) => Ok(TakeBack),
                _ => Err(DAMAGED),
            },
            ExchangeState::Exchanging(intent) => {
                let live = present(root, &self.live)?;
                let placed = matches!(journal, JournalRead::Present(journal)
                    if journal.binding == receipt.binding && journal.phase == JournalPhase::Placed);
                if placed {
                    return if !previous && (live || !original) {
                        Ok(Leave)
                    } else {
                        Err(DAMAGED)
                    };
                }
                if !live {
                    return match (original, previous) {
                        (true, true) => self
                            .compare_previous(root, intent, worked)
                            .map(|()| ReturnPrevious),
                        (false, false) => Ok(Leave),
                        _ => Err(DAMAGED),
                    };
                }
                // Only a real directory can be evidence that installation has not
                // run. Undo does not need its file list or even a usable candidate.
                let candidate = evidence.private_dir().join(&intent.candidate);
                let candidate_exists = metadata(&candidate)?
                    .is_some_and(|meta| meta.is_dir() && !broca_owner_only::is_reparse(&meta));
                if candidate_exists {
                    require_same_volume(root, &candidate)?;
                }
                match (original, previous, candidate_exists) {
                    (_, false, true) => Ok(Leave),
                    (true, false, false) => {
                        matches_old(&self.live, intent, worked)?;
                        Ok(Leave)
                    }
                    (true, true, false) => Ok(TakeBackAndReturn),
                    (false, false, false) => Ok(TakeBack),
                    _ => Err(DAMAGED),
                }
            }
        }?;
        if disposition == TakeBackAndReturn {
            self.compare_previous(root, intent(receipt)?, worked)?;
        }
        Ok(disposition)
    }

    pub fn restore_if_uninstalled(
        &self,
        evidence: &Evidence<'_>,
        undo: &UndoEvidence<'_, '_>,
        receipt: &Receipt,
        disposition: UndoDisposition,
        resuming: bool,
        worked: &mut impl FnMut(u64) -> CheckResult<()>,
    ) -> CheckResult<()> {
        let root = evidence.root();
        let live = present(root, &self.live)?;
        let previous = present(root, &self.previous)?;
        let return_previous = match (disposition, live, previous) {
            (UndoDisposition::Leave, live, false) if live || !receipt.binding.original_present => {
                false
            }
            (UndoDisposition::ReturnPrevious, false, true) => true,
            (UndoDisposition::ReturnPrevious, true, false) => false,
            _ => return Err(DAMAGED),
        };
        if resuming && return_previous {
            self.compare_previous(root, intent(receipt)?, worked)?;
        }
        evidence.ensure_sentinel()?;
        // A prior attempt can stop after a rename but before either parent sync.
        if resuming {
            sync_parents(root, undo.path())?;
        }
        if return_previous {
            require_same_volume(root, undo.path())?;
            if !present(root, &self.previous)?
                || present(root, &self.live)?
                || !evidence.sentinel()?
            {
                return Err(DAMAGED);
            }
            let saved = undo.read_receipt()?.ok_or(DAMAGED)?;
            if saved.binding != receipt.binding
                || saved.exchange != receipt.exchange
                || saved.undo_state != receipt.undo_state
                || saved.storage != receipt.storage
                || saved.handoff_folder != receipt.handoff_folder
            {
                return Err(DAMAGED);
            }
            #[cfg(test)]
            super::super::transaction_tests::at("before returning original")?;
            broca_owner_only::rename(&self.previous, &self.live)?;
            #[cfg(test)]
            super::super::transaction_tests::at("after returning original")?;
            sync_parents(root, undo.path())?;
            worked(1)?;
        }
        Ok(())
    }

    fn compare_previous(
        &self,
        root: &Path,
        intent: &ExchangeIntent,
        worked: &mut impl FnMut(u64) -> CheckResult<()>,
    ) -> CheckResult<()> {
        if !present(root, &self.previous)? {
            return Err(DAMAGED);
        }
        matches_old(&self.previous, intent, worked)
    }
}

pub(super) fn intent(receipt: &Receipt) -> CheckResult<&ExchangeIntent> {
    match &receipt.exchange {
        ExchangeState::Exchanging(intent) | ExchangeState::Complete(intent) => Ok(intent),
        ExchangeState::NotStarted { .. } => Err(DAMAGED),
    }
}

fn matches_old(
    class: &Path,
    intent: &ExchangeIntent,
    worked: &mut impl FnMut(u64) -> CheckResult<()>,
) -> CheckResult<()> {
    let expected = intent.old_digest.as_deref().ok_or(DAMAGED)?;
    let found = digest_tree(class, TreeKind::Class, worked).map_err(|error| match error {
        CheckError::Refused(codes::FOLDER_UNREADABLE) => DAMAGED,
        other => other,
    })?;
    if found.sha256 == expected {
        Ok(())
    } else {
        Err(DAMAGED)
    }
}

fn present(root: &Path, endpoint: &Path) -> CheckResult<bool> {
    let exists = real_dir(endpoint)?;
    if exists {
        require_same_volume(root, endpoint)?;
    }
    Ok(exists)
}

pub(super) fn sync_parents(destination: &Path, source: &Path) -> CheckResult<()> {
    let destination_synced = sync_dir(destination);
    #[cfg(test)]
    super::super::transaction_tests::at("between undo parent syncs")?;
    let source_synced = sync_dir(source);
    destination_synced?;
    source_synced?;
    Ok(())
}

use std::fs;
use std::path::Path;

use broca_owner_only::is_reparse;
use broca_session_store::durable::sync_dir;
use cortexkit_restore::folder::{Restored, PROGRESS_NAME};

use super::super::evidence::{JOURNAL_NAME, JOURNAL_TEMP};
use super::super::intent::restore_floors;
use super::super::place::STAGE_DIR;
use super::{
    metadata, receipt, CheckError, CheckResult, Evidence, Journal, JournalPhase, UndoEvidence,
    UndoState, DAMAGED,
};

pub(super) fn acknowledge(
    evidence: &Evidence<'_>,
    undo: &UndoEvidence<'_, '_>,
    journal: &Journal,
    marker: &Restored,
) -> CheckResult<()> {
    let JournalPhase::Complete(intent) = &journal.phase else {
        return Err(DAMAGED);
    };
    let saved = undo.read_receipt()?.ok_or(DAMAGED)?;
    if saved.undo_state != UndoState::None {
        return Err(DAMAGED);
    }
    super::validate_pair(&saved, Some(journal))?;
    let markers = undo.inspect_markers()?;
    if !markers.restored || markers.refused {
        return Err(DAMAGED);
    }
    restore_floors(evidence, &intent.floors)?;
    evidence.remove_sentinel()?;
    #[cfg(test)]
    super::tests::at(super::tests::Cut::SentinelRemoved)?;
    marker.done().map_err(|_| CheckError::NotFinished)
}

pub(super) fn acknowledged(evidence: &Evidence<'_>, journal: &Journal) -> CheckResult<()> {
    // Once restored.json disappears, the restore coordinator can empty or remove the undo folder.
    // Only a matching receipt with an Undo decision vetoes cleanup.
    let saved =
        receipt::checked_undo(evidence, &journal.binding).and_then(|undo| undo.read_receipt());
    match saved {
        Ok(Some(saved))
            if saved.binding == journal.binding && saved.undo_state != UndoState::None =>
        {
            Err(DAMAGED)
        }
        Err(CheckError::NotFinished) => Err(CheckError::NotFinished),
        _ => cleanup(evidence),
    }
}

pub(super) fn cleanup(evidence: &Evidence<'_>) -> CheckResult<()> {
    #[cfg(test)]
    super::tests::at(super::tests::Cut::Acknowledged)?;
    let progress = remove_progress(evidence.root());
    #[cfg(test)]
    if progress.is_ok() {
        super::tests::at(super::tests::Cut::ProgressRemoved)?;
    }
    // Sync the acknowledgment even if the progress file could not be removed.
    let synced = sync_dir(evidence.root());
    #[cfg(test)]
    super::tests::at(super::tests::Cut::RootSynced)?;
    progress?;
    synced?;
    remove_private(evidence)
}

fn remove_progress(root: &Path) -> CheckResult<()> {
    let path = root.join(PROGRESS_NAME);
    if let Some(meta) = metadata(&path)? {
        if !meta.is_file() || is_reparse(&meta) {
            return Err(DAMAGED);
        }
        fs::remove_file(path)?;
    }
    Ok(())
}

fn remove_private(evidence: &Evidence<'_>) -> CheckResult<()> {
    evidence.check_private_folder()?;
    let private = evidence.private_dir();
    let mut directories = Vec::new();
    let mut temporary = None;
    for entry in fs::read_dir(&private)? {
        let entry = entry?;
        let path = entry.path();
        let meta = fs::symlink_metadata(&path)?;
        if is_reparse(&meta) {
            return Err(DAMAGED);
        }
        match entry.file_name().to_str() {
            Some(JOURNAL_NAME) if meta.is_file() => (),
            Some(JOURNAL_TEMP) if meta.is_file() => temporary = Some(path),
            Some(name) if meta.is_dir() && (name == STAGE_DIR || is_attempt_child(name)) => {
                super::require_same_volume(evidence.root(), &path)?;
                directories.push(path);
            }
            _ => return Err(DAMAGED),
        }
    }
    // Keep the journal until all other private entries have been removed and synced.
    for directory in directories {
        fs::remove_dir_all(directory)?;
    }
    if let Some(path) = temporary {
        fs::remove_file(path)?;
    }
    sync_dir(&private)?;
    #[cfg(test)]
    super::tests::at(super::tests::Cut::PrivateCleaned)?;
    fs::remove_file(private.join(JOURNAL_NAME))?;
    sync_dir(&private)?;
    #[cfg(test)]
    super::tests::at(super::tests::Cut::JournalRemoved)?;
    evidence.remove_empty_private_dir()
}

fn is_attempt_child(name: &str) -> bool {
    name.strip_prefix("work-")
        .or_else(|| name.strip_prefix("candidate-"))
        .is_some_and(|id| {
            id.len() == 32 && id.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
        })
}

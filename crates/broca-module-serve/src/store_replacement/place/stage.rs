use std::fs;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};

use broca_session_store::durable::{sync, sync_dir};
use cortexkit_restore::folder::{FolderError, Handoff, DOCUMENT_NAME, MAX_DOCUMENT_BYTES};
use sha2::{Digest, Sha256};

use super::super::evidence::{
    digest_tree, validate_pair, Evidence, Journal, JournalPhase, Receipt, TreeKind, UndoEvidence,
    UndoState, JOURNAL_NAME, JOURNAL_TEMP,
};
use super::super::handoff::{check_entry, check_source, folder_check_error, ENTRY, MODULE};
use super::super::paths::{real_dir, UNSAFE_PATH};
use super::super::tree::{copy_tree, create_dir, create_file, open_regular, tree_bytes};
use super::super::{CheckError, CheckResult};
use super::{codes, PlaceStep, CHANGED, DAMAGED};

pub const STAGE_DIR: &str = "stage";
const BAD_INPUT: CheckError = CheckError::Refused(codes::FOLDER_UNREADABLE);

pub struct Staged {
    pub handoff: Handoff,
    pub entry: PathBuf,
    pub format: Option<u64>,
    pub(in crate::store_replacement) files: std::collections::BTreeMap<String, String>,
}

pub(super) fn bind_input(folder: &Path, step: &PlaceStep) -> CheckResult<(Handoff, Vec<u8>)> {
    let handoff = Handoff::open(folder, MODULE).map_err(input_error)?;
    if handoff.restore_run.as_deref() != Some(&step.run)
        || handoff.undo.as_deref().map(Path::new) != Some(&step.undo)
        || handoff.document_sha256().map_err(input_error)? != step.document
    {
        return Err(CHANGED);
    }
    check_source(&handoff, step.source_id.as_deref(), step.this_computer)?;
    let mut original = Vec::new();
    open_regular(&folder.join(DOCUMENT_NAME), TreeKind::Entry)?
        .take((MAX_DOCUMENT_BYTES + 1) as u64)
        .read_to_end(&mut original)?;
    if original.len() > MAX_DOCUMENT_BYTES
        || format!("{:x}", Sha256::digest(&original)) != step.document
    {
        return Err(CHANGED);
    }
    Ok((handoff, original))
}

pub(super) fn verify_input(handoff: &Handoff) -> CheckResult<(PathBuf, Option<u64>)> {
    let format = check_entry(handoff)?;
    entry_path(handoff)?;
    handoff.verify().map_err(input_error)?;
    Ok((entry_path(handoff)?, format))
}

pub(super) fn entry_path(handoff: &Handoff) -> CheckResult<PathBuf> {
    let source = handoff.entry(ENTRY).map_err(input_error)?;
    let relative = entry_relative(handoff)?;
    let mut current = handoff.root().to_path_buf();
    for component in relative.split('/') {
        current.push(component);
        if !real_dir(&current)? {
            return Err(BAD_INPUT);
        }
    }
    Ok(source)
}

fn entry_relative(handoff: &Handoff) -> CheckResult<&str> {
    let [entry] = handoff.entries.as_slice() else {
        return Err(BAD_INPUT);
    };
    let first = entry.path.split('/').next().ok_or(BAD_INPUT)?;
    if first.eq_ignore_ascii_case(DOCUMENT_NAME) {
        return Err(BAD_INPUT);
    }
    Ok(&entry.path)
}

pub(super) fn write_stage(
    evidence: &Evidence<'_>,
    original: &[u8],
    handoff: &Handoff,
    worked: &mut impl FnMut(u64) -> CheckResult<()>,
) -> CheckResult<()> {
    let stage = evidence.private_dir().join(STAGE_DIR);
    create_dir(&stage)?;
    let relative = entry_relative(handoff)?;
    let mut parent = stage.clone();
    if let Some((parents, _)) = relative.rsplit_once('/') {
        for component in parents.split('/') {
            parent.push(component);
            create_dir(&parent)?;
        }
    }
    let mut document = create_file(&stage.join(DOCUMENT_NAME))?;
    for chunk in original.chunks(64 * 1024) {
        document.write_all(chunk)?;
        worked(chunk.len() as u64)?;
    }
    sync(&document)?;
    drop(document);
    worked(1)?;
    copy_tree(
        &entry_path(handoff)?,
        &stage.join(relative),
        TreeKind::Entry,
        &mut *worked,
    )?;
    for directory in parent.ancestors().take_while(|path| *path != stage) {
        sync_dir(directory)?;
    }
    sync_dir(&stage)?;
    sync_dir(&evidence.private_dir())?;
    Ok(())
}

/// Verify the saved document with the published reader and hash the staged
/// entry without consulting the external handoff folder or opening any writer.
pub fn verify_stage(
    evidence: &Evidence<'_>,
    journal: &Journal,
    mut worked: impl FnMut(u64) -> CheckResult<()>,
) -> CheckResult<Staged> {
    evidence.check_private_folder()?;
    let stage = evidence.private_dir().join(STAGE_DIR);
    if !real_dir(&stage).map_err(damaged)? {
        return Err(DAMAGED);
    }
    let handoff = Handoff::open(&stage, MODULE).map_err(stage_error)?;
    if handoff.document_sha256().map_err(stage_error)? != journal.binding.document_sha256 {
        return Err(DAMAGED);
    }
    // A newer runner can have staged this exact document before a downgrade.
    // Only trust the format diagnosis after matching the journal above.
    let format = check_entry(&handoff).map_err(|error| match error {
        CheckError::Refused(codes::UPDATE_REQUIRED) => error,
        other => damaged(other),
    })?;
    let entry = entry_path(&handoff).map_err(damaged)?;
    check_stage_layout(&stage, entry_relative(&handoff).map_err(damaged)?)?;
    tree_bytes(&entry, TreeKind::Entry).map_err(damaged)?;
    let hash = digest_tree(&entry, TreeKind::Entry, &mut worked).map_err(damaged)?;
    if handoff.entries[0].digest.as_ref() != Some(&hash.sha256) {
        return Err(DAMAGED);
    }
    Ok(Staged {
        handoff,
        entry,
        format,
        files: hash.files,
    })
}

fn check_stage_layout(root: &Path, entry: &str) -> CheckResult<()> {
    let mut directory = root.to_path_buf();
    for component in entry.split('/') {
        for item in fs::read_dir(&directory)? {
            let name = item?.file_name();
            if name != component && !(directory == root && name == DOCUMENT_NAME) {
                return Err(DAMAGED);
            }
        }
        directory.push(component);
    }
    Ok(())
}

pub(super) fn check_placed_layout(evidence: &Evidence<'_>) -> CheckResult<()> {
    for item in fs::read_dir(evidence.private_dir())? {
        let item = item?;
        let meta = fs::symlink_metadata(item.path())?;
        if broca_owner_only::is_reparse(&meta)
            || !match item.file_name().to_str() {
                Some(STAGE_DIR) => meta.is_dir(),
                Some(JOURNAL_NAME | JOURNAL_TEMP) => meta.is_file(),
                _ => false,
            }
        {
            return Err(DAMAGED);
        }
    }
    Ok(())
}

pub(super) fn check_before_marker(
    evidence: &Evidence<'_>,
    undo: &UndoEvidence<'_, '_>,
    receipt: &Receipt,
) -> CheckResult<()> {
    let committed = undo.inspect()?.receipt.ok_or(DAMAGED)?;
    let journal = evidence.read_journal()?.ok_or(DAMAGED)?;
    validate_pair(&committed, Some(&journal))?;
    if !evidence.sentinel()?
        || committed.binding != receipt.binding
        || committed.storage != receipt.storage
        || committed.handoff_folder != receipt.handoff_folder
        || committed.exchange != receipt.exchange
        || committed.undo_state != UndoState::None
        || journal.phase != JournalPhase::Placing
    {
        return Err(DAMAGED);
    }
    evidence.check_new_markers()?;
    check_placed_layout(evidence)
}

pub(super) fn same_handoff(a: &Handoff, b: &Handoff) -> bool {
    a.format == b.format
        && a.module == b.module
        && a.run == b.run
        && a.restore_run == b.restore_run
        && a.undo == b.undo
        && a.computer == b.computer
        && a.made_at_ms == b.made_at_ms
        && a.this_computer == b.this_computer
        && a.entries == b.entries
        && a.extra == b.extra
}

fn input_error(error: FolderError) -> CheckError {
    match error {
        FolderError::LinkInPath { .. }
        | FolderError::EntryLink { .. }
        | FolderError::LinkInsideEntry { .. }
        | FolderError::UnsupportedFile { .. } => UNSAFE_PATH,
        _ => folder_check_error(error),
    }
}

pub(super) fn stage_error(error: FolderError) -> CheckError {
    damaged(folder_check_error(error))
}

fn damaged(error: CheckError) -> CheckError {
    match error {
        CheckError::NotFinished => error,
        CheckError::Refused(_) => DAMAGED,
    }
}

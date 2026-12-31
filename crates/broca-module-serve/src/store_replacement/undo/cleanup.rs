use std::fs;
use std::path::Path;

use broca_owner_only::is_reparse;
use broca_session_store::durable::sync_dir;
use cortexkit_restore::folder::{PROGRESS_NAME, REFUSED_NAME, RESTORED_NAME};

use super::super::evidence::return_record::{ReturnRecord, RETURN_NAME};
use super::super::evidence::{MarkerFiles, UndoEvidence, RECEIPT_TEMP};
use super::super::paths::mount::Mount;
use super::{
    metadata, real_dir, require_same_volume, CheckResult, Evidence, DAMAGED, JOURNAL_NAME,
};

/// No receipt in an absent state root can be in effect. Accept only the empty
/// undo-folder layout or the fixed temp from before its first receipt commit.
pub(super) fn without_state_root(undo: &Path) -> CheckResult<()> {
    let mut temporary = None;
    for entry in fs::read_dir(undo)? {
        let entry = entry?;
        let meta = fs::symlink_metadata(entry.path())?;
        if !meta.is_file() || is_reparse(&meta) {
            return Err(DAMAGED);
        }
        match entry.file_name().to_str() {
            Some(".DS_Store") => (),
            Some(RECEIPT_TEMP) => temporary = Some(entry.path()),
            _ => return Err(DAMAGED),
        }
    }
    if let Some(temporary) = temporary {
        fs::remove_file(temporary)?;
    }
    Ok(sync_dir(undo)?)
}

pub(super) fn remove_evidence(
    evidence: &Evidence<'_>,
    undo: &UndoEvidence<'_, '_>,
) -> CheckResult<()> {
    let markers = undo.inspect_markers()?;
    let root = evidence.root();
    remove_markers(root, markers, || {
        #[cfg(test)]
        super::super::transaction_tests::at("after undo marker removal")?;
        Ok(())
    })?;

    evidence.check_private_folder()?;
    let private = evidence.private_dir();
    if real_dir(&private)? {
        require_same_volume(root, &private)?;
        for entry in fs::read_dir(&private)? {
            let entry = entry?;
            if entry.file_name() != JOURNAL_NAME {
                remove_private_entry(root, &entry.path(), None)?;
            }
        }
        sync_dir(&private)?;
        remove_private_entry(root, &private.join(JOURNAL_NAME), None)?;
        sync_dir(&private)?;
    }
    evidence.remove_empty_private_dir()
}

pub(in crate::store_replacement) fn remove_return_evidence(
    evidence: &Evidence<'_>,
    record: &ReturnRecord,
    sentinel: bool,
) -> CheckResult<()> {
    // The staged original must have left the private directory before any
    // recursive cleanup. Its retained copy is outside the cleanup tree.
    if metadata(&evidence.return_previous())?.is_some() {
        return Err(DAMAGED);
    }
    let root = evidence.root();
    let markers = evidence.inspect_marker_files(Some(&record.receipt))?;
    if !sentinel && (markers.restored || markers.refused || markers.progress) {
        return Err(DAMAGED);
    }
    remove_markers(root, markers, || {
        #[cfg(test)]
        super::super::transaction_tests::at("return restored marker removed")?;
        Ok(())
    })?;
    #[cfg(test)]
    super::super::transaction_tests::at("return markers removed")?;
    let private = evidence.private_dir();
    require_same_volume(root, &private)?;
    let mount = Mount::for_cleanup(root, true)?;
    mount.check(&private)?;
    for entry in fs::read_dir(&private)? {
        let entry = entry?;
        if entry.file_name() != RETURN_NAME {
            remove_private_entry(root, &entry.path(), Some(&mount))?;
            #[cfg(test)]
            super::super::transaction_tests::at("return private entry removed")?;
        }
    }
    sync_dir(&private)?;
    evidence.remove_sentinel()?;
    #[cfg(test)]
    super::super::transaction_tests::at("return sentinel removal synced")?;
    fs::remove_file(private.join(RETURN_NAME))?;
    #[cfg(test)]
    super::super::transaction_tests::at("completed return record removed")?;
    evidence.remove_empty_private_dir()
}

fn remove_markers(
    root: &Path,
    markers: MarkerFiles,
    restored_removed: impl FnOnce() -> CheckResult<()>,
) -> CheckResult<()> {
    if markers.restored {
        fs::remove_file(root.join(RESTORED_NAME))?;
    }
    // The refusal and progress files remain owned by the undoing receipt until
    // the restored marker's removal is durable.
    sync_dir(root)?;
    restored_removed()?;
    if markers.refused {
        fs::remove_file(root.join(REFUSED_NAME))?;
    }
    if markers.progress {
        fs::remove_file(root.join(PROGRESS_NAME))?;
    }
    Ok(sync_dir(root)?)
}

fn remove_private_entry(root: &Path, path: &Path, mount: Option<&Mount>) -> CheckResult<()> {
    let mut pending = vec![(path.to_path_buf(), false)];
    while let Some((path, children_removed)) = pending.pop() {
        if children_removed {
            if let Some(mount) = mount {
                mount.check(&path)?;
            }
            sync_dir(&path)?;
            fs::remove_dir(path)?;
        } else if let Some(meta) = metadata(&path)? {
            if is_reparse(&meta) {
                unlink_reparse(&path, &meta)?;
            } else if meta.is_dir() {
                // Damaged private data need not be readable as restore input,
                // but cleanup must not traverse a link or cross a mount.
                require_same_volume(root, &path)?;
                if let Some(mount) = mount {
                    mount.check(&path)?;
                }
                let entries = fs::read_dir(&path)?;
                pending.push((path, true));
                for entry in entries {
                    pending.push((entry?.path(), false));
                }
            } else {
                fs::remove_file(path)?;
            }
        }
    }
    Ok(())
}

fn unlink_reparse(path: &Path, _meta: &fs::Metadata) -> std::io::Result<()> {
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        const FILE_ATTRIBUTE_DIRECTORY: u32 = 0x10;
        if _meta.file_attributes() & FILE_ATTRIBUTE_DIRECTORY != 0 {
            return fs::remove_dir(path);
        }
    }
    fs::remove_file(path)
}

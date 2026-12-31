use std::fs;
use std::path::{Path, PathBuf};

use broca_session_store::durable::{sync_dir, sync_file};

use super::super::paths::UNSAFE_PATH;
use super::CheckResult;

pub(in crate::store_replacement) fn directory(path: &Path) -> CheckResult<()> {
    sync_dir(path)?;
    #[cfg(test)]
    super::tests::observe(super::tests::Event::Synced(path))?;
    Ok(())
}

pub(in crate::store_replacement) fn tree(
    root: &Path,
    worked: &mut impl FnMut(u64) -> CheckResult<()>,
) -> CheckResult<()> {
    enum Visit {
        Entry(PathBuf),
        SyncDirectory(PathBuf),
    }

    let mut pending = vec![Visit::Entry(root.to_path_buf())];
    while let Some(visit) = pending.pop() {
        match visit {
            Visit::Entry(path) => {
                let meta = fs::symlink_metadata(&path)?;
                if broca_owner_only::is_reparse(&meta) {
                    return Err(UNSAFE_PATH);
                }
                if meta.is_dir() {
                    // Persist the directory after everything still in it, including
                    // an empty directory whose final file was removed without a sync.
                    let entries = fs::read_dir(&path)?;
                    pending.push(Visit::SyncDirectory(path));
                    for entry in entries {
                        pending.push(Visit::Entry(entry?.path()));
                    }
                } else if meta.is_file() && path != root {
                    sync_file(&path)?;
                    #[cfg(test)]
                    super::tests::observe(super::tests::Event::Synced(&path))?;
                    worked(1)?;
                } else {
                    return Err(UNSAFE_PATH);
                }
            }
            Visit::SyncDirectory(path) => directory(&path)?,
        }
    }
    Ok(())
}

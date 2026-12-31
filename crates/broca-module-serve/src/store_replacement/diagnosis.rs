//! Read only the state-root markers that block ordinary startup during restore.

use std::fs;
use std::io::{self, Read};
use std::path::{Path, PathBuf};

use cortexkit_restore::folder::{REFUSED_NAME, RESTORED_NAME};

use super::evidence::{kept_return, TreeKind, SENTINEL_NAME, SENTINEL_PREFIX};
use super::keeping::KEEP_MS;
use super::{paths, tree, CheckResult};

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum DoctorMarker {
    Restore,
    Unreadable,
    UnsupportedFormat,
}

/// Doctor does not take the serving lock or modify evidence. Like an unfinished Undo,
/// a checkpoint that cannot be verified blocks the store checks.
pub fn doctor_restore(root: &Path) -> CheckResult<Option<DoctorMarker>> {
    let marker = doctor_marker(root)?;
    if marker.is_none() && super::evidence::read_send_checkpoint(root).is_err() {
        return Ok(Some(DoctorMarker::Restore));
    }
    Ok(marker)
}

pub struct KeptReturnFinding {
    pub path: PathBuf,
    pub bytes: Option<u64>,
    pub kept_until_ms: Option<u64>,
}

/// Kept Undo folders do not affect startup or health. Doctor reports them separately,
/// even if a folder's ownership record cannot be verified.
pub fn doctor_kept_returns(root: &Path) -> Vec<KeptReturnFinding> {
    let Ok(parent) = kept_return::parent(root) else {
        return Vec::new();
    };
    let Ok(mount) = paths::mount::Mount::for_cleanup(root, true) else {
        return Vec::new();
    };
    let Ok(entries) = fs::read_dir(parent) else {
        return Vec::new();
    };
    let mut findings: Vec<_> = entries
        .flatten()
        .filter_map(|entry| {
            let path = entry.path();
            if !fs::symlink_metadata(&path).ok()?.is_dir() {
                return None;
            }
            let kept_until_ms = path
                .file_name()
                .and_then(|name| name.to_str())
                .and_then(kept_return::exchange_id)
                .and_then(|id| kept_return::read(root, &path, id).ok().flatten())
                .and_then(|record| record.exchanged_at_ms.checked_add(KEEP_MS));
            let bytes = measured_bytes(root, &path, &mount).ok();
            Some(KeptReturnFinding {
                path,
                bytes,
                kept_until_ms,
            })
        })
        .collect();
    findings.sort_unstable_by(|a, b| a.path.cmp(&b.path));
    findings
}

fn measured_bytes(root: &Path, path: &Path, mount: &paths::mount::Mount) -> CheckResult<u64> {
    let meta = fs::symlink_metadata(path)?;
    if broca_owner_only::is_reparse(&meta) {
        return Ok(0);
    }
    mount.check(path)?;
    paths::require_same_volume(root, path)?;
    if !meta.is_dir() {
        return Ok(meta.len());
    }
    let mut bytes = 0u64;
    for entry in fs::read_dir(path)? {
        bytes = bytes.saturating_add(measured_bytes(root, &entry?.path(), mount)?);
    }
    Ok(bytes)
}

/// A durable marker says startup is fenced, not whether restore is still running.
/// Progress and the private journal can outlive acknowledgment, so neither is a
/// blocker by itself. Do not visit the private directory, receipt or backup.
pub fn doctor_marker(root: &Path) -> CheckResult<Option<DoctorMarker>> {
    let mut pending = false;
    for name in [REFUSED_NAME, RESTORED_NAME] {
        match marker_file(&root.join(name))? {
            MarkerFile::Missing => (),
            MarkerFile::Regular => pending = true,
            MarkerFile::NonRegular => return Ok(Some(DoctorMarker::Unreadable)),
        }
    }

    let path = root.join(SENTINEL_NAME);
    match marker_file(&path)? {
        MarkerFile::NonRegular => return Ok(Some(DoctorMarker::Unreadable)),
        _ if pending => return Ok(Some(DoctorMarker::Restore)),
        MarkerFile::Missing => return Ok(None),
        MarkerFile::Regular => (),
    }
    // Classify both meanings of this file from the same read. A restore may publish
    // the sentinel while Doctor is running, so a separate format check could see a
    // marker that was not there for the restore check.
    let mut prefix = [0; SENTINEL_PREFIX.len()];
    let marker = match tree::open_regular(&path, TreeKind::Class)?.read_exact(&mut prefix) {
        Ok(()) if prefix.as_slice() == SENTINEL_PREFIX.as_bytes() => DoctorMarker::Restore,
        Ok(()) => DoctorMarker::UnsupportedFormat,
        Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => {
            DoctorMarker::UnsupportedFormat
        }
        Err(error) => return Err(error.into()),
    };
    Ok(Some(marker))
}

enum MarkerFile {
    Missing,
    Regular,
    NonRegular,
}

fn marker_file(path: &Path) -> CheckResult<MarkerFile> {
    Ok(match paths::metadata(path)? {
        None => MarkerFile::Missing,
        Some(meta) if meta.is_file() && !broca_owner_only::is_reparse(&meta) => MarkerFile::Regular,
        Some(_) => MarkerFile::NonRegular,
    })
}

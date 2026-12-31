//! Resolve and check the paths given by a current restore step without changing them.

use std::fs::{self, Metadata};
use std::io;
use std::path::{Path, PathBuf};

use broca_records::session_storage::StorageClass;
use cortexkit_restore::answer::codes;

use super::{checks::check_lock_path, handoff::absolute, CheckError, CheckResult};

pub(super) mod mount;

pub(super) const UNSAFE_PATH: CheckError = CheckError::Refused(codes::NO_DESTINATION);

#[derive(Debug, PartialEq, Eq)]
pub struct ResolvedPaths {
    pub destination: PathBuf,
    pub undo: PathBuf,
    pub handoff: Option<PathBuf>,
}

/// Check before taking the lock, then again with it held. Pass a handoff only
/// for Place: Start and Undo must not consult the external backup folder.
pub fn check_paths(
    destination: &Path,
    undo: &Path,
    handoff: Option<&Path>,
) -> CheckResult<ResolvedPaths> {
    #[cfg(test)]
    super::transaction_tests::at(super::transaction_tests::RESOLVE_SERVICE_FOLDER)?;
    if !absolute(destination) || !absolute(undo) || handoff.is_some_and(|p| !absolute(p)) {
        return Err(UNSAFE_PATH);
    }
    let destination: PathBuf = destination.components().collect();
    let undo: PathBuf = undo.components().collect();
    let handoff = handoff.map(|p| p.components().collect::<PathBuf>());
    let (state, ancestor) = resolve_destination(&destination)?;
    let saved = resolve_dir(&undo, UNSAFE_PATH)?;
    require_disjoint(&state, &ancestor, &saved, &saved)?;
    require_same_volume(&ancestor, &saved)?;
    let source = if let Some(handoff) = handoff.as_deref() {
        let source = resolve_dir(handoff, CheckError::Refused(codes::FOLDER_UNREADABLE))?;
        require_disjoint(&state, &ancestor, &source, &source)?;
        require_disjoint(&saved, &saved, &source, &source)?;
        Some(source)
    } else {
        None
    };
    check_lock_path(&destination)?;
    if source.is_some() {
        // Place will scan each class for collisions. Undo checks only the
        // endpoints it needs for its recorded disposition.
        for class in StorageClass::ALL {
            let class_root = class.store_root(&state);
            if real_dir(&class_root)? && class == StorageClass::Durable {
                require_same_volume(&ancestor, &class_root)?;
            }
        }
    }
    Ok(ResolvedPaths {
        destination: state,
        undo: saved,
        handoff: source,
    })
}

pub(super) fn require_same_volume(a: &Path, b: &Path) -> CheckResult<()> {
    if identity(a)?.0 == identity(b)?.0 {
        Ok(())
    } else {
        Err(UNSAFE_PATH)
    }
}

pub(super) fn metadata(path: &Path) -> CheckResult<Option<Metadata>> {
    match fs::symlink_metadata(path) {
        Ok(meta) => Ok(Some(meta)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) if error.kind() == io::ErrorKind::NotADirectory => Err(UNSAFE_PATH),
        Err(error) => Err(error.into()),
    }
}

pub(super) fn real_dir(path: &Path) -> CheckResult<bool> {
    match metadata(path)? {
        Some(meta) if meta.is_dir() && !broca_owner_only::is_reparse(&meta) => Ok(true),
        Some(_) => Err(UNSAFE_PATH),
        None => Ok(false),
    }
}

fn resolve_dir(path: &Path, missing: CheckError) -> CheckResult<PathBuf> {
    if !real_dir(path)? {
        return Err(missing);
    }
    fs::canonicalize(path).map_err(Into::into)
}

fn resolve_destination(path: &Path) -> CheckResult<(PathBuf, PathBuf)> {
    for ancestor in path.ancestors() {
        if metadata(ancestor)?.is_none() {
            continue;
        }
        // A linked ancestor (including the root itself) is valid only when it
        // already has a real directory target. Do not build through a dangling link.
        let target = fs::metadata(ancestor).map_err(|error| match error.kind() {
            io::ErrorKind::NotFound | io::ErrorKind::NotADirectory => UNSAFE_PATH,
            _ => error.into(),
        })?;
        if !target.is_dir() {
            return Err(UNSAFE_PATH);
        }
        let resolved = fs::canonicalize(ancestor)?;
        let remaining = path.strip_prefix(ancestor).map_err(|_| UNSAFE_PATH)?;
        let destination = if remaining.as_os_str().is_empty() {
            resolved.clone()
        } else {
            resolved.join(remaining)
        };
        return Ok((destination, resolved));
    }
    Err(UNSAFE_PATH)
}

fn require_disjoint(a: &Path, a_existing: &Path, b: &Path, b_existing: &Path) -> CheckResult<()> {
    if a.starts_with(b) || b.starts_with(a) {
        return Err(UNSAFE_PATH);
    }
    // Path spellings alone miss aliases that canonicalize does not collapse,
    // such as different names for a mount or case variants on some volumes.
    for (root, existing, other_ancestor) in
        [(a, a_existing, b_existing), (b, b_existing, a_existing)]
    {
        if root == existing {
            let root_id = identity(root)?;
            for other in other_ancestor.ancestors() {
                if identity(other)? == root_id {
                    return Err(UNSAFE_PATH);
                }
            }
        }
    }
    Ok(())
}

#[cfg(unix)]
pub(super) fn identity(path: &Path) -> CheckResult<(u64, u64)> {
    use std::os::unix::fs::MetadataExt;
    let meta = fs::metadata(path)?;
    Ok((meta.dev(), meta.ino()))
}

#[cfg(windows)]
pub(super) fn identity(path: &Path) -> CheckResult<(u64, u64)> {
    use std::os::windows::fs::OpenOptionsExt;
    const FILE_FLAG_BACKUP_SEMANTICS: u32 = 0x0200_0000;
    let dir = fs::OpenOptions::new()
        .read(true)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
        .open(path)?;
    let (volume, index) = broca_owner_only::file_identity(&dir)?;
    Ok((u64::from(volume), index))
}

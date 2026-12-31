//! Reclaim the device-local evidence and chats left behind by a store exchange.

use std::collections::BTreeSet;
use std::fs;
use std::io::ErrorKind;
use std::path::Path;

use broca_records::part_names::is_address;
use broca_session_store::durable::sync_dir;
use broca_session_store::keys::DeploymentKey;
use tokio_util::sync::CancellationToken;

use super::evidence::{kept_return, send_pointer};
use super::paths::{self, mount::Mount, UNSAFE_PATH};
use super::{CheckResult, StateRootLock};

mod leaves;

pub(super) const KEEP_MS: u64 = 30 * 24 * 60 * 60 * 1000;

/// macOS leaves this file in a folder that a person looked at, and Doctor names the kept folders.
const FINDER: &str = ".DS_Store";

pub(super) fn due(now_ms: u64, exchanged_at_ms: u64) -> bool {
    now_ms
        .checked_sub(exchanged_at_ms)
        .is_some_and(|age| age >= KEEP_MS)
}

/// Called only by the server's full retention pass after startup has finished any exchange.
/// The caller still holds the serving lock, excluding other exchanges.
pub fn sweep_exchanges(
    lock: &StateRootLock,
    deployment: &DeploymentKey,
    now_ms: u64,
    stopping: &CancellationToken,
) {
    let Some(root) = lock.path().parent() else {
        return;
    };
    if stopping.is_cancelled() {
        return;
    }
    let pointer = send_pointer::expire(root, now_ms);
    if let Err(error) = &pointer {
        tracing::warn!(target: "retention", ?error, "the restore send checkpoint could not be retired");
    }
    let kept = sweep_kept(root, now_ms, &|| stopping.is_cancelled());
    if let Err(error) = &kept {
        tracing::warn!(target: "retention", ?error, "the kept restore folders could not be swept");
    }
    if pointer.is_ok() && kept.is_ok() && !stopping.is_cancelled() {
        if let Err(error) = leaves::sweep(root, deployment, now_ms, stopping) {
            tracing::warn!(target: "retention", ?error, "the unused leave marks could not be swept");
        }
    }
}

fn sweep_kept(root: &Path, now_ms: u64, stopped: &impl Fn() -> bool) -> CheckResult<()> {
    if stopped() {
        return Ok(());
    }
    let parent = kept_return::parent(root)?;
    if !paths::real_dir(&parent)? {
        return Ok(());
    }
    let mount = Mount::for_cleanup(root, true)?;
    // A previous rmdir can be visible even when the pass stopped before its sync.
    sync_dir(&parent)?;
    let mut error = None;
    for entry in fs::read_dir(&parent)? {
        if stopped() {
            break;
        }
        let entry = entry?;
        let name = entry.file_name();
        let Some(id) = name.to_str().and_then(kept_return::exchange_id) else {
            continue;
        };
        let folder = entry.path();
        if let Err(failure) = remove_kept(root, &folder, id, now_ms, &mount, stopped) {
            error = Some(failure);
        }
    }
    error.map_or(Ok(()), Err)
}

fn remove_kept(
    root: &Path,
    folder: &Path,
    id: std::num::NonZeroU128,
    now_ms: u64,
    mount: &Mount,
    stopped: &impl Fn() -> bool,
) -> CheckResult<()> {
    mount.check(folder)?;
    match kept_return::read(root, folder, id)? {
        Some(record) if due(now_ms, record.exchanged_at_ms) => (),
        Some(_) => return Ok(()),
        None => {
            // Startup finishes the exchange before this task can run. A record-less
            // directory may be the last step of expiry; remove it only if empty.
            sync_dir(folder)?;
            return remove_empty(folder);
        }
    }
    for entry in fs::read_dir(folder)? {
        if !matches!(
            entry?.file_name().to_str(),
            Some(kept_return::ORIGINAL | kept_return::DISPLACED | kept_return::NAME | FINDER)
        ) {
            return Err(UNSAFE_PATH);
        }
    }
    for (name, _removed, _synced) in [
        (
            kept_return::ORIGINAL,
            "kept original removed",
            "kept original removal synced",
        ),
        (
            kept_return::DISPLACED,
            "kept displaced removed",
            "kept displaced removal synced",
        ),
    ] {
        if !remove_class(&folder.join(name), mount, stopped)? {
            return Ok(());
        }
        #[cfg(test)]
        super::transaction_tests::at(_removed)?;
        sync_dir(folder)?;
        #[cfg(test)]
        super::transaction_tests::at(_synced)?;
    }
    fs::remove_file(folder.join(kept_return::NAME))?;
    #[cfg(test)]
    super::transaction_tests::at("kept record removed")?;
    sync_dir(folder)?;
    #[cfg(test)]
    super::transaction_tests::at("kept record removal synced")?;
    remove_empty(folder)
}

fn remove_empty(folder: &Path) -> CheckResult<()> {
    let left = fs::read_dir(folder)?.collect::<Result<Vec<_>, _>>()?;
    if let [only] = &left[..] {
        if only.file_name() == FINDER && only.file_type()?.is_file() {
            fs::remove_file(only.path())?;
        }
    }
    match fs::remove_dir(folder) {
        Ok(()) => (),
        Err(error) if error.kind() == ErrorKind::DirectoryNotEmpty => return Ok(()),
        Err(error) => return Err(error.into()),
    }
    #[cfg(test)]
    super::transaction_tests::at("kept folder removed")?;
    sync_dir(folder.parent().ok_or(UNSAFE_PATH)?)?;
    #[cfg(test)]
    super::transaction_tests::at("kept folder removal synced")?;
    Ok(())
}

fn remove_class(class: &Path, mount: &Mount, stopped: &impl Fn() -> bool) -> CheckResult<bool> {
    if stopped() {
        return Ok(false);
    }
    if !paths::real_dir(class)? {
        return Ok(true);
    }
    mount.check(class)?;
    paths::require_same_volume(class.parent().ok_or(UNSAFE_PATH)?, class)?;
    let mut trees = Vec::new();
    let mut addresses = BTreeSet::new();
    // Enumerate all three namespaces, since interrupted deletion can leave only part of a chat.
    for kind in ["logs", "objects", "heads"] {
        let tree = class.join(kind);
        if !paths::real_dir(&tree)? {
            continue;
        }
        mount.check(&tree)?;
        paths::require_same_volume(class, &tree)?;
        for entry in fs::read_dir(&tree)? {
            if stopped() {
                return Ok(false);
            }
            let name = entry?.file_name();
            if name.to_str().is_some_and(is_address) {
                addresses.insert(name);
            }
        }
        trees.push(tree);
    }
    for addr in addresses {
        if stopped() {
            return Ok(false);
        }
        for tree in &trees {
            let chat = tree.join(&addr);
            if paths::real_dir(&chat)? {
                check_tree(class, &chat, mount)?;
                fs::remove_dir_all(&chat)?;
                sync_dir(tree)?;
            }
        }
        #[cfg(test)]
        super::transaction_tests::at("kept chat removed")?;
    }
    if stopped() {
        return Ok(false);
    }
    // Only shared setup, store metadata and empty address trees remain.
    check_tree(class, class, mount)?;
    fs::remove_dir_all(class)?;
    Ok(true)
}

fn check_tree(class: &Path, path: &Path, mount: &Mount) -> CheckResult<()> {
    let meta = fs::symlink_metadata(path)?;
    if broca_owner_only::is_reparse(&meta) || !(meta.is_dir() || meta.is_file()) {
        return Err(UNSAFE_PATH);
    }
    mount.check(path)?;
    paths::require_same_volume(class, path)?;
    if meta.is_dir() {
        for entry in fs::read_dir(path)? {
            check_tree(class, &entry?.path(), mount)?;
        }
    }
    Ok(())
}

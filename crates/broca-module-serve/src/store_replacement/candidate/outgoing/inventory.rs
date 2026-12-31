use std::collections::BTreeSet;
use std::fs;
use std::path::Path;

use broca_module::store_open::complete_marker;
use broca_session_store::backend::LocalBackend;
use broca_session_store::head;

use super::super::super::checks::{self, IncomingHeads};
use super::super::super::evidence::return_record::exact_name;
use super::super::super::{paths, CheckError, CheckResult, KeyRequirements};
use super::super::{PreparationKeys, DAMAGED};
use super::head_open_refusal;

/// Inventory every stopped chat in a required class, including unpublished head directories.
pub(in super::super) fn inventory(
    path: &Path,
    keys: &mut KeyRequirements,
) -> CheckResult<IncomingHeads> {
    inventory_with_marks(path, keys, false)
}

pub(in super::super) fn undo_inventory(
    path: &Path,
    keys: &mut KeyRequirements,
) -> CheckResult<IncomingHeads> {
    inventory_with_marks(path, keys, true)
}

fn inventory_with_marks(
    path: &Path,
    keys: &mut KeyRequirements,
    allow_marked: bool,
) -> CheckResult<IncomingHeads> {
    let mut found = checks::incoming_heads(path, keys, DAMAGED, allow_marked, |child| {
        exact_name(child)?;
        paths::require_same_volume(path, child)
    })?;
    found.published.sort_by(|a, b| a.addr.cmp(&b.addr));
    let mut references = BTreeSet::new();
    for chat in &found.published {
        if !references.insert(broca_core::agent_session_ref(&chat.bind())) {
            return Err(DAMAGED);
        }
    }
    if found
        .published
        .windows(2)
        .any(|pair| pair[0].addr == pair[1].addr)
    {
        return Err(DAMAGED);
    }
    if let Some(headless) = &mut found.headless {
        headless.sort();
        check_history(path, &found)?;
    } else {
        // Without `heads` there was never a chat here. The program marks its list of chats to
        // recover as complete whenever it starts, so that file says nothing about chats. Any
        // other file means that the heads are lost.
        check_files(path, path, |file| file == complete_marker(path))?;
    }
    Ok(found)
}

pub(in super::super) fn recheck_inventory(
    expected: &IncomingHeads,
    current: &IncomingHeads,
    changed: CheckError,
) -> CheckResult<()> {
    // File digests do not track empty directories. A change to the headless list still
    // invalidates the inventory of the class being displaced.
    if expected != current {
        return Err(changed);
    }
    Ok(())
}

fn check_history(class: &Path, heads: &IncomingHeads) -> CheckResult<()> {
    for name in ["logs", "objects"] {
        let root = class.join(name);
        if !paths::real_dir(&root)? {
            continue;
        }
        exact_name(&root)?;
        paths::require_same_volume(class, &root)?;
        for item in fs::read_dir(root)? {
            let item = item?;
            let meta = fs::symlink_metadata(item.path())?;
            if broca_owner_only::is_reparse(&meta) {
                return Err(paths::UNSAFE_PATH);
            }
            if meta.is_dir() {
                let name = item.file_name();
                let published = name.to_str().is_some_and(|name| {
                    heads
                        .published
                        .binary_search_by(|chat| chat.addr.0.as_str().cmp(name))
                        .is_ok()
                });
                check_files(class, &item.path(), |_| published)?;
            } else if !(meta.is_file() && item.file_name() == ".DS_Store") {
                return Err(DAMAGED);
            }
        }
    }
    Ok(())
}

fn check_files(class: &Path, root: &Path, accounted: impl Fn(&Path) -> bool) -> CheckResult<()> {
    let mut pending = vec![root.to_path_buf()];
    while let Some(dir) = pending.pop() {
        paths::require_same_volume(class, &dir)?;
        for item in fs::read_dir(dir)? {
            let item = item?;
            let meta = fs::symlink_metadata(item.path())?;
            if broca_owner_only::is_reparse(&meta) {
                return Err(paths::UNSAFE_PATH);
            }
            if meta.is_dir() {
                pending.push(item.path());
            } else if !meta.is_file()
                || !(item.file_name() == ".DS_Store" || accounted(&item.path()))
            {
                return Err(DAMAGED);
            }
        }
    }
    Ok(())
}

pub(in super::super) fn check_keys(
    class: &Path,
    heads: &IncomingHeads,
    keys: &PreparationKeys,
) -> CheckResult<()> {
    let backend = LocalBackend::new(class);
    for chat in &heads.published {
        if chat.key_absent {
            continue;
        }
        let bytes = checks::read_current_head(&backend, &chat.addr, DAMAGED)?;
        let (head, _) = head::open(&bytes, &keys.deployment)
            .map_err(|error| head_open_refusal(error, keys.status))?;
        if head.triple != chat.triple {
            return Err(DAMAGED);
        }
    }
    Ok(())
}

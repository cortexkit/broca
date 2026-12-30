//! The folders whose names this process has made durable.
//!
//! A new folder survives a power loss only once its parent folder is synced, and so for each
//! parent above it. Every chat opens a backend of its own, but the chats of a root share its
//! folders, and syncing one that holds a name per chat can wait long for a busy disk. So what
//! one backend made durable, no other backend syncs again.
//!
//! A folder is listed only after every sync its name needs has succeeded, so a folder that is
//! merely there, left by a process that died before those syncs, is synced like a new one. The
//! list is only a saving: a folder missing from it is synced once more. No sync, creation or
//! removal runs under its lock.

use std::collections::HashMap;
use std::fs::Metadata;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{LazyLock, Mutex, MutexGuard};
use std::time::SystemTime;

use super::sync_dir;
use crate::metrics::{step, Step};

/// How many folders are remembered. A chat has a few, so this covers the chats of a busy day;
/// past it the list starts afresh.
const MAX_FOLDERS: usize = 16 * 1024;

/// Which folder a path named when its name became durable. One created anew at the same path
/// after the first was removed, by broca or by anyone else, is another folder.
#[derive(Clone, Copy, PartialEq, Eq)]
struct FolderId {
    created: Option<SystemTime>,
    inode: (u64, u64),
}

impl FolderId {
    fn of(metadata: &Metadata) -> Self {
        #[cfg(unix)]
        let inode = {
            use std::os::unix::fs::MetadataExt;
            (metadata.dev(), metadata.ino())
        };
        #[cfg(not(unix))]
        let inode = (0, 0);
        Self {
            created: metadata.created().ok(),
            inode,
        }
    }

    fn at(path: &Path) -> Option<Self> {
        let metadata = std::fs::metadata(path).ok()?;
        metadata.is_dir().then(|| Self::of(&metadata))
    }
}

static DURABLE: LazyLock<Mutex<HashMap<PathBuf, FolderId>>> = LazyLock::new(Mutex::default);

fn durable() -> MutexGuard<'static, HashMap<PathBuf, FolderId>> {
    step(Step::FolderLock, || DURABLE.lock().unwrap())
}

/// Whether the name of folder `path`, and of each folder above it up to its store's root, is
/// known to be durable.
fn is_durable(path: &Path) -> bool {
    let known = durable().get(path).copied();
    known.is_some_and(|known| step(Step::Lookup, || FolderId::at(path)) == Some(known))
}

/// Creates each of `dirs` under the store root `root` and makes its name and those of the
/// folders above it durable. All are created before their parents are synced, so siblings share
/// a sync.
pub(super) fn create_durably(root: &Path, dirs: &[&Path]) -> io::Result<()> {
    let mut parents = Vec::new();
    let mut entries = Vec::new();
    for &dir in dirs {
        debug_assert!(dir.starts_with(root));
        if is_durable(dir) {
            continue;
        }
        let existing = step(Step::Lookup, || {
            dir.ancestors()
                .find(|path| path.as_os_str().is_empty() || path.exists())
        });
        if existing != Some(dir) {
            step(Step::Mkdir, || broca_owner_only::create_dir_all(dir))?;
            #[cfg(test)]
            crate::session::after_creation_path_io("mkdir", dir);
        }
        // Above a folder whose name is durable, every name is.
        let known = dir
            .ancestors()
            .skip(1)
            .take_while(|path| path.starts_with(root))
            .find(|path| is_durable(path));
        // Otherwise include the store root's name and any ancestors created above it.
        let stop = known.or(match (root.parent(), existing) {
            (Some(parent), Some(existing)) if parent.starts_with(existing) => Some(existing),
            (parent, _) => parent,
        });
        for parent in dir.ancestors().skip(1) {
            if !parents.contains(&parent) {
                parents.push(parent);
            }
            if Some(parent) == stop {
                break;
            }
        }
        // A folder's sync covers the names in it, not its own name. Which folder has each name is
        // read before the syncs, so one that replaces it meanwhile isn't taken for it.
        entries.extend(
            dir.ancestors()
                .take_while(|path| Some(*path) != stop && path.starts_with(root))
                .filter_map(|path| Some((path, step(Step::Lookup, || FolderId::at(path))?))),
        );
    }
    for parent in parents {
        sync_dir(parent)?;
    }
    if !entries.is_empty() {
        let mut durable = durable();
        if durable.len() + entries.len() > MAX_FOLDERS {
            durable.clear();
        }
        durable.extend(entries.into_iter().map(|(path, id)| (path.to_owned(), id)));
    }
    Ok(())
}

/// Removes folder `dir` with everything in it. Even a removal that fails may have removed some
/// of it, so nothing in it counts as durable from here on.
pub(super) fn remove(dir: &Path) -> io::Result<()> {
    durable().retain(|path, _| !path.starts_with(dir));
    step(Step::Remove, || {
        #[cfg(all(test, feature = "fs-override"))]
        BEFORE_REMOVE.with(|hook| hook.borrow().as_ref().map_or(Ok(()), |hook| hook(dir)))?;
        std::fs::remove_dir_all(dir)
    })
}

#[cfg(all(test, feature = "fs-override"))]
type RemoveHook = Box<dyn Fn(&Path) -> io::Result<()>>;

#[cfg(all(test, feature = "fs-override"))]
thread_local! {
    pub(super) static BEFORE_REMOVE: std::cell::RefCell<Option<RemoveHook>> = const { std::cell::RefCell::new(None) };
}

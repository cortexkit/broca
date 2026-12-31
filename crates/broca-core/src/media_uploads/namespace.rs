use super::{issued_id, remove_if_present};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::{LazyLock, Mutex, MutexGuard};

const ORIGIN: &str = "origin";
const TEMP: &str = "origin.tmp";
type Origin = [u8; 16];

pub(super) fn link_tag(
    root: &Path,
    id: &str,
    open: impl FnOnce(&Path) -> io::Result<File>,
) -> io::Result<Option<String>> {
    link_tag_with_origin(id, || read_origin(&root.join(ORIGIN), open))
}

/// The caller holds uploads.lock, including through directory sync. Only a verified
/// staging hit may publish a missing namespace; a miss may only confirm an existing one.
pub(super) fn send_tag(root: &Path, id: &str, publish: bool) -> io::Result<Option<String>> {
    link_tag_with_origin(id, || {
        // Different spellings of the same root share one confirmation. Resolve the
        // directory first so missing storage is not mistaken for a missing origin file.
        let root = root.canonicalize()?;
        let path = root.join(ORIGIN);
        let origin = match read_origin(&path, |path| {
            #[cfg(test)]
            test_hooks::visit(test_hooks::Point::Open)?;
            broca_owner_only::OpenOptions::new().read(true).open(path)
        })? {
            Some(origin) => origin,
            None if publish => {
                confirmed()?.remove(&root);
                publish_origin(&root, &path)?
            }
            None => return Ok(None),
        };

        // A visible origin need not have survived a directory sync. Cache only a
        // successful sync of this namespace, and don't hold the cache lock during I/O.
        let needs_sync = confirmed()?.get(&root) != Some(&origin);
        if needs_sync {
            #[cfg(test)]
            test_hooks::visit(test_hooks::Point::DirectorySync)?;
            broca_records::move_fence::sync_dir(&root)?;
            confirmed()?.insert(root, origin);
        }
        Ok(Some(origin))
    })
}

fn confirmed() -> io::Result<MutexGuard<'static, HashMap<PathBuf, Origin>>> {
    static CONFIRMED: LazyLock<Mutex<HashMap<PathBuf, Origin>>> = LazyLock::new(Mutex::default);
    CONFIRMED
        .lock()
        .map_err(|_| io::Error::other("upload namespace confirmation unavailable"))
}

fn publish_origin(root: &Path, path: &Path) -> io::Result<Origin> {
    let temp = root.join(TEMP);
    remove_if_present(&temp)?;
    let mut origin = [0; 16];
    getrandom::fill(&mut origin)
        .map_err(|_| io::Error::other("upload namespace randomness unavailable"))?;
    let mut file = broca_owner_only::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&temp)?;
    #[cfg(test)]
    test_hooks::visit(test_hooks::Point::TempCreated)?;
    file.write_all(&origin)?;
    file.sync_all()?;
    drop(file);
    fs::rename(&temp, path)?;
    #[cfg(test)]
    test_hooks::visit(test_hooks::Point::Published)?;
    Ok(origin)
}

fn read_origin(
    path: &Path,
    open: impl FnOnce(&Path) -> io::Result<File>,
) -> io::Result<Option<Origin>> {
    let meta = match fs::symlink_metadata(path) {
        Ok(meta) => meta,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    let mut origin = [0; 16];
    // Check the path itself: opening first can follow a symlink, including a dangling one.
    if !meta.is_file() || broca_owner_only::is_reparse(&meta) || meta.len() != origin.len() as u64 {
        return Err(io::Error::other("invalid upload namespace file"));
    }
    let mut file = open(path)?;
    file.read_exact(&mut origin)?;
    if file.read(&mut [0])? != 0 {
        return Err(io::Error::other("invalid upload namespace size"));
    }
    Ok(Some(origin))
}

fn link_tag_with_origin(
    id: &str,
    read: impl FnOnce() -> io::Result<Option<Origin>>,
) -> io::Result<Option<String>> {
    if !issued_id(id) {
        return Ok(None);
    }
    let Some(origin) = read()? else {
        return Ok(None);
    };
    let mut digest = Sha256::new();
    digest.update(b"broca/upload-link/v1");
    digest.update(origin);
    digest.update(id.as_bytes());
    Ok(Some(format!("{:x}", digest.finalize())))
}

#[cfg(test)]
pub(super) mod test_hooks {
    use std::cell::RefCell;
    use std::io;

    #[derive(Clone, Copy, PartialEq, Eq)]
    pub(in crate::media_uploads) enum Point {
        Open,
        TempCreated,
        Published,
        DirectorySync,
    }

    type Hook = Box<dyn FnMut(Point) -> io::Result<()>>;
    thread_local! {
        static HOOK: RefCell<Option<Hook>> = const { RefCell::new(None) };
    }

    pub(in crate::media_uploads) fn with_hook<T>(
        hook: impl FnMut(Point) -> io::Result<()> + 'static,
        run: impl FnOnce() -> T,
    ) -> T {
        struct Restore(Option<Hook>);
        impl Drop for Restore {
            fn drop(&mut self) {
                HOOK.with_borrow_mut(|slot| *slot = self.0.take());
            }
        }
        let _restore = Restore(HOOK.with_borrow_mut(|slot| slot.replace(Box::new(hook))));
        run()
    }

    pub(super) fn visit(point: Point) -> io::Result<()> {
        HOOK.with_borrow_mut(|hook| match hook {
            Some(hook) => hook(point),
            None => Ok(()),
        })
    }
}

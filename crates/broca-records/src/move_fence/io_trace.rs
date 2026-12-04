use std::{cell::RefCell, io, path::PathBuf};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Event {
    BeforeFileSync,
    BeforeDirectorySync(PathBuf),
    FileSync,
    BeforePublish(PathBuf),
    Published(PathBuf),
    DirectorySync(PathBuf),
}

/// Observe the actual handle's successful sync, rather than the caller's intent
/// to sync. Skipping a helper's sync_all call therefore produces no success event.
pub(crate) struct SyncFile<'a> {
    inner: &'a crate::fs_ops::File,
    event: Event,
}
impl<'a> SyncFile<'a> {
    pub(crate) fn new(inner: &'a crate::fs_ops::File, event: Event) -> Self {
        Self { inner, event }
    }
    pub(crate) fn sync_all(&self) -> io::Result<()> {
        match &self.event {
            Event::FileSync => observe(Event::BeforeFileSync)?,
            Event::DirectorySync(path) => observe(Event::BeforeDirectorySync(path.clone()))?,
            _ => unreachable!("only file and directory syncs wrap filesystem handles"),
        }
        self.inner.sync_all()?;
        observe(self.event.clone())
    }
}
/// Report a successful barrier only when the platform actually synced the directory.
#[cfg(any(unix, windows))]
pub(crate) fn sync_dir(path: &std::path::Path) -> io::Result<()> {
    observe(Event::BeforeDirectorySync(path.to_owned()))?;
    #[cfg(unix)]
    crate::fs_ops::sync_dir(path)?;
    #[cfg(windows)]
    if !broca_owner_only::flush_directory(path)? {
        return Ok(());
    }
    observe(Event::DirectorySync(path.to_owned()))
}
type Hook = Box<dyn FnMut(Event) -> io::Result<()>>;
thread_local! {
    static HOOK: RefCell<Option<Hook>> = RefCell::new(None);
}
pub struct Guard;
impl Drop for Guard {
    fn drop(&mut self) {
        HOOK.with(|hook| *hook.borrow_mut() = None);
    }
}
/// Install `hook` to see (and fail) this thread's storage events until the guard drops. For
/// tests that prove each sync happens and that a failed one stops the operation.
pub fn install(hook: impl FnMut(Event) -> io::Result<()> + 'static) -> Guard {
    HOOK.with(|slot| {
        assert!(slot.borrow().is_none());
        *slot.borrow_mut() = Some(Box::new(hook));
    });
    Guard
}
pub fn observe(event: Event) -> io::Result<()> {
    HOOK.with(|slot| match slot.borrow_mut().as_mut() {
        Some(hook) => hook(event),
        None => Ok(()),
    })
}

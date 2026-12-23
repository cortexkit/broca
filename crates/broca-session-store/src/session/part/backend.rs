//! The storage as a part's reader sees it: heads and objects, and nothing else.

use std::ops::Range;
use std::sync::atomic::{AtomicBool, Ordering};

use crate::backend::{BackendError, SessionAddr, SessionBackend, Version};
use crate::codec::Id128;

/// A backend that only reads. Another process may own the session and be writing it, so every
/// write, and every use of an open log, is refused here before it reaches the storage.
pub(super) struct ReadOnly<'a, B> {
    inner: &'a B,
    /// Set once an object that a stored page or record names wasn't there.
    missed: AtomicBool,
}

impl<'a, B> ReadOnly<'a, B> {
    pub(super) fn new(inner: &'a B) -> Self {
        Self {
            inner,
            missed: AtomicBool::new(false),
        }
    }

    /// Whether a read asked for an object that wasn't there. The reader asks only for names it
    /// found in the head or in an object, so either the owner replaced that object since the
    /// head was read, or it is lost.
    pub(super) fn missed(&self) -> bool {
        self.missed.load(Ordering::Relaxed)
    }

    fn found<T>(&self, read: Option<T>) -> Option<T> {
        if read.is_none() {
            self.missed.store(true, Ordering::Relaxed);
        }
        read
    }
}

fn refused<T>() -> Result<T, BackendError> {
    Err(BackendError::Corrupt("a sealed part is only read"))
}

impl<B: SessionBackend> SessionBackend for ReadOnly<'_, B> {
    fn require_features(&self, _: &[&str]) -> Result<(), BackendError> {
        refused()
    }
    async fn read_head(&self, s: &SessionAddr) -> Result<Option<(Vec<u8>, Version)>, BackendError> {
        self.inner.read_head(s).await
    }
    async fn get_object(
        &self,
        s: &SessionAddr,
        name: &str,
    ) -> Result<Option<Vec<u8>>, BackendError> {
        Ok(self.found(self.inner.get_object(s, name).await?))
    }
    async fn object_size(&self, s: &SessionAddr, name: &str) -> Result<Option<u64>, BackendError> {
        Ok(self.found(self.inner.object_size(s, name).await?))
    }
    async fn get_object_range(
        &self,
        s: &SessionAddr,
        name: &str,
        range: Range<u64>,
    ) -> Result<Option<Vec<u8>>, BackendError> {
        Ok(self.found(self.inner.get_object_range(s, name, range).await?))
    }
    async fn write_head(
        &self,
        _: &SessionAddr,
        _: &[u8],
        _: Option<Version>,
        _: Version,
    ) -> Result<Version, BackendError> {
        refused()
    }
    async fn create_log(&self, _: &SessionAddr, _: &Id128, _: Version) -> Result<(), BackendError> {
        refused()
    }
    async fn read_log(
        &self,
        _: &SessionAddr,
        _: &Id128,
        _: Range<u64>,
    ) -> Result<Vec<u8>, BackendError> {
        refused()
    }
    async fn log_end(&self, _: &SessionAddr, _: &Id128) -> Result<u64, BackendError> {
        refused()
    }
    async fn append_log(
        &self,
        _: &SessionAddr,
        _: &Id128,
        _: &[u8],
        _: u64,
        _: Version,
        _: bool,
    ) -> Result<u64, BackendError> {
        refused()
    }
    async fn truncate_log(
        &self,
        _: &SessionAddr,
        _: &Id128,
        _: u64,
        _: u64,
        _: Version,
    ) -> Result<(), BackendError> {
        refused()
    }
    async fn delete_log(&self, _: &SessionAddr, _: &Id128, _: Version) -> Result<(), BackendError> {
        refused()
    }
    async fn put_object(
        &self,
        _: &SessionAddr,
        _: &str,
        _: &[u8],
        _: Version,
    ) -> Result<(), BackendError> {
        refused()
    }
    async fn sync_objects(
        &self,
        _: &SessionAddr,
        _: &Id128,
        _: Version,
    ) -> Result<(), BackendError> {
        refused()
    }
    async fn delete_object(
        &self,
        _: &SessionAddr,
        _: &str,
        _: Version,
    ) -> Result<(), BackendError> {
        refused()
    }
    async fn delete_change(
        &self,
        _: &SessionAddr,
        _: &Id128,
        _: Version,
    ) -> Result<(), BackendError> {
        refused()
    }
    async fn delete_session(&self, _: &SessionAddr, _: Version) -> Result<(), BackendError> {
        refused()
    }
    async fn put_setup(&self, _: &str, _: &[u8]) -> Result<(), BackendError> {
        refused()
    }
    async fn get_setup(&self, _: &str) -> Result<Option<Vec<u8>>, BackendError> {
        refused()
    }
    async fn list_setup(&self) -> Result<Vec<String>, BackendError> {
        refused()
    }
}

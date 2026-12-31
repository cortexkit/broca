use std::io;
use std::ops::Range;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex};

use broca_session_store::backend::{
    BackendError, LocalBackend, SessionAddr, SessionBackend, Version,
};
use broca_session_store::codec::Id128;

#[derive(Default)]
pub(in crate::store_actor) struct IoProbe {
    pub(super) writes: AtomicUsize,
    faults: Mutex<Vec<ReadFault>>,
}

pub(super) struct ReadFault {
    name: String,
    reads: Arc<AtomicUsize>,
    succeeds: usize,
}

impl IoProbe {
    pub(super) fn fail_reads_of(&self, name: String) -> Arc<AtomicUsize> {
        self.fail_reads_after(name, 0)
    }

    pub(in crate::store_actor) fn fail_reads_after(
        &self,
        name: String,
        succeeds: usize,
    ) -> Arc<AtomicUsize> {
        let reads = Arc::new(AtomicUsize::new(0));
        self.faults.lock().unwrap().push(ReadFault {
            name,
            reads: reads.clone(),
            succeeds,
        });
        reads
    }

    pub(in crate::store_actor) fn clear_faults(&self) {
        self.faults.lock().unwrap().clear();
    }

    fn check_read(&self, name: &str) -> Result<(), BackendError> {
        if let Some(fault) = self.faults.lock().unwrap().iter().find(|f| f.name == name) {
            if fault.reads.fetch_add(1, Relaxed) >= fault.succeeds {
                return Err(
                    io::Error::other(format!("fixture object {name} is unreadable")).into(),
                );
            }
        }
        Ok(())
    }
}

/// Delegate to the local store. A fault targets a single segment or setup part, not the whole
/// index, so other indexed reads still run against the same history.
#[derive(Clone)]
pub(in crate::store_actor) struct Disk {
    inner: Arc<LocalBackend>,
    probe: Arc<IoProbe>,
}

impl Disk {
    pub(in crate::store_actor) fn new(root: &Path, probe: Arc<IoProbe>) -> Self {
        Self {
            inner: Arc::new(LocalBackend::new(root)),
            probe,
        }
    }

    fn write(&self) {
        self.probe.writes.fetch_add(1, Relaxed);
    }
}

impl SessionBackend for Disk {
    fn require_features(&self, features: &[&str]) -> Result<(), BackendError> {
        self.write();
        self.inner.require_features(features)
    }

    async fn read_head(&self, s: &SessionAddr) -> Result<Option<(Vec<u8>, Version)>, BackendError> {
        self.inner.read_head(s).await
    }

    async fn write_head(
        &self,
        s: &SessionAddr,
        head: &[u8],
        expected: Option<Version>,
        next: Version,
    ) -> Result<Version, BackendError> {
        self.write();
        self.inner.write_head(s, head, expected, next).await
    }

    async fn create_log(
        &self,
        s: &SessionAddr,
        log: &Id128,
        at: Version,
    ) -> Result<(), BackendError> {
        self.write();
        self.inner.create_log(s, log, at).await
    }

    async fn read_log(
        &self,
        s: &SessionAddr,
        log: &Id128,
        range: Range<u64>,
    ) -> Result<Vec<u8>, BackendError> {
        self.inner.read_log(s, log, range).await
    }

    async fn log_end(&self, s: &SessionAddr, log: &Id128) -> Result<u64, BackendError> {
        self.inner.log_end(s, log).await
    }

    async fn append_log(
        &self,
        s: &SessionAddr,
        log: &Id128,
        bytes: &[u8],
        expected_end: u64,
        at: Version,
        barrier: bool,
    ) -> Result<u64, BackendError> {
        self.write();
        self.inner
            .append_log(s, log, bytes, expected_end, at, barrier)
            .await
    }

    async fn truncate_log(
        &self,
        s: &SessionAddr,
        log: &Id128,
        to: u64,
        expected_end: u64,
        at: Version,
    ) -> Result<(), BackendError> {
        self.write();
        self.inner.truncate_log(s, log, to, expected_end, at).await
    }

    async fn delete_log(
        &self,
        s: &SessionAddr,
        log: &Id128,
        at: Version,
    ) -> Result<(), BackendError> {
        self.write();
        self.inner.delete_log(s, log, at).await
    }

    async fn put_object(
        &self,
        s: &SessionAddr,
        name: &str,
        bytes: &[u8],
        at: Version,
    ) -> Result<(), BackendError> {
        self.write();
        self.inner.put_object(s, name, bytes, at).await
    }

    async fn sync_objects(
        &self,
        s: &SessionAddr,
        change: &Id128,
        at: Version,
    ) -> Result<(), BackendError> {
        self.write();
        self.inner.sync_objects(s, change, at).await
    }

    async fn get_object(
        &self,
        s: &SessionAddr,
        name: &str,
    ) -> Result<Option<Vec<u8>>, BackendError> {
        self.probe.check_read(name)?;
        self.inner.get_object(s, name).await
    }

    async fn object_size(&self, s: &SessionAddr, name: &str) -> Result<Option<u64>, BackendError> {
        self.probe.check_read(name)?;
        self.inner.object_size(s, name).await
    }

    async fn get_object_range(
        &self,
        s: &SessionAddr,
        name: &str,
        range: Range<u64>,
    ) -> Result<Option<Vec<u8>>, BackendError> {
        self.probe.check_read(name)?;
        self.inner.get_object_range(s, name, range).await
    }

    async fn delete_object(
        &self,
        s: &SessionAddr,
        name: &str,
        at: Version,
    ) -> Result<(), BackendError> {
        self.write();
        self.inner.delete_object(s, name, at).await
    }

    async fn delete_change(
        &self,
        s: &SessionAddr,
        change: &Id128,
        at: Version,
    ) -> Result<(), BackendError> {
        self.write();
        self.inner.delete_change(s, change, at).await
    }

    async fn delete_session(&self, s: &SessionAddr, at: Version) -> Result<(), BackendError> {
        self.write();
        self.inner.delete_session(s, at).await
    }

    async fn put_setup(&self, name: &str, bytes: &[u8]) -> Result<(), BackendError> {
        self.write();
        self.inner.put_setup(name, bytes).await
    }

    async fn get_setup(&self, name: &str) -> Result<Option<Vec<u8>>, BackendError> {
        self.probe.check_read(name)?;
        self.inner.get_setup(name).await
    }

    async fn list_setup(&self) -> Result<Vec<String>, BackendError> {
        self.inner.list_setup().await
    }
}

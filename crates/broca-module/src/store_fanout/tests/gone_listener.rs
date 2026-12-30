//! What a catch-up reads once its listener is gone.

use std::ops::Range;
use std::sync::Mutex;

use broca_session_store::backend::{BackendError, Version};
use broca_session_store::codec::Id128;

use super::*;

/// A session's storage whose log the listener stops waiting for: it goes away during log read
/// number `leaves_at`, counted from 1, or is gone from the start with 0.
struct Listened<'a> {
    inner: &'a MemoryBackend,
    listener: Mutex<Option<mpsc::Receiver<CatchUp>>>,
    leaves_at: usize,
    log_reads: Mutex<usize>,
}

impl SessionBackend for Listened<'_> {
    async fn read_head(&self, s: &SessionAddr) -> Result<Option<(Vec<u8>, Version)>, BackendError> {
        self.inner.read_head(s).await
    }
    async fn write_head(
        &self,
        _: &SessionAddr,
        _: &[u8],
        _: Option<Version>,
        _: Version,
    ) -> Result<Version, BackendError> {
        unreachable!("a catch-up only reads")
    }
    async fn create_log(&self, _: &SessionAddr, _: &Id128, _: Version) -> Result<(), BackendError> {
        unreachable!("a catch-up only reads")
    }
    async fn read_log(
        &self,
        s: &SessionAddr,
        log: &Id128,
        range: Range<u64>,
    ) -> Result<Vec<u8>, BackendError> {
        let bytes = self.inner.read_log(s, log, range).await;
        let mut reads = self.log_reads.lock().unwrap();
        *reads += 1;
        if *reads == self.leaves_at {
            self.listener.lock().unwrap().take();
        }
        bytes
    }
    async fn log_end(&self, s: &SessionAddr, log: &Id128) -> Result<u64, BackendError> {
        self.inner.log_end(s, log).await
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
        unreachable!("a catch-up only reads")
    }
    async fn truncate_log(
        &self,
        _: &SessionAddr,
        _: &Id128,
        _: u64,
        _: u64,
        _: Version,
    ) -> Result<(), BackendError> {
        unreachable!("a catch-up only reads")
    }
    async fn delete_log(&self, _: &SessionAddr, _: &Id128, _: Version) -> Result<(), BackendError> {
        unreachable!("a catch-up only reads")
    }
    async fn put_object(
        &self,
        _: &SessionAddr,
        _: &str,
        _: &[u8],
        _: Version,
    ) -> Result<(), BackendError> {
        unreachable!("a catch-up only reads")
    }
    async fn sync_objects(
        &self,
        _: &SessionAddr,
        _: &Id128,
        _: Version,
    ) -> Result<(), BackendError> {
        unreachable!("a catch-up only reads")
    }
    async fn get_object(
        &self,
        s: &SessionAddr,
        name: &str,
    ) -> Result<Option<Vec<u8>>, BackendError> {
        self.inner.get_object(s, name).await
    }
    async fn delete_object(
        &self,
        _: &SessionAddr,
        _: &str,
        _: Version,
    ) -> Result<(), BackendError> {
        unreachable!("a catch-up only reads")
    }
    async fn delete_change(
        &self,
        _: &SessionAddr,
        _: &Id128,
        _: Version,
    ) -> Result<(), BackendError> {
        unreachable!("a catch-up only reads")
    }
    async fn delete_session(&self, _: &SessionAddr, _: Version) -> Result<(), BackendError> {
        unreachable!("a catch-up only reads")
    }
    async fn put_setup(&self, _: &str, _: &[u8]) -> Result<(), BackendError> {
        unreachable!("a catch-up only reads")
    }
    async fn get_setup(&self, name: &str) -> Result<Option<Vec<u8>>, BackendError> {
        self.inner.get_setup(name).await
    }
    async fn list_setup(&self) -> Result<Vec<String>, BackendError> {
        self.inner.list_setup().await
    }
}

/// A listener that resumes near the end of a long log gets nothing from the chunks before its
/// cursor, so no failed delivery tells the catch-up that it left. The catch-up still reads
/// nothing more: neither the log at all when the listener was gone before, nor another chunk.
#[tokio::test]
async fn a_catch_up_stops_reading_when_its_listener_is_gone() {
    let mut session = session().await;
    // One record per append: a chunk reads the batches that hold it, so each reads its own.
    for step in 1..=8 * CATCH_UP_CHUNK {
        session.append(&[step_start(step)], true).await.unwrap();
    }
    let head = session.next_seq() - 1;
    let identity = CursorIdentity::of(&session);
    let runtime = tokio::runtime::Handle::current();
    // The first read learns where the log's records lie, and each chunk is one more.
    for leaves_at in 0..3 {
        let (tx, rx) = mpsc::channel(1);
        let backend = Listened {
            inner: session.backend(),
            listener: Mutex::new((leaves_at > 0).then_some(rx)),
            leaves_at,
            log_reads: Mutex::default(),
        };
        let reader = session.stored_records(&backend);
        std::thread::scope(|scope| {
            scope.spawn(|| {
                catch_up(
                    &runtime,
                    &reader,
                    head,
                    head,
                    AttachFrom::Cursor(FromCursor::After(Cursor::new(head, 0))),
                    &identity,
                    Default::default(),
                    &tx,
                );
            });
        });
        assert_eq!(*backend.log_reads.lock().unwrap(), leaves_at);
    }
}

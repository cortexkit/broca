//! Backends: where a session's bytes live.
//!
//! A backend stores opaque bytes: a session's head, which it updates only by compare-and-swap,
//! and its logs, which it only appends to. Records, folds and encryption all live above it, so the
//! same session layer runs on local files, in memory for tests, and later on Cloudflare.
//!
//! Every mutation of a log names the head version its writer last committed, and the backend
//! refuses it once the head has moved: a writer another writer replaced can't append to a log it
//! no longer owns. An append also names the log end it expects, so it never lands on top of bytes
//! it hasn't seen. A writer refused either way stops and reloads; it never retries blindly.
//!
//! Besides the head and logs, a session has immutable objects: sealed segments and directory
//! pages. Each belongs to the change that wrote it, and its name starts with that change's id
//! (`<change id>/<name>`), so a change that never committed is undone by deleting its prefix.
//! Storage shared across sessions is the setup store: the parts runs are started with (tool
//! definitions, system text, plans), stored once each per deployment and never deleted (see
//! `setup`). It isn't fenced: a part is named by its content, so two writers storing the same
//! name store the same bytes.

use std::collections::HashMap;
use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, MutexGuard};

use broca_owner_only::OpenOptions;

use crate::codec::{hex, Id128};
use crate::metrics::{step, Step};

/// A head version: it only grows, and it is the compare-and-swap version and the fencing token.
pub type Version = u64;

/// A session's storage address: the hash of its (project root, harness, session) triple.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct SessionAddr(pub String);

#[derive(Debug)]
pub enum BackendError {
    /// The head moved since the version the caller named, or a log doesn't end where the caller
    /// expected: another writer acted. The caller stops and reloads.
    Fenced,
    /// The named log doesn't exist.
    NoSuchLog,
    Io(io::Error),
    /// Stored bytes this backend didn't write.
    Corrupt(&'static str),
}

impl BackendError {
    pub(crate) fn restore_key_absent(&self) -> bool {
        matches!(self, Self::Corrupt(RESTORE_KEY_ABSENT_ERROR))
    }
}

impl From<io::Error> for BackendError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

#[allow(async_fn_in_trait)]
pub trait SessionBackend {
    /// Durably admit reader features before publishing any record or head that requires them.
    fn require_features(&self, features: &[&str]) -> Result<(), BackendError> {
        if features.is_empty() {
            Ok(())
        } else {
            Err(BackendError::Corrupt("backend has no feature floor"))
        }
    }
    /// The stored head and its version, or `None` when the session has no head.
    async fn read_head(&self, s: &SessionAddr) -> Result<Option<(Vec<u8>, Version)>, BackendError>;
    /// Stores `head` as version `next` if the stored head is still at `expected` (`None`: there
    /// is no head yet), and returns `next`. Durable on return.
    async fn write_head(
        &self,
        s: &SessionAddr,
        head: &[u8],
        expected: Option<Version>,
        next: Version,
    ) -> Result<Version, BackendError>;
    /// Creates `log` empty, or empties it if a crashed creation left it behind. This does not
    /// sync the empty file. The caller must sync the first append before publishing the log.
    async fn create_log(
        &self,
        s: &SessionAddr,
        log: &Id128,
        at: Version,
    ) -> Result<(), BackendError>;
    async fn read_log(
        &self,
        s: &SessionAddr,
        log: &Id128,
        range: Range<u64>,
    ) -> Result<Vec<u8>, BackendError>;
    async fn log_end(&self, s: &SessionAddr, log: &Id128) -> Result<u64, BackendError>;
    /// Appends `bytes` to `log`, which must end at `expected_end`, and returns the new end. With
    /// `barrier`, everything in the log is durable on return.
    async fn append_log(
        &self,
        s: &SessionAddr,
        log: &Id128,
        bytes: &[u8],
        expected_end: u64,
        at: Version,
        barrier: bool,
    ) -> Result<u64, BackendError>;
    /// Cuts `log`, which must end at `expected_end`, back to `to`. Only a writer opening a log
    /// with a torn tail does this. Durable on return.
    async fn truncate_log(
        &self,
        s: &SessionAddr,
        log: &Id128,
        to: u64,
        expected_end: u64,
        at: Version,
    ) -> Result<(), BackendError>;
    /// Deletes `log`, if it exists. Durable on return.
    async fn delete_log(
        &self,
        s: &SessionAddr,
        log: &Id128,
        at: Version,
    ) -> Result<(), BackendError>;
    /// Stores object `name`, whose first component is the id of the change writing it. Its data
    /// is durable on return; the name is durable after [`sync_objects`](Self::sync_objects) for
    /// that change. An object of that name already there is a crashed attempt's leftover, and is
    /// replaced.
    async fn put_object(
        &self,
        s: &SessionAddr,
        name: &str,
        bytes: &[u8],
        at: Version,
    ) -> Result<(), BackendError>;
    /// Makes the names of every object `change` stored durable.
    async fn sync_objects(
        &self,
        s: &SessionAddr,
        change: &Id128,
        at: Version,
    ) -> Result<(), BackendError>;
    async fn get_object(
        &self,
        s: &SessionAddr,
        name: &str,
    ) -> Result<Option<Vec<u8>>, BackendError>;
    /// The size of object `name` in bytes, or `None` when there is no such object. The default
    /// fetches the object; a backend that can tell its size without reading it does.
    async fn object_size(&self, s: &SessionAddr, name: &str) -> Result<Option<u64>, BackendError> {
        Ok(self
            .get_object(s, name)
            .await?
            .map(|bytes| bytes.len() as u64))
    }
    /// Bytes `range` of object `name`, or `None` when there is no such object. A range that
    /// runs past the object's end is an error. A sealed segment is read this way a block at a
    /// time, so reading one message never fetches the whole segment. The default fetches the
    /// whole object and keeps the range; a backend that can read a range reads only it.
    async fn get_object_range(
        &self,
        s: &SessionAddr,
        name: &str,
        range: Range<u64>,
    ) -> Result<Option<Vec<u8>>, BackendError> {
        let Some(bytes) = self.get_object(s, name).await? else {
            return Ok(None);
        };
        let span = usize::try_from(range.start)
            .ok()
            .zip(usize::try_from(range.end).ok())
            .filter(|(start, end)| start <= end && *end <= bytes.len());
        match span {
            Some((start, end)) => Ok(Some(bytes[start..end].to_vec())),
            None => Err(BackendError::Io(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                format!("range {range:?} runs past object {name}"),
            ))),
        }
    }
    /// Deletes object `name`, if it exists.
    async fn delete_object(
        &self,
        s: &SessionAddr,
        name: &str,
        at: Version,
    ) -> Result<(), BackendError>;
    /// Deletes every object `change` stored. Durable on return.
    async fn delete_change(
        &self,
        s: &SessionAddr,
        change: &Id128,
        at: Version,
    ) -> Result<(), BackendError>;
    /// Deletes the session `s` whole, if the stored head is still at `at`: its head first, so
    /// from then on the session reads as one that never existed, then its logs and objects.
    /// Durable on return. A crash part way leaves the session absent; a backend that can leave
    /// some of its logs and objects behind marks them so they are found and removed later.
    async fn delete_session(&self, s: &SessionAddr, at: Version) -> Result<(), BackendError>;
    /// Stores setup part `name`, unless a part of that name is already stored: names are derived
    /// from content, so the stored part already holds these bytes. Durable on return, name
    /// included.
    async fn put_setup(&self, name: &str, bytes: &[u8]) -> Result<(), BackendError>;
    async fn get_setup(&self, name: &str) -> Result<Option<Vec<u8>>, BackendError>;
    /// The names of every setup part stored, in both cipher modes' name spaces, in no particular
    /// order. A part being written is not listed until it is complete.
    async fn list_setup(&self) -> Result<Vec<String>, BackendError>;
}

/// A borrowed backend is a backend, so a session can borrow one for a short task (a test, a
/// converter pass) or own a handle for its whole life (a session actor).
impl<T: SessionBackend + ?Sized> SessionBackend for &T {
    fn require_features(&self, features: &[&str]) -> Result<(), BackendError> {
        (**self).require_features(features)
    }
    async fn read_head(&self, s: &SessionAddr) -> Result<Option<(Vec<u8>, Version)>, BackendError> {
        (**self).read_head(s).await
    }
    async fn write_head(
        &self,
        s: &SessionAddr,
        head: &[u8],
        expected: Option<Version>,
        next: Version,
    ) -> Result<Version, BackendError> {
        (**self).write_head(s, head, expected, next).await
    }
    async fn create_log(
        &self,
        s: &SessionAddr,
        log: &Id128,
        at: Version,
    ) -> Result<(), BackendError> {
        (**self).create_log(s, log, at).await
    }
    async fn read_log(
        &self,
        s: &SessionAddr,
        log: &Id128,
        range: Range<u64>,
    ) -> Result<Vec<u8>, BackendError> {
        (**self).read_log(s, log, range).await
    }
    async fn log_end(&self, s: &SessionAddr, log: &Id128) -> Result<u64, BackendError> {
        (**self).log_end(s, log).await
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
        (**self)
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
        (**self).truncate_log(s, log, to, expected_end, at).await
    }
    async fn delete_log(
        &self,
        s: &SessionAddr,
        log: &Id128,
        at: Version,
    ) -> Result<(), BackendError> {
        (**self).delete_log(s, log, at).await
    }
    async fn put_object(
        &self,
        s: &SessionAddr,
        name: &str,
        bytes: &[u8],
        at: Version,
    ) -> Result<(), BackendError> {
        (**self).put_object(s, name, bytes, at).await
    }
    async fn sync_objects(
        &self,
        s: &SessionAddr,
        change: &Id128,
        at: Version,
    ) -> Result<(), BackendError> {
        (**self).sync_objects(s, change, at).await
    }
    async fn get_object(
        &self,
        s: &SessionAddr,
        name: &str,
    ) -> Result<Option<Vec<u8>>, BackendError> {
        (**self).get_object(s, name).await
    }
    async fn get_object_range(
        &self,
        s: &SessionAddr,
        name: &str,
        range: Range<u64>,
    ) -> Result<Option<Vec<u8>>, BackendError> {
        (**self).get_object_range(s, name, range).await
    }
    async fn object_size(&self, s: &SessionAddr, name: &str) -> Result<Option<u64>, BackendError> {
        (**self).object_size(s, name).await
    }
    async fn delete_object(
        &self,
        s: &SessionAddr,
        name: &str,
        at: Version,
    ) -> Result<(), BackendError> {
        (**self).delete_object(s, name, at).await
    }
    async fn delete_change(
        &self,
        s: &SessionAddr,
        change: &Id128,
        at: Version,
    ) -> Result<(), BackendError> {
        (**self).delete_change(s, change, at).await
    }
    async fn delete_session(&self, s: &SessionAddr, at: Version) -> Result<(), BackendError> {
        (**self).delete_session(s, at).await
    }
    async fn put_setup(&self, name: &str, bytes: &[u8]) -> Result<(), BackendError> {
        (**self).put_setup(name, bytes).await
    }
    async fn get_setup(&self, name: &str) -> Result<Option<Vec<u8>>, BackendError> {
        (**self).get_setup(name).await
    }
    async fn list_setup(&self) -> Result<Vec<String>, BackendError> {
        (**self).list_setup().await
    }
}

/// The change id an object's name starts with.
pub fn object_change(name: &str) -> &str {
    name.split('/').next().unwrap_or_default()
}

/// A backend in memory, for tests.
#[derive(Default)]
pub struct MemoryBackend {
    sessions: Mutex<HashMap<SessionAddr, MemorySession>>,
    setup: Mutex<HashMap<String, Vec<u8>>>,
    /// Mutations left before the backend "crashes": every mutation after that fails. Tests only.
    crash_after: Mutex<Option<usize>>,
    /// Mutations left before exactly one of them fails. Tests only.
    fail_at: Mutex<Option<usize>>,
    /// The next head write lands, and its caller gets an error. Tests only.
    head_reply_lost: std::sync::atomic::AtomicBool,
    /// Requiring any reader feature fails. Tests only.
    features_refused: std::sync::atomic::AtomicBool,
    /// How many objects were fetched (`get_object`, or a range by `get_object_range`), found or
    /// not. Tests only.
    object_reads: std::sync::atomic::AtomicUsize,
    object_read_trace: Mutex<Option<Vec<ObjectRead>>>,
    #[cfg(test)]
    object_range_fault: Mutex<Option<(String, Range<u64>, ObjectRangeFault)>>,
    /// How many object bytes those fetches returned. Tests only.
    object_bytes_read: std::sync::atomic::AtomicUsize,
    /// How many log reads (`read_log`) were served, but for those of only a log's checkpoint
    /// frame. Tests only.
    log_reads: std::sync::atomic::AtomicUsize,
    /// How many log reads read only a log's checkpoint frame (see
    /// [`crate::log::reads_checkpoint_frame_only`]). Tests only.
    checkpoint_frame_reads: std::sync::atomic::AtomicUsize,
    /// How many log bytes the log reads so far returned, checkpoint frames included. Tests only.
    log_bytes_read: std::sync::atomic::AtomicUsize,
}

/// An object fetch by the memory backend, whole or by byte range.
pub struct ObjectRead {
    pub name: String,
    pub range: Option<Range<u64>>,
}

#[cfg(test)]
pub(crate) enum ObjectRangeFault {
    Failed,
    Pending,
}

#[derive(Default, Clone)]
struct MemorySession {
    head: Option<(Vec<u8>, Version)>,
    logs: HashMap<Id128, Vec<u8>>,
    /// Each log's length at its last barrier: what [`MemoryBackend::power_loss`] keeps, as the
    /// file backend's sync makes only that much survive. An empty draft has no synced bytes;
    /// truncating an already committed log is synced by the file backend.
    synced: HashMap<Id128, usize>,
    objects: std::collections::BTreeMap<String, Vec<u8>>,
}

impl MemorySession {
    fn fence(&self, at: Version) -> Result<(), BackendError> {
        match &self.head {
            Some((_, version)) if *version == at => Ok(()),
            _ => Err(BackendError::Fenced),
        }
    }
}

impl MemoryBackend {
    /// A copy of everything the backend holds now, as a crash at this moment would leave it:
    /// a test reopens a session from it. Its read counters and failure settings start fresh.
    /// Tests only.
    pub fn snapshot(&self) -> MemoryBackend {
        MemoryBackend {
            sessions: Mutex::new(self.sessions.lock().unwrap().clone()),
            setup: Mutex::new(self.setup.lock().unwrap().clone()),
            ..Default::default()
        }
    }

    /// A copy of the backend as a power loss at this moment would leave it: like [`Self::snapshot`],
    /// but each log keeps only what its last barrier synced. Tests only.
    pub fn power_loss(&self) -> MemoryBackend {
        let mut sessions = self.sessions.lock().unwrap().clone();
        for session in sessions.values_mut() {
            for (log, bytes) in &mut session.logs {
                bytes.truncate(session.synced.get(log).copied().unwrap_or(0));
            }
        }
        MemoryBackend {
            sessions: Mutex::new(sessions),
            setup: Mutex::new(self.setup.lock().unwrap().clone()),
            ..Default::default()
        }
    }

    /// Makes the backend fail every mutation after the next `mutations`, as if the process died
    /// there: what landed before stays, nothing after lands. `None` revives it. Tests only.
    pub fn crash_after(&self, mutations: Option<usize>) {
        *self.crash_after.lock().unwrap() = mutations;
    }

    /// Makes the backend fail exactly one mutation, the one after the next `mutations`, and no
    /// other. Tests only.
    pub fn fail_once(&self, mutations: usize) {
        *self.fail_at.lock().unwrap() = Some(mutations);
    }

    /// Makes the next head write land but answer with an error, as when its reply is lost. Tests
    /// only.
    pub fn lose_head_reply(&self) {
        self.head_reply_lost
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }

    /// Makes the backend refuse, or accept again, to name the reader features a record needs.
    /// Tests only.
    pub fn refuse_features(&self, refuse: bool) {
        self.features_refused
            .store(refuse, std::sync::atomic::Ordering::Relaxed);
    }

    fn mutate(&self) -> Result<(), BackendError> {
        let mut once = self.fail_at.lock().unwrap();
        match once.as_mut() {
            Some(0) => {
                *once = None;
                return Err(BackendError::Io(io::Error::other("failed once")));
            }
            Some(n) => *n -= 1,
            None => {}
        }
        drop(once);
        let mut left = self.crash_after.lock().unwrap();
        match left.as_mut() {
            Some(0) => Err(BackendError::Io(io::Error::other("crashed"))),
            Some(n) => {
                *n -= 1;
                Ok(())
            }
            None => Ok(()),
        }
    }

    /// How many objects have been fetched from this backend so far, found or not. Tests only.
    pub fn object_reads(&self) -> usize {
        self.object_reads.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Begin recording which objects and byte ranges are fetched.
    pub fn trace_object_reads(&self) {
        *self.object_read_trace.lock().unwrap() = Some(Vec::new());
    }

    /// End the trace and return the recorded fetches.
    pub fn take_object_read_trace(&self) -> Vec<ObjectRead> {
        self.object_read_trace.lock().unwrap().take().unwrap()
    }

    fn note_object_read(&self, name: &str, range: Option<Range<u64>>) {
        self.object_reads
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if let Some(trace) = self.object_read_trace.lock().unwrap().as_mut() {
            trace.push(ObjectRead {
                name: name.into(),
                range,
            });
        }
    }

    #[cfg(test)]
    pub(crate) fn fault_object_range_once(
        &self,
        name: &str,
        range: Range<u64>,
        fault: ObjectRangeFault,
    ) {
        *self.object_range_fault.lock().unwrap() = Some((name.into(), range, fault));
    }

    #[cfg(test)]
    fn take_object_range_fault(&self, name: &str, range: &Range<u64>) -> Option<ObjectRangeFault> {
        let mut fault = self.object_range_fault.lock().unwrap();
        if fault
            .as_ref()
            .is_some_and(|(object, expected, _)| object == name && expected == range)
        {
            return fault.take().map(|(_, _, fault)| fault);
        }
        None
    }

    /// How many object bytes the fetches so far returned. Tests only.
    pub fn object_bytes_read(&self) -> usize {
        self.object_bytes_read
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// How many log reads this backend has served so far, but for those of only a log's
    /// checkpoint frame. Tests only.
    pub fn log_reads(&self) -> usize {
        self.log_reads.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// How many log bytes the log reads so far returned, checkpoint frames included. Tests only.
    pub fn log_bytes_read(&self) -> usize {
        self.log_bytes_read
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// How many log reads this backend has served so far that read only a log's checkpoint
    /// frame. Tests only.
    pub fn checkpoint_frame_reads(&self) -> usize {
        self.checkpoint_frame_reads
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Every object name stored for `s`. Tests only.
    pub fn object_names(&self, s: &SessionAddr) -> Vec<String> {
        let sessions = self.sessions.lock().unwrap();
        sessions
            .get(s)
            .map(|session| session.objects.keys().cloned().collect())
            .unwrap_or_default()
    }

    /// Every log stored for `s`. Tests only.
    pub fn log_names(&self, s: &SessionAddr) -> Vec<Id128> {
        let sessions = self.sessions.lock().unwrap();
        sessions
            .get(s)
            .map(|session| session.logs.keys().copied().collect())
            .unwrap_or_default()
    }

    /// Replaces a stored setup part's bytes, as damage would leave them. Tests only.
    pub fn set_setup(&self, name: &str, bytes: Vec<u8>) {
        self.setup.lock().unwrap().insert(name.into(), bytes);
    }

    /// Every setup part name stored. Tests only.
    pub fn setup_names(&self) -> Vec<String> {
        self.setup.lock().unwrap().keys().cloned().collect()
    }

    /// Replaces an object's bytes, as damage would leave them. Tests only.
    pub fn set_object(&self, s: &SessionAddr, name: &str, bytes: Vec<u8>) {
        let mut sessions = self.sessions.lock().unwrap();
        sessions
            .entry(s.clone())
            .or_default()
            .objects
            .insert(name.to_owned(), bytes);
    }

    /// Replaces a log's bytes, as a crash or damage would leave them. Tests only.
    pub fn set_log(&self, s: &SessionAddr, log: &Id128, bytes: Vec<u8>) {
        let mut sessions = self.sessions.lock().unwrap();
        let session = sessions.entry(s.clone()).or_default();
        session.synced.insert(*log, bytes.len());
        session.logs.insert(*log, bytes);
    }
}

impl SessionBackend for MemoryBackend {
    fn require_features(&self, _features: &[&str]) -> Result<(), BackendError> {
        if self
            .features_refused
            .load(std::sync::atomic::Ordering::Relaxed)
        {
            return Err(BackendError::Io(io::Error::other("features refused")));
        }
        Ok(())
    }
    async fn read_head(&self, s: &SessionAddr) -> Result<Option<(Vec<u8>, Version)>, BackendError> {
        let sessions = self.sessions.lock().unwrap();
        Ok(sessions.get(s).and_then(|session| session.head.clone()))
    }

    async fn write_head(
        &self,
        s: &SessionAddr,
        head: &[u8],
        expected: Option<Version>,
        next: Version,
    ) -> Result<Version, BackendError> {
        self.mutate()?;
        let mut sessions = self.sessions.lock().unwrap();
        let session = sessions.entry(s.clone()).or_default();
        let current = session.head.as_ref().map(|(_, version)| *version);
        if current != expected || expected.is_some_and(|expected| next <= expected) {
            return Err(BackendError::Fenced);
        }
        session.head = Some((head.to_vec(), next));
        if self
            .head_reply_lost
            .swap(false, std::sync::atomic::Ordering::Relaxed)
        {
            return Err(BackendError::Io(io::Error::other("the reply was lost")));
        }
        Ok(next)
    }

    async fn create_log(
        &self,
        s: &SessionAddr,
        log: &Id128,
        at: Version,
    ) -> Result<(), BackendError> {
        self.mutate()?;
        let mut sessions = self.sessions.lock().unwrap();
        let session = sessions.entry(s.clone()).or_default();
        session.fence(at)?;
        session.logs.insert(*log, Vec::new());
        session.synced.insert(*log, 0);
        Ok(())
    }

    async fn read_log(
        &self,
        s: &SessionAddr,
        log: &Id128,
        range: Range<u64>,
    ) -> Result<Vec<u8>, BackendError> {
        let sessions = self.sessions.lock().unwrap();
        let log = sessions.get(s).and_then(|session| session.logs.get(log));
        let read = log.ok_or(BackendError::NoSuchLog).and_then(|bytes| {
            bytes
                .get(range.start as usize..range.end as usize)
                .map(<[u8]>::to_vec)
                .ok_or(BackendError::Corrupt("range past the log's end"))
        });
        let checkpoint_frame = match (&read, log) {
            (Ok(read), Some(log)) => {
                crate::log::reads_checkpoint_frame_only(range.start, read, log.len() as u64)
            }
            _ => false,
        };
        let counter = if checkpoint_frame {
            &self.checkpoint_frame_reads
        } else {
            &self.log_reads
        };
        counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if let Ok(read) = &read {
            self.log_bytes_read
                .fetch_add(read.len(), std::sync::atomic::Ordering::Relaxed);
        }
        read
    }

    async fn log_end(&self, s: &SessionAddr, log: &Id128) -> Result<u64, BackendError> {
        let sessions = self.sessions.lock().unwrap();
        sessions
            .get(s)
            .and_then(|session| session.logs.get(log))
            .map(|bytes| bytes.len() as u64)
            .ok_or(BackendError::NoSuchLog)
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
        self.mutate()?;
        let mut sessions = self.sessions.lock().unwrap();
        let session = sessions.get_mut(s).ok_or(BackendError::NoSuchLog)?;
        session.fence(at)?;
        let stored = session.logs.get_mut(log).ok_or(BackendError::NoSuchLog)?;
        if stored.len() as u64 != expected_end {
            return Err(BackendError::Fenced);
        }
        stored.extend_from_slice(bytes);
        let end = stored.len();
        if barrier {
            session.synced.insert(*log, end);
        }
        Ok(end as u64)
    }

    async fn truncate_log(
        &self,
        s: &SessionAddr,
        log: &Id128,
        to: u64,
        expected_end: u64,
        at: Version,
    ) -> Result<(), BackendError> {
        self.mutate()?;
        let mut sessions = self.sessions.lock().unwrap();
        let session = sessions.get_mut(s).ok_or(BackendError::NoSuchLog)?;
        session.fence(at)?;
        let stored = session.logs.get_mut(log).ok_or(BackendError::NoSuchLog)?;
        if stored.len() as u64 != expected_end || to > expected_end {
            return Err(BackendError::Fenced);
        }
        stored.truncate(to as usize);
        session.synced.insert(*log, to as usize);
        Ok(())
    }

    async fn delete_log(
        &self,
        s: &SessionAddr,
        log: &Id128,
        at: Version,
    ) -> Result<(), BackendError> {
        self.mutate()?;
        let mut sessions = self.sessions.lock().unwrap();
        let session = sessions.get_mut(s).ok_or(BackendError::NoSuchLog)?;
        session.fence(at)?;
        session.logs.remove(log);
        Ok(())
    }

    async fn put_object(
        &self,
        s: &SessionAddr,
        name: &str,
        bytes: &[u8],
        at: Version,
    ) -> Result<(), BackendError> {
        self.mutate()?;
        let mut sessions = self.sessions.lock().unwrap();
        let session = sessions.get_mut(s).ok_or(BackendError::Fenced)?;
        session.fence(at)?;
        session.objects.insert(name.to_owned(), bytes.to_vec());
        Ok(())
    }

    async fn sync_objects(
        &self,
        _s: &SessionAddr,
        _change: &Id128,
        _at: Version,
    ) -> Result<(), BackendError> {
        self.mutate()
    }

    async fn get_object(
        &self,
        s: &SessionAddr,
        name: &str,
    ) -> Result<Option<Vec<u8>>, BackendError> {
        self.note_object_read(name, None);
        let sessions = self.sessions.lock().unwrap();
        let bytes = sessions
            .get(s)
            .and_then(|session| session.objects.get(name).cloned());
        self.object_bytes_read.fetch_add(
            bytes.as_ref().map_or(0, Vec::len),
            std::sync::atomic::Ordering::Relaxed,
        );
        Ok(bytes)
    }

    async fn object_size(&self, s: &SessionAddr, name: &str) -> Result<Option<u64>, BackendError> {
        let sessions = self.sessions.lock().unwrap();
        Ok(sessions
            .get(s)
            .and_then(|session| session.objects.get(name))
            .map(|bytes| bytes.len() as u64))
    }

    async fn get_object_range(
        &self,
        s: &SessionAddr,
        name: &str,
        range: Range<u64>,
    ) -> Result<Option<Vec<u8>>, BackendError> {
        self.note_object_read(name, Some(range.clone()));
        #[cfg(test)]
        match self.take_object_range_fault(name, &range) {
            Some(ObjectRangeFault::Failed) => {
                return Err(BackendError::Io(io::Error::other("object range fault")))
            }
            Some(ObjectRangeFault::Pending) => return std::future::pending().await,
            None => {}
        }
        let sessions = self.sessions.lock().unwrap();
        let Some(bytes) = sessions
            .get(s)
            .and_then(|session| session.objects.get(name))
        else {
            return Ok(None);
        };
        let span = usize::try_from(range.start)
            .ok()
            .zip(usize::try_from(range.end).ok())
            .filter(|(start, end)| start <= end && *end <= bytes.len());
        let Some((start, end)) = span else {
            return Err(BackendError::Io(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                format!("range {range:?} runs past object {name}"),
            )));
        };
        self.object_bytes_read
            .fetch_add(end - start, std::sync::atomic::Ordering::Relaxed);
        Ok(Some(bytes[start..end].to_vec()))
    }

    async fn delete_object(
        &self,
        s: &SessionAddr,
        name: &str,
        at: Version,
    ) -> Result<(), BackendError> {
        self.mutate()?;
        let mut sessions = self.sessions.lock().unwrap();
        let session = sessions.get_mut(s).ok_or(BackendError::Fenced)?;
        session.fence(at)?;
        session.objects.remove(name);
        Ok(())
    }

    async fn delete_change(
        &self,
        s: &SessionAddr,
        change: &Id128,
        at: Version,
    ) -> Result<(), BackendError> {
        self.mutate()?;
        let mut sessions = self.sessions.lock().unwrap();
        let session = sessions.get_mut(s).ok_or(BackendError::Fenced)?;
        session.fence(at)?;
        let prefix = format!("{}/", hex(&change.0));
        session.objects.retain(|name, _| !name.starts_with(&prefix));
        Ok(())
    }

    async fn delete_session(&self, s: &SessionAddr, at: Version) -> Result<(), BackendError> {
        self.mutate()?;
        let mut sessions = self.sessions.lock().unwrap();
        sessions.get_mut(s).ok_or(BackendError::Fenced)?.fence(at)?;
        sessions.remove(s);
        Ok(())
    }

    async fn put_setup(&self, name: &str, bytes: &[u8]) -> Result<(), BackendError> {
        self.mutate()?;
        self.setup
            .lock()
            .unwrap()
            .entry(name.into())
            .or_insert_with(|| bytes.to_vec());
        Ok(())
    }

    async fn get_setup(&self, name: &str) -> Result<Option<Vec<u8>>, BackendError> {
        Ok(self.setup.lock().unwrap().get(name).cloned())
    }

    async fn list_setup(&self) -> Result<Vec<String>, BackendError> {
        Ok(self.setup_names())
    }
}

/// A backend on local files:
/// - `<root>/heads/<addr>/head`: the head, as its version (8 bytes, little-endian) then its
///   bytes. Replaced by writing a temporary file, syncing it, renaming it into place and syncing
///   the folder.
/// - `<root>/heads/<addr>/v/<version>`: every head version, also kept as its own immutable file
///   in the same layout, written and renamed into place before `head` is replaced. Nothing
///   loading a session reads them. They exist so a backup that walks live files, and captures a
///   `head` newer than the logs and objects beside it, still holds an older head that is complete
///   next to them, which the operator's restore (see `restore`) can choose. A version is deleted
///   once the version after it has existed for [`HEAD_VERSION_KEEP_MS`], and the newest two are
///   always kept.
/// - `<root>/logs/<addr>/<change id>`: one append-only file per log. A barrier syncs it
///   (`crate::durable::sync`).
/// - `<root>/objects/<addr>/<change id>/<name>`: immutable objects, one folder per change, so
///   undoing a change deletes one folder.
/// - `<root>/setup/<name>`: setup parts of encrypted sessions, shared by every session. Written to
///   a temporary file, synced, and renamed into place, so a part is either whole or absent.
/// - `<root>/setup-plain/<hex>`: setup parts of plain sessions, named `plain/<hex>` (see
///   `setup::PLAIN_PREFIX`), written the same way. A folder of their own, so a build that knows
///   no plain sessions never lists them among the encrypted parts.
///
/// Files and folders are created owner-only, including temporary files before their rename.
///
/// Only one process may write a session: the caller holds the session's lease (an OS file
/// lock) for as long as it writes. So the head version the fences compare against is kept in
/// memory, loaded from the head file the first time a session is touched.
pub struct LocalBackend {
    root: PathBuf,
    feature_floor: Option<PathBuf>,
    /// What a change that waits for the disk runs in (see [`BlockingSection`]).
    blocking_section: BlockingSection,
    fences: Mutex<HashMap<SessionAddr, Version>>,
    open_logs: Mutex<HashMap<(SessionAddr, Id128), OpenLog>>,
    /// Counts of actual file reads, for tests: reads of a log, and reads of only a log's
    /// checkpoint frame (see [`crate::log::reads_checkpoint_frame_only`]).
    #[cfg(feature = "fs-override")]
    log_reads: Option<(
        std::sync::Arc<std::sync::atomic::AtomicUsize>,
        std::sync::Arc<std::sync::atomic::AtomicUsize>,
    )>,
    /// Counts of head reads through [`SessionBackend::read_head`], for tests.
    #[cfg(feature = "fs-override")]
    head_reads: Option<std::sync::Arc<std::sync::atomic::AtomicUsize>>,
    /// Counts of whole objects read through [`SessionBackend::get_object`], for tests.
    #[cfg(feature = "fs-override")]
    object_reads: Option<std::sync::Arc<std::sync::atomic::AtomicUsize>>,
    /// Counts of parts of objects read through [`SessionBackend::get_object_range`], for tests.
    #[cfg(feature = "fs-override")]
    range_reads: Option<std::sync::Arc<std::sync::atomic::AtomicUsize>>,
}

struct OpenLog {
    file: File,
    writable: bool,
}

const VERSION_LEN: usize = 8;

/// The folder of a session's head folder that keeps every head version.
const VERSIONS_DIR: &str = "v";
/// What a deleted session's head is renamed to until the rest of its folders are removed.
const DELETING: &str = "head.deleting";
/// A durable chat restored without any of its keys must stay closed.
/// Older Model Runner versions ignore this mark but still cannot open the chat without its key.
/// Reopening would require both a downgrade and the lost key returning, so the mark does not
/// raise the store's compatibility floor.
pub const RESTORE_KEY_ABSENT: &str = "restore-key-absent";
const RESTORE_KEY_ABSENT_ERROR: &str = "restored without a storage key";

/// How long a head version is kept after the version after it was written: far longer than any
/// backup's walk of the store, so the version that was current when a walk began is still there
/// for the walk to copy. A kept version whose files were deleted meanwhile is harmless: the
/// restore checks that every file a version names exists before choosing it.
pub const HEAD_VERSION_KEEP_MS: u64 = 24 * 60 * 60 * 1000;

/// The folder plain sessions' setup parts live in, beside the encrypted parts' `setup`.
const PLAIN_SETUP_DIR: &str = "setup-plain";

impl LocalBackend {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        let root = root.into();
        let class_root = broca_records::session_storage::StorageClass::ALL
            .iter()
            .any(|class| {
                root.file_name()
                    .is_some_and(|name| name == class.store_dir())
            });
        let feature_floor =
            (!class_root).then(|| root.join(broca_records::floor::FEATURE_FLOOR_FILENAME));
        Self {
            root,
            feature_floor,
            blocking_section: blocking::in_place,
            fences: Mutex::new(HashMap::new()),
            open_logs: Mutex::new(HashMap::new()),
            #[cfg(feature = "fs-override")]
            log_reads: None,
            #[cfg(feature = "fs-override")]
            head_reads: None,
            #[cfg(feature = "fs-override")]
            object_reads: None,
            #[cfg(feature = "fs-override")]
            range_reads: None,
        }
    }

    /// A store under a deployed state root must share that root's placement floor.
    pub fn for_state_root(root: impl Into<PathBuf>, state_root: &Path) -> Self {
        let mut backend = Self::new(root);
        backend.feature_floor = Some(state_root.join(broca_records::floor::FEATURE_FLOOR_FILENAME));
        backend
    }

    fn floor_path(&self) -> Result<&Path, BackendError> {
        self.feature_floor.as_deref().ok_or(BackendError::Corrupt(
            "class store has no state-root feature floor",
        ))
    }

    pub(crate) fn floor_covers(&self, features: &[&str]) -> Result<bool, BackendError> {
        if features.is_empty() {
            return Ok(true);
        }
        Ok(broca_records::floor::covers_on_disk(
            self.floor_path()?,
            features,
        )?)
    }

    pub(crate) fn has_feature(&self, feature: &str) -> Result<bool, BackendError> {
        Ok(broca_records::floor::read_floor(self.floor_path()?)?.contains(feature))
    }

    /// Count actual file reads across handles belonging to one test runtime: in `reads` the reads
    /// of a log, in `checkpoint_frame_reads` those of only a log's checkpoint frame.
    #[cfg(feature = "fs-override")]
    pub fn with_log_reads_for_test(
        mut self,
        reads: std::sync::Arc<std::sync::atomic::AtomicUsize>,
        checkpoint_frame_reads: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    ) -> Self {
        self.log_reads = Some((reads, checkpoint_frame_reads));
        self
    }

    /// Count the session heads read through [`SessionBackend::read_head`] in `reads`, across
    /// handles belonging to one test runtime.
    #[cfg(feature = "fs-override")]
    pub fn with_head_reads_for_test(
        mut self,
        reads: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    ) -> Self {
        self.head_reads = Some(reads);
        self
    }

    /// Count the whole objects read through [`SessionBackend::get_object`] in `reads`, across
    /// handles belonging to one test runtime.
    #[cfg(feature = "fs-override")]
    pub fn with_object_reads_for_test(
        mut self,
        reads: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    ) -> Self {
        self.object_reads = Some(reads);
        self
    }

    /// Count the parts of objects read through [`SessionBackend::get_object_range`] in `reads`,
    /// across handles belonging to one test runtime.
    #[cfg(feature = "fs-override")]
    pub fn with_range_reads_for_test(
        mut self,
        reads: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    ) -> Self {
        self.range_reads = Some(reads);
        self
    }

    fn fences(&self) -> MutexGuard<'_, HashMap<SessionAddr, Version>> {
        step(Step::FenceLock, || self.fences.lock().unwrap())
    }

    fn open_logs(&self) -> MutexGuard<'_, HashMap<(SessionAddr, Id128), OpenLog>> {
        step(Step::LogLock, || self.open_logs.lock().unwrap())
    }

    fn head_dir(&self, s: &SessionAddr) -> PathBuf {
        self.root.join("heads").join(&s.0)
    }

    /// Reads the permanent fence on a chat installed without any of its keys.
    pub fn restore_key_absent(&self, session: &SessionAddr) -> io::Result<bool> {
        let path = self.head_dir(session).join(RESTORE_KEY_ABSENT);
        match std::fs::symlink_metadata(path) {
            Ok(meta)
                if meta.is_file() && !broca_owner_only::is_reparse(&meta) && meta.len() == 0 =>
            {
                Ok(true)
            }
            Ok(_) => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid restore key fence",
            )),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
            Err(error) => Err(error),
        }
    }

    /// Writes and syncs the fence in a detached restore candidate, before it can become live.
    pub fn mark_restore_key_absent(&self, session: &SessionAddr) -> io::Result<()> {
        if self.restore_key_absent(session)? {
            return Ok(());
        }
        let parent = self.head_dir(session);
        let file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(parent.join(RESTORE_KEY_ABSENT))?;
        crate::durable::sync(&file)?;
        crate::durable::sync_dir(&parent)
    }

    fn log_dir(&self, s: &SessionAddr) -> PathBuf {
        self.root.join("logs").join(&s.0)
    }

    /// Path of the log named by a stored head; callers inspecting files need not open the log.
    pub fn log_path(&self, s: &SessionAddr, log: &Id128) -> PathBuf {
        self.log_dir(s).join(hex(&log.0))
    }

    fn object_dir(&self, s: &SessionAddr) -> PathBuf {
        self.root.join("objects").join(&s.0)
    }

    /// An object's path. A name may hold only `[0-9a-zA-Z._-]` and `/`, with no empty or `.`
    /// components, so it can never leave the session's folder.
    fn object_path(&self, s: &SessionAddr, name: &str) -> Result<PathBuf, BackendError> {
        let safe = name.split('/').all(|part| {
            !part.is_empty()
                && part != "."
                && part != ".."
                && part
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
        });
        if !safe {
            return Err(BackendError::Corrupt(
                "object name outside the session's folder",
            ));
        }
        Ok(self.object_dir(s).join(name))
    }

    /// A setup part's path. A name is lowercase hex only, after the plain prefix for a plain
    /// part, so it can't leave its setup folder.
    fn setup_path(&self, name: &str) -> Result<PathBuf, BackendError> {
        let (folder, file) = match name.strip_prefix(crate::setup::PLAIN_PREFIX) {
            Some(file) => (PLAIN_SETUP_DIR, file),
            None => ("setup", name),
        };
        if file.is_empty() || !file.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')) {
            return Err(BackendError::Corrupt("setup part name is not hex"));
        }
        Ok(self.root.join(folder).join(file))
    }

    /// The stored head of `s` and its version, read from its file now, leaving the fences a
    /// writer keeps untouched: for a caller that only routes on what a head names, such as its
    /// cipher mode, and never writes.
    pub fn read_stored_head(
        &self,
        s: &SessionAddr,
    ) -> Result<Option<(Vec<u8>, Version)>, BackendError> {
        self.read_head_file(s)
    }

    fn read_head_file(&self, s: &SessionAddr) -> Result<Option<(Vec<u8>, Version)>, BackendError> {
        read_head_at(&self.head_dir(s).join("head"))
    }

    /// The stamp of `s`'s head file, read from its metadata without opening it, or `None` when
    /// it has no head. Two equal stamps mean the head wasn't written in between: every head write
    /// renames a new file into place ([`write_head_file`]).
    pub fn head_stamp(&self, s: &SessionAddr) -> Result<Option<HeadStamp>, BackendError> {
        match step(Step::Lookup, || {
            std::fs::metadata(self.head_dir(s).join("head"))
        }) {
            Ok(metadata) => Ok(Some(HeadStamp::of(&metadata))),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error.into()),
        }
    }

    /// The head versions kept for `s` (see [`HEAD_VERSION_KEEP_MS`]), oldest first.
    pub fn head_versions(&self, s: &SessionAddr) -> Result<Vec<Version>, BackendError> {
        Ok(kept_versions(&self.head_dir(s).join(VERSIONS_DIR))?)
    }

    /// The head kept as `version` of `s`, or `None` when that version isn't kept. A file whose
    /// version isn't the one its name says is refused as damage.
    pub fn read_head_version(
        &self,
        s: &SessionAddr,
        version: Version,
    ) -> Result<Option<Vec<u8>>, BackendError> {
        let path = self
            .head_dir(s)
            .join(VERSIONS_DIR)
            .join(version.to_string());
        match read_head_at(&path)? {
            Some((bytes, stored)) if stored == version => Ok(Some(bytes)),
            Some(_) => Err(BackendError::Corrupt(
                "a kept head version holds another version",
            )),
            None => Ok(None),
        }
    }

    /// Every session this store holds a head for. A session folder without a head, such as one a
    /// creation or a move left before its head was written, holds no session.
    pub fn stored_sessions(&self) -> Result<Vec<SessionAddr>, BackendError> {
        Ok(self.stored_sessions_and_deletions()?.0)
    }

    /// As [`Self::stored_sessions`], with every session whose deletion a crash cut short, which
    /// [`Self::finish_deletion`] completes. One pass over the folders finds both: a folder without
    /// a head costs a second lookup, and only those do.
    pub fn stored_sessions_and_deletions(
        &self,
    ) -> Result<(Vec<SessionAddr>, Vec<SessionAddr>), BackendError> {
        let mut sessions = Vec::new();
        let mut deletions = Vec::new();
        for name in self.session_folders()? {
            let dir = self.head_dir(&name);
            if dir.join("head").is_file() {
                sessions.push(name);
            } else if dir.join(DELETING).is_file() {
                deletions.push(name);
            }
        }
        Ok((sessions, deletions))
    }

    /// The head of the deleted session whose deletion at `s` a crash cut short: it names the
    /// session in the clear, so its lease can be taken before [`Self::finish_deletion`] runs.
    /// `None` when no deletion is unfinished there.
    pub fn deleted_head(&self, s: &SessionAddr) -> Result<Option<Vec<u8>>, BackendError> {
        Ok(read_head_at(&self.head_dir(s).join(DELETING))?.map(|(bytes, _)| bytes))
    }

    /// Removes what a deletion of `s` that a crash cut short left behind: the session's logs,
    /// objects and kept head versions. Nothing when no deletion is unfinished there, or when a
    /// session has been created there since. The caller holds the session's lease, so no session
    /// is being created there meanwhile. Durable on return; `true` when it removed anything.
    pub fn finish_deletion(&self, s: &SessionAddr) -> Result<bool, BackendError> {
        let heads = self.head_dir(s);
        match std::fs::symlink_metadata(&heads) {
            Ok(metadata) if metadata.is_dir() => {}
            Ok(_) => {
                return Err(BackendError::Corrupt(
                    "session head folder is not a directory",
                ))
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
            Err(error) => return Err(error.into()),
        }
        match std::fs::symlink_metadata(heads.join("head")) {
            Ok(_) => return Ok(false),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        match std::fs::symlink_metadata(heads.join(DELETING)) {
            Ok(metadata) if metadata.is_file() => {}
            Ok(_) => return Err(BackendError::Corrupt("deleting head is not a file")),
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
            Err(error) => return Err(error.into()),
        }
        self.remove_session_folders(s)?;
        Ok(true)
    }

    /// Removes the session folders of `s`, its head folder last: the head folder holds the
    /// deletion mark, so a crash part way leaves it to be found again.
    fn remove_session_folders(&self, s: &SessionAddr) -> Result<(), BackendError> {
        let heads = self.head_dir(s);
        for dir in [self.log_dir(s), self.object_dir(s), heads.clone()] {
            if dir == heads {
                // Recursive removal need not unlink the deleting head last. Remove and sync
                // the other entries first, so losing the witness can't strand old head versions.
                match std::fs::symlink_metadata(&heads) {
                    Ok(metadata) if metadata.is_dir() => {}
                    Ok(_) => {
                        return Err(BackendError::Corrupt(
                            "session head folder is not a directory",
                        ))
                    }
                    Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                    Err(error) => return Err(error.into()),
                }
                for entry in std::fs::read_dir(&heads)? {
                    let entry = entry?;
                    if entry.file_name() == DELETING {
                        continue;
                    }
                    if entry.file_type()?.is_dir() {
                        folders::remove(&entry.path())?;
                    } else {
                        step(Step::Remove, || std::fs::remove_file(entry.path()))?;
                    }
                }
                sync_dir(&heads)?;
            }
            match folders::remove(&dir) {
                Ok(()) => {
                    if let Some(parent) = dir.parent() {
                        sync_dir(parent)?;
                    }
                }
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
        }
        Ok(())
    }

    /// The name of every session folder in this store, sorted, without checking each for a head:
    /// a pass that reads only some of them finds a missing head when it reads one
    /// ([`Self::read_stored_head`] answers `None`). Checking every folder costs a file lookup
    /// each, 13 s for the 171,000 folders one store held, where listing them took 0.3 s.
    ///
    /// What isn't named by a session's address isn't one. macOS leaves a `.DS_Store` file in each
    /// folder the Finder has shown, and reading a head in that file fails instead of finding none,
    /// which would fail a whole pass over the sessions each time.
    pub fn session_folders(&self) -> Result<Vec<SessionAddr>, BackendError> {
        let entries = match std::fs::read_dir(self.root.join("heads")) {
            Ok(entries) => entries,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(error) => return Err(error.into()),
        };
        let mut folders = Vec::new();
        for entry in entries {
            let entry = entry?;
            let name = entry.file_name();
            let address = |name: &&str| broca_records::part_names::is_address(name);
            if let Some(name) = name.to_str().filter(address) {
                folders.push(SessionAddr(name.to_owned()));
            }
        }
        folders.sort();
        Ok(folders)
    }

    /// Rechecks a folder from a listing without reading its head. A crash after unlinking the
    /// deleting head can leave an empty folder, but an unreadable folder isn't evidence of
    /// absence.
    pub fn session_head_files_present(&self, addr: &SessionAddr) -> io::Result<bool> {
        let dir = self.head_dir(addr);
        match std::fs::symlink_metadata(&dir) {
            Ok(metadata) if metadata.is_dir() => Ok(std::fs::read_dir(dir)?.next().is_some()),
            Ok(_) => Ok(true),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
            Err(error) => Err(error),
        }
    }

    /// Cuts `log` of `s` back to `to` bytes, after keeping the bytes past `to` in a file beside
    /// it, `<log>.restore-cut-<stamp_ms>`, synced first, so nothing cut is lost. Returns that
    /// file's path. Only restore does this, holding the session.
    pub fn cut_log(
        &self,
        s: &SessionAddr,
        log: &Id128,
        to: u64,
        stamp_ms: u64,
    ) -> Result<PathBuf, BackendError> {
        self.open_logs().remove(&(s.clone(), *log));
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(self.log_path(s, log))
            .map_err(|error| match error.kind() {
                io::ErrorKind::NotFound => BackendError::NoSuchLog,
                _ => BackendError::Io(error),
            })?;
        if to > file.metadata()?.len() {
            return Err(BackendError::Corrupt("a cut past the log's end"));
        }
        let mut tail = Vec::new();
        file.seek(SeekFrom::Start(to))?;
        file.read_to_end(&mut tail)?;
        let dir = self.log_dir(s);
        let sidecar = dir.join(format!("{}.restore-cut-{stamp_ms}", hex(&log.0)));
        // A new file, never one already there: an earlier cut's bytes are never overwritten.
        let mut kept = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&sidecar)?;
        kept.write_all(&tail)?;
        crate::durable::sync(&kept)?;
        sync_dir(&dir)?;
        file.set_len(to)?;
        crate::durable::sync(&file)?;
        Ok(sidecar)
    }

    fn fence(&self, s: &SessionAddr, at: Version) -> Result<(), BackendError> {
        let probe = crate::metrics::OpenProbe::new(&s.0, Some(at));
        let mut fences = probe.time("fence_lock", || self.fences());
        let current = match fences.get(s) {
            Some(version) => *version,
            None => {
                let version = self
                    .read_head_file(s)?
                    .map(|(_, version)| version)
                    .ok_or(BackendError::Fenced)?;
                fences.insert(s.clone(), version);
                version
            }
        };
        if current == at {
            Ok(())
        } else {
            Err(BackendError::Fenced)
        }
    }

    fn with_log<T>(
        &self,
        s: &SessionAddr,
        log: &Id128,
        act: impl FnOnce(&mut File) -> Result<T, BackendError>,
    ) -> Result<T, BackendError> {
        self.access_log(s, log, false, act)
    }

    /// Make a read's pinned open-log bytes durable, without taking a writer lease or appending.
    pub fn sync_open_log(
        &self,
        s: &SessionAddr,
        log: &Id128,
        at: Version,
        len: u64,
    ) -> Result<(), BackendError> {
        self.blocking(|| {
            // A live actor uses another backend handle, so this reader's cached fence is stale
            // if the actor changed the head after the ledger was read.
            if !self
                .read_head_file(s)?
                .is_some_and(|(_, version)| version == at)
            {
                return Err(BackendError::Fenced);
            }
            // FlushFileBuffers needs a writable handle on Windows even though we write no bytes.
            self.access_log(s, log, cfg!(windows), |file| {
                if file.metadata()?.len() < len {
                    return Err(BackendError::Fenced);
                }
                self.sync_log_file(file, s, "log_read_sync")?;
                Ok(())
            })
        })
    }

    fn sync_log_file(&self, file: &File, s: &SessionAddr, kind: &'static str) -> io::Result<()> {
        #[cfg(feature = "fs-override")]
        {
            let cut = LOG_SYNC_CUTS.lock().unwrap().remove(&self.root);
            if let Some(cut) = cut {
                cut()?;
            }
        }
        sync_for_session(file, s, kind)
    }

    fn access_log<T>(
        &self,
        s: &SessionAddr,
        log: &Id128,
        writable: bool,
        act: impl FnOnce(&mut File) -> Result<T, BackendError>,
    ) -> Result<T, BackendError> {
        let probe = crate::metrics::OpenProbe::new(&s.0, None);
        let mut open_logs = probe.time("open_logs_lock", || self.open_logs());
        let key = (s.clone(), *log);
        // A cold reader may have only read permission. A later fenced writer
        // replaces its handle under the same lock, only if the reopen succeeds.
        if let Some(open) = open_logs.get_mut(&key) {
            if !writable || open.writable {
                return act(&mut open.file);
            }
        }
        let file = step(Step::Open, || {
            OpenOptions::new()
                .read(true)
                .write(writable)
                .open(self.log_path(s, log))
        })
        .map_err(|error| match error.kind() {
            io::ErrorKind::NotFound => BackendError::NoSuchLog,
            _ => BackendError::Io(error),
        })?;
        open_logs.insert(key.clone(), OpenLog { file, writable });
        act(&mut open_logs.get_mut(&key).expect("inserted above").file)
    }
}

/// What a head file's metadata says of it (see [`LocalBackend::head_stamp`]): a replaced file has
/// another inode on Unix and, on every platform, the modification time of its own write.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HeadStamp {
    len: u64,
    modified: Option<std::time::SystemTime>,
    inode: u64,
}

impl HeadStamp {
    fn of(metadata: &std::fs::Metadata) -> Self {
        #[cfg(unix)]
        let inode = std::os::unix::fs::MetadataExt::ino(metadata);
        #[cfg(not(unix))]
        let inode = 0;
        Self {
            len: metadata.len(),
            modified: metadata.modified().ok(),
            inode,
        }
    }
}

thread_local! {
    static HEAD_FILE_READS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    #[cfg(feature = "fs-override")]
    static AFTER_HEAD_READ: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) };
    #[cfg(feature = "fs-override")]
    static FULL_DISK_ON_APPEND: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    #[cfg(feature = "fs-override")]
    static FULL_DISK_ON_OBJECT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Makes the next object write on this thread fail before it writes anything, as a write to a
/// full disk does. The writes after it reach the disk again.
#[cfg(feature = "fs-override")]
pub fn fill_disk_for_next_object_for_test() {
    FULL_DISK_ON_OBJECT.set(true);
}

/// Makes the next log append on this thread write half its bytes and fail, as an append to a full
/// disk does. The appends after it reach the disk again.
#[cfg(feature = "fs-override")]
pub fn fill_disk_for_next_append_for_test() {
    FULL_DISK_ON_APPEND.set(true);
}

/// Runs `cut` after the next successful backend head read on this thread, before the caller
/// can open any file named by the head.
#[cfg(feature = "fs-override")]
pub fn after_next_head_read_for_test(cut: impl FnOnce() + 'static) {
    AFTER_HEAD_READ.with(|pending| {
        assert!(pending.borrow_mut().replace(Box::new(cut)).is_none());
    });
}

/// How many head files this thread has opened and read. A test bounds with it what a pass over
/// many sessions reads.
pub fn head_file_reads() -> u64 {
    HEAD_FILE_READS.with(std::cell::Cell::get)
}

/// A head file's version and bytes, or `None` when there is no such file.
fn read_head_at(path: &Path) -> Result<Option<(Vec<u8>, Version)>, BackendError> {
    let mut bytes = Vec::new();
    match step(Step::Open, || File::open(path)) {
        Ok(mut file) => {
            HEAD_FILE_READS.with(|reads| reads.set(reads.get() + 1));
            step(Step::Read, || file.read_to_end(&mut bytes))?
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    if bytes.len() < VERSION_LEN {
        return Err(BackendError::Corrupt("head file shorter than its version"));
    }
    let version = u64::from_le_bytes(bytes[..VERSION_LEN].try_into().unwrap());
    Ok(Some((bytes.split_off(VERSION_LEN), version)))
}

/// Makes a folder's entries durable on Unix and Windows NTFS, including the current directory
/// when `path` is the empty parent of a single-component relative path.
pub(crate) fn sync_dir(path: &Path) -> io::Result<()> {
    // The parent of a single-component relative path is the current directory.
    let path = if path.as_os_str().is_empty() {
        Path::new(".")
    } else {
        path
    };
    let _synced = crate::durable::sync_dir_with_outcome(path)?;
    #[cfg(all(test, any(unix, windows)))]
    if _synced {
        tests::observe_dir_sync(path);
    }
    Ok(())
}

impl LocalBackend {
    /// Create a directory and persist its name and its ancestors before using it. A directory
    /// inherited from another writer may be visible even though its parent was never synced.
    fn create_dir_durably(&self, dir: &Path) -> io::Result<()> {
        self.create_dirs_durably(&[dir])
    }

    fn create_dirs_durably(&self, dirs: &[&Path]) -> io::Result<()> {
        folders::create_durably(&self.root, dirs)
    }
}

/// Writes a head file, its version then its bytes, as `name` in `dir`: to the temporary file
/// `temp` first, synced, then renamed into place, and the folder synced.
fn write_head_file(
    session: &SessionAddr,
    dir: &Path,
    temp: &str,
    name: &str,
    version: Version,
    head: &[u8],
) -> io::Result<()> {
    write_file(
        dir,
        temp,
        name,
        &[&version.to_le_bytes(), head],
        Some((session, version)),
    )
}

/// Writes complete parts to a temporary file before publishing them with a durable rename.
fn write_file(
    dir: &Path,
    temp: &str,
    name: &str,
    parts: &[&[u8]],
    session: Option<(&SessionAddr, Version)>,
) -> io::Result<()> {
    let probe = crate::metrics::OpenProbe::optional(
        session.map(|(session, _)| session.0.as_str()),
        session.map(|(_, version)| version),
    );
    let temp = dir.join(temp);
    let mut file = probe.time("head_open_owner_only", || {
        step(Step::Open, || {
            OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(true)
                .open(&temp)
        })
    })?;
    #[cfg(test)]
    crate::session::after_creation_path_io("head temp open", &temp);
    probe.time("head_write", || {
        for part in parts {
            step(Step::Write, || file.write_all(part))?;
            #[cfg(test)]
            crate::session::after_creation_path_io("head part write", &temp);
        }
        Ok::<(), io::Error>(())
    })?;
    let sync_step = if name == "head" {
        "current_head_sync"
    } else {
        "kept_head_sync"
    };
    match session {
        Some((session, _)) => probe.time(sync_step, || sync_for_session(&file, session, sync_step)),
        None => crate::durable::sync(&file),
    }?;
    drop(file);
    probe.time("head_rename", || {
        let target = dir.join(name);
        step(Step::Rename, || broca_owner_only::rename(&temp, &target))?;
        #[cfg(test)]
        crate::session::after_creation_path_io("head rename", &target);
        Ok::<(), io::Error>(())
    })?;
    probe.time("head_directory_sync", || sync_dir(dir))
}

fn sync_for_session(file: &File, session: &SessionAddr, _kind: &'static str) -> io::Result<()> {
    let timing = crate::metrics::Phase::Sync.start();
    #[cfg(test)]
    let synced = crate::session::with_creation_sync_kind(_kind, || crate::durable::sync(file));
    #[cfg(not(test))]
    let synced = crate::durable::sync(file);
    timing.finish(Some(&session.0));
    synced
}

#[cfg(feature = "fs-override")]
type LogSyncCut = Box<dyn FnOnce() -> io::Result<()> + Send>;

#[cfg(feature = "fs-override")]
static LOG_SYNC_CUTS: std::sync::LazyLock<Mutex<HashMap<PathBuf, LogSyncCut>>> =
    std::sync::LazyLock::new(|| Mutex::new(HashMap::new()));

/// Intercept one WAL sync, after the bytes were written but before the file barrier.
/// Each test uses its own store directory; cuts are never installed in a shipping build.
#[cfg(feature = "fs-override")]
pub fn before_next_log_sync_for_test(
    store: PathBuf,
    cut: impl FnOnce() -> io::Result<()> + Send + 'static,
) {
    let replaced = LOG_SYNC_CUTS.lock().unwrap().insert(store, Box::new(cut));
    assert!(
        replaced.is_none(),
        "an earlier WAL sync cut was not reached"
    );
}

/// The head versions kept in `versions`, oldest first. A file whose name isn't a version, such as
/// a version still being written, isn't one.
fn kept_versions(versions: &Path) -> io::Result<Vec<Version>> {
    let entries = match std::fs::read_dir(versions) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error),
    };
    let mut kept = Vec::new();
    for entry in entries {
        let name = entry?.file_name();
        if let Some(version) = name
            .to_str()
            .filter(|name| name.bytes().all(|b| b.is_ascii_digit()))
            .and_then(|name| name.parse::<Version>().ok())
        {
            kept.push(version);
        }
    }
    kept.sort_unstable();
    Ok(kept)
}

/// Deletes every head version in `versions` whose next version was written at least
/// [`HEAD_VERSION_KEEP_MS`] before `now`, keeping the newest two. Returns how many it deleted.
fn prune_versions(versions: &Path, now: std::time::SystemTime) -> io::Result<usize> {
    let kept = step(Step::List, || kept_versions(versions))?;
    let keep = std::time::Duration::from_millis(HEAD_VERSION_KEEP_MS);
    let mut deleted = 0;
    // A version's age is how long the next one has existed. Its mtime is when it was written:
    // version files are never changed after their rename.
    for pair in kept.windows(2).take(kept.len().saturating_sub(2)) {
        let next = step(Step::Lookup, || {
            std::fs::metadata(versions.join(pair[1].to_string()))?.modified()
        })?;
        if now.duration_since(next).is_ok_and(|age| age >= keep) {
            step(Step::Remove, || {
                std::fs::remove_file(versions.join(pair[0].to_string()))
            })?;
            deleted += 1;
        }
    }
    if deleted > 0 {
        sync_dir(versions)?;
    }
    Ok(deleted)
}

impl SessionBackend for LocalBackend {
    fn require_features(&self, features: &[&str]) -> Result<(), BackendError> {
        if !features.is_empty() {
            let floor = self.floor_path()?;
            step(Step::FeatureFloor, || {
                broca_records::floor::raise_floor(floor, features)
            })?;
        }
        Ok(())
    }
    async fn read_head(&self, s: &SessionAddr) -> Result<Option<(Vec<u8>, Version)>, BackendError> {
        #[cfg(feature = "fs-override")]
        if let Some(reads) = &self.head_reads {
            reads.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        if self.restore_key_absent(s)? {
            return Err(BackendError::Corrupt(RESTORE_KEY_ABSENT_ERROR));
        }
        let head = self.read_head_file(s)?;
        if let Some((_, version)) = &head {
            self.fences().insert(s.clone(), *version);
            #[cfg(feature = "fs-override")]
            if let Some(cut) = AFTER_HEAD_READ.with(|pending| pending.borrow_mut().take()) {
                cut();
            }
        }
        Ok(head)
    }

    async fn write_head(
        &self,
        s: &SessionAddr,
        head: &[u8],
        expected: Option<Version>,
        next: Version,
    ) -> Result<Version, BackendError> {
        self.blocking(|| {
            let probe = crate::metrics::OpenProbe::new(&s.0, Some(next));
            let _commit = probe.start("head_commit");
            let current = probe
                .time("read_prior_head", || self.read_head_file(s))?
                .map(|(_, version)| version);
            if current != expected || expected.is_some_and(|expected| next <= expected) {
                return Err(BackendError::Fenced);
            }
            if expected.is_none() {
                // A session created where a deletion was cut short: what that session left goes
                // first, so none of it is mistaken for the new session's.
                probe.time("finish_deletion", || self.finish_deletion(s))?;
            }
            if self.restore_key_absent(s)? {
                return Err(BackendError::Corrupt(RESTORE_KEY_ABSENT_ERROR));
            }
            let dir = self.head_dir(s);
            let versions = dir.join(VERSIONS_DIR);
            let residence = crate::head::stored_residence(head);
            probe.time("head_mkdir_owner_only", || {
                if expected.is_none()
                    && matches!(residence, Ok(crate::head::Residence::Creating(_)))
                {
                    // Make the two top-level names durable together, but leave the session's
                    // draft log to be created only after its Creating head is durable.
                    self.create_dirs_durably(&[&versions, &self.root.join("logs")])
                } else {
                    self.create_dir_durably(&versions)
                }
            })?;
            // The version's own file first, so `head` never names a version that isn't kept.
            write_head_file(
                s,
                &versions,
                &format!(".{next}.tmp"),
                &next.to_string(),
                next,
                head,
            )?;
            write_head_file(s, &dir, "head.tmp", "head", next, head)?;
            probe.time("fence_update", || self.fences().insert(s.clone(), next));
            // The head is committed, so a failure to delete old versions mustn't read as a failed
            // write: the versions stay, and the next write deletes them.
            // A move pins a pre-freeze head version. Even an old version must survive every
            // residence update until the move has aborted or the retained source is collected.
            if !matches!(
                residence,
                Ok(crate::head::Residence::Moving(_)
                    | crate::head::Residence::Moved(_)
                    | crate::head::Residence::Archived(_))
            ) {
                let _ = probe.time("prune_versions", || {
                    prune_versions(&versions, std::time::SystemTime::now())
                });
            }
            Ok(next)
        })
    }

    async fn create_log(
        &self,
        s: &SessionAddr,
        log: &Id128,
        at: Version,
    ) -> Result<(), BackendError> {
        self.blocking(|| {
            self.fence(s, at)?;
            let probe = crate::metrics::OpenProbe::new(&s.0, Some(at));
            let _creation = probe.start("create_empty_log");
            let dir = self.log_dir(s);
            probe.time("log_mkdir_owner_only", || self.create_dir_durably(&dir))?;
            let file = probe.time("log_open_owner_only", || {
                step(Step::Open, || {
                    OpenOptions::new()
                        .create(true)
                        .truncate(true)
                        .read(true)
                        .write(true)
                        .open(self.log_path(s, log))
                })
            })?;
            #[cfg(test)]
            crate::session::after_creation_path_io("draft log open", &dir);
            // The directory still needs to be synced. The first checkpoint append
            // syncs this same file, including its creation/truncation, before any head opens the log.
            probe.time("log_directory_sync", || sync_dir(&dir))?;
            probe.time("open_logs_insert", || {
                self.open_logs().insert(
                    (s.clone(), *log),
                    OpenLog {
                        file,
                        writable: true,
                    },
                )
            });
            Ok(())
        })
    }

    async fn read_log(
        &self,
        s: &SessionAddr,
        log: &Id128,
        range: Range<u64>,
    ) -> Result<Vec<u8>, BackendError> {
        self.with_log(s, log, |file| {
            let mut bytes = vec![0u8; (range.end - range.start) as usize];
            step(Step::Read, || {
                file.seek(SeekFrom::Start(range.start))?;
                file.read_exact(&mut bytes)
            })?;
            #[cfg(feature = "fs-override")]
            if let Some((reads, checkpoint_frame_reads)) = &self.log_reads {
                let log_len = file.metadata()?.len();
                let counter =
                    if crate::log::reads_checkpoint_frame_only(range.start, &bytes, log_len) {
                        checkpoint_frame_reads
                    } else {
                        reads
                    };
                counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
            Ok(bytes)
        })
    }

    async fn log_end(&self, s: &SessionAddr, log: &Id128) -> Result<u64, BackendError> {
        self.with_log(s, log, |file| Ok(file.metadata()?.len()))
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
        let append = || -> Result<u64, BackendError> {
            self.fence(s, at)?;
            let probe = crate::metrics::OpenProbe::new(&s.0, Some(at));
            let _append = probe.start(if expected_end == 0 {
                "checkpoint_append"
            } else {
                "log_append"
            });
            self.access_log(s, log, true, |file| {
                if file.metadata()?.len() != expected_end {
                    return Err(BackendError::Fenced);
                }
                file.seek(SeekFrom::Start(expected_end))?;
                #[cfg(test)]
                if expected_end != 0 {
                    crate::session::cut_creation_log_write(file, bytes)?;
                }
                #[cfg(feature = "fs-override")]
                if FULL_DISK_ON_APPEND.take() {
                    file.write_all(&bytes[..bytes.len() / 2])?;
                    return Err(io::Error::from(io::ErrorKind::StorageFull).into());
                }
                probe.time("log_write", || step(Step::Write, || file.write_all(bytes)))?;
                #[cfg(test)]
                crate::session::after_creation_io(if expected_end == 0 {
                    "checkpoint write"
                } else {
                    "log append write"
                });
                if barrier {
                    let step = if expected_end == 0 {
                        "checkpoint_sync"
                    } else {
                        "log_append_sync"
                    };
                    probe.time(step, || self.sync_log_file(file, s, step))?;
                }
                Ok(expected_end + bytes.len() as u64)
            })
        };
        // Without a barrier the bytes only reach the kernel, which isn't worth a section.
        if barrier {
            self.blocking(append)
        } else {
            append()
        }
    }

    async fn truncate_log(
        &self,
        s: &SessionAddr,
        log: &Id128,
        to: u64,
        expected_end: u64,
        at: Version,
    ) -> Result<(), BackendError> {
        self.blocking(|| {
            self.fence(s, at)?;
            self.access_log(s, log, true, |file| {
                if file.metadata()?.len() != expected_end || to > expected_end {
                    return Err(BackendError::Fenced);
                }
                step(Step::Write, || file.set_len(to))?;
                crate::durable::sync(file)?;
                Ok(())
            })
        })
    }

    async fn delete_log(
        &self,
        s: &SessionAddr,
        log: &Id128,
        at: Version,
    ) -> Result<(), BackendError> {
        self.blocking(|| {
            self.fence(s, at)?;
            self.open_logs().remove(&(s.clone(), *log));
            match step(Step::Remove, || std::fs::remove_file(self.log_path(s, log))) {
                Ok(()) => sync_dir(&self.log_dir(s))?,
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
            Ok(())
        })
    }

    async fn put_object(
        &self,
        s: &SessionAddr,
        name: &str,
        bytes: &[u8],
        at: Version,
    ) -> Result<(), BackendError> {
        self.blocking(|| {
            self.fence(s, at)?;
            #[cfg(feature = "fs-override")]
            if FULL_DISK_ON_OBJECT.take() {
                return Err(io::Error::from(io::ErrorKind::StorageFull).into());
            }
            let path = self.object_path(s, name)?;
            let dir = path
                .parent()
                .expect("an object lives in its change's folder");
            self.create_dir_durably(dir)?;
            let mut file = step(Step::Open, || {
                OpenOptions::new()
                    .write(true)
                    .create(true)
                    .truncate(true)
                    .open(&path)
            })?;
            step(Step::Write, || file.write_all(bytes))?;
            crate::durable::sync(&file)?;
            Ok(())
        })
    }

    async fn sync_objects(
        &self,
        s: &SessionAddr,
        change: &Id128,
        at: Version,
    ) -> Result<(), BackendError> {
        self.blocking(|| {
            self.fence(s, at)?;
            let dir = self.object_dir(s).join(hex(&change.0));
            if dir.exists() {
                for entry in std::fs::read_dir(&dir)? {
                    let path = entry?.path();
                    if path.is_dir() {
                        sync_dir(&path)?;
                    }
                }
                sync_dir(&dir)?;
                sync_dir(&self.object_dir(s))?;
            }
            Ok(())
        })
    }

    async fn get_object(
        &self,
        s: &SessionAddr,
        name: &str,
    ) -> Result<Option<Vec<u8>>, BackendError> {
        #[cfg(feature = "fs-override")]
        if let Some(reads) = &self.object_reads {
            reads.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        let path = self.object_path(s, name)?;
        match step(Step::Read, || std::fs::read(path)) {
            Ok(bytes) => Ok(Some(bytes)),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error.into()),
        }
    }

    async fn get_object_range(
        &self,
        s: &SessionAddr,
        name: &str,
        range: Range<u64>,
    ) -> Result<Option<Vec<u8>>, BackendError> {
        #[cfg(feature = "fs-override")]
        if let Some(reads) = &self.range_reads {
            reads.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        let path = self.object_path(s, name)?;
        let mut file = match step(Step::Open, || File::open(path)) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        let len = usize::try_from(range.end.saturating_sub(range.start))
            .map_err(|_| io::Error::other(format!("range {range:?} is too long")))?;
        let mut bytes = vec![0; len];
        step(Step::Read, || {
            file.seek(SeekFrom::Start(range.start))?;
            file.read_exact(&mut bytes)
        })?;
        Ok(Some(bytes))
    }

    async fn object_size(&self, s: &SessionAddr, name: &str) -> Result<Option<u64>, BackendError> {
        let path = self.object_path(s, name)?;
        match step(Step::Lookup, || std::fs::metadata(path)) {
            Ok(metadata) => Ok(Some(metadata.len())),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error.into()),
        }
    }

    async fn delete_object(
        &self,
        s: &SessionAddr,
        name: &str,
        at: Version,
    ) -> Result<(), BackendError> {
        self.blocking(|| {
            self.fence(s, at)?;
            let path = self.object_path(s, name)?;
            let dir = path
                .parent()
                .expect("an object lives in its change's folder");
            match step(Step::Remove, || std::fs::remove_file(&path)) {
                Ok(()) => sync_dir(dir)?,
                Err(error) if error.kind() == io::ErrorKind::NotFound => {
                    // A previous collection may have stopped after unlinking, before the barrier.
                    match sync_dir(dir) {
                        Ok(()) => {}
                        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                        Err(error) => return Err(error.into()),
                    }
                }
                Err(error) => return Err(error.into()),
            }
            Ok(())
        })
    }

    async fn delete_change(
        &self,
        s: &SessionAddr,
        change: &Id128,
        at: Version,
    ) -> Result<(), BackendError> {
        self.blocking(|| {
            self.fence(s, at)?;
            match folders::remove(&self.object_dir(s).join(hex(&change.0))) {
                Ok(()) => sync_dir(&self.object_dir(s))?,
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
            Ok(())
        })
    }

    async fn delete_session(&self, s: &SessionAddr, at: Version) -> Result<(), BackendError> {
        self.blocking(|| {
            self.fence(s, at)?;
            // The head goes first and alone decides whether the session exists, so whatever a
            // crash leaves of the rest belongs to no session. It is renamed to the deletion mark
            // rather than removed, so the rest is found and removed after a crash (see
            // `finish_deletion`).
            let heads = self.head_dir(s);
            match step(Step::Rename, || {
                std::fs::rename(heads.join("head"), heads.join(DELETING))
            }) {
                Ok(()) => sync_dir(&heads)?,
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
            self.fences().remove(s);
            self.open_logs().retain(|(addr, _), _| addr != s);
            self.remove_session_folders(s)
        })
    }

    async fn put_setup(&self, name: &str, bytes: &[u8]) -> Result<(), BackendError> {
        self.blocking(|| {
            let path = self.setup_path(name)?;
            let dir = path
                .parent()
                .expect("a setup part lives in the setup folder");
            self.create_dir_durably(dir)?;
            if path.exists() {
                // Another writer may have renamed the part but not yet synced its name.
                sync_dir(dir)?;
                return Ok(());
            }
            let file_name = path
                .file_name()
                .and_then(|name| name.to_str())
                .expect("a setup part's path ends in its hex name");
            // A unique temporary name, so two writers storing the same part never share a file.
            let temp = format!(".{file_name}.{}.tmp", hex(&crate::keys::random_id().0));
            write_file(dir, &temp, file_name, &[bytes], None)?;
            Ok(())
        })
    }

    async fn get_setup(&self, name: &str) -> Result<Option<Vec<u8>>, BackendError> {
        let path = self.setup_path(name)?;
        match step(Step::Read, || std::fs::read(path)) {
            Ok(bytes) => Ok(Some(bytes)),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error.into()),
        }
    }

    async fn list_setup(&self) -> Result<Vec<String>, BackendError> {
        let mut names = Vec::new();
        for (folder, prefix) in [("setup", ""), (PLAIN_SETUP_DIR, crate::setup::PLAIN_PREFIX)] {
            let entries = match std::fs::read_dir(self.root.join(folder)) {
                Ok(entries) => entries,
                Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                Err(error) => return Err(error.into()),
            };
            for entry in entries {
                let name = entry?.file_name();
                let name = name.to_str().ok_or(BackendError::Corrupt(
                    "a setup part's file name is not text",
                ))?;
                // A part being written sits in a dot-prefixed temporary file until it is renamed.
                if !name.starts_with('.') {
                    names.push(format!("{prefix}{name}"));
                }
            }
        }
        Ok(names)
    }
}

#[cfg(test)]
mod tests;

mod blocking;
mod folders;

pub use blocking::BlockingSection;

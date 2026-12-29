use std::sync::Mutex;

use broca_session_store::backend::MemoryBackend;

use super::{BackendError, Id128, Range, SessionAddr, SessionBackend, Version, NOT_PINNED};

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Read {
    Log(Id128),
    Object(String),
    Range(String, Range<u64>),
    Size(String),
}

#[derive(Clone, Copy)]
pub(crate) enum Fault {
    Io,
    Pending,
}

type FaultAt = (Read, Fault);

#[derive(Default)]
pub(crate) struct Probe {
    pub(crate) backend: MemoryBackend,
    reads: Mutex<Vec<Read>>,
    fault: Mutex<Option<FaultAt>>,
}

impl Probe {
    pub(crate) fn take(&self) -> Vec<Read> {
        std::mem::take(&mut *self.reads.lock().unwrap())
    }

    pub(crate) fn fail(&self, read: Read, fault: Fault) {
        assert!(self.fault.lock().unwrap().replace((read, fault)).is_none());
    }

    pub(crate) fn fired(&self) -> bool {
        self.fault.lock().unwrap().is_none()
    }

    async fn observe(&self, read: Read) -> Result<(), BackendError> {
        let fault = {
            let mut slot = self.fault.lock().unwrap();
            slot.as_ref()
                .is_some_and(|(target, _)| *target == read)
                .then(|| slot.take().unwrap().1)
        };
        self.reads.lock().unwrap().push(read);
        match fault {
            Some(Fault::Io) => Err(BackendError::Io(std::io::Error::other("probe read failed"))),
            Some(Fault::Pending) => std::future::pending().await,
            None => Ok(()),
        }
    }
}

impl SessionBackend for Probe {
    async fn read_log(
        &self,
        addr: &SessionAddr,
        log: &Id128,
        range: Range<u64>,
    ) -> Result<Vec<u8>, BackendError> {
        self.observe(Read::Log(*log)).await?;
        self.backend.read_log(addr, log, range).await
    }

    async fn log_end(&self, addr: &SessionAddr, log: &Id128) -> Result<u64, BackendError> {
        self.backend.log_end(addr, log).await
    }

    async fn get_object(
        &self,
        addr: &SessionAddr,
        name: &str,
    ) -> Result<Option<Vec<u8>>, BackendError> {
        self.observe(Read::Object(name.into())).await?;
        self.backend.get_object(addr, name).await
    }

    async fn object_size(
        &self,
        addr: &SessionAddr,
        name: &str,
    ) -> Result<Option<u64>, BackendError> {
        self.observe(Read::Size(name.into())).await?;
        self.backend.object_size(addr, name).await
    }

    async fn get_object_range(
        &self,
        addr: &SessionAddr,
        name: &str,
        range: Range<u64>,
    ) -> Result<Option<Vec<u8>>, BackendError> {
        self.observe(Read::Range(name.into(), range.clone()))
            .await?;
        self.backend.get_object_range(addr, name, range).await
    }

    async fn read_head(
        &self,
        addr: &SessionAddr,
    ) -> Result<Option<(Vec<u8>, Version)>, BackendError> {
        self.backend.read_head(addr).await
    }

    async fn get_setup(&self, _: &str) -> Result<Option<Vec<u8>>, BackendError> {
        Err(NOT_PINNED)
    }

    async fn list_setup(&self) -> Result<Vec<String>, BackendError> {
        Err(NOT_PINNED)
    }

    reject_writes! {
        write_head(&SessionAddr, &[u8], Option<Version>, Version) -> Version;
        create_log(&SessionAddr, &Id128, Version) -> ();
        append_log(&SessionAddr, &Id128, &[u8], u64, Version, bool) -> u64;
        truncate_log(&SessionAddr, &Id128, u64, u64, Version) -> ();
        delete_log(&SessionAddr, &Id128, Version) -> ();
        put_object(&SessionAddr, &str, &[u8], Version) -> ();
        sync_objects(&SessionAddr, &Id128, Version) -> ();
        delete_object(&SessionAddr, &str, Version) -> ();
        delete_change(&SessionAddr, &Id128, Version) -> ();
        delete_session(&SessionAddr, Version) -> ();
        put_setup(&str, &[u8]) -> ();
    }
}

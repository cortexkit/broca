use std::future::Future;
use std::io;
use std::path::Path;

use broca_records::session_storage::session_storage_head;
use broca_session_loop::note_owner_bind;
use broca_session_loop::writer::Writer;
use broca_session_store::backend::{LocalBackend, SessionAddr, SessionBackend};
use broca_session_store::head::{self, Head, Residence, SessionTriple};
use broca_session_store::record::{BillingBinding, Record};
use broca_session_store::session::{Position, Session};
use tokio::runtime::{Handle, RuntimeFlavor};

use super::{blocking, triple, StoreRuntime};
use crate::closed_view_load::Slot;
use crate::registry::{ClosedOwnerSession, LineageKey};
use crate::session_cmd::OwnerPayerReply;

pub(crate) fn blocking<T>(work: impl FnOnce() -> T) -> T {
    let mut work = Some(work);
    let mut result = None;
    blocking::section(&mut || result = work.take().map(|work| work()));
    result.expect("the blocking section runs its work")
}

/// Local backend reads and non-barrier appends do not have their own blocking section. The
/// registry's owned task hands its worker back while it drives these local backend operations.
pub(crate) async fn io<T>(work: impl Future<Output = T>) -> T {
    if Handle::current().runtime_flavor() == RuntimeFlavor::MultiThread {
        blocking(|| futures::executor::block_on(work))
    } else {
        work.await
    }
}

pub(crate) struct HeadProof {
    backend: LocalBackend,
    addr: SessionAddr,
    triple: SessionTriple,
    position: Position,
    head_uncertain: bool,
    class: broca_records::session_storage::StorageClass,
}

impl HeadProof {
    pub(crate) async fn read(
        runtime: &StoreRuntime,
        key: &LineageKey,
        addr: SessionAddr,
        stored: &ClosedOwnerSession,
    ) -> Option<Self> {
        if runtime.class_of(key).ok()? != Some(stored.class()) {
            note_owner_bind!("closed head proof", "storage class changed",);
            return None;
        }
        let backend = runtime.backend(stored.class());
        let triple = triple(key);
        let head = checked_head(&backend, runtime, &addr, &triple, stored).await?;
        // A normal head update changes the version and fails checked_head. Also refuse if
        // the fresh head contradicts the projected binding at the same physical position.
        if head.billing_uncertain == Some(true)
            && !stored.binding().is_some_and(BillingBinding::changed)
        {
            note_owner_bind!("closed head proof", "head billing flag without stored lock",);
            return None;
        }
        Some(Self {
            backend,
            addr,
            triple,
            position: stored.position(),
            head_uncertain: head.billing_uncertain == Some(true),
            class: stored.class(),
        })
    }

    pub(crate) async fn confirm(
        self,
        runtime: &StoreRuntime,
        locked: bool,
    ) -> Result<(), OwnerPayerReply> {
        let Position { version, log, len } = self.position;
        // The same backend instance that read the authenticated head checks the log again and
        // syncs it. This confirms durability, not integrity of bytes changed outside broca.
        #[cfg(all(test, feature = "test-clock"))]
        runtime.closed_payer_test.probe(Probe::EmptyAppend);
        if self
            .backend
            .append_log(&self.addr, &log, &[], len, version, true)
            .await
            .ok()
            != Some(len)
        {
            return Err(OwnerPayerReply::LocalFailure);
        }
        if locked && self.head_uncertain && !matches!(self.sync_head_directory(runtime), Ok(true)) {
            return Err(OwnerPayerReply::LocalFailure);
        }
        Ok(())
    }

    pub(crate) async fn write(
        self,
        runtime: &StoreRuntime,
        stored: &ClosedOwnerSession,
        binding: BillingBinding,
        slot: Slot,
        retention_allows: impl FnOnce() -> Result<(), OwnerPayerReply>,
    ) -> Result<(), OwnerPayerReply> {
        #[cfg(all(test, feature = "test-clock"))]
        runtime.closed_payer_test.probe(Probe::TailView);
        let view = Session::view_at(
            runtime.backend(self.class),
            self.addr.clone(),
            &self.triple,
            runtime.deployment(),
            &self.position,
        )
        .await
        .map_err(|_| OwnerPayerReply::Refused)?;
        // A pinned view may ignore a torn or later suffix. Opening a writer over either one or
        // an unfinished change can modify storage before the payer record is even attempted.
        if view.open_log() != (self.position.log, self.position.len)
            || view.operations.open_change.is_some()
        {
            return Err(OwnerPayerReply::Refused);
        }
        drop(view);
        checked_head(&self.backend, runtime, &self.addr, &self.triple, stored)
            .await
            .ok_or(OwnerPayerReply::Refused)?;
        retention_allows()?;

        #[cfg(all(test, feature = "test-clock"))]
        runtime.closed_payer_test.probe(Probe::LoadWriter);
        let mut writer = slot
            .load(Session::load(
                self.backend,
                self.addr,
                &self.triple,
                runtime.deployment(),
            ))
            .await
            .map_err(|_| OwnerPayerReply::LocalFailure)?;
        // Session::append already enforces a barrier for BillingBinding even if the caller
        // requests none. Request it explicitly because the acknowledgement relies on it.
        let appended = writer
            .append(&[Record::BillingBinding(binding.clone())], true)
            .await;
        let confirmed = appended.is_ok()
            && writer
                .writer_snapshot()
                .await
                .is_ok_and(|snapshot| snapshot.binding.as_ref() == Some(&binding));
        #[cfg(all(test, feature = "test-clock"))]
        if confirmed {
            runtime.closed_payer_test.probe(Probe::SnapshotConfirmed);
        }
        #[cfg(all(test, feature = "test-clock"))]
        runtime.closed_payer_test.probe(Probe::CloseWriter);
        let closed = writer.close().await;
        if !confirmed || closed.is_err() {
            return Err(OwnerPayerReply::LocalFailure);
        }
        Ok(())
    }

    fn sync_head_directory(&self, runtime: &StoreRuntime) -> io::Result<bool> {
        let head = session_storage_head(runtime.state_root(), self.class, &self.addr.0);
        let directory = head
            .parent()
            .ok_or_else(|| io::Error::other("head directory is missing"))?;
        blocking(|| {
            #[cfg(all(test, feature = "test-clock"))]
            {
                runtime.closed_payer_test.probe(Probe::DirectorySync);
                if let Some(result) = runtime.closed_payer_test.directory_result() {
                    return result;
                }
            }
            sync_directory(directory)
        })
    }
}

async fn checked_head(
    backend: &LocalBackend,
    runtime: &StoreRuntime,
    addr: &SessionAddr,
    triple: &SessionTriple,
    stored: &ClosedOwnerSession,
) -> Option<Head> {
    let position = stored.position();
    #[cfg(all(test, feature = "test-clock"))]
    runtime.closed_payer_test.probe(Probe::BeforeHeadRead);
    let (sealed, version) = backend
        .read_head(addr)
        .await
        .ok()
        .flatten()
        .or_else(|| head_refusal("head unavailable"))?;
    let (head, _) = head::open(&sealed, runtime.deployment())
        .ok()
        .or_else(|| head_refusal("head did not open"))?;
    let mismatch = if version != position.version {
        Some("version")
    } else if &head.triple != triple
        || head.session_id != stored.session_id()
        || head.incarnation != stored.incarnation()
    {
        Some("recorded identity")
    } else if !matches!(head.residence, Residence::Local(())) {
        Some("local residence")
    } else if head.open_log.as_ref().map(|open| open.change) != Some(position.log) {
        Some("open log")
    } else {
        None
    };
    if let Some(mismatch) = mismatch {
        return head_refusal(mismatch);
    }
    #[cfg(all(test, feature = "test-clock"))]
    runtime.closed_payer_test.probe(Probe::LogEnd);
    if backend.log_end(addr, &position.log).await.ok() != Some(position.len) {
        return head_refusal("log length");
    }
    Some(head)
}

fn head_refusal<T>(check: &'static str) -> Option<T> {
    note_owner_bind!("closed head proof", check);
    None
}

#[cfg(unix)]
fn sync_directory(path: &Path) -> io::Result<bool> {
    broca_session_store::durable::sync_dir(path).map(|()| true)
}

#[cfg(windows)]
fn sync_directory(path: &Path) -> io::Result<bool> {
    broca_owner_only::flush_directory(path)
}

#[cfg(not(any(unix, windows)))]
fn sync_directory(_path: &Path) -> io::Result<bool> {
    Ok(false)
}

#[cfg(all(test, feature = "test-clock"))]
mod hooks;
#[cfg(all(test, feature = "test-clock"))]
pub(crate) use hooks::{Probe, TestHooks};

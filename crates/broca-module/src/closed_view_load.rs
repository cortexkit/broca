//! Admission for expensive stored-session reads, including view builds and cold status replay.

use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};

use broca_session_store::{
    backend::{SessionAddr, SessionBackend},
    head::SessionTriple,
    keys::DeploymentKey,
    metrics,
    session::{Session, SessionError, SessionView},
};
use tokio::sync::{Semaphore, SemaphorePermit};

use crate::startup_memory::Pass;

pub(crate) const MAX_BUILDS: usize = 2;
const LOG_WAIT: Duration = Duration::from_secs(1);

static SLOTS: Semaphore = Semaphore::const_new(MAX_BUILDS);
static IN_FLIGHT: AtomicU64 = AtomicU64::new(0);
static WAITING: AtomicU64 = AtomicU64::new(0);
static LONGEST_WAIT_MS: AtomicU64 = AtomicU64::new(0);

tokio::task_local! {
    static STARTUP_WRITER: Option<Pass>;
}

/// Mark a boot reopen, without holding a slot while waiting for a lease or another opener.
pub(crate) async fn startup_writer<T>(pass: Option<Pass>, open: impl Future<Output = T>) -> T {
    STARTUP_WRITER.scope(pass, open).await
}

pub(crate) fn startup_writer_pass() -> Option<Pass> {
    STARTUP_WRITER.try_with(|pass| *pass).ok().flatten()
}

/// What [`startup_writer`] marked the current task with, for a task it starts. `None` when the
/// current task doesn't reopen a session for the module's start.
pub(crate) fn startup_scope() -> Option<Option<Pass>> {
    STARTUP_WRITER.try_with(|pass| *pass).ok()
}

/// Only the startup writer's disk load shares admission with closed reads. The actor can
/// recover, serve and run without the slot, and foreground opens keep their own admission.
pub(crate) async fn writer_load<T>(address: &str, read: impl Future<Output = T>) -> T {
    if STARTUP_WRITER.try_with(|_| ()).is_ok() {
        load(address, "startup.writer", read).await
    } else {
        read.await
    }
}

#[cfg(test)]
// Tests that deliberately hold slots across awaits must not take each other's last slot.
pub(crate) static CAPACITY_TEST: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

pub(crate) struct Counts {
    pub(crate) in_flight: u64,
    pub(crate) waiting: u64,
    pub(crate) longest_wait_ms: u64,
}

pub(crate) fn counts() -> Counts {
    Counts {
        in_flight: IN_FLIGHT.load(Relaxed),
        waiting: WAITING.load(Relaxed),
        longest_wait_ms: LONGEST_WAIT_MS.load(Relaxed),
    }
}

struct Wait<'a> {
    address: &'a str,
    reason: &'static str,
    started: Instant,
}

impl Drop for Wait<'_> {
    fn drop(&mut self) {
        let elapsed = self.started.elapsed();
        LONGEST_WAIT_MS.fetch_max(elapsed.as_millis() as u64, Relaxed);
        WAITING.fetch_sub(1, Relaxed);
        metrics::waited(metrics::Step::ReadSlot, elapsed);
        if elapsed > LOG_WAIT {
            tracing::info!(session = %self.address, reason = self.reason,
                "stored session view load waited over one second for a slot");
        }
    }
}

pub(crate) struct Slot {
    _permit: SemaphorePermit<'static>,
}

impl Slot {
    /// Release admission at the end of the build, not when the returned view is dropped.
    /// A build must not wait on another view load or an actor while holding admission.
    pub(crate) async fn load<T>(self, read: impl Future<Output = T>) -> T {
        let result = read.await;
        drop(self);
        result
    }
}

impl Drop for Slot {
    fn drop(&mut self) {
        IN_FLIGHT.fetch_sub(1, Relaxed);
    }
}

pub(crate) async fn acquire(address: &str, reason: &'static str) -> Slot {
    let permit = match SLOTS.try_acquire() {
        Ok(permit) => permit,
        Err(_) => {
            WAITING.fetch_add(1, Relaxed);
            let _waiting = Wait {
                address,
                reason,
                started: Instant::now(),
            };
            SLOTS.acquire().await.expect("view load slots stay open")
        }
    };
    IN_FLIGHT.fetch_add(1, Relaxed);
    Slot { _permit: permit }
}

pub(crate) async fn load<T>(
    address: &str,
    reason: &'static str,
    read: impl Future<Output = T>,
) -> T {
    acquire(address, reason).await.load(read).await
}

/// Build an uncached read-only view of the current stored session under the process load limit.
/// The returned view owns no slot, so a caller can inspect it before opening a writer or waiting
/// on an actor.
pub async fn view<B: SessionBackend>(
    backend: B,
    address: &SessionAddr,
    triple: &SessionTriple,
    deployment: &DeploymentKey,
    reason: &'static str,
) -> Result<SessionView<B>, SessionError> {
    load(
        &address.0,
        reason,
        Session::view(backend, address.clone(), triple, deployment),
    )
    .await
}

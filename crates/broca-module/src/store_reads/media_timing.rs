//! Timings for one `session.media_read`; no request parameters enter the report.

use std::cell::Cell;
use std::future::Future;
use std::time::Duration;
use tokio::time::Instant;

/// How this read got the session's picture lookup index.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum MediaIndexOutcome {
    /// This read ran the index build.
    Built,
    /// The index was already in memory, or the read was answered from actor memory or
    /// the verified-bytes cache without scanning.
    Kept,
    /// This read waited for another read's build.
    Waited,
    /// A record of the open log, held in memory, named the picture: no index was needed.
    Recent,
    /// The media index saved with the session's checkpoint named the picture, whether this read
    /// loaded it or found it in memory.
    Saved,
}

impl MediaIndexOutcome {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Built => "built",
            Self::Kept => "kept",
            Self::Waited => "waited",
            Self::Recent => "recent",
            Self::Saved => "saved",
        }
    }
}

#[derive(Clone, Copy, Default)]
pub struct MediaReadTiming {
    pub wait_us: u64,
    pub authorize_us: u64,
    pub migration_us: u64,
    pub expiry_us: u64,
    pub view_us: u64,
    pub actor_us: u64,
    pub lookup_us: u64,
    pub object_io_us: u64,
    pub object_verify_us: u64,
    pub reply_us: u64,
    pub index: Option<MediaIndexOutcome>,
}

tokio::task_local! {
    static TIMING: Cell<MediaReadTiming>;
}

pub fn with_media_timing<F: Future>(enabled: bool, future: F) -> impl Future<Output = F::Output> {
    // Both branches can carry a whole management request, even when timing is off.
    // Box it before building the wrapper so neither branch keeps the request inline.
    let future = Box::pin(future);
    async move {
        if enabled {
            TIMING.scope(Cell::default(), future).await
        } else {
            future.await
        }
    }
}

pub fn current() -> Option<MediaReadTiming> {
    TIMING.try_with(Cell::get).ok()
}

pub enum Phase {
    Wait,
    Authorize,
    Migration,
    Expiry,
    View,
    Actor,
    Lookup,
    Reply,
}

impl Phase {
    pub fn start(self) -> impl Drop {
        Timer(self, TIMING.try_with(|_| Instant::now()).ok())
    }
}

struct Timer(Phase, Option<Instant>);

impl Drop for Timer {
    fn drop(&mut self) {
        let Some(started) = self.1 else { return };
        record(|timing| {
            let total = match self.0 {
                Phase::Wait => &mut timing.wait_us,
                Phase::Authorize => &mut timing.authorize_us,
                Phase::Migration => &mut timing.migration_us,
                Phase::Expiry => &mut timing.expiry_us,
                Phase::View => &mut timing.view_us,
                Phase::Actor => &mut timing.actor_us,
                Phase::Lookup => &mut timing.lookup_us,
                Phase::Reply => &mut timing.reply_us,
            };
            *total += micros(started.elapsed());
        });
    }
}

pub(super) fn object(io: Duration, verify: Duration) {
    record(|timing| {
        timing.object_io_us += micros(io);
        timing.object_verify_us += micros(verify);
    });
}

pub(crate) fn set_index(outcome: MediaIndexOutcome) {
    record(|timing| {
        timing.index = Some(outcome);
    });
}

fn record(update: impl FnOnce(&mut MediaReadTiming)) {
    let _ = TIMING.try_with(|cell| {
        let mut timing = cell.get();
        update(&mut timing);
        cell.set(timing);
    });
}

fn micros(duration: Duration) -> u64 {
    duration.as_micros().min(u128::from(u64::MAX)) as u64
}

#[cfg(test)]
mod tests {
    use super::with_media_timing;

    #[test]
    fn media_timing_wrapper_keeps_request_future_off_stack() {
        let payload = [0_u8; 16 * 1024];
        let request = async move { std::hint::black_box(&payload)[0] };
        let wrapper = with_media_timing(false, request);
        let bytes = std::mem::size_of_val(&wrapper);
        assert!(bytes <= 256, "media timing wrapper: {bytes} bytes");
    }
}

//! Startup memory samples are process-wide. Overlapping work can contribute to the
//! observed change in a session's interval; the events do not claim exclusive attribution.

use std::time::Instant;

use broca_memory_relief::{process_memory, ProcessMemory};

const SESSION_GROWTH_BYTES: u64 = 100_000_000;

#[derive(Clone, Copy)]
pub(crate) enum Pass {
    RestartCandidates,
    ResumedWriterOpens,
    KeyDeferredReopens,
    HeldWithdrawalRecovery,
    FullRetention,
    RequestShapeWarm,
}

impl Pass {
    fn name(self) -> &'static str {
        match self {
            Self::RestartCandidates => "restart_candidates",
            Self::ResumedWriterOpens => "resumed_writer_opens",
            Self::KeyDeferredReopens => "key_deferred_reopens",
            Self::HeldWithdrawalRecovery => "held_withdrawal_recovery",
            Self::FullRetention => "full_retention",
            Self::RequestShapeWarm => "request_shape_warm",
        }
    }

    pub(crate) fn start(self) -> PassMemory {
        let started = Instant::now();
        let before = process_memory().map(|sample| sample.footprint_bytes);
        tracing::info!(target: "startup_memory", pass = self.name(), elapsed_ms = 0_u64,
            footprint_start_bytes = before, "startup pass started");
        PassMemory {
            pass: self,
            started,
            before,
        }
    }

    pub(crate) fn session(self, address: &str) -> SessionMemory<'_> {
        let sample = tracing::enabled!(target: "startup_memory", tracing::Level::INFO)
            .then(|| Window::start(process_memory))
            .flatten();
        SessionMemory {
            pass: self,
            address,
            sample,
            open_log_bytes: None,
        }
    }
}

pub(crate) struct PassMemory {
    pass: Pass,
    started: Instant,
    before: Option<u64>,
}

impl Drop for PassMemory {
    fn drop(&mut self) {
        let elapsed_ms = self.started.elapsed().as_millis() as u64;
        let after = process_memory();
        tracing::info!(target: "startup_memory", pass = self.pass.name(), elapsed_ms,
            footprint_start_bytes = self.before,
            footprint_end_bytes = after.map(|sample| sample.footprint_bytes),
            footprint_peak_bytes = after.map(|sample| sample.peak_bytes),
            "startup pass ended");
    }
}

struct Window {
    started: Instant,
    before: u64,
}

impl Window {
    fn start(probe: impl FnOnce() -> Option<ProcessMemory>) -> Option<Self> {
        let started = Instant::now();
        Some(Self {
            started,
            before: probe()?.footprint_bytes,
        })
    }

    fn growth(&self, probe: impl FnOnce() -> Option<ProcessMemory>) -> Option<u64> {
        let after = probe()?.footprint_bytes;
        (after.saturating_sub(self.before) >= SESSION_GROWTH_BYTES).then_some(after)
    }
}

pub(crate) struct SessionMemory<'a> {
    pass: Pass,
    address: &'a str,
    sample: Option<Window>,
    open_log_bytes: Option<u64>,
}

impl SessionMemory<'_> {
    pub(crate) fn open_log_bytes(&mut self, len: u64) {
        self.open_log_bytes = Some(len);
    }

    /// Returns whether a large increase was logged, so another stage of the same pass
    /// can avoid logging the session a second time.
    pub(crate) fn report(&mut self) -> bool {
        let Some(window) = self.sample.take() else {
            return false;
        };
        let elapsed_ms = window.started.elapsed().as_millis() as u64;
        let Some(after) = window.growth(process_memory) else {
            return false;
        };
        tracing::info!(target: "startup_memory", pass = self.pass.name(), session = %self.address,
            footprint_before_bytes = window.before, footprint_after_bytes = after, elapsed_ms,
            open_log_bytes = self.open_log_bytes, "startup session footprint grew");
        true
    }
}

impl Drop for SessionMemory<'_> {
    fn drop(&mut self) {
        self.report();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn session_footprint_threshold_uses_current_growth_not_lifetime_peak() {
        let sample = |bytes| {
            Some(ProcessMemory {
                footprint_bytes: bytes,
                peak_bytes: 900_000_000,
            })
        };
        let start = || Window::start(|| sample(200_000_000)).unwrap();
        assert_eq!(start().growth(|| sample(299_999_999)), None);
        assert_eq!(start().growth(|| sample(300_000_000)), Some(300_000_000));
        assert_eq!(start().growth(|| sample(300_000_001)), Some(300_000_001));
        assert_eq!(start().growth(|| sample(199_000_000)), None);
        assert_eq!(start().growth(|| None), None);
        assert!(Window::start(|| None).is_none());
    }
}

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
            shape_stage: None,
            log_retained: true,
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) enum ShapeStage {
    Rank,
    Prepare,
}

impl ShapeStage {
    fn name(self) -> &'static str {
        match self {
            Self::Rank => "rank",
            Self::Prepare => "prepare",
        }
    }

    pub(crate) fn session(self, address: &str, log_retained: bool) -> SessionMemory<'_> {
        let mut memory = Pass::RequestShapeWarm.session(address);
        memory.shape_stage = Some(self);
        memory.log_retained = log_retained;
        memory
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
    before: ProcessMemory,
}

impl Window {
    fn start(probe: impl FnOnce() -> Option<ProcessMemory>) -> Option<Self> {
        let started = Instant::now();
        Some(Self {
            started,
            before: probe()?,
        })
    }

    fn growth(&self, probe: impl FnOnce() -> Option<ProcessMemory>) -> Option<u64> {
        let after = probe()?.footprint_bytes;
        (after.saturating_sub(self.before.footprint_bytes) >= SESSION_GROWTH_BYTES).then_some(after)
    }

    fn peak_growth(&self, after: ProcessMemory) -> Option<u64> {
        let growth = after.peak_bytes.saturating_sub(self.before.peak_bytes);
        (growth >= SESSION_GROWTH_BYTES).then_some(growth)
    }
}

pub(crate) struct SessionMemory<'a> {
    pass: Pass,
    address: &'a str,
    sample: Option<Window>,
    open_log_bytes: Option<u64>,
    shape_stage: Option<ShapeStage>,
    log_retained: bool,
}

impl SessionMemory<'_> {
    pub(crate) fn open_log_bytes(&mut self, len: u64) {
        self.open_log_bytes = Some(len);
    }

    /// Returns whether retained growth was logged, so prepare can avoid repeating that event.
    /// A later stage can still set a new process high-water mark.
    pub(crate) fn report(&mut self) -> bool {
        let Some(window) = self.sample.take() else {
            return false;
        };
        let elapsed_ms = window.started.elapsed().as_millis() as u64;
        let Some(after) = process_memory() else {
            return false;
        };
        let stage = self.shape_stage.map(ShapeStage::name);
        if let (Some(stage), Some(growth)) = (stage, window.peak_growth(after)) {
            tracing::info!(target: "startup_memory", pass = self.pass.name(), stage, elapsed_ms,
                lifetime_peak_before_bytes = window.before.peak_bytes,
                lifetime_peak_after_bytes = after.peak_bytes, lifetime_peak_growth_bytes = growth,
                open_log_bytes = self.open_log_bytes, "startup process lifetime high-water mark grew");
        }
        let Some(after) = window.growth(|| Some(after)).filter(|_| self.log_retained) else {
            return false;
        };
        tracing::info!(target: "startup_memory", pass = self.pass.name(), session = %self.address,
            stage, footprint_before_bytes = window.before.footprint_bytes,
            footprint_after_bytes = after, elapsed_ms,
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

    #[test]
    fn session_lifetime_peak_growth_detects_a_peak_after_footprint_fell() {
        let sample = |footprint_bytes, peak_bytes| ProcessMemory {
            footprint_bytes,
            peak_bytes,
        };
        let window = Window::start(|| Some(sample(200_000_000, 900_000_000))).unwrap();
        assert_eq!(window.peak_growth(sample(190_000_000, 900_000_000)), None);
        assert_eq!(window.peak_growth(sample(190_000_000, 999_999_999)), None);
        let after = sample(190_000_000, 1_000_000_000);
        assert_eq!(window.peak_growth(after), Some(100_000_000));
        assert_eq!(window.growth(|| Some(after)), None);
    }
}

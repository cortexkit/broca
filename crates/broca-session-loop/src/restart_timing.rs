//! Timings shared by the actor, executor and loop before a restart pause ends.

use std::{future::Future, time::Duration};

use broca_protocol::{BindIdentity, PauseReason};
use broca_session_store::fold::operations::Run;
use tokio::time::Instant;

const SLOW_PHASE: Duration = Duration::from_secs(1);

pub struct RestartTiming(Option<(String, String)>);

impl RestartTiming {
    pub fn new(bind: &BindIdentity, run_id: &str, restarting: bool) -> Self {
        Self(restarting.then(|| (broca_core::session_addr(bind), run_id.to_owned())))
    }

    pub fn from_run(bind: &BindIdentity, run: Option<&Run>) -> Self {
        match run {
            Some(run) if run.finished.is_none() && run.paused == Some(PauseReason::Restart) => {
                Self::new(bind, &run.run_id, true)
            }
            _ => Self(None),
        }
    }

    pub fn start(&self) -> Option<Instant> {
        self.0.as_ref().map(|_| Instant::now())
    }

    pub fn finish(&self, phase: &'static str, started: Option<Instant>) {
        let (Some((session, run_id)), Some(elapsed)) = (&self.0, started.map(|s| s.elapsed()))
        else {
            return;
        };
        if elapsed > SLOW_PHASE {
            tracing::info!(target: "lifecycle", %session, %run_id, phase,
                elapsed_ms = elapsed.as_millis() as u64, "store restart resume phase");
        }
    }

    /// Runs `work` and logs it as `phase` when it is slow. `work` is boxed before the returned
    /// future exists, so a caller's future holds a pointer instead of `work`'s whole state:
    /// the resume futures that call this are deep enough that inlining them overflows the
    /// stack of a debug test thread.
    pub fn measure<'a, F: Future + 'a>(
        &'a self,
        phase: &'static str,
        work: F,
    ) -> impl Future<Output = F::Output> + 'a {
        let work = Box::pin(work);
        async move {
            let started = self.start();
            let result = work.await;
            self.finish(phase, started);
            result
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn logs_only_restart_phases_exceeding_one_second() {
        let bind = BindIdentity::new("/synthetic", "timing", "session");
        let restart = RestartTiming::new(&bind, "run-test", true);
        let fresh = RestartTiming::new(&bind, "run-test", false);
        let (_, events) = broca_test_support::capture_logs(async {
            for (timing, phase, ms) in [
                (&restart, "at_limit", 1_000),
                (&restart, "past_limit", 1_001),
                (&fresh, "not_restarting", 1_001),
            ] {
                timing
                    .measure(phase, tokio::time::advance(Duration::from_millis(ms)))
                    .await;
            }
        })
        .await;
        let [event] = events.as_slice() else {
            panic!("expected one slow restart phase, got {events:?}");
        };
        assert_eq!(event.target, "lifecycle");
        assert_eq!(event.level, tracing::Level::INFO);
        assert_eq!(event.message(), "store restart resume phase");
        assert_eq!(event.fields["session"], broca_core::session_addr(&bind));
        assert_eq!(event.fields["run_id"], "run-test");
        assert_eq!(event.fields["phase"], "past_limit");
        assert_eq!(event.fields["elapsed_ms"], "1001");
    }
}

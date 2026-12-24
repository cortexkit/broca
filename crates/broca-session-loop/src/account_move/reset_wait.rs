//! Waiting inside a step while routing has a saved reset used (see
//! `broca_core::saved_reset_wait`). The step keeps its place in the process and writes no
//! record: a pause would end the run's task, which is much work for a few seconds.

use broca_core::output_events::OutputEvent;
use broca_protocol::provider::{
    retry_status_display, AwaitParty, InFlightStep, RunAwaits, RunStatusStepPhase,
};
use broca_protocol::{RunId, StepId};

use crate::run::Seams;

/// One step's wait at one usage wall, from routing's first such answer until the step goes on or
/// gives up. Meanwhile `run.status` shows the step as it shows a retry's backoff.
pub(super) struct ResetWait<'a, P, T> {
    seams: &'a Seams<'a, P, T>,
    run_id: RunId,
    first_ms: u64,
}

impl<'a, P, T> ResetWait<'a, P, T> {
    /// Starts at `now_ms`. `attempt` is the ordinal the step's next attempt will have.
    pub(super) fn start(
        seams: &'a Seams<'a, P, T>,
        run_id: &str,
        step_id: u64,
        attempt: u32,
        now_ms: u64,
    ) -> Self {
        if let Some(progress) = &seams.step_progress {
            let mut step = InFlightStep {
                retry_awaits: None,
                report_awaits: true,
                step_id: StepId(step_id),
                started_at_ms: now_ms,
                attempt,
                attempt_started_at_ms: now_ms,
                liveness: Default::default(),
                last_content_at_ms: None,
                max_content_gap_ms: None,
                max_content_gap_ended_at_ms: None,
                request: Default::default(),
            };
            step.liveness.phase = Some(RunStatusStepPhase::Unknown("retrying".into()));
            *progress.lock().unwrap() = Some(step);
        }
        Self {
            seams,
            run_id: RunId(run_id.to_owned()),
            first_ms: now_ms,
        }
    }

    /// When to ask again after an answer at `now_ms` naming `named_ms`; `None` once the step
    /// has waited too long.
    pub(super) fn ask_again_at(&self, now_ms: u64, named_ms: u64) -> Option<u64> {
        broca_core::saved_reset_wait::ask_again_at(self.first_ms, now_ms, named_ms)
    }

    /// Waits until `at_ms`. False when the run was cancelled or asked to stop meanwhile.
    pub(super) async fn until(&self, at_ms: u64, clock: Option<&broca_core::Clock>) -> bool {
        let mut awaits = RunAwaits::new(AwaitParty::Runner, self.first_ms);
        awaits.next_ms = Some(at_ms);
        awaits.reason = Some("rate_limited".to_owned().into());
        if let Some(progress) = &self.seams.step_progress {
            if let Some(step) = progress.lock().unwrap().as_mut() {
                step.retry_awaits = Some(Box::new(awaits.clone()));
            }
        }
        tokio::select! {
            biased;
            () = self.seams.cancel.cancelled() => false,
            () = self.seams.stop.cancelled() => false,
            () = async {
                self.show(Some(&awaits)).await;
                self.sleep_until(at_ms, clock).await;
            } => true,
        }
    }

    /// Tells the subscribers that the wait is over.
    pub(super) async fn finish(self) {
        self.show(None).await;
    }

    async fn show(&self, awaits: Option<&RunAwaits>) {
        let event = retry_status_display(self.run_id.clone(), awaits, (self.seams.now_ms)());
        if let Some(ordered) = self.seams.ordered {
            ordered.publish(event.clone());
        }
        if let Some(out) = self.seams.out {
            let _ = out.send(OutputEvent::Display(event)).await;
        }
    }

    async fn sleep_until(&self, at_ms: u64, clock: Option<&broca_core::Clock>) {
        let left = |now_ms: u64| std::time::Duration::from_millis(at_ms.saturating_sub(now_ms));
        let Some(clock) = clock else {
            return tokio::time::sleep(left((self.seams.now_ms)())).await;
        };
        let mut changes = clock.subscribe();
        while clock.now_ms() < at_ms {
            tokio::select! {
                () = tokio::time::sleep(left(clock.now_ms())) => {}
                _ = changes.changed() => {}
            }
        }
    }
}

impl<P, T> Drop for ResetWait<'_, P, T> {
    /// The step's next attempt publishes its own progress.
    fn drop(&mut self) {
        if let Some(progress) = &self.seams.step_progress {
            *progress.lock().unwrap() = None;
        }
    }
}

//! Ephemeral status while the attempt driver owns a retry delay.

use super::*;
use broca_protocol::provider::{network_wait_message, AwaitParty, RunAwaits, RunStatusStepPhase};

pub(super) struct Backoff<'a> {
    pub(super) seal: &'a StepSeal<'a>,
    pub(super) cancel: &'a CancellationToken,
    pub(super) tx: &'a mpsc::Sender<NormalizedEvent>,
    pub(super) clock: &'a RetryClock,
}

impl Backoff<'_> {
    /// Cancel, a closed receiver or the shutdown seal interrupts a backoff. Accepting drain
    /// and in-place upgrade do not interrupt the step on their own.
    pub(super) async fn wait(
        &self,
        run_id: Option<&str>,
        error: &ProviderError,
        delay: Duration,
        next_attempt: u32,
    ) -> Option<Duration> {
        let wait = Wait::new(self.seal, run_id, error, delay, next_attempt);
        self.wait_as(wait, delay).await
    }

    /// [`Self::wait`] for a request that couldn't be sent at all. The status names the network,
    /// since no provider said anything that could be quoted.
    pub(super) async fn wait_for_network(
        &self,
        run_id: Option<&str>,
        error: &ProviderError,
        delay: Duration,
        next_attempt: u32,
    ) -> Option<Duration> {
        let mut wait = Wait::new(self.seal, run_id, error, delay, next_attempt);
        if let Some(wait) = &mut wait {
            wait.wait.message = Some(network_wait_message());
        }
        self.wait_as(wait, delay).await
    }

    async fn wait_as(&self, mut wait: Option<Wait>, delay: Duration) -> Option<Duration> {
        let started = self.clock.mark();
        self.unless_stopped(async {
            if delay >= Duration::from_secs(1) {
                if let Some(wait) = &mut wait {
                    wait.publish(self.tx).await;
                }
            }
            let sleep = self.clock.sleep(delay);
            tokio::pin!(sleep);
            if delay < Duration::from_secs(1) && wait.is_some() {
                tokio::select! {
                    _ = &mut sleep => return,
                    _ = tokio::time::sleep(Duration::from_secs(1)) => {
                        if let Some(wait) = &mut wait { wait.publish(self.tx).await; }
                    }
                }
            }
            sleep.await;
        })
        .await?;
        self.finish(wait).await?;
        Some(self.clock.elapsed_since(started))
    }

    /// Waits until this computer has a network again, for a request to `url` that couldn't
    /// connect or lost its connection at `failed_at` (`since_ms` in wall time). No attempt is out
    /// meanwhile, and the run may take the step back. Says whether it had to wait, or `None` when
    /// the step was stopped. `waiting` is called when the wait begins.
    pub(super) async fn until_there_is_a_network(
        &self,
        network: &network::Network,
        url: &str,
        run_id: Option<&str>,
        (failed_at, since_ms): (Instant, u64),
        waiting: impl FnOnce(),
    ) -> Option<bool> {
        if self
            .unless_stopped(network.is_there(url, failed_at))
            .await?
        {
            return Some(false);
        }
        waiting();
        let mut wait = Wait::without_a_network(self.seal, run_id, since_ms);
        // Lowered on every way out, a dropped step included.
        let unsent = Unsent::wait(self.seal);
        self.unless_stopped(async {
            if let Some(wait) = &mut wait {
                wait.publish(self.tx).await;
            }
            loop {
                self.clock.sleep(network::ASK_AGAIN).await;
                if network.is_there(url, failed_at).await {
                    break;
                }
            }
        })
        .await?;
        drop(unsent);
        self.finish(wait).await?;
        Some(true)
    }

    /// `work`'s result, or `None` once a cancel, a closed receiver or the shutdown seal stops
    /// the step first.
    async fn unless_stopped<T>(&self, work: impl std::future::Future<Output = T>) -> Option<T> {
        tokio::select! {
            biased;
            _ = self.cancel.cancelled() => None,
            _ = self.tx.closed() => None,
            _ = self.seal.tripped() => {
                // No attempt is in flight, so none is handed over; the actor aborts the run.
                self.tx.closed().await;
                None
            }
            done = work => Some(done),
        }
    }

    async fn finish(&self, wait: Option<Wait>) -> Option<()> {
        if let Some(wait) = wait {
            tokio::select! {
                biased;
                _ = self.cancel.cancelled() => return None,
                _ = self.seal.tripped() => {
                    self.tx.closed().await;
                    return None;
                }
                _ = wait.finish(self.tx) => {}
            }
        }
        Some(())
    }

    pub(super) async fn reset_display(&self) -> bool {
        tokio::select! {
            biased;
            _ = self.cancel.cancelled() => false,
            _ = self.seal.tripped() => {
                self.tx.closed().await;
                false
            }
            result = self.tx.send(NormalizedEvent::Display(DisplayEvent::DisplayReset)) => result.is_ok(),
        }
    }
}

/// Tells the run, for as long as it lives, that the step waits with no request out.
struct Unsent<'a>(&'a StepSeal<'a>);

impl<'a> Unsent<'a> {
    fn wait(seal: &'a StepSeal<'a>) -> Self {
        seal.set_waits_unsent(true);
        Self(seal)
    }
}

impl Drop for Unsent<'_> {
    fn drop(&mut self) {
        self.0.set_waits_unsent(false);
    }
}

pub(super) struct Wait {
    progress: broca_core::provider::LiveStepProgress,
    run_id: broca_protocol::RunId,
    wait: RunAwaits,
    published: bool,
}

impl Wait {
    pub(super) fn new(
        seal: &StepSeal<'_>,
        run_id: Option<&str>,
        error: &ProviderError,
        delay: Duration,
        attempt: u32,
    ) -> Option<Self> {
        let since = now_millis();
        let mut wait = RunAwaits::new(AwaitParty::Runner, since);
        wait.message = broca_protocol::provider::await_message(error);
        wait.next_ms = Some(since.saturating_add(delay.as_millis().try_into().unwrap_or(u64::MAX)));
        wait.attempt = Some(attempt);
        wait.reason = Some(
            match error.status {
                Some(429) => "rate_limited",
                Some(503 | 529) => "server_busy",
                _ => "provider_retry",
            }
            .to_owned()
            .into(),
        );
        Self::showing(seal, run_id, wait)
    }

    /// A wait whose end nobody can name, so it says no time.
    fn without_a_network(seal: &StepSeal<'_>, run_id: Option<&str>, since_ms: u64) -> Option<Self> {
        let mut wait = RunAwaits::new(AwaitParty::Runner, since_ms);
        wait.message = Some(network_wait_message());
        wait.reason = Some("no_network".to_owned().into());
        Self::showing(seal, run_id, wait)
    }

    fn showing(seal: &StepSeal<'_>, run_id: Option<&str>, wait: RunAwaits) -> Option<Self> {
        let progress = seal.progress.as_ref()?;
        let run_id = broca_protocol::RunId(run_id?.to_owned());
        let mut live = progress.lock().unwrap();
        let step = live.as_mut()?;
        if !step.report_awaits {
            return None;
        }
        step.liveness.phase = Some(RunStatusStepPhase::Unknown("retrying".into()));
        drop(live);
        Some(Self {
            progress: Arc::clone(progress),
            run_id,
            wait,
            published: false,
        })
    }

    pub(super) async fn publish(&mut self, tx: &mpsc::Sender<NormalizedEvent>) {
        self.published = true;
        if let Some(step) = self.progress.lock().unwrap().as_mut() {
            step.retry_awaits = Some(Box::new(self.wait.clone()));
        }
        // Old readers decode run_status as a display reset. These frames are sent only after
        // abandoning an attempt and before the next attempt, never during a live generation.
        let event = self.event(Some(self.wait.clone()));
        let _ = tx.send(NormalizedEvent::Display(event)).await;
    }

    pub(super) async fn finish(self, tx: &mpsc::Sender<NormalizedEvent>) {
        self.clear();
        if self.published {
            let _ = tx.send(NormalizedEvent::Display(self.event(None))).await;
        }
    }

    fn clear(&self) {
        if let Some(step) = self.progress.lock().unwrap().as_mut() {
            step.retry_awaits = None;
            if step
                .liveness
                .phase
                .as_ref()
                .is_some_and(|phase| phase.as_str() == "retrying")
            {
                step.liveness.phase = None;
            }
        }
    }

    fn event(&self, awaits: Option<RunAwaits>) -> DisplayEvent {
        broca_protocol::provider::retry_status_display(
            self.run_id.clone(),
            awaits.as_ref(),
            now_millis(),
        )
    }
}

impl Drop for Wait {
    fn drop(&mut self) {
        self.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn progress(report_awaits: bool) -> broca_core::provider::LiveStepProgress {
        Arc::new(std::sync::Mutex::new(Some(
            broca_protocol::provider::InFlightStep {
                report_awaits,
                retry_awaits: None,
                step_id: StepId(1),
                started_at_ms: 1,
                attempt: 0,
                attempt_started_at_ms: 1,
                liveness: Default::default(),
                last_content_at_ms: None,
                max_content_gap_ms: None,
                max_content_gap_ended_at_ms: None,
                request: Default::default(),
            },
        )))
    }

    fn seal(progress: &broca_core::provider::LiveStepProgress) -> StepSeal<'_> {
        StepSeal {
            progress: Some(progress),
            seal: None,
            step_id: StepId(1),
            cache_ttl_ms: None,
            first_attempt: 0,
            route: broca_core::refusal_fallback::StepRoute::Source,
            notes_sends: true,
            stages_sends: false,
        }
    }

    #[tokio::test]
    async fn run_awaits_transport_retries_classify_and_clear_before_the_next_attempt() {
        for (status, reason) in [
            (Some(429), "rate_limited"),
            (Some(503), "server_busy"),
            (Some(529), "server_busy"),
            (Some(500), "provider_retry"),
            (None, "provider_retry"),
        ] {
            let progress = progress(true);
            let mut error = transport_error("a transport diagnostic of unknown origin");
            error.status = status;
            let mut wait = Wait::new(
                &seal(&progress),
                Some("r1"),
                &error,
                Duration::from_secs(2),
                2,
            )
            .unwrap();
            assert_eq!(wait.wait.next_ms, Some(wait.wait.since_ms + 2000));
            assert_eq!(wait.wait.attempt, Some(2));
            assert_eq!(
                wait.wait.reason.clone().map(String::from).as_deref(),
                Some(reason)
            );
            assert!(wait.wait.message.is_none());
            let (tx, mut rx) = mpsc::channel(4);
            wait.publish(&tx).await;
            assert!(progress
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .retry_awaits
                .is_some());
            assert!(matches!(
                rx.recv().await.unwrap(),
                NormalizedEvent::Display(DisplayEvent::RunStatus {
                    awaits: Some(_),
                    ..
                })
            ));
            wait.finish(&tx).await;
            assert!(progress
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .retry_awaits
                .is_none());
            assert!(matches!(
                rx.recv().await.unwrap(),
                NormalizedEvent::Display(DisplayEvent::RunStatus { awaits: None, .. })
            ));
        }
        let progress = progress(false);
        assert!(Wait::new(
            &seal(&progress),
            Some("r1"),
            &transport_error("legacy"),
            Duration::from_secs(2),
            2
        )
        .is_none());
    }

    /// While a request can't be sent, the step's status says that it waits for the network, and an
    /// ordinary retry whose failure can't be quoted still says nothing.
    #[tokio::test]
    async fn run_awaits_transport_names_the_network_it_waits_for() {
        let progress = progress(true);
        let seal = seal(&progress);
        let (tx, mut rx) = mpsc::channel(8);
        let cancel = CancellationToken::new();
        let clock = RetryClock {
            virtual_waits: Some(Arc::default()),
            ..RetryClock::default()
        };
        let backoff = Backoff {
            seal: &seal,
            cancel: &cancel,
            tx: &tx,
            clock: &clock,
        };
        let error = transport_error("connection refused");
        let delay = Duration::from_secs(2);
        backoff.wait_for_network(Some("r1"), &error, delay, 2).await;
        backoff.wait(Some("r1"), &error, delay, 3).await;
        let mut messages = Vec::new();
        while let Ok(NormalizedEvent::Display(DisplayEvent::RunStatus { awaits, .. })) =
            rx.try_recv()
        {
            let awaits = awaits.map(serde_json::to_value).transpose().unwrap();
            messages.extend(awaits.map(|awaits| awaits.get("message").cloned()));
        }
        assert_eq!(
            messages,
            [
                Some(serde_json::json!({
                    "text": "Waiting for the network.", "from": "runner"
                })),
                None
            ]
        );
    }

    /// The two minutes that the provider asked for passed while the computer slept. The wait ends at
    /// the wake, once, and only the time awake counts against the limit on retries.
    #[tokio::test(start_paused = true)]
    async fn a_retry_delay_that_passed_in_a_sleep_ends_at_the_wake() {
        let progress = progress(true);
        let seal = seal(&progress);
        let (tx, _rx) = mpsc::channel(8);
        let cancel = CancellationToken::new();
        let clock = RetryClock::default();
        let backoff = Backoff {
            seal: &seal,
            cancel: &cancel,
            tx: &tx,
            clock: &clock,
        };
        let mut error = transport_error("too many requests");
        error.status = Some(429);
        let started = Instant::now();
        let watcher = tokio::spawn(broca_core::clock::watch_for_wakes());
        let evening = tokio::spawn(async {
            tokio::time::sleep(Duration::from_secs(2)).await;
            broca_core::clock::pretend_sleep(Duration::from_secs(8 * 60 * 60));
        });
        let spent = backoff
            .wait(Some("r1"), &error, Duration::from_secs(120), 2)
            .await
            .expect("nothing stopped the step");
        assert!(started.elapsed() < Duration::from_secs(20), "{spent:?}");
        assert_eq!(spent, started.elapsed());
        evening.await.unwrap();
        watcher.abort();
    }

    #[tokio::test]
    async fn run_awaits_transport_cancel_drops_the_in_memory_wait() {
        let progress = progress(true);
        let mut wait = Wait::new(
            &seal(&progress),
            Some("r1"),
            &transport_error("cancelled"),
            Duration::from_secs(2),
            2,
        )
        .unwrap();
        let (tx, _rx) = mpsc::channel(4);
        wait.publish(&tx).await;
        drop(wait);
        assert!(progress
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .retry_awaits
            .is_none());
    }
}

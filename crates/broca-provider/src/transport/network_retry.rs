//! A separate retry clock for model requests that could not be sent at all, and the wait for a
//! network, which a request that lost its connection takes too.

use super::certificate::{HostRefusals, Refusal};
use super::*;
use cortexkit_tls::Fault;

// Give a provider that can't be reached time to come back. The first failure fixes the cutoff:
// no retry may start at or after it, but a send already in progress can finish. Time in which
// this computer has no network at all doesn't count, and a new cutoff is fixed after it.
const NETWORK_RETRY_WINDOW: Duration = Duration::from_secs(30 * 60);
// Back off to minute-scale probes so an outage does not keep all waiting runs dialing.
pub(super) const NETWORK_RETRY_CAP: Duration = Duration::from_secs(60);

pub(super) struct NetworkRetry {
    refusals: Arc<HostRefusals>,
    network: Arc<network::Network>,
    /// What refuses the connection, since when, and for how long the step waits for it when that is
    /// shorter than an outage. A failure of another kind or cause starts it afresh.
    refused: Option<(Refusal, RetryMark, Option<Duration>)>,
    first_failure: Option<RetryMark>,
    next_delay: Option<Duration>,
    pending_error: Option<ProviderError>,
    reported_exit: bool,
}

pub(super) fn is_unconnectable(failure: &AttemptFailure, trace: &AttemptTrace) -> bool {
    failure.outcome == AttemptOutcome::ConnectFailed
        && !trace.model_request_may_be_written
        && !failure.retry_forbidden
        && failure.error.class.step_reissuable()
}

/// Whether an attempt ended because its connection was lost, or was silent until its time ran out.
/// Keepalives until the content deadline come from a provider that is there, and one that named a
/// time for the retry has answered.
fn lost_connection(failure: &AttemptFailure) -> bool {
    failure.cause == Some(AttemptCause::TransportTransient)
        && failure.outcome != AttemptOutcome::ContentTimeout
        && failure.error.retry_after_secs.is_none()
}

fn allows_network_wait(request: &PreparedHttpRequest) -> bool {
    request
        .before_attempt
        .as_ref()
        .is_none_or(|gate| gate.allows_network_wait())
}

fn exhausted_error(mut error: ProviderError, reason: &str) -> ProviderError {
    if Refusal::of(&error).is_some() {
        error.class = ErrorClass::Permanent;
    } else {
        name_connect_failure(&mut error, reason);
    }
    error
}

fn first_delay(request: &PreparedHttpRequest) -> Duration {
    if codex_retry::applies(request.family) {
        codex_retry::INITIAL_CONNECTION_RETRY_DELAY
    } else {
        attempt_policy::BASE_RETRY_DELAY
    }
}

impl NetworkRetry {
    pub(super) fn new(client: &ProviderHttpClient) -> Self {
        Self {
            refusals: Arc::clone(&client.refusals),
            network: Arc::clone(&client.network),
            refused: None,
            first_failure: None,
            next_delay: None,
            pending_error: None,
            reported_exit: false,
        }
    }

    pub(super) fn in_outage(&self) -> bool {
        self.next_delay.is_some()
    }

    pub(super) fn observe_recovery(&mut self, request: &PreparedHttpRequest) {
        if self.next_delay.take().is_some() {
            self.report_exit(request, "ordinary retry policy resumed");
        }
    }

    pub(super) async fn wait(
        &mut self,
        backoff: &retry_wait::Backoff<'_>,
        request: &PreparedHttpRequest,
        failed_at: RetryMark,
        error: ProviderError,
        next_attempt: u32,
    ) -> Result<bool, ProviderError> {
        if !allows_network_wait(request) {
            // End only this request. A caller that allows waiting still gets its own window.
            record_decision("not_retryable", "network_wait_disabled");
            return Err(exhausted_error(error, "connection failed"));
        }
        if self.first_failure.is_none() {
            self.first_failure = Some(failed_at);
            log_wait(request, "waiting for the network");
        }
        let refusal = Refusal::of(&error);
        if refusal.as_ref() != self.refused.as_ref().map(|(refusal, ..)| refusal) {
            self.refused = refusal.map(|refusal| {
                let window = self.refusals.window(&request.url, &refusal);
                (refusal, failed_at, window)
            });
        }
        match self
            .wait_out_outage(backoff, request, failed_at, &error)
            .await
        {
            None => return Ok(false),
            Some(false) => {}
            // The request goes out at once. Should it fail again, the provider gets the
            // whole `NETWORK_RETRY_WINDOW`.
            Some(true) => {
                self.first_failure = Some(backoff.clock.mark());
                self.pending_error = None;
                return Ok(backoff.reset_display().await);
            }
        }
        let nominal_delay = self.next_delay.unwrap_or_else(|| first_delay(request));
        self.next_delay = Some((nominal_delay * 2).min(NETWORK_RETRY_CAP));
        let remaining = self.remaining(backoff.clock);
        if !remaining.is_zero() {
            let jitter = if codex_retry::applies(request.family) {
                codex_retry::jitter()
            } else {
                retry_jitter()
            };
            let delay = nominal_delay
                .mul_f64(jitter)
                .min(NETWORK_RETRY_CAP)
                .min(remaining);
            record_decision("retrying", "network_wait");
            if backoff
                .wait_for_network(request.run_id.as_deref(), &error, delay, next_attempt)
                .await
                .is_none()
            {
                return Ok(false);
            }
        }
        self.pending_error = Some(error);
        if let Some(error) = self.take_expired(backoff.clock, request) {
            return Err(error);
        }
        Ok(backoff.reset_display().await)
    }

    /// Waits `delay` before a failed attempt is sent again. If its connection was lost because this
    /// computer has no network, the step waits for one instead, and the retry then goes out at
    /// once. Returns the time that counts as spent on retries, which the wait for a network
    /// doesn't, or `None` when the step was stopped meanwhile.
    pub(super) async fn wait_to_resend(
        &mut self,
        backoff: &retry_wait::Backoff<'_>,
        request: &PreparedHttpRequest,
        failure: &AttemptFailure,
        trace: &AttemptTrace,
        delay: Duration,
    ) -> Option<Duration> {
        if self.outage_passed(backoff, request, failure).await? {
            return Some(Duration::ZERO);
        }
        let run_id = request.run_id.as_deref();
        let next_attempt = trace.attempt_ordinal.saturating_add(2);
        backoff
            .wait(run_id, &failure.error, delay, next_attempt)
            .await
    }

    /// Waits while this computer has no network, if the failed attempt lost its connection. Says
    /// whether there was a wait, after which the request can go out at once, or `None` when the
    /// step was stopped meanwhile.
    pub(super) async fn outage_passed(
        &mut self,
        backoff: &retry_wait::Backoff<'_>,
        request: &PreparedHttpRequest,
        failure: &AttemptFailure,
    ) -> Option<bool> {
        let waited = lost_connection(failure)
            && self
                .wait_out_outage(backoff, request, backoff.clock.mark(), &failure.error)
                .await?;
        if waited {
            // A provider that can't be reached afterwards gets the whole `NETWORK_RETRY_WINDOW`.
            self.first_failure = None;
        }
        Some(waited)
    }

    /// Waits while this computer has no network, in a step that waits out outages. Says whether
    /// there was a wait, or `None` when the step was stopped meanwhile.
    async fn wait_out_outage(
        &mut self,
        backoff: &retry_wait::Backoff<'_>,
        request: &PreparedHttpRequest,
        failed_at: RetryMark,
        error: &ProviderError,
    ) -> Option<bool> {
        // Whatever refused the connection could be reached.
        if !backoff.seal.waits_out_outages()
            || !allows_network_wait(request)
            || Refusal::of(error).is_some()
            || !self.network.can_tell(&request.url)
        {
            return Some(false);
        }
        let run_id = request.run_id.as_deref();
        let mut waits = false;
        let waited = backoff
            .until_there_is_a_network(
                &self.network,
                &request.url,
                run_id,
                (failed_at.at, now_millis()),
                || {
                    waits = true;
                    record_decision("retrying", "no_network");
                    tracing::info!(
                        target: "provider",
                        provider = provider_of(request),
                        run_id,
                        "a model step waits until this computer has a network"
                    );
                },
            )
            .await;
        if waits {
            tracing::info!(
                target: "provider",
                provider = provider_of(request),
                run_id,
                waited_ms = backoff.clock.elapsed_since(failed_at).as_millis() as u64,
                network = waited.is_some(),
                "a model step stopped waiting for a network"
            );
        }
        if waited == Some(true) {
            self.next_delay = Some(first_delay(request));
        }
        waited
    }

    /// Also checked just before a retry starts, since preparing it can take time.
    pub(super) fn take_expired(
        &mut self,
        clock: &RetryClock,
        request: &PreparedHttpRequest,
    ) -> Option<ProviderError> {
        if self.pending_error.is_none() || !self.remaining(clock).is_zero() {
            return None;
        }
        let error = self.pending_error.take()?;
        self.report_exit(request, "network wait expired");
        record_decision("wall_exhausted", "network_wait_expired");
        if let Some(refusal) = Refusal::of(&error) {
            self.refusals.gave_up(&request.url, refusal);
        }
        Some(exhausted_error(
            error,
            "connection failed after waiting for the network",
        ))
    }

    pub(super) fn starting_attempt(&mut self) {
        self.pending_error = None;
    }

    fn remaining(&self, clock: &RetryClock) -> Duration {
        let left = |window: Duration, since: Option<RetryMark>| {
            window.saturating_sub(since.map_or(Duration::ZERO, |start| clock.elapsed_since(start)))
        };
        let outage = left(NETWORK_RETRY_WINDOW, self.first_failure);
        match self.refused {
            Some((_, since, Some(window))) => outage.min(left(window, Some(since))),
            _ => outage,
        }
    }

    fn report_exit(&mut self, request: &PreparedHttpRequest, event: &'static str) {
        if !self.reported_exit {
            self.reported_exit = true;
            log_wait(request, event);
        }
    }
}

/// The error of a step that ends because no connection could be made, after what `reason` says. An
/// error that names the proxy keeps its code and its sentence.
pub(super) fn name_connect_failure(error: &mut ProviderError, reason: &str) {
    error.class = ErrorClass::Transient;
    if error.provider_code.as_deref() == Some(Fault::ProxyUnreachable.as_str()) {
        return;
    }
    error.provider_code = Some("connection_failed".into());
    error.message = format!("{reason}: {}", error.message);
}

fn provider_of(request: &PreparedHttpRequest) -> Option<&str> {
    request
        .cache_model
        .as_deref()
        .and_then(|route| route.split_once('/'))
        .map(|(provider, _)| provider)
        .or_else(|| {
            request
                .family
                .as_ref()
                .map(crate::spec::WireFamilyId::wire_name)
        })
}

/// The provider's name in a text for a person.
pub(super) fn provider_name(request: &PreparedHttpRequest) -> &str {
    provider_of(request).unwrap_or("the provider")
}

fn log_wait(request: &PreparedHttpRequest, event: &'static str) {
    let provider = provider_of(request);
    tracing::info!(
        target: "provider",
        provider,
        model = request.wire_model_id.as_deref(),
        run_id = request.run_id.as_deref(),
        event,
        "model step network wait"
    );
}

fn record_decision(_action: &str, _reason: &str) {
    #[cfg(test)]
    attempt_test_hooks::record(attempt_test_hooks::Event::Decision {
        action: _action.to_owned(),
        reason: _reason.to_owned(),
    });
}

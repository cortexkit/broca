//! The one uncompressed resend, inside the same attempt, of a request whose compressed form the
//! provider refused.

use super::*;

impl AttemptTrace {
    /// The facts every response head gives the attempt's record.
    pub(super) fn note_response(&mut self, response: &reqwest::Response) {
        self.http_status = Some(response.status().as_u16());
        self.account_observation.ratelimit_headers = ratelimit_unified_headers(response.headers());
        self.content_type = response
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .map(|value| String::from_utf8_lossy(value.as_bytes()).into_owned());
    }
}

/// Send the identity body. `trace` holds the refused send, and `unsent_trace` the attempt as it
/// was before that send.
pub(super) async fn send(
    client: &ProviderHttpClient,
    request: &PreparedHttpRequest,
    limits: (Duration, Option<Duration>),
    trace: &mut AttemptTrace,
    unsent_trace: AttemptTrace,
) -> Result<(reqwest::Response, StepDeadlines), AttemptFailure> {
    content_gaps::log_sse_attempt(trace, true);
    if trace.attempt_hook.is_some() {
        let digest = RequestDigest::of(&request.body);
        trace.cache_evidence = trace
            .cache_work
            .finish(
                request,
                &digest.sha256,
                trace.sent_at_ms,
                trace.served_account_ref.clone(),
            )
            .await;
        trace
            .settle_send(
                &digest,
                AttemptOutcome::HttpError,
                Some(BillingAttemptOutcome::CompressionRefused),
            )
            .await
            .map_err(|error| {
                AttemptFailure::transport_without_reissue(error, AttemptOutcome::ProviderError)
            })?;
    }
    // Keep the refused send in `trace` during this preflight and, without a journal, during
    // preparation and the final check. A cancellation in any of these waits still records it.
    let allowed = async {
        trace.ask_send_check(client).await?;
        if trace.attempt_hook.is_none() && client.send_check.has_handoff() {
            trace.prepare_http_handoff(client).await
        } else {
            Ok(None)
        }
    }
    .await;
    let mut refused = std::mem::replace(trace, unsent_trace);
    trace.model_request_may_be_written = true; // The refused compressed send already reached the provider.
    trace.send_index = 2;
    let sent = match allowed {
        Ok(claim) => {
            trace.cache_work.prepare(request);
            send_attempt(client, request, true, None, limits, trace, claim).await
        }
        Err(failure) => Err(failure),
    };
    if trace.withheld || refused.withheld {
        refused.withheld = false;
        trace.withheld = true;
        trace.refused_send = Some(Box::new(refused));
    }
    sent
}

use super::{
    response_envelope, AttemptFailure, AttemptOutcome, AttemptTrace, BillingAttemptOutcome,
    PreparedHttpRequest, RequestDigest,
};
use broca_protocol::{AttemptTierObservation, ProviderError};
use broca_records::record::AttemptSent;

impl AttemptTrace {
    /// Ask the caller whether this attempt may still be sent, right before it is. A refusal is
    /// the caller's own error and passes through unread.
    pub(super) async fn ask_before_attempt(
        &mut self,
        request: &PreparedHttpRequest,
    ) -> Result<(), AttemptFailure> {
        if let Some(before) = &request.before_attempt {
            before.check().await.map_err(|error| {
                self.withheld = true;
                AttemptFailure::transport_without_reissue(error, AttemptOutcome::ProviderError)
            })?;
        }
        Ok(())
    }

    pub(super) async fn settle_send(
        &mut self,
        digest: &RequestDigest,
        outcome: AttemptOutcome,
        billing_outcome: Option<BillingAttemptOutcome>,
    ) -> Result<(), ProviderError> {
        if let (Some(hook), Some(id)) = (&self.attempt_hook, self.attempt_id.take()) {
            let never_sent = self.never_sent();
            let billing_outcome = billing_outcome.unwrap_or_else(|| match outcome {
                // A request that never left has no answer to fail, whatever ended its attempt.
                _ if never_sent => BillingAttemptOutcome::Cancelled,
                AttemptOutcome::SocketSilent => BillingAttemptOutcome::IdleTimeout,
                // Unfamiliar attempt outcomes remain unknown for billing.
                _ => serde_json::from_value(serde_json::Value::String(outcome.as_str().into()))
                    .unwrap_or_default(),
            });
            let attempt = self
                .clone()
                .into_attempt(self.attempt_ordinal as usize, digest, outcome);
            // Settlement drains the response evidence before the transport publishes its attempt.
            self.settled_tier_observation
                .clone_from(&attempt.tier_observation);
            let mut response = response_envelope(
                self.response_evidence
                    .as_ref()
                    .map(|evidence| std::mem::take(&mut *evidence.lock().unwrap()))
                    .unwrap_or_default(),
                self.vendor_request_id.take(),
            );
            if never_sent {
                // Said outright, so that no reader takes the reservation for a possible send.
                response.sent = AttemptSent::No;
                response.outcome = billing_outcome;
            }
            hook.finished(id, attempt, billing_outcome, Some(response))
                .await?;
        }
        Ok(())
    }

    pub(super) fn take_tier_observation(&mut self) -> Option<Box<AttemptTierObservation>> {
        self.settled_tier_observation.take().or_else(|| {
            let evidence = self.response_evidence.as_ref()?.lock().unwrap();
            (evidence.service_tier_used.is_some() || evidence.speed_used.is_some()).then(|| {
                Box::new(AttemptTierObservation {
                    service_tier_used: evidence.service_tier_used.clone(),
                    speed_used: evidence.speed_used.clone(),
                    provider_paid_credits: None,
                })
            })
        })
    }
}

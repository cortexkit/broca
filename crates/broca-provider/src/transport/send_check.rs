//! The check a run puts on its own clone of the HTTP client. It is asked right before every
//! model request and cache warm that goes out over HTTP, whichever retry, client or fallback
//! sends it, so no caller has to remember to ask.
//!
//! `StepRuntime::before_attempt` is asked once per attempt of one step. This check is also asked
//! before the uncompressed resend inside an attempt, and once more after a journal reservation,
//! which can take long enough for the first answer to be out of date.

use super::*;
use broca_core::provider::BeforeAttempt;

#[derive(Clone, Default)]
pub(super) struct SendCheck(Option<Arc<dyn BeforeAttempt>>);

impl std::fmt::Debug for SendCheck {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_tuple("SendCheck")
            .field(&self.0.is_some())
            .finish()
    }
}

impl ProviderHttpClient {
    /// This client, asking `check` right before each model request and cache warm it sends over
    /// HTTP. A refusal ends the call with exactly the check's error: nothing is sent and nothing
    /// is retried. A request that is already on its way is never asked about again. Requests over
    /// a Responses websocket and requests sent through [`Self::for_host`] are not asked about.
    pub fn with_send_check(mut self, check: Arc<dyn BeforeAttempt>) -> Self {
        self.send_check = SendCheck(Some(check));
        self
    }

    async fn ask(&self) -> Result<(), ProviderError> {
        match &self.send_check.0 {
            Some(check) => check.check().await,
            None => Ok(()),
        }
    }

    pub(super) async fn ask_warm_check(&self) -> Result<(), broca_core::WarmFailure> {
        self.ask()
            .await
            .map_err(|error| broca_core::WarmFailure::Provider(Box::new(error)))
    }
}

impl AttemptTrace {
    pub(super) async fn ask_send_check(
        &mut self,
        client: &ProviderHttpClient,
    ) -> Result<(), AttemptFailure> {
        client.ask().await.map_err(|error| {
            self.withheld = true;
            AttemptFailure::transport_without_reissue(error, AttemptOutcome::Cancelled)
        })
    }

    /// End the step whose attempt was held back, and return its error with the retries sent. A
    /// reservation made before the refusal is closed as never sent. The held-back request gets
    /// no attempt record, but a compressed send the provider refused in the same attempt does.
    pub(super) async fn end_withheld(
        mut self,
        error: ProviderError,
        request: &PreparedHttpRequest,
        digest: &RequestDigest,
        attempt_index: usize,
        step_seal: &StepSeal<'_>,
        tx: &mpsc::Sender<NormalizedEvent>,
    ) -> (ProviderError, u32) {
        let closed = self
            .settle_send(digest, AttemptOutcome::Cancelled, None)
            .await;
        let retries = match self.refused_send.take() {
            None => attempt_index.saturating_sub(1),
            Some(mut refused) => {
                if refused.attempt_hook.is_none() {
                    refused.cache_evidence = refused
                        .cache_work
                        .finish(
                            request,
                            &digest.sha256,
                            refused.sent_at_ms,
                            refused.served_account_ref.clone(),
                        )
                        .await;
                }
                let ordinal = attempt_index + step_seal.first_attempt as usize;
                publish_attempt(
                    tx,
                    refused.into_attempt(ordinal, digest, AttemptOutcome::HttpError),
                )
                .await;
                attempt_index
            }
        };
        step_seal.end_attempt();
        (closed.err().unwrap_or(error), retries as u32)
    }
}

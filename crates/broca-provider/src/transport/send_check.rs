//! The catalog check a run puts on its own clone of the HTTP client. It is asked before every
//! model request, cache warm and read of ChatGPT's models that goes out, over HTTP or a Responses
//! websocket, whichever retry, client or fallback sends it, so no caller has to remember to ask.
//!
//! `StepRuntime::before_attempt` is asked once per attempt of one step. This check is also asked
//! before the uncompressed resend inside an attempt, and once more after a journal reservation
//! or handoff preparation, which can take long enough for the first answer to be out of date.
//! A websocket is also checked before it connects, and its requests by the task that writes
//! them, right before the write.
//! The independent handoff check is only for physical model requests, not metadata or control
//! traffic.

use super::*;
use broca_core::provider::BeforeAttempt;

/// Prepares permission to hand off one physical model request, without access to its data.
#[async_trait]
pub trait HandoffCheck: Send + Sync {
    /// Prepare a fresh claim for this send, or refuse to send with a concrete error.
    /// Implementations must bound their own wait; the transport adds no preparation timer.
    /// An enclosing cancellation, shutdown seal or warm timeout can end a pending preparation.
    async fn prepare(&self) -> Result<Box<dyn HandoffClaim>, ProviderError>;
}

/// Single-use permission to hand off a model request.
///
/// An unused claim may be dropped, including on the shared socket pump. Dropping it must be
/// nonblocking, must not make a synchronous round trip to an actor or service, and must neither
/// authorize nor charge a send.
pub trait HandoffClaim: Send {
    /// Consume the claim synchronously, without blocking. Success is the point at which the
    /// sender takes responsibility. It means "may be sent", not "was sent": a socket write can
    /// still be revoked, or a connection can fail. Only the attempt's settlement says whether
    /// anything was sent, and it may say "unknown".
    fn claim(self: Box<Self>) -> Result<(), ProviderError>;

    #[cfg(all(debug_assertions, feature = "test-hooks"))]
    fn claim_observed_http(
        self: Box<Self>,
        _attempt: u32,
    ) -> Result<Option<String>, ProviderError> {
        self.claim()?;
        Ok(None)
    }
}

#[derive(Clone, Default)]
pub(super) struct SendCheck {
    catalog: Option<Arc<dyn BeforeAttempt>>,
    handoff: Option<Arc<dyn HandoffCheck>>,
}

impl std::fmt::Debug for SendCheck {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SendCheck")
            .field("catalog", &self.catalog.is_some())
            .field("handoff", &self.has_handoff())
            .finish()
    }
}

impl SendCheck {
    pub(super) fn is_set(&self) -> bool {
        self.catalog.is_some() || self.has_handoff()
    }

    pub(super) fn has_handoff(&self) -> bool {
        self.handoff.is_some()
    }

    /// Only the catalog check may travel to the shared socket pump.
    pub(super) fn catalog_only(&self) -> Self {
        Self {
            catalog: self.catalog.clone(),
            handoff: None,
        }
    }

    pub(super) async fn ask(&self) -> Result<(), ProviderError> {
        match &self.catalog {
            Some(check) => check.check().await,
            None => Ok(()),
        }
    }

    pub(super) async fn prepare_handoff(
        &self,
    ) -> Result<Option<Box<dyn HandoffClaim>>, ProviderError> {
        match &self.handoff {
            Some(check) => check.prepare().await.map(Some),
            None => Ok(None),
        }
    }
}

impl ProviderHttpClient {
    /// This client, asking `check` right before each model request and cache warm it sends over
    /// HTTP or a Responses websocket, before it opens such a websocket, and before it reads
    /// ChatGPT's models. A refusal ends the call with exactly the check's error: nothing is sent
    /// and nothing is retried. A request that is already on its way is never asked about again.
    ///
    /// This does not replace the handoff check. Code that sends through the plain client from
    /// [`Self::for_host`] or [`Self::without_response_decoding`] is not gated and must ask
    /// [`Self::ask_send_check`] itself for the catalog check right before each request.
    pub fn with_send_check(mut self, check: Arc<dyn BeforeAttempt>) -> Self {
        self.send_check.catalog = Some(check);
        self
    }

    /// Set the check for each physical model request without replacing the catalog check.
    /// Metadata reads, connections, handshakes and control frames do not use this check.
    pub fn with_handoff_check(mut self, check: Arc<dyn HandoffCheck>) -> Self {
        self.send_check.handoff = Some(check);
        self
    }

    /// Ask only the catalog check. `Err` holds its original refusal; if there is no catalog
    /// check, this returns `Ok(())`. This does not prepare a handoff claim, and code sending
    /// through the plain client is not gated.
    pub async fn ask_send_check(&self) -> Result<(), ProviderError> {
        self.send_check.ask().await
    }

    pub(super) async fn ask_warm_check(&self) -> Result<(), broca_core::WarmFailure> {
        self.ask_send_check()
            .await
            .map_err(|error| broca_core::WarmFailure::Withheld(Box::new(error)))
    }

    /// The preflight check and any reservation precede preparation. Recheck after these waits
    /// before claiming; the sender must not await again before handing the request to HTTP.
    pub(super) async fn claim_warm_handoff(
        &self,
        journaled: bool,
    ) -> Result<(), broca_core::WarmFailure> {
        let withheld = |error| broca_core::WarmFailure::Withheld(Box::new(error));
        let claim = self.send_check.prepare_handoff().await.map_err(withheld)?;
        if journaled || claim.is_some() {
            self.ask_warm_check().await?;
        }
        if let Some(claim) = claim {
            claim.claim().map_err(withheld)?;
        }
        Ok(())
    }
}

impl AttemptTrace {
    pub(super) async fn prepare_handoff(
        &mut self,
        client: &ProviderHttpClient,
    ) -> Result<Option<Box<dyn HandoffClaim>>, AttemptFailure> {
        client
            .send_check
            .prepare_handoff()
            .await
            .map_err(|error| self.withhold(error))
    }

    /// The preflight check and any reservation precede preparation. Recheck after these waits
    /// because permission may have changed, retaining the claim only if the catalog allows it.
    pub(super) async fn prepare_http_handoff(
        &mut self,
        client: &ProviderHttpClient,
    ) -> Result<Option<Box<dyn HandoffClaim>>, AttemptFailure> {
        let claim = self.prepare_handoff(client).await?;
        if self.attempt_hook.is_some() || claim.is_some() {
            self.ask_send_check(client).await?;
        }
        Ok(claim)
    }

    /// Claim before recording the send time, with no further wait before handing off to HTTP.
    pub(super) fn claim_http_handoff(
        &mut self,
        claim: Option<Box<dyn HandoffClaim>>,
    ) -> Result<(), AttemptFailure> {
        if let Some(claim) = claim {
            claim.claim().map_err(|error| self.withhold(error))?;
        }
        Ok(())
    }

    #[cfg(all(debug_assertions, feature = "test-hooks"))]
    pub(super) fn claim_observed_http_handoff(
        &mut self,
        claim: Option<Box<dyn HandoffClaim>>,
        url: &str,
        builder: reqwest::RequestBuilder,
    ) -> Result<reqwest::RequestBuilder, AttemptFailure> {
        use super::billing_observation::{is_loopback, ATTEMPT_HEADER};
        if !is_loopback(url) {
            self.claim_http_handoff(claim)?;
            return Ok(builder);
        }
        let Some(claim) = claim else {
            return Ok(builder);
        };
        let id = claim
            .claim_observed_http(self.attempt_ordinal)
            .map_err(|error| self.withhold(error))?;
        Ok(match id {
            Some(id) => builder.header(ATTEMPT_HEADER, id),
            None => builder,
        })
    }

    pub(super) async fn ask_send_check(
        &mut self,
        client: &ProviderHttpClient,
    ) -> Result<(), AttemptFailure> {
        client
            .send_check
            .ask()
            .await
            .map_err(|error| self.withhold(error))
    }

    /// End this attempt with the check's `error`: it is neither recorded as sent nor retried.
    pub(super) fn withhold(&mut self, error: ProviderError) -> AttemptFailure {
        self.withheld = true;
        AttemptFailure::transport_without_reissue(error, AttemptOutcome::Cancelled)
    }

    /// Whether a reserved request is known never to have been sent: the check held it back, or
    /// the socket pump had not begun to write it when the attempt ended.
    pub(super) fn never_sent(&self) -> bool {
        self.withheld
            || self.transport.as_deref() == Some("websocket") && !self.model_request_may_be_written
    }

    /// End the step whose attempt was held back, and return its error with the retries sent. The
    /// held-back request counts as neither a send nor a retry and gets no attempt record, but a
    /// send with a gzip body that the provider refused earlier in the same attempt does. A reservation made before
    /// the refusal is closed as never sent.
    pub(super) async fn end_withheld(
        mut self,
        error: ProviderError,
        request: &PreparedHttpRequest,
        digest: &RequestDigest,
        attempts: &AttemptState,
        step_seal: &StepSeal<'_>,
        tx: &mpsc::Sender<NormalizedEvent>,
    ) -> (ProviderError, u32) {
        let closed = self
            .settle_send(digest, AttemptOutcome::Cancelled, None)
            .await;
        let retries = attempts.retries_sent(self.refused_send.is_some());
        if let Some(mut refused) = self.refused_send.take() {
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
            let ordinal = self.attempt_ordinal as usize;
            publish_attempt(
                tx,
                refused.into_attempt(ordinal, digest, AttemptOutcome::HttpError),
            )
            .await;
        }
        step_seal.end_attempt();
        (closed.err().unwrap_or(error), retries)
    }
}

//! Who decides whether a queued model request still goes out. The attempt queues it, and the
//! socket pump writes it later, so both must agree on one answer to "was it ever written?".

use super::*;
use std::sync::OnceLock;

#[derive(PartialEq)]
enum Claim {
    /// The pump is about to write the frame, so bytes of it may reach the provider.
    Writing,
    /// The attempt gave the request up first, so the pump never writes it.
    Revoked,
}

/// Settled once, by whichever of the pump and the attempt comes first.
#[derive(Default)]
pub(super) struct FrameClaim(OnceLock<Claim>);

impl FrameClaim {
    /// Check whether the attempt already gave up, without reserving the write for the pump.
    pub(super) fn is_revoked(&self) -> bool {
        self.0.get() == Some(&Claim::Revoked)
    }

    /// Called by the pump right before it writes, not after: a write that fails may still have
    /// delivered bytes. `false` when the attempt no longer wants the request sent.
    pub(super) fn begin_write(&self) -> bool {
        self.0.set(Claim::Writing).is_ok()
    }

    /// Called by the attempt when it stops waiting. `true` when no byte was or will be written.
    pub(super) fn revoke(&self) -> bool {
        *self.0.get_or_init(|| Claim::Revoked) == Claim::Revoked
    }
}

/// Why the pump reports no successful write.
#[derive(Debug)]
pub(super) enum SendFailure {
    /// The run's check refused the request, and nothing of it was written.
    NotAllowed(Box<ProviderError>),
    /// The write failed partway, so the provider may have the request.
    Write,
}

/// An attempt waiting for the pump to write its request. However the wait ends, including a
/// cancellation that drops the attempt, dropping this revokes the request and leaves in the
/// attempt's trace whether it may have been written.
pub(super) struct QueuedRequest<'a> {
    pub(super) trace: &'a mut AttemptTrace,
    claim: Arc<FrameClaim>,
    /// Whether a request that was never written also loses its send time and HTTP status. An
    /// attempt with neither a journal nor a check keeps them, so its record stays as it was
    /// before either existed.
    clears_send: bool,
}

impl<'a> QueuedRequest<'a> {
    pub(super) fn new(
        trace: &'a mut AttemptTrace,
        client: &ProviderHttpClient,
        claim: &Arc<FrameClaim>,
    ) -> Self {
        Self {
            clears_send: trace.attempt_hook.is_some() || client.send_check.is_set(),
            claim: Arc::clone(claim),
            trace,
        }
    }
}

impl Drop for QueuedRequest<'_> {
    fn drop(&mut self) {
        self.trace.model_request_may_be_written = !self.claim.revoke();
        if self.clears_send && !self.trace.model_request_may_be_written {
            self.trace.http_status = None;
            self.trace.sent_at_ms = None;
            self.trace.sent_at = None;
            self.trace.content_gaps = ContentGaps::default();
        }
    }
}

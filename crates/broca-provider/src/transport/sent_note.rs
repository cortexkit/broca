//! What an attempt tells its step's shutdown seal about a send that reached a server.

use super::*;

/// What an attempt tells the step's shutdown seal once its request has reached a server (see
/// [`StepSeal::sent_note`]). A connection that never opened put no bytes anywhere: it refreshed
/// no provider cache, so it must not restart the session's cache clock.
#[derive(Clone)]
pub(super) struct SentNote {
    pub(super) seal: ShutdownSeal,
    pub(super) step_id: StepId,
    pub(super) body: Arc<dyn AsRef<[u8]> + Send + Sync>,
    pub(super) sha256: String,
    pub(super) route: broca_core::refusal_fallback::StepRoute,
    pub(super) cache_ttl_ms: Option<u64>,
    /// Held in the seal's staging slot until the step's answer is accepted.
    pub(super) staged: bool,
}

impl SentNote {
    pub(super) fn note(&self, sent_at_ms: u64) {
        self.seal.note_or_stage_sent(
            broca_core::SentRequest {
                step_id: self.step_id,
                body: Arc::clone(&self.body),
                sha256: self.sha256.clone(),
                sent_at_ms,
                route: self.route,
                facts: None,
            },
            self.cache_ttl_ms,
            self.staged,
        );
    }
}

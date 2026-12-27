use std::sync::{Arc, Mutex, Weak};

use broca_protocol::BindIdentity;

use super::SteerYield;

/// Identifiers safe to include in a hand-back diagnostic. Never keep the bind's path here.
#[derive(Clone, Debug)]
pub struct CallYieldLog {
    session_address: String,
    run_id: String,
    call_id: String,
    provider: String,
}

impl CallYieldLog {
    pub fn new(bind: &BindIdentity, run_id: &str, call_id: &str, provider: &str) -> Self {
        Self {
            session_address: crate::session_addr(bind),
            run_id: run_id.into(),
            call_id: call_id.into(),
            provider: provider.into(),
        }
    }

    /// `refusal` is the provider's own word for why it said no, when it gave one.
    pub fn answered(
        &self,
        mechanism: &str,
        reason: &str,
        answer: &str,
        refusal: Option<&str>,
        elapsed_ms: u64,
    ) {
        tracing::info!(target: "tool_yield", session_address = self.session_address,
            run_id = self.run_id, call_id = self.call_id, provider = self.provider,
            mechanism, reason, answer, refusal, elapsed_ms, "tool yield answered");
    }

    pub fn skipped(&self, mechanism: &str, reason: &str, cause: &str) {
        tracing::info!(target: "tool_yield", session_address = self.session_address,
            run_id = self.run_id, call_id = self.call_id, provider = self.provider,
            mechanism, reason, cause, "tool yield skipped");
    }

    pub fn already_requested(&self, mechanism: &str, reason: &str) {
        tracing::info!(target: "tool_yield", session_address = self.session_address,
            run_id = self.run_id, call_id = self.call_id, provider = self.provider,
            mechanism, reason, cause = "already_asked_for_this_call", "tool yield already requested");
    }
}

#[derive(Clone, Debug)]
pub struct LiveYieldLog {
    pub call: CallYieldLog,
    pub blocked: Option<&'static str>,
}

#[derive(Debug)]
struct Waiter {
    log: LiveYieldLog,
    pending: Option<(u64, SteerYield)>,
    closed: bool,
}

#[derive(Clone, Debug, Default)]
pub(super) struct LiveYieldWaiters(Arc<Mutex<Vec<Weak<Mutex<Waiter>>>>>);

impl LiveYieldWaiters {
    pub(super) fn register(&self, log: LiveYieldLog) -> LiveYieldWait {
        let mut waiters = self.0.lock().unwrap();
        waiters.retain(|waiter| waiter.strong_count() != 0);
        let waiter = Arc::new(Mutex::new(Waiter {
            log,
            pending: None,
            closed: false,
        }));
        waiters.push(Arc::downgrade(&waiter));
        LiveYieldWait(waiter)
    }

    pub(super) fn admitted(&self, steer: Option<(u64, SteerYield)>) {
        self.0.lock().unwrap().retain(|waiter| {
            let Some(waiter) = waiter.upgrade() else {
                return false;
            };
            let mut waiter = waiter.lock().unwrap();
            if waiter.closed {
                return false;
            }
            match (steer, waiter.log.blocked) {
                (None, _) => waiter
                    .log
                    .call
                    .skipped("live_yield", "steer", "not_person_steer"),
                (Some((_, reason)), Some(cause)) => {
                    waiter
                        .log
                        .call
                        .skipped("live_yield", reason.as_str(), cause)
                }
                (Some(steer), None) => {
                    // The watch carries only the latest steer; a waiter that has not read it
                    // cannot ask for the overwritten steer.
                    if let Some((_, reason)) = waiter.pending.replace(steer) {
                        waiter.log.call.skipped(
                            "live_yield",
                            reason.as_str(),
                            "coalesced_with_later_steer",
                        );
                    }
                }
            }
            true
        });
    }
}

/// Observes a live call without owning its transport or changing how its watch wakes it.
pub struct LiveYieldWait(Arc<Mutex<Waiter>>);

impl LiveYieldWait {
    pub fn requested(&self, steer_count: u64) {
        let mut waiter = self.0.lock().unwrap();
        if waiter
            .pending
            .is_some_and(|(count, _)| count == steer_count)
        {
            waiter.pending = None;
        }
    }

    /// Further messages no longer trigger a request. Until the answer is
    /// known, a later message may still be needed after a temporary refusal.
    pub fn stop_asking(&self) {
        let mut waiter = self.0.lock().unwrap();
        waiter.log.blocked = Some("yield_already_requested");
        if let Some((_, reason)) = waiter.pending.take() {
            waiter
                .log
                .call
                .skipped("live_yield", reason.as_str(), "yield_already_requested");
        }
    }
}

impl Drop for LiveYieldWait {
    fn drop(&mut self) {
        let mut waiter = self.0.lock().unwrap();
        waiter.closed = true;
        if let Some((_, reason)) = waiter.pending.take() {
            waiter
                .log
                .call
                .skipped("live_yield", reason.as_str(), "tool_wait_ended");
        }
    }
}

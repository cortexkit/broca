//! A queued send whose run was refused before its start by something that passes: routing is
//! having a saved reset used (see `broca_core::saved_reset_wait`), or one of the helpers a run
//! needs isn't there for a moment. The send stays queued and its run is asked for again.
//!
//! The wait is the actor's, not the executor's: until a run's start is durable the actor serves
//! few commands or none, and a person must be able to take the message back meanwhile. Only a
//! wait for a restarting credential vault is stored, by a build that does so (see
//! [`vault_wait`](super::vault_wait)): its end holds over a restart. After a restart the queue
//! drains as always, asks, and waits again.

use super::*;
use broca_core::saved_reset_wait::{ask_again_at, refusal_asks_again_at, LATEST_MS};
use std::sync::OnceLock;

/// A missing helper is asked for again after this long, then after twice as long each time.
const FIRST_DELAY_MS: u64 = 2_000;
const LONGEST_DELAY_MS: u64 = 60_000;
/// How long a send waits for a missing helper. Only time with a network counts: without one the
/// vault can't renew a sign-in, for as long as that lasts.
const HELPER_WINDOW_MS: u64 = 10 * 60 * 1000;
/// How long a send waits for a vault that is known to be reloading, from the first refusal that
/// said so. All of it counts: the vault is on this computer.
const VAULT_RELOAD_WINDOW_MS: u64 = 5 * 60 * 1000;
/// How long before the end of a stored wait the vault is asked for the last time. No run may start
/// after the end, so a try that left just then would always come back too late.
const LAST_TRY_BEFORE_END_MS: u64 = 10_000;

/// The queued send that waits. It holds the queue only while it is still the send that would
/// start first: once it is taken back, expired or superseded, or an interrupt goes ahead of
/// it, the wait means nothing.
pub(super) struct QueuedSendWait {
    submission: broca_protocol::SubmissionId,
    began_ms: u64,
    /// When the send's run is asked for again.
    ask_again_ms: u64,
    reason: Reason,
}

enum Reason {
    /// Routing has a saved reset used, and said so first at this time.
    SavedReset { first_refused_ms: u64 },
    /// The vault, routing or another helper of a run isn't there.
    MissingHelper(MissingHelper),
}

struct MissingHelper {
    refused_ms: u64,
    delay_ms: u64,
    /// How much of the wait before `refused_ms` had a network.
    counted_ms: u64,
    /// Whether there is a network, asked at `refused_ms`. Unset until the answer comes.
    network: Arc<OnceLock<bool>>,
    /// When the vault was first found reloading in this wait.
    reload_ms: Option<u64>,
}

/// A refusal by a vault that is reloading.
struct Reloading {
    /// When the send's stored wait for it ends; `None` when the wait isn't stored.
    ends_ms: Option<u64>,
}

impl MissingHelper {
    /// The wait after a refusal at `now`, or `None` when the send has waited long enough.
    /// `reloading` says that the refusal came from a reloading vault.
    fn after(earlier: Option<&Self>, now: u64, reloading: Option<Reloading>) -> Option<Self> {
        let reload_ms = earlier
            .and_then(|earlier| earlier.reload_ms)
            .or(reloading.as_ref().map(|_| now));
        let (counted_ms, delay_ms) = earlier.map_or((0, FIRST_DELAY_MS), |earlier| {
            // Never more than the delay it waited: a computer that slept meanwhile gave the
            // helper no time to come back.
            let waited = now.saturating_sub(earlier.refused_ms).min(earlier.delay_ms);
            let counts = earlier.network.get() != Some(&false);
            (
                earlier.counted_ms + if counts { waited } else { 0 },
                (earlier.delay_ms * 2).min(LONGEST_DELAY_MS),
            )
        });
        let (left_ms, delay_ms) = match reloading {
            Some(Reloading {
                ends_ms: Some(ends_ms),
            }) => {
                // After the last try the send only waits for its end.
                let last_try_ms = ends_ms.saturating_sub(LAST_TRY_BEFORE_END_MS);
                let next = if now < last_try_ms {
                    last_try_ms
                } else {
                    ends_ms
                };
                (
                    ends_ms.saturating_sub(now),
                    delay_ms.min(next.saturating_sub(now)),
                )
            }
            // The last try falls on the end of the five minutes, not up to a minute after it.
            Some(Reloading { ends_ms: None }) => {
                let end = reload_ms
                    .unwrap_or(now)
                    .saturating_add(VAULT_RELOAD_WINDOW_MS);
                let left_ms = end.saturating_sub(now);
                (left_ms, delay_ms.min(left_ms))
            }
            None => (HELPER_WINDOW_MS.saturating_sub(counted_ms), delay_ms),
        };
        (left_ms > 0).then(|| Self {
            refused_ms: now,
            delay_ms,
            counted_ms,
            network: Arc::default(),
            reload_ms,
        })
    }
}

/// Whether a run was refused because one of Model Runner's helpers isn't there for a moment.
/// Every other refusal ends the send: a permanent one, one that the send itself may have caused,
/// one answered as transient that no wait can lift (`RunError::WaitingCantHelp`), and a used-up
/// account limit, whose refusal tells the person when the account opens again.
fn helper_is_missing(error: &broca_core::RunError) -> bool {
    use broca_core::RunError;
    match error {
        RunError::CredentialsUnavailable
        | RunError::VaultReloadRefused(_)
        | RunError::Transient(_)
        | RunError::RoutingUnavailable(_) => true,
        RunError::AccountSelectionRefused(refusal) => {
            refusal.class == broca_protocol::ErrorClass::Transient
                && matches!(
                    refusal.routing_code.as_str(),
                    "routing_not_ready" | "account_selection_unavailable"
                )
        }
        _ => false,
    }
}

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    /// Keeps the queued send `submission`, whose run was refused with `error`, waiting when the
    /// refusal is only for the moment. False when the send must end with it instead: any other
    /// refusal, a wait that has lasted too long, or one for the vault that can't be stored.
    pub(super) async fn keeps_refused_send(
        &mut self,
        submission: &broca_protocol::SubmissionId,
        error: &broca_core::RunError,
    ) -> bool {
        let earlier = self
            .queued_send_wait
            .take_if(|wait| wait.submission == *submission);
        self.end_queued_send_wait("another send starts first");
        let now = (self.now_ms)();
        let mut stored = Ok(None);
        let reloading = matches!(error, broca_core::RunError::VaultReloadRefused(_));
        if reloading {
            stored = self.record_vault_wait(submission, now).await;
        }
        let ends_ms = stored.as_ref().ok().copied().flatten();
        let mut next = match error {
            broca_core::RunError::AccountSelectionRefused(refusal) => refusal
                .routing_detail
                .as_deref()
                .and_then(|detail| refusal_asks_again_at(&refusal.routing_code, detail)),
            _ => None,
        }
        .map(|named_ms| {
            let first_refused_ms = match earlier.as_ref().map(|wait| &wait.reason) {
                Some(Reason::SavedReset { first_refused_ms }) => *first_refused_ms,
                _ => now,
            };
            ask_again_at(first_refused_ms, now, named_ms)
                .map(|at| (at, Reason::SavedReset { first_refused_ms }))
        })
        .unwrap_or_else(|| {
            let helper = match earlier.as_ref().map(|wait| &wait.reason) {
                Some(Reason::MissingHelper(helper)) => Some(helper),
                _ => None,
            };
            let helper = helper_is_missing(error)
                .then(|| {
                    MissingHelper::after(helper, now, reloading.then_some(Reloading { ends_ms }))
                })
                .flatten()?;
            let at = now.saturating_add(helper.delay_ms);
            Some((at, Reason::MissingHelper(helper)))
        });
        if next.is_some() && !reloading {
            stored = self.leave_vault_wait(submission, now).await.map(|()| None);
        }
        if stored.is_err() {
            next = None;
        }
        let began_ms = earlier.as_ref().map_or(now, |wait| wait.began_ms);
        let Some((ask_again_ms, reason)) = next else {
            if earlier.is_some() {
                self.log_wait_end(submission, now.saturating_sub(began_ms), "it was refused");
            }
            return false;
        };
        if earlier.is_none() {
            tracing::info!(
                target: "broca.store_actor",
                session = %self.key.session,
                submission_id = %submission.0,
                error = %error,
                "a queued send waits: its run was refused only for the moment",
            );
        }
        if let Reason::MissingHelper(helper) = &reason {
            self.ask_for_network(Arc::clone(&helper.network));
        }
        self.queued_send_wait = Some(QueuedSendWait {
            submission: submission.clone(),
            began_ms,
            ask_again_ms,
            reason,
        });
        true
    }

    /// Asks beside the actor, which serves commands meanwhile. Time whose answer is still out
    /// counts, as does all of it where nobody can answer.
    fn ask_for_network(&self, answer: Arc<OnceLock<bool>>) {
        if let Some(network) = self.executor.network_check() {
            let failed_at = tokio::time::Instant::now();
            tokio::spawn(async move {
                let _ = answer.set(network.is_there(failed_at).await);
            });
        }
    }

    /// Whether the queue must not drain yet: `first`, the send that would start, waits for its
    /// time.
    pub(super) fn queued_send_waits(&self, first: &str) -> bool {
        self.queued_send_wait
            .as_ref()
            .is_some_and(|wait| wait.submission.0 == first && (self.now_ms)() < wait.ask_again_ms)
    }

    /// When the waiting send's run is asked for again; `None` while the module stops, which
    /// starts no run, and while the send waits for its model list, which is part of asking. The
    /// actor waits for this time only while it has no run.
    pub(super) fn queued_send_deadline(&self) -> Option<u64> {
        self.queued_send_wait
            .as_ref()
            .filter(|_| !self.stopping && !self.is_accepting_drain() && !self.due_list_awaited())
            .map(|wait| wait.ask_again_ms)
    }

    /// The waiting send's timer ran out. The drain asks for its run again, unless the clock was
    /// set back meanwhile.
    pub(super) async fn wake_queued_send(&mut self) {
        self.drain().await;
        // The drain can fail to start anything, as when an earlier write failed and an expired
        // send's end can't be written any more.
        // The next try is put off, so a time already past doesn't wake the actor at once again.
        let now = (self.now_ms)();
        let asks = self.run.is_some() || self.due_list_awaited();
        if let Some(wait) = self.queued_send_wait.as_mut().filter(|_| !asks) {
            if wait.ask_again_ms <= now {
                wait.ask_again_ms = now.saturating_add(LATEST_MS);
            }
        }
    }

    /// Ends a wait whose send no longer starts first, and starts what does. Taking a queued send
    /// back drains nothing by itself, so without this the sends behind it would stay queued
    /// until something else drained the queue.
    pub(super) async fn settle_queued_send_wait(&mut self) {
        if let Some(active) = &self.run {
            if active.started {
                let own = self
                    .queued_send_wait
                    .as_ref()
                    .is_some_and(|wait| active.submission.as_ref() == Some(&wait.submission));
                self.end_queued_send_wait(if own {
                    "its run started"
                } else {
                    "another send starts first"
                });
            }
            return;
        }
        let Some(wait) = &self.queued_send_wait else {
            return;
        };
        // An order that can't be read back is the drain's to end.
        if !matches!(self.first_to_drain().await, Ok(Some(first)) if first == wait.submission.0) {
            self.end_queued_send_wait("it no longer starts first");
            self.drain().await;
        }
    }

    /// The log line of a send that waited for the vault in vain, unless its wait began before a
    /// restart, which this process has said nothing about.
    pub(super) fn log_vault_wait_over(&mut self, submission: &broca_protocol::SubmissionId) {
        let own = self.queued_send_wait.as_ref();
        if own.is_some_and(|wait| wait.submission == *submission) {
            self.end_queued_send_wait("the credential vault did not come back in time");
        }
    }

    fn end_queued_send_wait(&mut self, why: &'static str) {
        if let Some(wait) = self.queued_send_wait.take() {
            let waited_ms = (self.now_ms)().saturating_sub(wait.began_ms);
            self.log_wait_end(&wait.submission, waited_ms, why);
        }
    }

    fn log_wait_end(
        &self,
        submission: &broca_protocol::SubmissionId,
        waited_ms: u64,
        why: &'static str,
    ) {
        tracing::info!(
            target: "broca.store_actor",
            session = %self.key.session,
            submission_id = %submission.0,
            waited_ms,
            why,
            "a queued send stopped waiting",
        );
    }
}

use std::collections::HashSet;

use broca_session_loop::writer::Writer;
use broca_session_store::{backend::SessionBackend, fold::operations::Pending};

use super::StoreActor;

#[cfg(all(test, feature = "test-clock"))]
pub(in crate::store_actor) mod tests;

pub(super) enum HeldQueuedSend {
    Guarded(String),
    Gated(String),
}

pub(super) fn opted_in(pending: &Pending) -> bool {
    pending.wait_for_account == Some(true)
}

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    /// Record lookups by submission ID pick one entry, but ending that ID removes every match.
    /// Identify ambiguous opt-ins from the live queue before either kind of operation.
    pub(super) fn ambiguous_queued_ids(&self) -> HashSet<&str> {
        let queue = &self.session.operations().queue;
        let opted_in_ids: HashSet<_> = queue
            .iter()
            .filter(|pending| opted_in(pending))
            .map(|pending| pending.submission_id.as_str())
            .collect();
        if opted_in_ids.is_empty() {
            return HashSet::new();
        }
        let mut seen = HashSet::new();
        queue
            .iter()
            .map(|pending| pending.submission_id.as_str())
            .filter(|id| opted_in_ids.contains(id) && !seen.insert(*id))
            .collect()
    }

    pub(super) fn denies_queued_replay(&self, pending: &Pending) -> bool {
        opted_in(pending) && !self.executor.admits_replay_aware_sends()
    }

    pub(super) fn hold_guarded_queued_send(&mut self, submission: &str) -> bool {
        let mut entries = self
            .session
            .operations()
            .queue
            .iter()
            .filter(|pending| pending.submission_id == submission)
            .peekable();
        let Some(first) = entries.next() else {
            return false;
        };
        let ambiguous = entries.peek().is_some() && (opted_in(first) || entries.any(opted_in));
        if !ambiguous && first.spend_retry.is_none() && !self.denies_queued_replay(first) {
            return false;
        }
        self.held_queued_send = Some(HeldQueuedSend::Guarded(submission.to_owned()));
        self.end_queued_send_wait("the first send cannot be admitted");
        self.due_turn = None;
        true
    }

    pub(super) fn hold_gated_queued_send(&mut self, submission: &str) {
        self.held_queued_send = Some(HeldQueuedSend::Gated(submission.to_owned()));
    }

    pub(super) fn gated_queued_send_can_retry(&self) -> bool {
        matches!(self.held_queued_send, Some(HeldQueuedSend::Gated(_)))
            && self.run.is_none()
            && self.unfinished_run().is_none()
            && !self.account_queue_blocked()
    }

    /// A retraction doesn't drain by itself. Remember what blocked the queue so that such a
    /// change can advance it, without arming a timer or holding the actor open.
    pub(super) async fn settle_held_queued_send(&mut self) {
        let Some(held) = &self.held_queued_send else {
            return;
        };
        let submission = match held {
            HeldQueuedSend::Guarded(id) | HeldQueuedSend::Gated(id) => id,
        };
        let next = self.first_to_drain().await;
        let first = match &next {
            Ok(first) => first.submission(),
            // A denied send holds its place even when its order cannot be read.
            Err((first, _)) => Some(first.as_str()),
        };
        if first != Some(submission.as_str()) || self.gated_queued_send_can_retry() {
            self.held_queued_send = None;
            self.drain().await;
        }
    }
}

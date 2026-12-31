use super::*;
use broca_records::record::SendEndReason;

pub(in crate::store_actor) struct ExpiryRetry {
    submission: String,
    not_before_ms: Option<u64>,
}

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    pub(in crate::store_actor) fn ordered_account_now(&self) -> u64 {
        // The same clock supplies the writer's start limit and the alarm for an opted-in send.
        (self.now_ms)()
    }

    pub(in crate::store_actor) fn queued_account_expiry_at(&self, submission: &str) -> Option<u64> {
        let pending = self.queued_opted_in(submission)?;
        (pending.ordered && !pending.was_promoted())
            .then_some(pending.expires_at_ms)
            .flatten()
    }

    pub(in crate::store_actor) fn queued_account_expired(&self, submission: &str) -> bool {
        self.queued_account_expiry_at(submission)
            .is_some_and(|at| at <= self.ordered_account_now())
    }

    fn queued_expiry(&self) -> Option<(u64, &str)> {
        let retry = self.queued_expiry_retry.as_ref();
        let waiting = self
            .queued_send_wait
            .as_ref()
            .map(|wait| wait.submission.0.as_str());
        let checking = self.due_submission();
        if retry.is_none() && waiting.is_none() && checking.is_none() {
            return None;
        }
        if self.stopping
            || self.session.poisoned()
            || self.session.operations().released_at_ms.is_some()
            || !self.executor.admits_replay_aware_sends()
        {
            return None;
        }
        let ambiguous = self.ambiguous_queued_ids();
        [
            waiting,
            checking,
            retry.map(|retry| retry.submission.as_str()),
        ]
        .into_iter()
        .flatten()
        .filter(|id| !ambiguous.contains(id))
        .filter_map(|id| {
            let at = self.queued_account_expiry_at(id)?;
            let wake = match retry.filter(|retry| retry.submission == id) {
                Some(retry) => at.max(retry.not_before_ms?),
                None => at,
            };
            Some((wake, id))
        })
        .min_by_key(|(at, _)| *at)
    }

    pub(in crate::store_actor) fn queued_expiry_deadline(&self) -> Option<u64> {
        self.queued_expiry()
            .map(|(at, _)| at)
            .into_iter()
            .chain(self.end_original_deadline())
            .min()
    }

    pub(super) fn end_original_deadline(&self) -> Option<u64> {
        if self.stopping
            || self.session.poisoned()
            || self.session.operations().released_at_ms.is_some()
        {
            return None;
        }
        self.queued_end_originals
            .values()
            .filter_map(|wait| wait.as_ref().map(MissingHelper::ask_again_ms))
            .min()
    }

    pub(in crate::store_actor) fn waits_to_end_original(&self, id: &str) -> bool {
        !self.retry_original_for_command
            && self.queued_end_originals.get(id).is_some_and(|wait| {
                wait.as_ref()
                    .is_none_or(|wait| wait.ask_again_ms() > (self.now_ms)())
            })
    }

    pub(in crate::store_actor) fn note_end_original(&mut self, id: String, transient: bool) {
        if transient {
            let previous = self.queued_end_originals.get(&id);
            if previous.is_some_and(Option::is_none) {
                return;
            }
            let next =
                MissingHelper::after(previous.and_then(Option::as_ref), (self.now_ms)(), None);
            if let Some(wait) = &next {
                self.ask_for_network(wait);
            }
            self.queued_end_originals.insert(id, next);
        } else {
            self.queued_end_originals.remove(&id);
        }
    }

    pub(super) fn clear_stale_expiry_retry(&mut self) {
        if !self.queued_end_originals.is_empty() {
            let queue = &self.session.operations().queue;
            let ambiguous = self.ambiguous_queued_ids();
            let known_ids: std::collections::HashSet<_> = queue
                .iter()
                .filter(|pending| {
                    self.queued_end_originals
                        .contains_key(&pending.submission_id)
                        && !ambiguous.contains(pending.submission_id.as_str())
                        && !broca_session_loop::inert::guarded_send(pending)
                        && ((!pending.was_promoted() && pending.expires_at_ms.is_some())
                            || (pending.vault_wait().is_some()
                                && self.vault_wait_timers.get(&pending.submission_id)
                                    != Some(&false)))
                })
                .map(|pending| pending.submission_id.clone())
                .collect();
            self.queued_end_originals
                .retain(|id, _| known_ids.contains(id));
        }
        if self.queued_expiry_retry.as_ref().is_some_and(|retry| {
            self.session.operations().released_at_ms.is_some()
                || self.queued_account_expiry_at(&retry.submission).is_none()
        }) {
            self.queued_expiry_retry = None;
        }
    }

    pub(in crate::store_actor) fn defer_due_queued_expiry(&mut self) {
        if let Some((at, submission)) = self.queued_expiry() {
            if at <= self.ordered_account_now() {
                self.defer_queued_expiry(submission.to_owned());
            }
        }
    }

    pub(in crate::store_actor) fn defer_unreadable_expiry(&mut self, submission: &str) {
        if self
            .queued_expiry_retry
            .as_ref()
            .is_none_or(|retry| retry.submission != submission)
        {
            self.defer_queued_expiry(submission.to_owned());
        }
    }

    fn defer_queued_expiry(&mut self, submission: String) {
        self.queued_expiry_retry = Some(ExpiryRetry {
            submission,
            not_before_ms: account::later_alarm(self.ordered_account_now(), LATEST_MS),
        });
    }

    pub(in crate::store_actor) async fn wake_queued_expiry(&mut self) {
        if self
            .end_original_deadline()
            .is_some_and(|at| at <= (self.now_ms)())
        {
            let before = self.session.operations().queue.len();
            if self.expire_ordered().await.is_ok()
                && self.end_vault_waits().await.is_ok()
                && self.session.operations().queue.len() < before
            {
                self.drain().await;
            }
        }
        let Some((at, submission)) = self.queued_expiry() else {
            return;
        };
        if at <= self.ordered_account_now() {
            let submission = broca_protocol::SubmissionId(submission.to_owned());
            if self.end_expired_account_send(&submission).await.is_ok() {
                self.drain().await;
            }
        }
    }

    /// End only the selected entry, without advancing the account alarm or retry step. Its order
    /// must still be readable before we write the end, even though its recorded expiry bars admission.
    pub(in crate::store_actor) async fn end_expired_account_send(
        &mut self,
        submission: &broca_protocol::SubmissionId,
    ) -> Result<(), String> {
        if self.due_turn_matches(&submission.0) {
            self.due_turn = None;
        }
        let result = self.write_queued_expiry(&submission.0).await;
        if let Err(error) = &result {
            self.defer_queued_expiry(submission.0.clone());
            if self.session.poisoned() {
                self.clear_account_refusal_alarm(submission);
            }
            tracing::error!(
                target: "broca.store_actor",
                session = %self.key.session,
                submission_id = %submission.0,
                %error,
                "an expired account-waiting send could not be ended",
            );
        } else {
            self.queued_expiry_retry
                .take_if(|retry| retry.submission == submission.0);
            self.clear_account_refusal_alarm(submission);
        }
        result
    }

    async fn write_queued_expiry(&mut self, submission: &str) -> Result<(), String> {
        let Some(pending) = self.queued_opted_in(submission) else {
            return Ok(());
        };
        let original = self.pending_original(pending).await;
        if !original.allows_action() {
            if original.transient() {
                self.note_end_original(submission.to_owned(), true);
            }
            return Ok(());
        }
        let order = self
            .checked_expiry_order(submission, original)
            .await
            .map_err(|error| error.to_string())?
            .ok_or_else(|| "the queued send has no order".to_owned())?;
        if order.order.expires_at_ms != self.queued_account_expiry_at(submission) {
            return Err("the queued send's order disagrees with its recorded expiry".into());
        }
        self.append_own(ordered::ended(submission, &SendEndReason::Expired)?)
            .await
    }

    async fn checked_expiry_order(
        &self,
        id: &str,
        original: super::super::selected_turn::PendingOriginal,
    ) -> Result<Option<ordered::QueuedOrder>, PartReadError> {
        use super::super::selected_turn::PendingOriginal;
        match original {
            PendingOriginal::Ordinary(records) => Self::queued_order_from(id, &records),
            _ => self.queued_order(id).await,
        }
    }
}

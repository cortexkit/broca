//! The stored part of a queued send's wait for a credential vault that is just restarting: how
//! long it lasts, what its sender is told, how it ends, and that no run starts after it.
//!
//! [`queued_send_wait`](super::queued_send_wait) decides when the send's run is asked for again.
//! The five minutes count from the first refusal, which is stored before anybody hears of the
//! wait, so neither a restart nor another wait in between gives the send more. While the vault is
//! what the send waits for, their end is a promise to the sender, who may send the words again
//! after it: the send ends then, also while another send's run is going or its own is still being
//! asked for, and a run allowed too late is refused at its first write.

use super::*;
use broca_core::saved_reset_wait::LATEST_MS;
use broca_records::record::SendEndReason;
use broca_session_store::fold::operations::Pending;
use broca_session_store::record::{SendWaitReason, SendWaiting};
use cortexkit_role_llm_runner::send::CREDENTIAL_VAULT_WAIT_MS;

/// The daemon's code for the one refusal that proves a request never reached the vault
/// (`broca_core::RunError::VaultReloadRefused`). Nothing else begins this wait.
const CAUSE: &str = "module_reloading";

fn deadline_of(first_refused_ms: u64) -> u64 {
    first_refused_ms.saturating_add(CREDENTIAL_VAULT_WAIT_MS)
}

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    fn can_expire_vault_wait(&self, pending: &Pending) -> bool {
        !broca_session_loop::inert::guarded_send(pending)
            || (self.runs_selected_turns()
                && pending.selected_turn == Some(true)
                && !broca_session_loop::inert::marked_send(pending))
    }

    pub(super) fn pending(&self, submission: &broca_protocol::SubmissionId) -> Option<&Pending> {
        let mut queue = self.session.operations().queue.iter();
        queue.find(|pending| pending.submission_id == submission.0)
    }

    /// The latest time at which a run of the queued send may start: the end of its wait, while it
    /// waits for the vault.
    pub(super) fn vault_start_limit(
        &self,
        submission: &broca_protocol::SubmissionId,
    ) -> Option<u64> {
        self.pending(submission)?.vault_wait().map(deadline_of)
    }

    /// A pending account choice needs the same final queue check as a vault
    /// wait. Its own exclusive deadline comes from the eventual grant.
    pub(super) fn queued_start_limit(
        &self,
        submission: &broca_protocol::SubmissionId,
        needs_start_check: bool,
    ) -> Option<u64> {
        let pending = self.pending(submission);
        pending
            .and_then(Pending::vault_wait)
            .map(deadline_of)
            .or_else(|| {
                self.spending_start_limit(submission)
                    .map(|limit| limit.saturating_sub(1))
            })
            .or_else(|| {
                (needs_start_check || pending.is_some_and(|p| p.wait_for_account == Some(true)))
                    .then_some(u64::MAX)
            })
    }

    /// The end of the wait that a refusal by the restarting vault at `now` leaves the send with,
    /// stored before the wait starts counting.
    pub(super) async fn record_vault_wait(
        &mut self,
        submission: &broca_protocol::SubmissionId,
        now: u64,
    ) -> Result<u64, String> {
        let first = self
            .pending(submission)
            .and_then(|pending| pending.first_refused_ms);
        let first_refused_ms = first.unwrap_or(now);
        if self.vault_start_limit(submission).is_none() {
            self.write_vault_wait(submission, first_refused_ms, true, now)
                .await?;
        }
        Ok(deadline_of(first_refused_ms))
    }

    /// Something else refused the send's run and it waits for that now, so the end of its wait for
    /// the vault no longer ends it.
    pub(super) async fn leave_vault_wait(
        &mut self,
        submission: &broca_protocol::SubmissionId,
        now: u64,
    ) -> Result<(), String> {
        match self.pending(submission).and_then(Pending::vault_wait) {
            Some(first) => self.write_vault_wait(submission, first, false, now).await,
            None => Ok(()),
        }
    }

    async fn write_vault_wait(
        &mut self,
        submission: &broca_protocol::SubmissionId,
        first_refused_ms: u64,
        waiting: bool,
        at_ms: u64,
    ) -> Result<(), String> {
        let record = SendWaiting {
            submission_id: submission.0.clone(),
            reason: SendWaitReason::CredentialVaultUnavailable,
            first_refused_ms,
            waiting,
            at_ms,
        };
        let written = self.append_own(Record::SendWaiting(record)).await;
        if let Err(error) = &written {
            tracing::error!(
                target: "broca.store_actor",
                session = %self.key.session,
                submission_id = %submission.0,
                %error,
                waiting,
                "a queued send's wait for the credential vault could not be stored",
            );
        }
        written
    }

    /// Whether the five minutes of a send are over and end it: while it waits for the vault, or
    /// once the vault refuses it again.
    pub(super) fn vault_wait_is_over(
        &self,
        submission: &broca_protocol::SubmissionId,
        refused_again: bool,
        now: u64,
    ) -> bool {
        self.pending(submission).is_some_and(|pending| {
            self.can_expire_vault_wait(pending)
                && (refused_again || pending.vault_wait().is_some())
                && pending
                    .first_refused_ms
                    .is_some_and(|first| deadline_of(first) <= now)
        })
    }

    /// When the next queued send's wait for the vault ends; the actor wakes then to end it on time.
    pub(super) fn vault_wait_deadline(&self) -> Option<u64> {
        let operations = self.session.operations();
        // A session whose chat went on in another one says so for what still waits in it.
        if self.stopping || operations.released_at_ms.is_some() {
            return None;
        }
        let queue = operations.queue.iter();
        let ambiguous = self.ambiguous_queued_ids();
        queue
            .filter(|pending| !ambiguous.contains(pending.submission_id.as_str()))
            .filter(|pending| !self.session.poisoned() || !queue_identity::opted_in(pending))
            .filter(|pending| {
                self.can_expire_vault_wait(pending)
                    && !self
                        .queued_end_originals
                        .contains_key(&pending.submission_id)
                    && !self.queued_original_retry_suppressed(&pending.submission_id)
                    && self.vault_wait_timers.get(&pending.submission_id) != Some(&false)
            })
            .filter_map(Pending::vault_wait)
            .min()
            .map(|first| deadline_of(first).max(self.vault_ends_not_before))
    }

    pub(super) async fn check_vault_wait_timers(&mut self) {
        let operations = self.session.operations();
        if !self.checks_queued_originals() || self.stopping || operations.released_at_ms.is_some() {
            return;
        }
        for pending in &operations.queue {
            if pending.vault_wait().is_none()
                || !self.can_expire_vault_wait(pending)
                || self.queued_original_retry_suppressed(&pending.submission_id)
                || self.vault_wait_timers.contains_key(&pending.submission_id)
            {
                continue;
            }
            let (can_end, retry) = self.vault_end_original(pending).await;
            let arms = can_end || retry;
            self.vault_wait_timers
                .insert(pending.submission_id.clone(), arms);
        }
    }

    /// A queued send's time ran out. It ends whatever else the session does, and what comes after
    /// it starts if the session is idle.
    pub(super) async fn vault_deadline_passed(&mut self) {
        // One whose own expiry came first ends as expired.
        let ended = match self.expire_ordered().await {
            Ok(()) => self.end_vault_waits().await,
            expired => expired,
        };
        if let Err(error) = ended {
            // Put off, so that the time already past doesn't wake the actor at once again.
            self.vault_ends_not_before = (self.now_ms)().saturating_add(LATEST_MS);
            tracing::error!(
                target: "broca.store_actor",
                session = %self.key.session,
                %error,
                "a queued send that waited too long for the credential vault could not be ended",
            );
            return;
        }
        self.drain().await;
    }

    /// Ends every queued send whose wait for the vault is over.
    pub(super) async fn end_vault_waits(&mut self) -> Result<(), String> {
        let now = (self.now_ms)();
        let ambiguous = self.ambiguous_queued_ids();
        let mut over = Vec::new();
        let mut held = Vec::new();
        let mut original_reads = Vec::new();
        for pending in &self.session.operations().queue {
            if ambiguous.contains(pending.submission_id.as_str())
                || !self.can_expire_vault_wait(pending)
                || self.waits_to_end_original(&pending.submission_id)
                || self.vault_wait_timers.get(&pending.submission_id) == Some(&false)
            {
                continue;
            }
            let submission = broca_protocol::SubmissionId(pending.submission_id.clone());
            if self.vault_wait_is_over(&submission, false, now) {
                let (can_end, retry) = self.vault_end_original(pending).await;
                original_reads.push((submission.0.clone(), retry));
                if can_end {
                    over.push(submission);
                } else if !retry {
                    held.push(submission.0);
                }
            }
        }
        for (id, transient) in original_reads {
            self.note_end_original(id, transient);
        }
        for id in held {
            self.vault_wait_timers.insert(id, false);
        }
        for submission in over {
            self.end_vault_wait(&submission).await?;
        }
        Ok(())
    }

    async fn vault_end_original(&self, pending: &Pending) -> (bool, bool) {
        if pending.selected_turn == Some(true) {
            return match self.selected_turn_to_drain(&pending.submission_id).await {
                super::FirstToDrain::Ready(_, Some(_)) => (true, false),
                super::FirstToDrain::Retry(_) => (false, true),
                _ => (false, false),
            };
        }
        let original = self.pending_original(pending).await;
        (original.allows_action(), original.transient())
    }

    /// Ends the send undelivered because the vault didn't come back in time. The reason and its
    /// run's error are one record, so a restart finds both or neither.
    pub(super) async fn end_vault_wait(
        &mut self,
        submission: &broca_protocol::SubmissionId,
    ) -> Result<(), String> {
        self.log_vault_wait_over(submission);
        let run_id = crate::actor::run_id_of_queued(submission);
        let error = crate::serve::admission_refusal::vault_unavailable_error(CAUSE);
        self.end_unstarted(
            submission,
            &run_id,
            error,
            None,
            Some(&SendEndReason::CredentialVaultUnavailable),
        )
        .await
    }

    /// Settles the queued send `submission`, whose run was refused with `error` before its start:
    /// it goes on waiting, or it ends. `start_by` is the latest start its run was allowed.
    pub(super) async fn settle_refused_send(
        &mut self,
        submission: &broca_protocol::SubmissionId,
        run_id: &RunId,
        error: broca_core::RunError,
        start_by: Option<u64>,
        account_attempt: Option<account_refusal::AccountAttempt>,
    ) -> Result<(), String> {
        if let broca_core::RunError::BillingOwner(refusal) = error {
            return self.settle_payer_refusal(submission, run_id, refusal).await;
        }
        let refuse_at_limit = broca_session_loop::spend_refuse::ends_at_spend_limit()
            && self
                .pending(submission)
                .is_some_and(|pending| pending.refuse_spend_limit == Some(true));
        if let Some(declined) = super::queued_end::declined_spending(&error, refuse_at_limit) {
            if self.pending(submission).is_none() {
                return Ok(());
            }
            let error = declined.error();
            let detail = error.get("detail").cloned();
            return self
                .end_unstarted(
                    submission,
                    run_id,
                    serde_json::from_value(error)
                        .expect("a declined spending error is a provider error"),
                    detail,
                    Some(&SendEndReason::SpendLimitReached),
                )
                .await;
        }
        if self.is_account_refusal(submission, account_attempt) {
            return self
                .settle_account_refusal(
                    submission,
                    run_id,
                    account_refusal::Refusal::Run(error),
                    account_attempt,
                )
                .await;
        }
        if start_by.is_some() && self.pending(submission).is_none() {
            // Its time ran out while its run was still being asked for, and it has ended.
            return Ok(());
        }
        let now = (self.now_ms)();
        if let Some(spending) =
            queued_send_wait::SpendingRefusal::from_run(&error, self.waits_for_spending_checks())
        {
            return self
                .settle_spending_refusal(submission, run_id, spending, now)
                .await;
        }
        if self
            .spending_start_limit(submission)
            .is_some_and(|at| now >= at)
            && !matches!(&error, broca_core::RunError::AccountSelectionRefused(error) if error.spending_placement_changed())
        {
            return self.end_spending_wait(submission, run_id, None).await;
        }
        let refused_again = matches!(error, broca_core::RunError::VaultReloadRefused(_));
        if self.vault_wait_is_over(submission, refused_again, (self.now_ms)()) {
            return self.end_vault_wait(submission).await;
        }
        if self.keeps_refused_send(submission, &error).await {
            return Ok(());
        }
        self.end_refused_drain(submission, run_id, error).await
    }
}

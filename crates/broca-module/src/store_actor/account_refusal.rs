use broca_core::{RoutingUnavailableReason, RunError};
use broca_protocol::{ErrorClass, SubmissionId};
use broca_session_store::record::{AccountWait, AccountWaitReason};

use super::*;

/// A refusal before RunStart belongs to the queue record that was tried, not to a later use of
/// its submission ID.
#[derive(Clone, Copy)]
pub(super) struct AccountAttempt {
    pub(super) queued_seq: u64,
    pub(super) gate_refused_start: bool,
}

impl AccountAttempt {
    pub(super) fn new(queued_seq: u64) -> Self {
        Self {
            queued_seq,
            gate_refused_start: false,
        }
    }
}

pub(super) enum Refusal {
    Run(RunError),
    Preparation(SendOutcome),
}

#[derive(Debug, PartialEq, Eq)]
struct Waitable {
    reason: AccountWaitReason,
    next_ms: Option<u64>,
    no_answer: bool,
}

fn waitable(error: &RunError, now: u64) -> Option<Waitable> {
    use AccountWaitReason::*;
    match error {
        RunError::AccountSelectionRefused(refusal) if refusal.class == ErrorClass::Transient => {
            let reason = match refusal.routing_code.as_str() {
                "no_route"
                    if refusal
                        .routing_detail
                        .as_deref()
                        .and_then(|detail| detail.get("reason"))
                        .and_then(serde_json::Value::as_str)
                        == Some("concurrency_full") =>
                {
                    ConcurrencyFull
                }
                "account_pool_exhausted" | "account_pool_reserve_limited" => AccountFree,
                "no_eligible_account" | "account_quota_unknown" => AccountLimit,
                "account_hold"
                | "account_selection_unavailable"
                | "pin_generation_conflict"
                | "store_error"
                | "internal_error" => RoutingHold,
                _ => return None,
            };
            let next_ms = refusal.resets_at_ms.or_else(|| {
                refusal
                    .retry_after_s
                    .map(|seconds| now.saturating_add(seconds.saturating_mul(1_000)))
            });
            Some(Waitable {
                reason,
                next_ms,
                no_answer: false,
            })
        }
        RunError::RoutingUnavailable(refusal)
            if matches!(
                refusal.reason,
                RoutingUnavailableReason::Unreachable
                    | RoutingUnavailableReason::NoDecisionWithinBudget
            ) =>
        {
            Some(Waitable {
                reason: RoutingHold,
                next_ms: None,
                no_answer: true,
            })
        }
        _ => None,
    }
}

fn temporary_helper(error: &RunError, saved: bool) -> bool {
    match error {
        RunError::CredentialsUnavailable | RunError::Transient(_) => true,
        RunError::AccountSelectionRefused(refusal) => {
            refusal.class == ErrorClass::Transient && refusal.routing_code == "routing_not_ready"
        }
        RunError::CatalogWithdrawn(refusal) => saved && refusal.cause.is_some(),
        _ => false,
    }
}

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    pub(super) fn is_account_refusal(
        &self,
        submission: &SubmissionId,
        attempt: Option<AccountAttempt>,
    ) -> bool {
        attempt.is_some()
            || self
                .session
                .operations()
                .queue
                .iter()
                .any(|entry| entry.submission_id == submission.0 && queue_identity::opted_in(entry))
    }

    pub(super) async fn settle_account_refusal(
        &mut self,
        submission: &SubmissionId,
        run_id: &RunId,
        refusal: Refusal,
        attempt: Option<AccountAttempt>,
    ) -> Result<(), String> {
        let check_again = self.finish_due_account_check(&submission.0);
        if self.ambiguous_queued_ids().contains(submission.0.as_str()) {
            self.clear_account_refusal_alarm(submission);
            return Ok(());
        }
        let Some(pending) = self.queued_opted_in(&submission.0) else {
            self.clear_account_refusal_alarm(submission);
            return Ok(());
        };
        let expired = self.queued_account_expired(&submission.0);
        if let Some(attempt) = attempt {
            match self.queued_record(&submission.0).await {
                Ok(Some((seq, _))) if seq == attempt.queued_seq => {}
                Err(error) if expired => {
                    self.defer_unreadable_expiry(&submission.0);
                    return Err(error.to_string());
                }
                stale => {
                    self.clear_account_refusal_alarm(submission);
                    return stale.map(|_| ()).map_err(|error| error.to_string());
                }
            }
        }
        let saved = pending.account_wait.is_some();
        let vault_was_left = pending.first_refused_ms.is_some() && pending.vault_wait().is_none();
        let may_record_vault_wait = !vault_was_left && pending.spend_check_wait().is_none();
        let now = (self.now_ms)();
        if expired {
            return self.end_expired_account_send(submission).await;
        }
        if self.vault_wait_is_over(submission, false, now) {
            return self.end_vault_wait(submission).await;
        }
        if attempt.is_some_and(|attempt| attempt.gate_refused_start) {
            self.hold_gated_queued_send(&submission.0);
            return Ok(());
        }

        if let Refusal::Run(error) = &refusal {
            if let Some(spending) =
                queued_send_wait::SpendingRefusal::from_run(error, self.waits_for_spending_checks())
            {
                return self
                    .settle_spending_refusal(submission, run_id, spending, now)
                    .await;
            }
            if self
                .spending_start_limit(submission)
                .is_some_and(|at| now >= at)
                && !matches!(error, RunError::AccountSelectionRefused(error) if error.spending_placement_changed())
            {
                return self.end_spending_wait(submission, run_id, None).await;
            }
            let vault_refused = matches!(error, RunError::VaultReloadRefused(_));
            if vault_refused && may_record_vault_wait {
                let end = match self.record_vault_wait(submission, now).await {
                    Ok(end) => end,
                    Err(error) => return self.retry_wait_write(submission, error),
                };
                if let Some(helper) = self.next_account_helper_wait(submission, now, Some(end)) {
                    self.arm_account_helper_wait(submission, helper, now);
                    return Ok(());
                }
                return self.end_vault_wait(submission).await;
            }
            if let Some(wait) = waitable(error, now) {
                return self
                    .keep_account_refusal(submission, now, wait, check_again)
                    .await;
            }
            if vault_refused || temporary_helper(error, saved) {
                let helper = if saved {
                    None
                } else {
                    self.next_account_helper_wait(submission, now, None)
                };
                if saved || helper.is_some() {
                    if !vault_refused {
                        if let Err(error) = self.leave_vault_wait(submission, now).await {
                            return self.retry_wait_write(submission, error);
                        }
                    }
                    if let Some(helper) = helper {
                        self.arm_account_helper_wait(submission, helper, now);
                    } else {
                        self.arm_account_refusal(submission, now, None, false);
                        if check_again {
                            self.bring_account_check_forward();
                        }
                    }
                    return Ok(());
                }
            }
        }

        match refusal {
            Refusal::Run(error) => self.end_refused_drain(submission, run_id, error).await?,
            Refusal::Preparation(outcome) => {
                self.end_unprepared_send(submission, run_id, outcome)
                    .await?
            }
        }
        self.clear_account_refusal_alarm(submission);
        Ok(())
    }

    async fn keep_account_refusal(
        &mut self,
        submission: &SubmissionId,
        now: u64,
        wait: Waitable,
        check_again: bool,
    ) -> Result<(), String> {
        // Clear the vault's deadline before recording the new cause, even when its state is identical.
        if let Err(error) = self.leave_vault_wait(submission, now).await {
            return self.retry_wait_write(submission, error);
        }
        let saved = self
            .queued_opted_in(&submission.0)
            .and_then(|pending| pending.account_wait.as_deref());
        if saved.is_none_or(|saved| saved.reason != wait.reason || saved.next_ms != wait.next_ms) {
            let record = AccountWait {
                submission_id: submission.0.clone(),
                since_ms: saved.map_or(now, |saved| saved.since_ms),
                cause_since_ms: saved
                    .filter(|saved| saved.reason == wait.reason)
                    .map_or(now, |saved| saved.cause_since_ms),
                reason: wait.reason,
                next_ms: wait.next_ms,
                pool_reset: None,
            };
            if let Err(error) = self.append_own(Record::AccountWait(record)).await {
                return self.retry_wait_write(submission, error);
            }
        }
        self.arm_account_refusal(submission, now, wait.next_ms, wait.no_answer);
        if check_again {
            self.bring_account_check_forward();
        }
        Ok(())
    }

    fn retry_wait_write(&mut self, submission: &SubmissionId, error: String) -> Result<(), String> {
        if self.session.poisoned() {
            self.clear_account_refusal_alarm(submission);
            return Err(error);
        }
        tracing::error!(
            target: "broca.store_actor",
            session = %self.key.session,
            submission_id = %submission.0,
            %error,
            "a queued send's wait could not be stored and will be checked again",
        );
        self.arm_account_refusal(submission, (self.now_ms)(), None, false);
        Ok(())
    }
}

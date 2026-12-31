use broca_session_store::fold::operations::Pending;

use super::*;

const MAX_DELAY_MS: u64 = 5 * 60 * 1_000;
const SHORT_DELAY_MS: u64 = 30_000;

pub(super) fn later_alarm(now: u64, delay: u64) -> Option<u64> {
    let at = now.saturating_add(delay);
    (at > now).then_some(at)
}

fn restored_alarm(now: u64, next_ms: Option<u64>) -> Option<u64> {
    match next_ms {
        Some(next) => Some(next.max(now).min(now.saturating_add(MAX_DELAY_MS))),
        None => later_alarm(now, FIRST_DELAY_MS),
    }
}

fn refusal_alarm(now: u64, next_ms: Option<u64>, no_answer: bool, step: u64) -> (Option<u64>, u64) {
    let remaining = next_ms.unwrap_or(now).saturating_sub(now);
    let delay = if no_answer {
        step.min(SHORT_DELAY_MS)
    } else if remaining > 0 {
        remaining.clamp(step.min(SHORT_DELAY_MS), MAX_DELAY_MS)
    } else {
        step
    };
    let next_step = if remaining > MAX_DELAY_MS {
        FIRST_DELAY_MS
    } else {
        step.saturating_mul(2).min(MAX_DELAY_MS)
    };
    (later_alarm(now, delay), next_step)
}

#[test]
fn account_alarm_at_the_end_of_the_clock_does_not_saturate_to_a_due_retry() {
    assert_eq!(restored_alarm(u64::MAX - 1, None), Some(u64::MAX));
    assert_eq!(restored_alarm(u64::MAX, None), None);
    assert_eq!(restored_alarm(u64::MAX, Some(u64::MAX - 1)), Some(u64::MAX));
    assert_eq!(later_alarm(u64::MAX, LATEST_MS), None);
    assert_eq!(
        refusal_alarm(u64::MAX, Some(u64::MAX), false, FIRST_DELAY_MS),
        (None, 4_000)
    );
}

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    pub(in crate::store_actor) fn account_queue_blocked(&self) -> bool {
        let operations = self.session.operations();
        self.restart_stopping()
            || self.holds_queue()
            || self.harness_frozen()
            || operations.released_at_ms.is_some()
            || operations.session_hold().is_some_and(|hold| hold.on)
            || self.session.poisoned()
    }

    pub(in crate::store_actor) fn queued_opted_in(&self, first: &str) -> Option<&Pending> {
        self.session
            .operations()
            .queue
            .iter()
            .find(|pending| pending.submission_id == first)
            .filter(|pending| queue_identity::opted_in(pending))
    }

    fn account_wait_for(&self, first: &str) -> bool {
        self.queued_send_wait.as_ref().is_some_and(|wait| {
            matches!(wait.reason, Reason::Account) && wait.submission.0 == first
        })
    }

    pub(in crate::store_actor) fn account_alarm_submission(&self) -> Option<&str> {
        let wait = self.queued_send_wait.as_ref()?;
        let first = wait.submission.0.as_str();
        (matches!(wait.reason, Reason::Account)
            && self.session.operations().released_at_ms.is_none()
            && self.queued_opted_in(first)?.vault_wait().is_none())
        .then_some(first)
    }

    pub(in crate::store_actor) fn account_refresh_submission(&self) -> Option<&str> {
        if self.session.operations().released_at_ms.is_some() {
            return None;
        }
        self.due_submission()
            .filter(|first| self.queued_opted_in(first).is_some())
            .or_else(|| self.account_alarm_submission())
    }

    /// Mark the alarm due without draining from the triggering command or changing the backoff.
    pub(in crate::store_actor) fn bring_account_check_forward(&mut self) {
        if self
            .session
            .operations()
            .queue
            .iter()
            .find(|pending| broca_session_loop::inert::starts_a_run(pending))
            .is_some_and(broca_session_loop::inert::guarded_send)
        {
            self.due_turn = None;
            self.end_wait_at_held_turn();
            return;
        }
        // Commands served during the list wait request one more check if the attempt is refused.
        // A successful start must not pass that request to the next send.
        if self.session.operations().released_at_ms.is_none() && self.mark_due_account_check() {
            return;
        }
        if self.account_alarm_submission().is_some() {
            if let Some(wait) = &mut self.queued_send_wait {
                let now = (self.now_ms)();
                wait.ask_again_ms = Some(wait.ask_again_ms.map_or(now, |at| at.min(now)));
            }
        }
    }

    pub(in crate::store_actor) fn account_wait_watches_changes(&self) -> bool {
        self.account_alarm_submission()
            .is_some_and(|first| !self.due_turn_matches(first))
            && !self
                .unfinished_run()
                .is_some_and(|run| run.paused == Some(broca_protocol::PauseReason::AuthRequired))
    }

    pub(in crate::store_actor) async fn account_dependencies_changed(&mut self) {
        if self.checks_queued_originals()
            && self.account_refresh_submission().is_some()
            && matches!(self.first_to_drain().await, Ok(FirstToDrain::Held(_)))
        {
            self.due_turn = None;
            self.end_wait_at_held_turn();
            return;
        }
        self.bring_account_check_forward();
    }

    /// A pending or ready list check is still the same attempt. Leave changes that arrive
    /// during that attempt unread until it settles.
    pub(in crate::store_actor) fn begin_queued_account_attempt(&mut self, first: &str) {
        if !self.due_turn_matches(first) && self.queued_opted_in(first).is_some() {
            self.catch_up_account_changes();
        }
    }

    /// The next check covers both signals, even if only one woke the actor. Otherwise a
    /// routing change already covered by a sign-in wake could trigger another immediate try.
    fn catch_up_account_changes(&mut self) {
        if let Some(sign_ins) = &mut self.sign_ins {
            drop(sign_ins.borrow_and_update());
        }
        if let Some(hints) = &mut self.routing_hints {
            drop(hints.borrow_and_update());
        } else if let Some(registry) = &self.registry {
            self.routing_hints = Some(registry.routing_hints());
        }
    }

    /// Call only after checking for duplicate submission IDs and an executor that permits replay.
    pub(in crate::store_actor) fn account_send_can_drain(
        &mut self,
        first: &str,
        account_wake: Option<&str>,
    ) -> bool {
        if self.queued_send_wait.as_ref().is_some_and(|wait| {
            matches!(wait.reason, Reason::Account) && wait.submission.0 != first
        }) {
            self.end_queued_send_wait("another send starts first");
        }
        let Some(pending) = self.queued_opted_in(first) else {
            return true;
        };
        let now = (self.now_ms)();
        let expired = self.queued_account_expired(first);
        let next_ms = pending
            .account_wait
            .as_ref()
            .filter(|_| pending.vault_wait().is_none())
            .map(|state| state.next_ms);
        if let Some(next_ms) = next_ms {
            if self
                .queued_send_wait
                .as_ref()
                .is_none_or(|wait| wait.submission.0 != first)
            {
                self.end_queued_send_wait("another send starts first");
                self.catch_up_account_changes();
                self.queued_send_wait = Some(QueuedSendWait {
                    submission: broca_protocol::SubmissionId(first.to_owned()),
                    began_ms: now,
                    ask_again_ms: restored_alarm(now, next_ms),
                    reason: Reason::Account,
                    account_step_ms: FIRST_DELAY_MS,
                });
            }
        } else if pending.vault_wait().is_some() && self.account_wait_for(first) {
            self.end_queued_send_wait("the send no longer waits for an account");
        }

        // Even if expiry couldn't read the order, it is too late to ask for this send.
        if expired {
            self.defer_unreadable_expiry(first);
            return false;
        }

        if self.account_queue_blocked() {
            if !self.account_wait_for(first) {
                self.hold_gated_queued_send(first);
            }
            return false;
        }

        // A command can continue a list check that already started, but only the alarm can
        // start a new check for a saved wait.
        !self.account_wait_for(first)
            || self.due_turn_matches(first)
            || (account_wake == Some(first)
                && self
                    .queued_send_wait
                    .as_ref()
                    .is_some_and(|wait| wait.ask_again_ms.is_some_and(|at| at <= now)))
    }

    pub(in crate::store_actor) fn arm_account_refusal(
        &mut self,
        submission: &broca_protocol::SubmissionId,
        now: u64,
        next_ms: Option<u64>,
        no_answer: bool,
    ) {
        if self.session.operations().released_at_ms.is_some() {
            self.clear_released_account_wait();
            return;
        }
        let earlier = self
            .queued_send_wait
            .as_ref()
            .filter(|wait| wait.submission == *submission);
        let start = earlier.map_or(now, |wait| wait.began_ms);
        let step = earlier.map_or(FIRST_DELAY_MS, |wait| wait.account_step_ms);
        let (mut ask_again_ms, account_step_ms) = refusal_alarm(now, next_ms, no_answer, step);
        let reason = match self.vault_start_limit(submission) {
            // If leaving the vault wasn't durable, its deadline still governs.
            Some(end) => {
                ask_again_ms = ask_again_ms.map(|at| at.min(end));
                Reason::VaultWriteRetry
            }
            None => Reason::Account,
        };
        self.queued_send_wait = Some(QueuedSendWait {
            submission: submission.clone(),
            began_ms: start,
            ask_again_ms,
            reason,
            account_step_ms,
        });
    }

    pub(in crate::store_actor) fn next_account_helper_wait(
        &self,
        submission: &broca_protocol::SubmissionId,
        now: u64,
        ends_ms: Option<u64>,
    ) -> Option<MissingHelper> {
        let previous = self
            .queued_send_wait
            .as_ref()
            .and_then(|wait| match &wait.reason {
                Reason::MissingHelper(helper) if wait.submission == *submission => Some(helper),
                _ => None,
            });
        MissingHelper::after(previous, now, ends_ms)
    }

    pub(in crate::store_actor) fn arm_account_helper_wait(
        &mut self,
        submission: &broca_protocol::SubmissionId,
        helper: MissingHelper,
        now: u64,
    ) {
        if self.session.operations().released_at_ms.is_some() {
            self.clear_released_account_wait();
            return;
        }
        let earlier = self
            .queued_send_wait
            .as_ref()
            .filter(|wait| wait.submission == *submission);
        let began_ms = earlier.map_or(now, |wait| wait.began_ms);
        let account_step_ms = earlier.map_or(FIRST_DELAY_MS, |wait| wait.account_step_ms);
        self.ask_for_network(&helper);
        let at = helper.ask_again_ms();
        self.queued_send_wait = Some(QueuedSendWait {
            submission: submission.clone(),
            began_ms,
            ask_again_ms: (at > now).then_some(at),
            reason: Reason::MissingHelper(helper),
            account_step_ms,
        });
    }

    pub(in crate::store_actor) fn clear_account_refusal_alarm(
        &mut self,
        submission: &broca_protocol::SubmissionId,
    ) {
        if self
            .queued_send_wait
            .as_ref()
            .is_some_and(|wait| wait.submission == *submission)
        {
            self.end_queued_send_wait("the queued attempt no longer waits");
        }
    }

    pub(super) fn clamp_account_alarm(&mut self) {
        let limit = (self.now_ms)().saturating_add(MAX_DELAY_MS);
        if let Some(wait) = self.queued_send_wait.as_mut() {
            if matches!(wait.reason, Reason::Account) {
                wait.ask_again_ms = wait.ask_again_ms.map(|at| at.min(limit));
            }
        }
    }

    pub(super) fn account_alarm_due(&self) -> Option<broca_protocol::SubmissionId> {
        let wait = self.queued_send_wait.as_ref()?;
        (matches!(wait.reason, Reason::Account)
            && self.queued_wait_can_wake(wait)
            && wait.ask_again_ms.is_some_and(|at| at <= (self.now_ms)()))
        .then(|| wait.submission.clone())
    }

    pub(super) fn clear_released_account_wait(&mut self) -> bool {
        let released = self.session.operations().released_at_ms.is_some()
            && self.queued_send_wait.as_ref().is_some_and(|wait| {
                matches!(wait.reason, Reason::Account)
                    || self.queued_opted_in(&wait.submission.0).is_some()
            });
        if released {
            self.end_queued_send_wait("the session was released");
        }
        released
    }

    pub(in crate::store_actor) fn queued_send_alarm_holds_open(&self) -> bool {
        self.queued_send_wait.as_ref().is_some_and(|wait| {
            if matches!(wait.reason, Reason::Account) {
                wait.ask_again_ms.is_some() && self.session.operations().released_at_ms.is_none()
            } else {
                !matches!(
                    wait.reason,
                    Reason::OriginalRead(None) | Reason::InterruptOriginal(None)
                )
            }
        }) || (self.queued_expiry_retry.is_some() && self.queued_expiry_deadline().is_some())
            || self.end_original_deadline().is_some()
    }
}

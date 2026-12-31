use std::collections::HashSet;

use super::{session_hold, FoldError, Operations, Pending, ServiceWaits};
use crate::codec::{DecodeError, DecodeErrorKind};
use crate::record::{PromoteOutcome, QueuedSpendRetry, Record, SendWaitReason};

const MAX_SPEND_CHECK_MS: u64 = 60_000;
const CONFLICT: &str = "account question conflicts with queued spending retry";

fn within_spend_check(retry: &QueuedSpendRetry, first: Option<u64>) -> bool {
    first.is_none_or(|first| retry.deadline_ms() <= first.saturating_add(MAX_SPEND_CHECK_MS))
}

impl Pending {
    fn check_retry_binding(&self, retry: &QueuedSpendRetry) -> Result<(), &'static str> {
        if self.submission_id != retry.submission_id() {
            return Err("retry names another submission");
        }
        if self.was_promoted() || self.account_wait.is_some() {
            return Err("send was promoted or is waiting for an account");
        }
        if self
            .account_question
            .as_deref()
            .is_some_and(|q| q != retry.question())
        {
            return Err(CONFLICT);
        }
        if !within_spend_check(retry, self.first_spend_check_ms) {
            return Err("retry exceeds spending-check deadline");
        }
        Ok(())
    }

    pub(super) fn validate_spend_retry(&self) -> Result<(), DecodeError> {
        let Some(retry) = self.spend_retry.as_deref() else {
            return Ok(());
        };
        retry.validate()?;
        let invalid = |why| DecodeError::new("Pending.spend_retry", DecodeErrorKind::BadValue(why));
        self.check_retry_binding(retry).map_err(invalid)?;
        if self.waits_for_vault == Some(true) || self.waits_for_spend_check == Some(true) {
            return Err(invalid("retry cannot retain active service waits"));
        }
        Ok(())
    }
}

impl Operations {
    pub(super) fn restore(&mut self) -> Result<(), DecodeError> {
        session_hold::validate_operations(self)?;
        self.validate_selected_turn_queue()?;
        let mut bound = HashSet::new();
        for entry in self
            .queue
            .iter()
            .filter(|entry| entry.spend_retry.is_some())
        {
            if !bound.insert(entry.submission_id.as_str()) {
                return Err(ambiguous_checkpoint());
            }
        }
        if !bound.is_empty()
            && self.queue.iter().any(|entry| {
                entry.spend_retry.is_none() && bound.contains(entry.submission_id.as_str())
            })
        {
            return Err(ambiguous_checkpoint());
        }
        self.spend_retry_count = bound.len();
        self.restore_spend_modes()
    }

    pub fn has_spend_retries(&self) -> bool {
        self.spend_retry_count != 0
    }

    pub fn bound_send(&self, submission_id: &str) -> Option<&Pending> {
        self.has_spend_retries()
            .then(|| {
                self.queue.iter().find(|entry| {
                    entry.submission_id == submission_id && entry.spend_retry.is_some()
                })
            })
            .flatten()
    }

    pub(crate) fn check_spend_retry_conflicts(&self, record: &Record) -> Result<(), FoldError> {
        if !self.has_spend_retries() {
            return Ok(());
        }
        let refused = FoldError::QueuedSpendRetry;
        match record {
            Record::QueuedSend(send) if self.bound_send(&send.submission_id).is_some() => {
                Err(refused("submission already has a queued spending retry"))
            }
            Record::SendPromoted(promotion)
                if promotion.outcome == PromoteOutcome::Promoted
                    && promotion
                        .submission_id
                        .as_deref()
                        .and_then(|id| self.bound_send(id))
                        .is_some() =>
            {
                Err(refused(
                    "cannot promote a send with a queued spending retry",
                ))
            }
            Record::AccountWait(wait) if self.bound_send(&wait.submission_id).is_some() => {
                Err(refused("account wait competes with queued spending retry"))
            }
            Record::SendWaiting(wait) => {
                if let Some(entry) = self.bound_send(&wait.submission_id) {
                    if wait.waiting {
                        return Err(refused(
                            "active service wait competes with queued spending retry",
                        ));
                    }
                    if wait.reason == SendWaitReason::SpendCheck
                        && entry.spend_retry.as_deref().is_some_and(|retry| {
                            !within_spend_check(
                                retry,
                                entry.first_spend_check_ms.or(Some(wait.first_refused_ms)),
                            )
                        })
                    {
                        return Err(refused("retry exceeds spending-check deadline"));
                    }
                }
                Ok(())
            }
            // Check before testing opt-in or looking up the admission's predecessor question.
            Record::QueuedAdmission(admission)
                if self
                    .bound_send(&admission.submission_id)
                    .and_then(|entry| entry.spend_retry.as_deref())
                    .is_some_and(|retry| retry.question() != admission.question.as_ref()) =>
            {
                Err(refused(CONFLICT))
            }
            _ => Ok(()),
        }
    }

    pub(super) fn apply_spend_retry(&mut self, retry: &QueuedSpendRetry) -> Result<(), FoldError> {
        let refused = FoldError::QueuedSpendRetry;
        let mut matching = self
            .queue
            .iter_mut()
            .filter(|entry| entry.submission_id == retry.submission_id());
        let entry = matching
            .next()
            .ok_or_else(|| refused("no pending send for queued spending retry"))?;
        if matching.next().is_some() {
            return Err(refused("ambiguous pending send for queued spending retry"));
        }
        entry.check_retry_binding(retry).map_err(refused)?;
        if let Some(current) = &entry.spend_retry {
            if current.as_ref() == retry {
                return Ok(());
            }
            if !retry.continues(current) {
                return Err(refused(
                    "queued spending retry changed its binding or moved backwards",
                ));
            }
        } else {
            self.spend_retry_count += 1;
        }
        let mut waits = ServiceWaits::from(&*entry);
        waits.clear_active();
        waits.write_to(entry);
        entry.spend_retry = Some(Box::new(retry.clone()));
        Ok(())
    }
}

fn ambiguous_checkpoint() -> DecodeError {
    DecodeError::new(
        "Operations.queue",
        DecodeErrorKind::BadValue("ambiguous pending send for queued spending retry"),
    )
}

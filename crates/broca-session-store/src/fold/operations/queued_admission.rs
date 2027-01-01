use std::fmt;

use broca_protocol::SessionScope;

use super::{FoldError, Operations, Pending};
use crate::codec::{DecodeError, DecodeErrorKind};
use crate::record::{QueuedAdmission, Record};

impl fmt::Debug for Pending {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut pending = f.debug_struct("Pending");
        pending
            .field("submission_id", &self.submission_id)
            .field("interrupt", &self.interrupt)
            .field("ordered", &self.ordered)
            .field("sender", &self.sender)
            .field("request_identity_digest", &self.request_identity_digest)
            .field("message_marks", &self.message_marks)
            .field("named_speaker", &self.named_speaker)
            .field("send_id", &self.send_id)
            .field("waits_for_run", &self.waits_for_run)
            .field("expires_at_ms", &self.expires_at_ms)
            .field("kept_notice", &self.kept_notice)
            .field("promoted_into", &self.promoted_into)
            .field("first_refused_ms", &self.first_refused_ms)
            .field("waits_for_vault", &self.waits_for_vault)
            .field("changed_by", &self.changed_by)
            .field("wait_for_account", &self.wait_for_account)
            .field("account_wait", &self.account_wait);
        if self.first_spend_check_ms.is_some() {
            pending.field("first_spend_check_ms", &self.first_spend_check_ms);
        }
        if self.waits_for_spend_check.is_some() {
            pending.field("waits_for_spend_check", &self.waits_for_spend_check);
        }
        if self.selected_turn.is_some() {
            pending.field("selected_turn", &self.selected_turn);
        }
        if self.refuse_spend_limit.is_some() {
            pending.field("refuse_spend_limit", &self.refuse_spend_limit);
        }
        pending.finish()
    }
}

impl Pending {
    pub(crate) fn validate(&self) -> Result<(), DecodeError> {
        crate::record::validate_spend_mode(self.refuse_spend_limit, "Pending.refuse_spend_limit")?;
        if let Some(selected) = self.selected_turn {
            let bad = |at, why| DecodeError::new(at, DecodeErrorKind::BadValue(why));
            if !selected {
                return Err(bad("Pending.selected_turn", "must be true or absent"));
            }
            if self.submission_id.is_empty() {
                return Err(bad("Pending.submission_id", "required for selected_turn"));
            }
            if self.send_id.as_deref().is_none_or(str::is_empty) {
                return Err(bad("Pending.send_id", "required for selected_turn"));
            }
            if self.interrupt
                || self.ordered
                || self.expires_at_ms.is_some()
                || self.waits_for_run.is_some()
                || self.promoted_into.is_some()
            {
                return Err(bad(
                    "Pending.selected_turn",
                    "requires a plain queue position",
                ));
            }
        }
        self.validate_account_wait()?;
        if let Some(waiting) = self.waits_for_spend_check {
            let bad = |why| {
                DecodeError::new(
                    "Pending.waits_for_spend_check",
                    DecodeErrorKind::BadValue(why),
                )
            };
            if !waiting {
                return Err(bad("must be absent when inactive"));
            }
            if self.first_spend_check_ms.is_none() {
                return Err(bad("requires first_spend_check_ms"));
            }
            if self.waits_for_vault == Some(true) {
                return Err(bad("cannot wait for both spending and the vault"));
            }
        }
        if let Some(question) = &self.account_question {
            let bad =
                |why| DecodeError::new("Pending.account_question", DecodeErrorKind::BadValue(why));
            if self.wait_for_account != Some(true) {
                return Err(bad("requires wait_for_account"));
            }
            question
                .validate_submission(&self.submission_id)
                .map_err(|_| bad("invalid account question for submission"))?;
        }
        self.validate_spend_retry()
    }
}

impl Operations {
    /// Stage only the queue and its ordering facts, not the rest of the session.
    pub(crate) fn stage_queue(&self, submission: Option<&str>) -> Self {
        let queue: Vec<_> = self
            .queue
            .iter()
            .filter(|entry| submission.is_none_or(|id| entry.submission_id == id))
            .cloned()
            .collect();
        let spend_retry_count = if submission.is_some() {
            queue
                .iter()
                .filter(|entry| entry.spend_retry.is_some())
                .count()
        } else {
            self.spend_retry_count
        };
        let marked_send_count = if submission.is_some() {
            queue
                .iter()
                .filter(|entry| entry.refuse_spend_limit.is_some())
                .count()
        } else {
            self.marked_send_count
        };
        Self {
            queue,
            run_going: self.run_going,
            ordered_next: self.ordered_next.clone(),
            ordered_next_starts_run: self.ordered_next_starts_run,
            ordered_next_waits_for_run: self.ordered_next_waits_for_run,
            ordered_next_expires_at_ms: self.ordered_next_expires_at_ms,
            spend_retry_count,
            marked_send_count,
            ..Self::default()
        }
    }

    pub(crate) fn check_queue_record(&mut self, record: &Record) -> Result<(), FoldError> {
        self.check_selected_turn_queue(record)?;
        self.check_spend_retry_conflicts(record)?;
        self.check_spend_mode(record)?;
        match record {
            Record::QueuedAdmission(admission) => self.apply_queued_admission(admission)?,
            Record::QueuedSpendRetry(retry) => self.apply_spend_retry(retry)?,
            Record::StepSpendQuestion(_) | Record::ModelChange(_) | Record::KeySearch(_) => {}
            _ => self.apply_queue(record),
        }
        Ok(())
    }

    /// Stage a send only when a preceding record can change what its start consumes.
    pub(crate) fn queue_before_start(
        &self,
        submission: &str,
        preceding: &[Record],
    ) -> Result<Vec<Pending>, FoldError> {
        let mut staged = self.stage_queue(Some(submission));
        for record in preceding {
            match record {
                Record::QueuedAdmission(admission) if admission.submission_id == submission => {
                    staged.apply_queued_admission(admission)?;
                }
                Record::QueuedSpendRetry(retry) if retry.submission_id() == submission => {
                    staged.apply_spend_retry(retry)?;
                }
                Record::StepSpendQuestion(_) => {}
                _ => staged.apply_queue(record),
            }
        }
        Ok(staged.queue)
    }

    pub(super) fn apply_queued_admission(
        &mut self,
        admission: &QueuedAdmission,
    ) -> Result<(), FoldError> {
        let refused = FoldError::QueuedAdmission;
        let next = admission
            .identity()
            .map_err(|_| FoldError::InvalidQueuedAdmission)?;
        let mut matching = self
            .queue
            .iter_mut()
            .filter(|entry| entry.submission_id == admission.submission_id);
        let pending = matching
            .next()
            .filter(|entry| entry.wait_for_account == Some(true))
            .ok_or_else(|| refused("no eligible pending send"))?;
        if matching.next().is_some() {
            return Err(refused("ambiguous pending send"));
        }
        match (&pending.account_question, admission.previous_id.as_deref()) {
            (None, None) => {}
            (Some(current), Some(previous_id)) => {
                let current = current
                    .validate_submission(&pending.submission_id)
                    .map_err(|_| FoldError::InvalidQueuedAdmission)?;
                if current.admission_id != previous_id {
                    return Err(refused("predecessor is not current"));
                }
                if next.admission_id == previous_id
                    || pending.submission_id.strip_prefix("sub-")
                        == Some(next.admission_id.as_str())
                {
                    return Err(refused("replacement requires another second admission id"));
                }
                if !scope_continues(current.scope, next.scope) {
                    return Err(refused("scope changed or its epoch regressed"));
                }
            }
            _ => return Err(refused("predecessor does not fit pending send")),
        }
        pending.account_question = Some(admission.question.clone());
        Ok(())
    }
}

pub(crate) fn scope_continues(current: Option<SessionScope>, next: Option<SessionScope>) -> bool {
    match (current, next) {
        (None, None) => true,
        (Some(mut current), Some(next)) if current.scope_epoch <= next.scope_epoch => {
            current.scope_epoch = next.scope_epoch;
            current == next
        }
        _ => false,
    }
}

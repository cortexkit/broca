use std::collections::HashMap;

use super::{FoldError, Operations};
use crate::codec::{DecodeError, DecodeErrorKind};
use crate::record::{record_spend_mode, validate_spend_mode, Record};

impl Operations {
    /// When a queued id needs an exact lookup, return only the records after its last removal.
    /// An earlier refusal mode still scopes the lookup even when the pending send is ordinary.
    pub fn exact_queued_records<'a>(
        &self,
        records: &'a [(u64, Record)],
        submission_id: &str,
    ) -> Option<&'a [(u64, Record)]> {
        if self.bound_send(submission_id).is_some() {
            Some(Record::current_queued_records(records, submission_id))
        } else {
            self.mode_queued_records(records, submission_id)
        }
    }

    /// A head that reads selected turns scopes any pending ID to its current occurrence.
    pub fn pending_queued_records<'a>(
        &self,
        records: &'a [(u64, Record)],
        submission_id: &str,
        reads_selected_turns: bool,
    ) -> Option<&'a [(u64, Record)]> {
        if reads_selected_turns
            && self
                .queue
                .iter()
                .any(|entry| entry.submission_id == submission_id)
        {
            Some(Record::current_queued_records(records, submission_id))
        } else {
            self.exact_queued_records(records, submission_id)
        }
    }

    /// Scope the lookup when any occurrence names `refuse_spend_limit`, regardless of spending retries.
    pub fn mode_queued_records<'a>(
        &self,
        records: &'a [(u64, Record)],
        submission_id: &str,
    ) -> Option<&'a [(u64, Record)]> {
        (Record::queued_records_have_mode(records.iter().map(|(_, record)| record), submission_id)
            && self
                .queue
                .iter()
                .any(|entry| entry.submission_id == submission_id))
        .then(|| Record::current_queued_records(records, submission_id))
    }

    pub(super) fn check_spend_mode(&self, record: &Record) -> Result<(), FoldError> {
        let Some((mode, at)) = record_spend_mode(record) else {
            return Ok(());
        };
        validate_spend_mode(mode, at).map_err(FoldError::InvalidRefuseSpendLimit)?;
        if mode.is_none() && self.marked_send_count == 0 {
            return Ok(());
        }
        let (submission, why) = match record {
            Record::RunStart(start) => (
                start.submission_id.as_deref(),
                "RunStart differs from pending submission",
            ),
            Record::QueuedSend(send) => (
                Some(send.submission_id.as_str()),
                "QueuedSend differs from pending submission",
            ),
            _ => return Ok(()),
        };
        if let Some(submission) = submission {
            if self
                .queue
                .iter()
                .any(|entry| entry.submission_id == submission && entry.refuse_spend_limit != mode)
            {
                return Err(FoldError::RefuseSpendLimitMismatch(why));
            }
        }
        Ok(())
    }

    pub(super) fn restore_spend_modes(&mut self) -> Result<(), DecodeError> {
        self.marked_send_count = self.validate_spend_mode_checkpoint()?;
        Ok(())
    }

    /// Validate the mode in the checkpoint itself, without replaying the history it covers.
    pub(crate) fn validate_spend_mode_checkpoint(&self) -> Result<usize, DecodeError> {
        let current_start = self.run.as_ref().and_then(|run| run.start.as_ref());
        for start in current_start
            .into_iter()
            .chain(self.owner.first_start.as_ref())
        {
            validate_spend_mode(start.refuse_spend_limit, "RunStart.refuse_spend_limit")?;
        }
        let mut marked = 0;
        for entry in &self.queue {
            validate_spend_mode(entry.refuse_spend_limit, "Pending.refuse_spend_limit")?;
            marked += usize::from(entry.refuse_spend_limit.is_some());
        }
        if marked == 0 {
            return Ok(0);
        }
        let mut modes = HashMap::new();
        for entry in &self.queue {
            if modes
                .insert(entry.submission_id.as_str(), entry.refuse_spend_limit)
                .is_some_and(|mode| mode != entry.refuse_spend_limit)
            {
                return Err(DecodeError::new(
                    "Operations.queue",
                    DecodeErrorKind::BadValue(
                        "pending submission has conflicting spending refusal modes",
                    ),
                ));
            }
        }
        Ok(marked)
    }
}

//! Preflight for starts that consume a saved replacement question.

use std::sync::Arc;

use broca_protocol::RunFinishReason;
use serde_json::Value;

use super::{Session, SessionBackend, SessionError};
use crate::fold::operations::Pending;
use crate::record::{PartKind, Pause, PromoteOutcome, Record, RunStart};
use crate::setup::{LookupError, SetupReader};

use SessionError::QueuedAdmissionRefused as refuse;

mod comparison;
pub use comparison::{compare_queued_pause, compare_queued_start};

impl<B: SessionBackend> Session<B> {
    /// Validate consuming starts before writing anything. A true result identifies the last
    /// record as the already verified closing pause of a marked start.
    pub(super) async fn check_queued_start_batch(
        &self,
        records: &[Record],
    ) -> Result<bool, SessionError> {
        let mut marked_close = false;
        for (index, record) in records.iter().enumerate() {
            let Record::RunStart(start) = record else {
                continue;
            };
            let marker = start
                .queued_placement_id()
                .map_err(|_| refuse("invalid queued placement marker"))?;
            if marker.is_none()
                && records.iter().any(|record| {
                    matches!(record, Record::Pause(pause)
                        if pause.run_id == start.run_id && pause.claims_second_admission())
                })
            {
                return Err(refuse(
                    "a start without a marker cannot close with a second admission",
                ));
            }
            let Some(submission) = start.submission_id.as_deref() else {
                continue;
            };
            if start.auth_selection.is_some() {
                continue;
            }

            let preceding = &records[..index];
            let saved = &self.operations.queue;
            if marker.is_none()
                && !saved.iter().any(|entry| {
                    entry.submission_id == submission && entry.account_question.is_some()
                })
                && !preceding.iter().any(|record| {
                    matches!(record, Record::QueuedAdmission(question) if question.submission_id == submission)
                })
            {
                // Ordinary starts have nothing to validate, even if they queued the send first.
                continue;
            }
            let changed = preceding
                .iter()
                .any(|r| send_transition(r) == Some(submission));
            let staged;
            let queue = if changed {
                if marker.is_some() {
                    return Err(refuse("marked start requires a previously saved question"));
                }
                staged = self
                    .operations
                    .queue_before_start(submission, preceding)
                    .map_err(|_| refuse("could not find the current account question"))?;
                &staged
            } else {
                saved
            };

            let Some((pending, current_id)) = replacement(queue, submission)? else {
                if marker.is_some() {
                    return Err(refuse(
                        "marked start requires a current replacement question",
                    ));
                }
                continue;
            };
            let (last, between) = records[index + 1..].split_last().ok_or(refuse(
                "a start consuming a replacement must close in its batch",
            ))?;
            if between
                .iter()
                .any(|r| interrupts_start(r, submission, &start.run_id))
            {
                return Err(refuse(
                    "a replacement start must close before work or another transition",
                ));
            }
            if let Some(marker) = marker {
                if marker != current_id {
                    return Err(refuse(
                        "queued placement marker is not the current admission",
                    ));
                }
                let Record::Pause(pause) = last else {
                    return Err(refuse("marked start must close with its routing pause"));
                };
                self.check_marked_close(start, pause, pending).await?;
                marked_close = true;
            } else if !matches!(last, Record::RunEnd(end) if end.run_id == start.run_id
                && matches!(end.reason, RunFinishReason::Error | RunFinishReason::Cancelled))
            {
                return Err(refuse(
                    "an ungranted replacement start must end before model work",
                ));
            }
        }
        Ok(marked_close)
    }

    async fn check_marked_close(
        &self,
        start: &RunStart,
        pause: &Pause,
        pending: &Pending,
    ) -> Result<(), SessionError> {
        let render = self.queued_start_render(start).await?;
        let question = compare_queued_start(start, pending, &render)?;
        compare_queued_pause(start, pause, &question.admission, &render)?;
        Ok(())
    }

    pub(super) async fn queued_start_render(
        &self,
        start: &RunStart,
    ) -> Result<Arc<Value>, SessionError> {
        let invalid = || refuse("marked start requires a readable frozen render");
        let part = start
            .setup
            .iter()
            .find(|part| part.kind == PartKind::RenderConfig)
            .ok_or_else(invalid)?;
        let reader = SetupReader::with_keys(&self.backend, self.setup_read_keys.clone());
        let bytes = reader.get(part).await.map_err(|error| match error {
            LookupError::KeyUnavailable => {
                refuse("a setup key for the marked start is unavailable")
            }
            LookupError::Store(_) => invalid(),
        })?;
        let part = serde_json::from_slice::<Value>(&bytes).map_err(|_| invalid())?;
        if !part.is_object() {
            return Err(invalid());
        }
        start.render_config(Arc::new(part)).map_err(|_| invalid())
    }
}

fn replacement<'a>(
    queue: &'a [Pending],
    submission: &str,
) -> Result<Option<(&'a Pending, String)>, SessionError> {
    // A start removes all entries with this submission, including questionless entries whose
    // send id or sender is different.
    let mut count = 0;
    let mut replacement = None;
    for pending in queue
        .iter()
        .filter(|entry| entry.submission_id == submission)
    {
        count += 1;
        if let Some(question) = &pending.account_question {
            let identity = question
                .validate_submission(submission)
                .map_err(|_| refuse("invalid saved account question for the submission"))?;
            if submission.strip_prefix("sub-") != Some(identity.admission_id.as_str()) {
                replacement = Some((pending, identity.admission_id));
            }
        }
    }
    if replacement.is_some() && count != 1 {
        return Err(refuse("ambiguous pending send for a replacement start"));
    }
    Ok(replacement)
}

fn send_transition(record: &Record) -> Option<&str> {
    match record {
        Record::DeliveryOrdered(order) => Some(&order.submission_id),
        Record::QueuedSend(send) => Some(&send.submission_id),
        Record::QueuedAdmission(admission) => Some(&admission.submission_id),
        Record::QueuedSpendRetry(retry) => Some(retry.submission_id()),
        Record::StepSpendQuestion(_) | Record::ModelChange(_) | Record::KeySearch(_) => None,
        Record::RunStart(start) => start.submission_id.as_deref(),
        Record::SendPromoted(promoted) if promoted.outcome == PromoteOutcome::Promoted => {
            promoted.submission_id.as_deref()
        }
        Record::SendWaiting(wait) => Some(&wait.submission_id),
        Record::AccountWait(wait) => Some(&wait.submission_id),
        Record::Retraction(retraction) => Some(&retraction.submission_id),
        Record::SendEnded(end) => Some(&end.submission_id),
        Record::Delivery(delivery) => Some(&delivery.submission_id),
        _ => None,
    }
}

fn interrupts_start(record: &Record, submission: &str, run_id: &str) -> bool {
    send_transition(record) == Some(submission)
        || matches!(
            record,
            Record::RunStart(_)
                | Record::RunEnd(_)
                | Record::Pause(_)
                | Record::Attempt(_)
                | Record::Assistant(_)
                | Record::StepStart(_)
                | Record::StepEnd(_)
                | Record::StepRefused(_)
        )
        || matches!(record, Record::AuthRefrozen(auth) if auth.run_id == run_id)
}

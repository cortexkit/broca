use broca_records::record::SendEndReason;
use cortexkit_role_llm_runner::errors::SELECTION_CHANGED;

use super::super::*;

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    /// Only drain a selected turn from its own original record. Separate queue checks still
    /// prevent promotion or placement of its input in another run.
    pub(in crate::store_actor) async fn selected_turn_to_drain(&self, id: &str) -> FirstToDrain {
        if self.queued_original_retry_suppressed(id) {
            return FirstToDrain::Retry(id.into());
        }
        match self.current_queued_records(id).await {
            Ok(records) => {
                let mut originals = records
                    .into_iter()
                    .filter_map(|(seq, record)| match record {
                        Record::QueuedSend(send) => Some((seq, send)),
                        _ => None,
                    });
                match originals.next() {
                    Some(record) if record.1.is_selected_turn() && originals.next().is_none() => {
                        FirstToDrain::Ready(id.into(), Some(Box::new(record)))
                    }
                    _ => FirstToDrain::Held(id.into()),
                }
            }
            Err(PartReadError::Transient(_)) => FirstToDrain::Retry(id.into()),
            Err(PartReadError::Damaged(_)) => FirstToDrain::Held(id.into()),
        }
    }

    pub(in crate::store_actor) async fn end_selected_turn(
        &mut self,
        submission: &broca_protocol::SubmissionId,
        run_id: &RunId,
    ) -> Result<(), String> {
        if !self
            .session
            .operations()
            .is_pending_selected_turn(&submission.0)
        {
            return Ok(());
        }
        let error =
            crate::serve::admission_refusal::queued_outcome_error(SendOutcome::DeliveryRefused {
                code: SELECTION_CHANGED,
                field: "model",
                message: "the session's chosen model or service tier no longer matches this send"
                    .into(),
            });
        self.end_unstarted(
            submission,
            run_id,
            error,
            Some(serde_json::json!({"party":"runner"})),
            Some(&SendEndReason::SelectionChanged),
        )
        .await
    }
}

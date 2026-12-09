use super::*;

/// A checked mid-run refresh and the UI transition it will make if it becomes durable.
pub struct RidingRefresh {
    pub run_id: String,
    pub applied: broca_session_store::record::RefreshApplied,
    pub stamp_change: Option<Option<broca_protocol::RichUiStamp>>,
}

impl RidingRefresh {
    pub(crate) async fn commit<W: Writer + ?Sized>(
        self,
        writer: &mut W,
        hold: StepFrameHold,
    ) -> Result<Option<u64>, SessionError> {
        let operations = writer.operations();
        let still_waiting = operations.run.as_ref().is_some_and(|run| {
            run.run_id == self.run_id
                && run.finished.is_none()
                && self.applied.at_step == Some(run.completed_steps + 1)
        }) && operations
            .plan
            .as_ref()
            .and_then(|plan| plan.pending.as_ref())
            .is_some_and(|pending| {
                pending.generation == self.applied.generation
                    && pending.policy == broca_core::plan_notes::NOTES_UNTIL_REBUILD
            });
        if !still_waiting {
            return Ok(None);
        }
        let first = writer
            .append(&[Record::RefreshApplied(self.applied)], true)
            .await?;
        hold.release(self.stamp_change);
        Ok(Some(first))
    }
}

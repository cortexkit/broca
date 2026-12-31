use super::*;

/// A checked mid-run refresh, still subject to the actor's current run, generation and policy.
pub struct RidingRefresh {
    pub run_id: String,
    pub policy: String,
    pub applied: broca_session_store::record::RefreshApplied,
}

impl RidingRefresh {
    pub(crate) async fn commit<W: Writer + ?Sized>(
        self,
        writer: &mut W,
    ) -> Result<Option<u64>, SessionError> {
        let operations = writer.operations();
        let still_waiting = !operations.model_wait_blocks_plan()
            && operations.run.as_ref().is_some_and(|run| {
                run.run_id == self.run_id
                    && run.finished.is_none()
                    && self.applied.at_step == Some(run.completed_steps + 1)
            })
            && operations
                .plan
                .as_ref()
                .and_then(|plan| plan.pending.as_ref())
                .is_some_and(|pending| {
                    pending.generation == self.applied.generation && pending.policy == self.policy
                });
        if !still_waiting {
            return Ok(None);
        }
        let first = writer
            .append(&[Record::RefreshApplied(self.applied)], true)
            .await?;
        Ok(Some(first))
    }
}

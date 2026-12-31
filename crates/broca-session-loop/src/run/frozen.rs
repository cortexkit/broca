//! Resuming a run whose session is frozen for a move to another harness.

use super::*;

/// What a resume does when a freeze keeps the run ([`crate::freeze::keeps_run`]) and its open batch
/// holds saved late results. A cancel ends the batch at once, without taking any held answer or
/// starting a step; any other resume is refused, because the actor schedules such a continuation
/// only after the freeze is lifted. `None` when nothing is saved or no freeze keeps the run, and
/// for a run the actor started before the freeze landed: that is a running turn, which goes on to
/// its end.
pub(super) async fn end_or_refuse<W, P, T>(
    writer: &mut W,
    parts: &dyn Parts,
    seams: &Seams<'_, P, T>,
) -> Option<Result<Finished, LoopError>>
where
    W: Writer,
    P: Provider,
    T: ToolPlane,
{
    let operations = writer.operations();
    let run = operations.run.as_ref().filter(|run| {
        crate::freeze::keeps_run(operations)
            && !writer.started_unfrozen()
            && run.open_batch.as_ref().is_some_and(|batch| {
                (0..batch.calls.len()).any(|position| batch.saved_held_result(position).is_some())
            })
    })?;
    // A paused run has no running step to finish, so either recorded cancel point ends it.
    if !(seams.cancel.is_cancelled()
        || run.cancel == Some(CancelPoint::Now)
        || (run.paused.is_some() && run.cancel.is_some()))
    {
        return Some(Err(dispatch::FROZEN_HELD_RESUME));
    }
    let admission = match frozen_admission(run, parts) {
        Ok(admission) => admission,
        Err(error) => return Some(Err(error)),
    };
    Some(end_cancelled(writer, parts, seams, &admission).await)
}

pub(super) async fn end_cancelled<W, P, T>(
    writer: &mut W,
    parts: &dyn Parts,
    seams: &Seams<'_, P, T>,
    admission: &Admission,
) -> Result<Finished, LoopError>
where
    W: Writer,
    P: Provider,
    T: ToolPlane,
{
    let runner = runner_of_start(writer, parts, &admission.run_id).await?;
    let contract = admission.compaction_plan_version.is_some();
    let mut placed = Placed::for_run(writer, admission, contract, runner);
    finish_held_cancelled(&mut placed, seams, admission).await
}

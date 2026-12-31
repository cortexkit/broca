//! How a run ends when its session's scope has ended and hasn't come back while the run waited
//! for it, and how a restart interrupts that wait.

use super::*;
use broca_core::tool_plane::scope_has_ended;
use cortexkit_role_llm_runner::errors::provider_codes::SCOPE_ENDED;

/// The error such a run ends with. The same run can't go on later, so it isn't retried: the
/// session's next send starts a new one, under the scope that is live by then.
fn error() -> ProviderError {
    serde_json::from_value(serde_json::json!({
        "class": "permanent",
        "provider_code": SCOPE_ENDED,
        "message": "The service that manages this chat has closed it, so this turn could use no more tools and stopped.",
    }))
    .expect("the error of an ended scope decodes")
}

/// The end of such a run, and the reason in it, for the write that closes the run's batch: with
/// the end in a write of its own, a crash between the two would leave a run that nothing stops
/// from asking the model again. A person's stop that came first ends the run as cancelled.
pub(super) fn scope_ended_record<W: Writer, P, T>(
    writer: &W,
    seams: &Seams<'_, P, T>,
    run_id: &str,
) -> Result<(RunFinishReason, Record), LoopError> {
    let finish = if seams.cancel.is_cancelled() {
        RunFinishReason::Cancelled
    } else {
        RunFinishReason::Error
    };
    let mut end = run_end(writer, run_id, finish, (seams.now_ms)());
    if let (Record::RunEnd(end), RunFinishReason::Error) = (&mut end, finish) {
        end.error = Some(
            serde_json::to_value(error())
                .map_err(|error| LoopError::Parts(error.to_string()))?
                .into(),
        );
    }
    Ok((finish, end))
}

/// How the run ended, once the end [`scope_ended_record`] gave is durable. After a person's stop,
/// the providers of the `closed` holds are asked to withdraw them. When the scope's end closed
/// them, their providers were asked at that moment.
pub(super) async fn scope_ended<W: Writer, P, T>(
    writer: &W,
    seams: &Seams<'_, P, T>,
    run_id: &str,
    finish: RunFinishReason,
    reason: &str,
    closed: &[ProviderHeldReply],
) -> Finished {
    if finish == RunFinishReason::Cancelled {
        withdraw(seams, closed).await;
    } else {
        tracing::info!(%run_id, reason, "the run ends: its session's scope is gone");
    }
    finished(writer, finish)
}

/// Why the run's records say that its scope was given up in its last tool batch, for a run that a
/// crash stopped before its end was written. A call that wasn't sent because the plane had
/// waited in vain for the run's own scope records that as its outcome's reason. The code of a
/// refusal that came from the call's provider has a detail beside it, so it isn't mistaken for
/// that, and neither is a call that was sent before its route closed.
///
/// A run that started another step went on, so its earlier batches no longer count.
pub(super) async fn recorded_scope_end<W: Writer>(
    writer: &W,
    admission: &Admission,
) -> Result<Option<String>, LoopError> {
    if !run_state(writer).scope_given_up {
        return Ok(None);
    }
    let run_id = &admission.run_id;
    for (_, record) in writer.open_log_records().await?.iter().rev() {
        match record {
            Record::ToolOutcome(outcome)
                if outcome.run_id == *run_id && outcome.detail.is_none() =>
            {
                let reason = outcome.reason.as_deref();
                if let Some(reason) = reason.filter(|reason| scope_has_ended(reason)) {
                    return Ok(Some(reason.to_owned()));
                }
            }
            Record::StepStart(start) if start.run_id == *run_id => break,
            Record::StepEnd(end) if end.run_id == *run_id => break,
            _ => {}
        }
    }
    Ok(None)
}

/// Ends a run whose records say that its scope was given up ([`recorded_scope_end`]) and whose
/// calls all have their results.
pub(super) async fn finish_scope_ended<W: Writer, P, T>(
    writer: &mut W,
    seams: &Seams<'_, P, T>,
    run_id: &str,
    reason: &str,
) -> Result<Finished, LoopError> {
    let (finish, end) = scope_ended_record(writer, seams, run_id)?;
    let now = (seams.now_ms)();
    close_out::end_closing_turn(writer, run_id, finish, now, end, seams.held).await?;
    Ok(scope_ended(writer, seams, run_id, finish, reason, &[]).await)
}

/// Whether all that is left of a stopped run is its end: its records say that it gave up its scope
/// (`Run::scope_given_up`), none of its calls may have run without a result, and nobody cancelled
/// it. Its end needs neither its account nor its provider, even while providers hold calls of it.
pub fn only_ends(run: &broca_session_store::fold::operations::Run) -> bool {
    run.finished.is_none()
        && run.scope_given_up
        && run.cancel.is_none()
        && matches!(
            run.resolution(),
            Resolution::Resume | Resolution::ProviderHeld(_) | Resolution::Paused(_)
        )
}

/// Ends a resumed run for which [`only_ends`] holds. The run's batch takes the late results that
/// are there, closes the calls that providers still hold and has them withdrawn, and sends
/// nothing, even if the scope is back by now.
pub(super) async fn end_resumed<W: Writer, P: Provider, T: ToolPlane>(
    writer: &mut W,
    parts: &dyn Parts,
    seams: &Seams<'_, P, T>,
    admission: &Admission,
    resolution: &Resolution,
) -> Result<Finished, LoopError> {
    let mut resumed = resumed_record(writer, resolution);
    resumed.redone.clear();
    let mut batch = Some(vec![Record::Resumed(resumed)]);
    let marks_spend_resumes = writer.marks_spend_resumes();
    writer
        .append_with(
            &mut |_, operations, first_seq| {
                let mut batch = batch.take().expect("one batch");
                name_resumed_from(&mut batch, operations, first_seq, marks_spend_resumes);
                batch
            },
            false,
        )
        .await?;
    Box::pin(drive(
        writer,
        parts,
        admission,
        seams,
        None,
        None,
        (None, None),
    ))
    .await
}

/// Answers the clock calls of a batch whose run gave up its scope for `reason`: the run ends with
/// the batch, so none of them is run or waits any longer. `answered` says which of the calls has
/// its answer already.
pub(super) fn leave_clock_calls(
    plans: &mut [CallPlan],
    calls: &[ToolCall],
    answered: &[bool],
    reason: &str,
    now: u64,
) {
    for (at, (plan, call)) in plans.iter_mut().zip(calls).enumerate() {
        let id = &call.tool_call_id;
        let left = match plan {
            CallPlan::Sleep {
                started_ms,
                resumed: true,
                ..
            } => CallPlan::Synthetic {
                result: persistent::stopped_sleep(id, now.saturating_sub(*started_ms)),
                reason: None,
            },
            CallPlan::Sleep { .. } | CallPlan::Clock { .. } if answered.get(at) != Some(&true) => {
                CallPlan::Synthetic {
                    result: error_result(
                        id,
                        &format!("tool not run: the run's scope ended first ({reason})"),
                    ),
                    reason: Some(reason.to_owned()),
                }
            }
            _ => continue,
        };
        *plan = left;
    }
}

/// Whether broca stops or drains, and nobody has cancelled the run.
pub(super) fn is_stopping<P, T>(seams: &Seams<'_, P, T>) -> bool {
    !seams.cancel.is_cancelled() && (seams.stop.is_cancelled() || seams.is_accepting_drain())
}

#[cfg(test)]
mod tests;

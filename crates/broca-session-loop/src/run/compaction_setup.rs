use super::*;
use std::ops::ControlFlow;

/// A terminal preparation closes the run the same way whether it was making a fresh request,
/// recovering a step or rebuilding after a durable plan apply.
pub(super) async fn finish_preparation<W: Writer, P, T>(
    writer: &mut W,
    seams: &Seams<'_, P, T>,
    admission: &Admission,
    step_id: u64,
    prepared: crate::compaction::Send,
    entering: Option<crate::account_move::Reentry>,
) -> Result<ControlFlow<Finished, Box<CallOptions>>, LoopError> {
    let closed = match prepared {
        crate::compaction::Send::Ready(ready) => return Ok(ControlFlow::Continue(ready)),
        crate::compaction::Send::Unavailable(message) => {
            compaction_unavailable(writer, seams, admission, &message).await?
        }
        // A stop while the run waits for its compaction provider ends it as a stop in the model's
        // wait does. A process that stops leaves the step to the restart, which asks again.
        crate::compaction::Send::Stopped if seams.cancel.is_cancelled() => {
            finish(writer, seams, &admission.run_id, RunFinishReason::Cancelled).await?
        }
        crate::compaction::Send::Stopped => pause_before_batch(writer, seams, admission).await?,
        crate::compaction::Send::OverflowRideUnanswered if entering.is_some() => {
            close_out::overflow_ride_unanswered(writer, admission, seams, entering).await?
        }
        crate::compaction::Send::OverflowRideUnanswered => {
            compaction_unavailable(
                writer,
                seams,
                admission,
                "the compaction provider did not answer the over-limit ride",
            )
            .await?
        }
        crate::compaction::Send::Ceiling(detail) => {
            // Written with the run's end, which is durable.
            writer
                .append(
                    &[Record::CeilingDecided(CeilingDecided {
                        step_id,
                        detail: Some(detail),
                    })],
                    false,
                )
                .await?;
            finish(
                writer,
                seams,
                &admission.run_id,
                RunFinishReason::ContextCeiling,
            )
            .await?
        }
    };
    Ok(ControlFlow::Break(closed))
}

pub(super) async fn compaction_unavailable<W: Writer, P, T>(
    writer: &mut W,
    seams: &Seams<'_, P, T>,
    admission: &Admission,
    message: &str,
) -> Result<Finished, LoopError> {
    let mut record = run_end(
        writer,
        &admission.run_id,
        RunFinishReason::Error,
        (seams.now_ms)(),
    );
    if let Record::RunEnd(end) = &mut record {
        end.error = Some(
            serde_json::to_value(crate::compaction::unavailable_error(message))
                .map_err(|error| LoopError::Parts(error.to_string()))?
                .into(),
        );
    }
    append_end(writer, &admission.run_id, vec![record]).await?;
    Ok(finished(writer, RunFinishReason::Error))
}

/// Recover a run's compaction state when its admission names both a compaction contract version
/// and a provider. The session keeps the state after the first read of its open log; a fresh
/// run starts its step history again. `previous` is the run before a fresh one, read before
/// this run's start was written.
pub(super) async fn compaction_ctx<W: Writer, P, T>(
    writer: &W,
    parts: &dyn Parts,
    admission: &Admission,
    seams: &Seams<'_, P, T>,
    fresh: bool,
    previous: Option<&crate::compaction::EndedOn>,
) -> Result<Option<crate::compaction::Ctx>, LoopError> {
    if admission.compaction_plan_version.is_none() {
        return Ok(None);
    }
    let Some(manifest) = admission.manifest.as_deref() else {
        return Ok(None);
    };
    let Some((provider, preset, _, _)) =
        broca_core::compaction::item(manifest).map_err(LoopError::Parts)?
    else {
        return Ok(None);
    };
    let preset =
        preset.ok_or_else(|| LoopError::Parts("a compaction preset must be a string".into()))?;
    let session = seams.compaction_session.clone().unwrap_or_default();
    if !session.is_initialized() {
        let state = crate::compaction::restore_live(writer, &seams.bind).await?;
        session.restore(state).await;
    }
    session.claim_serving_start();
    if fresh {
        session.state.lock().await.begin_run();
    }
    let has_view = session.state.lock().await.applied().is_some();
    session.runtime.begin_send(has_view).await;
    // The run keeps one transcript for its life, which it takes over from the session's last run
    // when that left one; its owner gets a weak handle on it, once.
    let window = session
        .window
        .take()
        .and_then(crate::compaction::WindowTranscript::left)
        .unwrap_or_default();
    writer.share_window(window.downgrade());
    Ok(Some(crate::compaction::Ctx {
        earlier: crate::compaction::earlier_context(writer, admission, parts, previous).await?,
        session,
        provider,
        preset,
        window,
    }))
}

/// Leaves what the session's next run would derive again: the run's transcript, and what it
/// read of the runs its conversation lists. A run that fails leaves no transcript.
pub(super) fn leave_for_next_run<W: Writer, P, T>(
    writer: &W,
    seams: &Seams<'_, P, T>,
    compaction: Option<crate::compaction::Ctx>,
) {
    let Some(session) = &seams.compaction_session else {
        return;
    };
    run_facts::trim(&session.run_facts, writer.conversation());
    if let Some(ctx) = compaction {
        if let Some((window, bytes)) = ctx.window.leave(writer.conversation()) {
            session.window.keep(window, bytes);
        }
    }
}

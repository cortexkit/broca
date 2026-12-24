//! What a run's owner is asked before the run calls the model again.

use super::*;

/// Something a run's model calls wait for (see [`Seams::model_call_ready`]).
#[async_trait::async_trait]
pub trait ModelCallReady: Send + Sync {
    /// Returns once a model call may be rendered, or why none can be: the step then fails with
    /// that error, never sending a request.
    async fn ready(&self) -> Result<(), ProviderError>;

    /// Asked at each step boundary that would start a new step, before anything of that step is
    /// written. An error ends the run with it there: the step never starts, so the messages
    /// waiting to join it aren't recorded as shown to the model, and a queued send stays queued.
    async fn may_start_step(&self) -> Result<(), ProviderError> {
        Ok(())
    }

    /// Asked when a run paused for a sign-in is resumed, before the resume writes anything. An
    /// error ends the paused run with it.
    async fn may_resume_sign_in(&self) -> Result<(), ProviderError> {
        Ok(())
    }
}

/// Why the run may not start its next step. A cancel, a stop or a drain needs no answer: the
/// boundary that follows ends or pauses the run for it.
pub(super) async fn step_refused<W: Writer, P, T>(
    writer: &W,
    seams: &Seams<'_, P, T>,
) -> Option<ProviderError> {
    let ready = seams.model_call_ready.as_ref()?;
    if run_state(writer).cancel.is_some() || seams.is_accepting_drain() {
        return None;
    }
    tokio::select! {
        biased;
        _ = seams.cancel.cancelled() => None,
        _ = seams.stop.cancelled() => None,
        answer = ready.may_start_step() => answer.err(),
    }
}

/// Ends a run paused for a sign-in that may not go on, before its resume writes the settings or
/// the account of the new sign-in.
pub(super) async fn refused_sign_in_end<W: Writer, P, T>(
    writer: &mut W,
    seams: &Seams<'_, P, T>,
    run_id: &str,
) -> Result<Option<Finished>, LoopError> {
    let Some(ready) = &seams.model_call_ready else {
        return Ok(None);
    };
    let answer = tokio::select! {
        biased;
        _ = seams.cancel.cancelled() => {
            return finish(writer, seams, run_id, RunFinishReason::Cancelled).await.map(Some);
        }
        answer = ready.may_resume_sign_in() => answer,
    };
    let Err(error) = answer else {
        return Ok(None);
    };
    end_with_error(writer, seams, run_id, RunFinishReason::Error, &error)
        .await
        .map(Some)
}

#[cfg(test)]
mod tests;

//! What a run's owner is asked before the run calls the model again.

use super::*;

/// Something a run's model calls wait for (see [`Seams::model_call_ready`]).
#[async_trait::async_trait]
pub trait ModelCallReady: Send + Sync {
    /// Returns once a model call may be rendered, or why none can be: the step then fails with
    /// that error, never sending a request.
    async fn ready(&self) -> Result<(), ProviderError>;

    /// Asked right before the start of a new run is written. An error refuses the run, and its
    /// start is never written.
    async fn may_start_run(&self) -> Result<(), broca_core::RunError> {
        Ok(())
    }

    /// Asked at each step boundary that would start a new step, before anything of that step is
    /// written, and before a run paused for a sign-in takes the settings or the account of the new
    /// one. An error ends the run with it there: the step never starts, so the messages
    /// waiting to join it aren't recorded as shown to the model, and a queued send stays queued.
    async fn may_start_step(&self) -> Result<(), ProviderError> {
        Ok(())
    }

    /// Asked when a run paused for a sign-in is resumed, before the resume writes anything. An
    /// error ends the paused run with it.
    async fn may_resume_sign_in(&self) -> Result<(), ProviderError> {
        Ok(())
    }

    /// Asked when a run paused for any reason is resumed, before the resume asks or writes
    /// anything. An error is known by then, and ends the paused run in place of its resume.
    async fn may_resume(&self) -> Result<(), ProviderError> {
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

/// Ends a paused run whose resume was refused before it began.
pub(super) async fn refused_resume_end<W: Writer, P, T>(
    writer: &mut W,
    seams: &Seams<'_, P, T>,
    run_id: &str,
) -> Result<Option<Finished>, LoopError> {
    let Some(ready) = &seams.model_call_ready else {
        return Ok(None);
    };
    end_if_refused(writer, seams, run_id, ready.may_resume()).await
}

/// Ends a run paused for a sign-in that may not go on, before its resume asks anything of the
/// sign-in or writes anything.
pub(super) async fn refused_sign_in_end<W: Writer, P, T>(
    writer: &mut W,
    seams: &Seams<'_, P, T>,
    run_id: &str,
) -> Result<Option<Finished>, LoopError> {
    let Some(ready) = &seams.model_call_ready else {
        return Ok(None);
    };
    end_if_refused(writer, seams, run_id, ready.may_resume_sign_in()).await
}

/// Ends a run whose sign-in is back but which may not start its next step, right before its
/// resume writes the settings or the account of that sign-in. Looking for the sign-in can take
/// seconds, so an answer from before that may be out of date.
pub(super) async fn refused_refreeze_end<W: Writer, P, T>(
    writer: &mut W,
    seams: &Seams<'_, P, T>,
    run_id: &str,
) -> Result<Option<Finished>, LoopError> {
    let Some(ready) = &seams.model_call_ready else {
        return Ok(None);
    };
    end_if_refused(writer, seams, run_id, ready.may_start_step()).await
}

/// Ends the paused run with the error `answer` gives, or as cancelled when a cancel comes first.
async fn end_if_refused<W: Writer, P, T>(
    writer: &mut W,
    seams: &Seams<'_, P, T>,
    run_id: &str,
    answer: impl std::future::Future<Output = Result<(), ProviderError>>,
) -> Result<Option<Finished>, LoopError> {
    let answer = tokio::select! {
        biased;
        _ = seams.cancel.cancelled() => {
            return finish(writer, seams, run_id, RunFinishReason::Cancelled).await.map(Some);
        }
        answer = answer => answer,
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

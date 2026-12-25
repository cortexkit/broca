//! How a run ends when its session's scope has ended and hasn't come back while the run waited
//! for it (llm-runner §9, `scope_end_wait`), and how a restart interrupts that wait.

use super::*;

/// The provider code of a run that ended because its session's scope is gone.
pub const SCOPE_ENDED: &str = "scope_ended";

/// The error such a run ends with. The same run can't go on later, so it isn't retried: the
/// session's next send starts a new one, under the scope that is live by then.
fn error() -> ProviderError {
    serde_json::from_value(serde_json::json!({
        "class": "permanent",
        "provider_code": SCOPE_ENDED,
        "message": "The service that manages this chat has closed it, so the run could use no more tools and stopped.",
    }))
    .expect("the error of an ended scope decodes")
}

/// Ends the run after its batch's results are recorded and before another model step. A person's
/// stop that came first ends it as cancelled.
pub(super) async fn finish_scope_ended<W: Writer, P, T>(
    writer: &mut W,
    seams: &Seams<'_, P, T>,
    run_id: &str,
    reason: &str,
    closed: &[ProviderHeldReply],
) -> Result<Finished, LoopError> {
    let finish = if seams.cancel.is_cancelled() {
        RunFinishReason::Cancelled
    } else {
        RunFinishReason::Error
    };
    let mut end = run_end(writer, run_id, finish, (seams.now_ms)());
    if let (Record::RunEnd(end), RunFinishReason::Error) = (&mut end, finish) {
        tracing::info!(%run_id, reason, "the run ends: its session's scope is gone");
        end.error = Some(
            serde_json::to_value(error())
                .map_err(|error| LoopError::Parts(error.to_string()))?
                .into(),
        );
    }
    append_end(writer, run_id, vec![end]).await?;
    withdraw(seams, closed).await;
    Ok(finished(writer, finish))
}

/// Whether broca stops or drains, and nobody has cancelled the run.
pub(super) fn is_stopping<P, T>(seams: &Seams<'_, P, T>) -> bool {
    !seams.cancel.is_cancelled() && (seams.stop.is_cancelled() || seams.is_accepting_drain())
}

#[cfg(test)]
mod tests;

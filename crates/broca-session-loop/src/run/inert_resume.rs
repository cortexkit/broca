use super::{
    frozen, frozen_admission, Finished, LoopError, Parts, Provider, Seams, ToolPlane, Writer,
};

/// A marked run can only close out. Do not replay a recorded submit, read the current
/// renderer, or resume a step or pause on the way to its cancellation.
pub(super) async fn end_marked<W: Writer, P: Provider, T: ToolPlane>(
    writer: &mut W,
    parts: &dyn Parts,
    seams: &Seams<'_, P, T>,
) -> Option<Result<Finished, LoopError>> {
    let run = writer.operations().run.as_ref().filter(|run| {
        crate::inert::held_run(run)
            || (run.is_marked() && run.pending_prepaid_admission_id().is_some())
    })?;
    if super::paid::enabled(run, seams) && run.cancel.is_none() && !seams.cancel.is_cancelled() {
        return None;
    }
    if run.cancel.is_none() && !seams.cancel.is_cancelled() {
        return Some(Err(LoopError::Held));
    }
    let admission = match frozen_admission(run, parts) {
        Ok(admission) => admission,
        Err(error) => return Some(Err(error)),
    };
    Some(frozen::end_cancelled(writer, parts, seams, &admission).await)
}

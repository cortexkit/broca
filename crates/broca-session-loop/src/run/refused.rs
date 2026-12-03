//! The durable record of a step the run's own model refused before it goes to a fallback.
use super::*;

/// The `StepRefused` record for `step`, refused on the run's own model: its billed usage, the
/// schedule the refusal armed, and the size of the answer that is not kept. `now` is the
/// record's time, absent when the clock reads zero.
pub(super) fn record(
    admission: &Admission,
    step_id: u64,
    step: &Step,
    schedule: &broca_records::record::RefusalFallbackSchedule,
    now: Option<u64>,
) -> Result<Record, LoopError> {
    let parts = |error: serde_json::Error| LoopError::Parts(error.to_string());
    Ok(Record::StepRefused(
        broca_session_store::record::StepRefused {
            run_id: admission.run_id.clone(),
            step_id,
            usage: step.served.total(step.usage),
            served_model: step.served.served_model.clone(),
            usage_iterations: step
                .served
                .usage_iterations
                .as_ref()
                .map(serde_json::to_value)
                .transpose()
                .map_err(parts)?,
            discarded_blocks: step.message.content.len() as u32,
            schedule: serde_json::to_value(schedule).map_err(parts)?,
            ts_ms: now,
            by_model: step
                .served
                .shares(admission, None, step.served.total(step.usage)),
            category: None,
            credited: None,
        },
    ))
}

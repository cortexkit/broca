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
    let schedule = serde_json::to_value(schedule).map_err(|e| LoopError::Parts(e.to_string()))?;
    record_with(admission, step_id, step, schedule, now)
}

fn record_with(
    admission: &Admission,
    step_id: u64,
    step: &Step,
    schedule: serde_json::Value,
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
            schedule,
            ts_ms: now,
            by_model: step
                .served
                .shares(admission, None, step.served.total(step.usage)),
            category: None,
            credited: None,
        },
    ))
}

/// What a `client`-mode refusal's record says beyond [`record`]'s: the schedule in force when
/// it was refused (none before the session's first refusal), the refusal's category, whether
/// replay is to ignore it (`credited`), and whether its retry continues the refused answer,
/// which then keeps its blocks.
pub(super) struct ClientRefusal<'a> {
    pub schedule: Option<&'a broca_records::record::RefusalFallbackSchedule>,
    pub category: &'a str,
    pub credited: bool,
    pub continued: bool,
}

/// A payer refusal leaves no fallback to schedule, but the model's first refusal was billable.
pub(super) fn before_withheld_retry(
    admission: &Admission,
    step_id: u64,
    step: &Step,
    now: u64,
) -> Result<Record, LoopError> {
    client_record(
        admission,
        step_id,
        step,
        ClientRefusal {
            schedule: None,
            category: "",
            credited: true,
            continued: false,
        },
        Some(now).filter(|time| *time != 0),
    )
}

/// The `StepRefused` record of a `client`-mode refusal, written before its in-request retry is
/// sent. It is marked `credited`: replay neither marks its step as re-sent nor applies its
/// schedule (the schedule a served retry starts rides the step's end), so a resume starts the
/// step over on the run's own model.
pub(super) fn client_record(
    admission: &Admission,
    step_id: u64,
    step: &Step,
    refusal: ClientRefusal<'_>,
    now: Option<u64>,
) -> Result<Record, LoopError> {
    let schedule = refusal
        .schedule
        .map(serde_json::to_value)
        .transpose()
        .map_err(|e| LoopError::Parts(e.to_string()))?
        .unwrap_or(serde_json::Value::Null);
    let mut record = record_with(admission, step_id, step, schedule, now)?;
    if let Record::StepRefused(refused) = &mut record {
        refused.category = Some(refusal.category.to_owned()).filter(|c| !c.is_empty());
        refused.credited = refusal.credited.then_some(true);
        if refusal.continued {
            refused.discarded_blocks = 0;
        }
    }
    Ok(record)
}

/// The `StepRefused` record of a retry a fallback `target` refused too: its usage, billed under
/// the target. The step then stands on the first refusal, so the record arms nothing and replay
/// ignores it.
pub(super) fn retry_record(
    admission: &Admission,
    step_id: u64,
    retried: &Step,
    target: &ModelHandle,
    now: Option<u64>,
) -> Result<Record, LoopError> {
    let mut record = client_record(
        admission,
        step_id,
        retried,
        ClientRefusal {
            schedule: None,
            category: "",
            credited: true,
            continued: false,
        },
        now,
    )?;
    if let Record::StepRefused(refused) = &mut record {
        let usage = retried.served.total(retried.usage);
        refused.by_model = retried.served.shares(admission, Some(target), usage);
        refused
            .served_model
            .get_or_insert_with(|| target.model_id.clone());
    }
    Ok(record)
}

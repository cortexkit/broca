use broca_session_store::{
    fold::operations::Operations,
    record::{ModelChange, ModelChangePhase},
};
use cortexkit_role_llm_runner::live::{LiveEvent, ModelChangeFailed, ModelChanged};
use serde_json::Value;

pub(crate) fn decode_causes<T: serde::de::DeserializeOwned>(causes: &[Value]) -> Option<T> {
    serde_json::from_value(Value::Array(causes.to_vec())).ok()
}

/// A ModelChange outcome has its own cursor. Use the fold before the record so
/// a failure after Sending names the model that was tried, not the restored one.
pub(crate) fn control_event(operations: &Operations, change: &ModelChange) -> Option<LiveEvent> {
    let run = operations
        .run
        .as_ref()
        .filter(|run| run.run_id == change.run_id)?;
    let prior = run.model_change()?;
    if prior.generation != change.generation {
        return None;
    }
    match (prior.phase, change.phase) {
        (ModelChangePhase::Sending, ModelChangePhase::Done) => {
            let model = super::selection(run.start.as_ref()?);
            Some(LiveEvent::ModelChanged(ModelChanged::new(
                &change.run_id,
                model,
            )))
        }
        (ModelChangePhase::Asked | ModelChangePhase::Sending, ModelChangePhase::Failed) => {
            let model = if prior.phase == ModelChangePhase::Sending {
                super::selection(run.start.as_ref()?)
            } else {
                let plan = operations.plan.as_ref()?;
                if plan.accepted_generation != change.generation {
                    return None;
                }
                serde_json::from_value(plan.selection.as_ref()?.clone()).ok()?
            };
            let causes = decode_causes(&change.causes)?;
            Some(LiveEvent::ModelChangeFailed(ModelChangeFailed::new(
                &change.run_id,
                model,
                causes,
            )))
        }
        _ => None,
    }
}

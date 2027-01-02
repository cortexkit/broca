use serde_json::Value;

use super::{Operations, Run};
use crate::record::{ModelChangePhase, ModelMoment, Record, RunStart};

crate::message! {
    /// The timing of the latest choice that the running model has not taken.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct ModelWait {
        1 req from: ModelMoment,
        2 req since_ms: u64,
    }
}

impl Operations {
    /// A pending plan made for another selection cannot change a request of this run.
    /// A next-step choice remains blocked until that selection is committed at a request boundary.
    pub fn model_wait_blocks_plan(&self) -> bool {
        self.run
            .as_ref()
            .is_some_and(|run| run.model_wait.is_some())
    }

    /// What a refresh's plan would do to the current run's waiting model choice.
    pub fn model_selection_waits(&self, selection: Option<&Value>) -> bool {
        let Some(run) = self.run.as_ref().filter(|run| run.finished.is_none()) else {
            return false;
        };
        let Some(start) = run
            .start
            .as_ref()
            .filter(|start| start.model_follow.is_some())
        else {
            return false;
        };
        selection.map_or(run.model_wait.is_some(), |selection| {
            !matches_selection(selection, run, start)
        })
    }

    // Called before the plan fold replaces its selected model, so a separate refresh of the
    // same choice can retain its original timing and receipt time.
    pub(super) fn fold_model_wait(&mut self, record: &Record) {
        let Some(run) = &mut self.run else { return };
        match record {
            Record::RunEnd(end) if end.run_id == run.run_id => run.model_wait = None,
            // A completed change can settle the choice. A dropped preparation can also settle
            // it when a newer refresh chose the model the run already had before preparation.
            Record::ModelChange(_) | Record::StepEnd(_)
                if run.model_wait.is_some()
                    && !matches!(record, Record::ModelChange(change)
                        if !matches!(change.phase, ModelChangePhase::Done | ModelChangePhase::Dropped)) =>
            {
                let chosen = self.plan.as_ref().and_then(|plan| plan.selection.as_ref());
                if chosen
                    .zip(run.start.as_ref())
                    .is_some_and(|(chosen, start)| matches_start(chosen, start))
                {
                    run.model_wait = None;
                }
            }
            Record::SessionRefresh(refresh)
                if run.finished.is_none() && refresh.run_in_progress =>
            {
                let Some(start) = run
                    .start
                    .as_ref()
                    .filter(|start| start.model_follow.is_some())
                else {
                    return;
                };
                let Some(selection) = refresh.selection.as_ref() else {
                    return;
                };
                if matches_selection(selection, run, start) {
                    run.model_wait = None;
                } else if refresh.model_timing.is_some()
                    || run.model_wait.is_none()
                    || self.plan.as_ref().and_then(|plan| plan.selection.as_ref())
                        != Some(selection)
                {
                    run.model_wait = refresh.accepted_at_ms.map(|since_ms| ModelWait {
                        from: refresh
                            .model_timing
                            .as_ref()
                            .map_or(ModelMoment::NextRun, |timing| timing.effective),
                        since_ms,
                    });
                }
            }
            _ => {}
        }
    }
}

fn matches_selection(selection: &Value, run: &Run, start: &RunStart) -> bool {
    match run.model_trial_from() {
        Some(previous) => matches_model(
            selection,
            previous.model,
            previous.variant,
            previous.service_tier,
        ),
        None => matches_start(selection, start),
    }
}

fn matches_start(selection: &Value, start: &RunStart) -> bool {
    let variant = start
        .run_choices
        .as_ref()
        .and_then(|choices| choices.pointer("/config/variant"))
        .and_then(Value::as_str);
    matches_model(
        selection,
        &start.model,
        variant,
        start.service_tier.as_deref(),
    )
}

fn matches_model(
    selection: &Value,
    model: &broca_protocol::request::ModelHandle,
    variant: Option<&str>,
    applied_tier: Option<&str>,
) -> bool {
    fn tier(tier: Option<&str>) -> &str {
        match tier {
            None | Some("default") => "standard",
            Some(tier) => tier,
        }
    }
    selection.get("provider").and_then(Value::as_str) == Some(model.provider_module_id.as_str())
        && selection.get("model").and_then(Value::as_str) == Some(model.model_id.as_str())
        && selection.get("variant").and_then(Value::as_str) == variant
        && tier(selection.get("service_tier").and_then(Value::as_str)) == tier(applied_tier)
}

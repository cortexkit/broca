use serde_json::Value;

use super::Operations;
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
            !matches_start(selection, start)
        })
    }

    // Called before the plan fold replaces its selected model, so a separate refresh of the
    // same choice can retain its original timing and receipt time.
    pub(super) fn fold_model_wait(&mut self, record: &Record) {
        let Some(run) = &mut self.run else { return };
        match record {
            Record::RunEnd(end) if end.run_id == run.run_id => run.model_wait = None,
            // The run now answers with the chosen model. While a change is still on its way it can
            // fail, and the choice then waits on.
            Record::ModelChange(_) | Record::StepEnd(_)
                if run.model_wait.is_some()
                    && !matches!(record, Record::ModelChange(change)
                        if change.phase != ModelChangePhase::Done) =>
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
                if matches_start(selection, start) {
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

fn matches_start(selection: &Value, start: &RunStart) -> bool {
    fn tier(tier: Option<&str>) -> &str {
        match tier {
            None | Some("default") => "standard",
            Some(tier) => tier,
        }
    }
    let variant = start
        .run_choices
        .as_ref()
        .and_then(|choices| choices.pointer("/config/variant"))
        .and_then(Value::as_str);
    selection.get("provider").and_then(Value::as_str)
        == Some(start.model.provider_module_id.as_str())
        && selection.get("model").and_then(Value::as_str) == Some(start.model.model_id.as_str())
        && selection.get("variant").and_then(Value::as_str) == variant
        && tier(selection.get("service_tier").and_then(Value::as_str))
            == tier(start.service_tier.as_deref())
}

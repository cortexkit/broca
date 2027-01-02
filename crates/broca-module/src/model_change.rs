//! Activation of model changes within a stored turn.

use broca_core::model_change::{ModelTiming, RunningSelection, TurnOrigin};
use broca_session_store::{
    fold::operations::Run,
    record::{ModelChangePhase, ModelMoment, RunStart},
};
use cortexkit_role_llm_runner::head_selection::{ModelChangeFailure, PlanModel};
use serde_json::Value;

mod costs;
mod outcome;
pub(crate) use costs::read_costs;
pub(crate) use outcome::{control_event, decode_causes};

pub const COSTS_METHOD: &str = "session.model_change_costs";

/// A read-only catalog projection. The executor must not refresh any of its sources here.
#[derive(Default)]
pub struct ModelCostTarget {
    pub context_limit: Option<u64>,
    pub pictures: Option<u64>,
    pub documents: Option<u64>,
    pub effort_keeps_cache: Option<bool>,
    pub effort_replaced: Option<broca_core::model_change::EffortSubstitution>,
    pub tier_override_supported: bool,
    /// `None` means availability cannot be decided from current local facts.
    pub unavailable: Option<Option<cortexkit_role_llm_runner::causes::LlmRunnerCause>>,
}

/// Keep the protocol and its writers disabled until the request boundary can switch models.
pub const CHANGES_MODEL_IN_A_RUN: bool = false;

pub fn changes_model_in_a_run() -> bool {
    #[cfg(all(debug_assertions, feature = "test-hooks"))]
    if std::env::var_os("BROCA_TEST_HOOKS_MID_RUN_MODEL_V1").as_deref()
        == Some(std::ffi::OsStr::new("1"))
    {
        return true;
    }
    CHANGES_MODEL_IN_A_RUN
}

/// Timing parameters travel separate from the plan so they don't change its provider identity.
#[derive(Clone, Default)]
pub struct RefreshChoice {
    pub from: Option<ModelMoment>,
    pub basis: Option<String>,
}

impl std::fmt::Debug for RefreshChoice {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RefreshChoice")
            .field("from", &self.from)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, PartialEq, serde::Serialize)]
pub struct RefreshReply {
    #[serde(flatten)]
    pub receipt: cortexkit_role_llm_runner::session_change::RefreshReply,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model_from: Option<ModelMoment>,
}

impl std::ops::Deref for RefreshReply {
    type Target = cortexkit_role_llm_runner::session_change::RefreshReply;

    fn deref(&self) -> &Self::Target {
        &self.receipt
    }
}

pub(crate) fn timing(moment: ModelMoment) -> ModelTiming {
    match moment {
        ModelMoment::NextStep => ModelTiming::NextStep,
        ModelMoment::NextRun => ModelTiming::NextRun,
    }
}

pub(crate) fn moment(timing: ModelTiming) -> ModelMoment {
    match timing {
        ModelTiming::NextStep => ModelMoment::NextStep,
        ModelTiming::NextRun => ModelMoment::NextRun,
    }
}

pub(crate) fn selection(start: &RunStart) -> PlanModel {
    let mut model = PlanModel::new(&start.model.provider_module_id, &start.model.model_id);
    model.variant = start
        .run_choices
        .as_ref()
        .and_then(|choices| choices.pointer("/config/variant"))
        .and_then(Value::as_str)
        .map(str::to_owned);
    model.service_tier = start
        .service_tier
        .as_deref()
        .and_then(cortexkit_role_llm_runner::service_tier::ServiceTier::parse);
    model
}

pub(crate) fn committed_selection(run: &Run) -> Option<PlanModel> {
    if let Some(previous) = run.model_trial_from() {
        let mut model =
            PlanModel::new(&previous.model.provider_module_id, &previous.model.model_id);
        model.variant = previous.variant.map(str::to_owned);
        model.service_tier = previous
            .service_tier
            .and_then(cortexkit_role_llm_runner::service_tier::ServiceTier::parse);
        Some(model)
    } else {
        run.start.as_ref().map(selection)
    }
}

pub(crate) fn visible_wait(
    run: &Run,
    accepted_generation: u64,
) -> Option<broca_wire::WaitingModelChange> {
    if !changes_model_in_a_run() || run.finished.is_some() {
        return None;
    }
    let wait = run.model_wait.as_ref()?;
    if run.model_change().is_some_and(|change| {
        change.phase == ModelChangePhase::Done && change.generation == accepted_generation
    }) {
        return None;
    }
    let failed = run
        .model_change()
        .filter(|change| {
            change.phase == ModelChangePhase::Failed && change.generation == accepted_generation
        })
        .and_then(|change| {
            Some(ModelChangeFailure::new(
                change.at_ms,
                decode_causes(&change.causes)?,
            ))
        });
    Some(broca_wire::WaitingModelChange {
        running: committed_selection(run)?,
        from: match (failed.is_some(), wait.from) {
            (false, ModelMoment::NextStep) => broca_wire::ModelChangeMoment::NextStep,
            _ => broca_wire::ModelChangeMoment::NextRun,
        },
        since_ms: wait.since_ms,
        failed,
    })
}

pub(crate) fn running<'a>(
    run: &'a Run,
    model: &'a PlanModel,
    lineage: &'a str,
) -> RunningSelection<'a> {
    RunningSelection {
        lineage_id: lineage,
        run_id: &run.run_id,
        committed_selection_revision: match run.model_trial_from() {
            Some(previous) => previous.placement,
            None => run.model_placement(),
        }
        .and_then(|placement| placement.admission_id())
        .and_then(|id| id.rsplit_once(':'))
        .and_then(|(_, suffix)| u64::from_str_radix(suffix, 16).ok())
        .unwrap_or(0),
        origin: if run
            .start
            .as_ref()
            .is_some_and(|start| start.model_follow.is_some())
        {
            TurnOrigin::FollowsSession
        } else {
            TurnOrigin::Pinned
        },
        effective: model,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use broca_session_store::fold::operations::{ModelWait, Operations};

    #[test]
    fn a_finished_run_never_shows_a_retained_model_wait() {
        use crate::store_media::tests::{end, start};

        let mut operations = Operations::default();
        operations.apply(&start("r1", vec![])).unwrap();
        let wait = ModelWait {
            from: ModelMoment::NextRun,
            since_ms: 12,
        };
        let run = operations.run.as_mut().unwrap();
        run.model_wait = Some(wait.clone());
        assert_eq!(visible_wait(run, 0).is_some(), changes_model_in_a_run());

        operations.apply(&end("r1")).unwrap();
        let run = operations.run.as_mut().unwrap();
        assert!(run.model_wait.is_none(), "the fold also clears the choice");
        // Check the reader's finished-run guard independently of the fold's cleanup.
        run.model_wait = Some(wait);
        assert!(visible_wait(run, 0).is_none());
    }
}

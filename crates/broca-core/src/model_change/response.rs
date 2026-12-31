use std::{fmt, iter};

use cortexkit_role_llm_runner::{
    causes::LlmRunnerCause,
    head_selection::{model_cost_codes as codes, ModelChangeCosts, ModelCost, PlanModel},
};
use serde_json::{Map, Value};

use super::{
    preview_model_change, ModelChangePreview, NextStepFacts, PreviewEffect, RefusalCauses,
    RunningSelection, SelectionContext, TimingFacts,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ModelChangeCostsError {
    UnrepresentableCauses,
    InconsistentPreview,
}

impl fmt::Display for ModelChangeCostsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::UnrepresentableCauses => "model change costs cannot represent the refusal causes",
            Self::InconsistentPreview => "model change costs do not match the preview decision",
        })
    }
}

impl std::error::Error for ModelChangeCostsError {}

/// Project the preview for one selection snapshot onto the runner's costs response.
/// The caller supplies the target as it would actually be used.
pub fn model_change_costs(
    supported: bool,
    running: Option<RunningSelection<'_>>,
    session: &PlanModel,
    target: PlanModel,
    next_step: NextStepFacts<LlmRunnerCause>,
    next_run: TimingFacts<LlmRunnerCause>,
) -> Result<ModelChangeCosts, ModelChangeCostsError> {
    let current = running
        .as_ref()
        .map_or(session, |run| run.effective)
        .clone();
    let context = SelectionContext::new(supported, running);
    let ModelChangePreview {
        basis,
        ask,
        next_step,
        next_run,
    } = preview_model_change(&context, next_step, next_run);

    let next_run = model_costs(next_run.effects)?;
    let response = match (context.eligible_run_id(), basis, next_step) {
        (Some(run_id), Some(basis), Some(step)) => {
            ModelChangeCosts::new(current, target, model_costs(step.effects)?, next_run)
                .with_running_run(run_id, basis.as_str(), step.incomplete)
        }
        (None, None, None) => ModelChangeCosts::new(current, target, Vec::new(), next_run),
        _ => return Err(ModelChangeCostsError::InconsistentPreview),
    };
    if response.ask != ask || !response.ask_consistent() {
        return Err(ModelChangeCostsError::InconsistentPreview);
    }
    Ok(response)
}

fn model_costs(
    effects: Vec<PreviewEffect<LlmRunnerCause>>,
) -> Result<Vec<ModelCost>, ModelChangeCostsError> {
    effects.into_iter().map(model_cost).collect()
}

fn model_cost(effect: PreviewEffect<LlmRunnerCause>) -> Result<ModelCost, ModelChangeCostsError> {
    Ok(match effect {
        PreviewEffect::ReasoningLost => ModelCost::new(codes::REASONING_LOST),
        PreviewEffect::TurnReasoningLost => ModelCost::new(codes::TURN_REASONING_LOST),
        PreviewEffect::CacheLost { tokens_at_most } => ModelCost::new(codes::CACHE_LOST)
            .with_values(Map::from_iter([(
                "tokens_at_most".into(),
                tokens_at_most.into(),
            )])),
        PreviewEffect::TooLong {
            tokens,
            limit_tokens,
        } => ModelCost::new(codes::TOO_LONG).with_values(Map::from_iter([
            ("tokens".into(), tokens.into()),
            ("limit_tokens".into(), limit_tokens.into()),
        ])),
        PreviewEffect::AttachmentsUnreadable(counts) => {
            ModelCost::new(codes::ATTACHMENTS_UNREADABLE).with_values(
                [
                    ("pictures", counts.pictures),
                    ("documents", counts.documents),
                ]
                .into_iter()
                .filter_map(|(name, count)| count.map(|count| (name.into(), count.into())))
                .collect(),
            )
        }
        PreviewEffect::EffortReplaced(substitution) => ModelCost::new(codes::EFFORT_REPLACED)
            .with_values(Map::from_iter([
                ("from".into(), substitution.from.into()),
                ("to".into(), substitution.to.into()),
            ])),
        PreviewEffect::Unavailable(causes) => unavailable(causes)?,
    })
}

fn unavailable(causes: RefusalCauses<LlmRunnerCause>) -> Result<ModelCost, ModelChangeCostsError> {
    let entries = iter::once(causes.first)
        .chain(causes.rest)
        .map(|entry| {
            let cause = entry.cause();
            cause
                .check()
                .map_err(|_| ModelChangeCostsError::UnrepresentableCauses)?;
            serde_json::to_value(cause).map_err(|_| ModelChangeCostsError::UnrepresentableCauses)
        })
        .collect::<Result<Vec<_>, _>>()?;
    let cost = ModelCost::new(codes::UNAVAILABLE)
        .with_values(Map::from_iter([("causes".into(), Value::Array(entries))]));
    if cost.causes().is_none() {
        return Err(ModelChangeCostsError::UnrepresentableCauses);
    }
    Ok(cost)
}

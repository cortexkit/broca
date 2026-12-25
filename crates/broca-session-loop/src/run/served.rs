use super::*;

/// What the provider said about how it served a step, from its `StepFinished`, recorded exactly
/// as reported: absent stays absent, and nothing is filled from the request.
#[derive(Default)]
pub(super) struct Served {
    /// The provider's own terminal token. A token longer than 64 bytes is left out rather than
    /// cut.
    pub(super) raw_finish_reason: Option<String>,
    pub(super) service_tier_used: Option<String>,
    pub(super) speed_used: Option<String>,
    /// The model that answered when the provider handed the request to another model itself.
    pub(super) served_model: Option<String>,
    /// One usage entry per model that ran, when the provider reported them.
    pub(super) usage_iterations: Option<Vec<broca_protocol::usage::UsageIteration>>,
}

impl Served {
    /// The step end's `fallback` members: the facts the step records about the refusal fallback,
    /// in the `StepFallback` shape. `None` when there are none.
    pub(super) fn members(
        &self,
        refusal: crate::refusal::Committed,
    ) -> Result<Option<Value>, LoopError> {
        let fallback = broca_records::record::StepFallback {
            served_model: self.served_model.clone(),
            usage_iterations: self.usage_iterations.clone(),
            route: refusal.route,
            refusal_fallback: refusal.schedule,
            refusal_after_tool_use: refusal.after_tool_use,
        };
        let Value::Object(mut members) =
            serde_json::to_value(&fallback).map_err(|e| LoopError::Parts(e.to_string()))?
        else {
            return Err(LoopError::Parts(
                "step fallback facts are not an object".into(),
            ));
        };
        if let Some(reason) = &self.raw_finish_reason {
            members.insert("raw_finish_reason".into(), json!(reason));
        }
        Ok((!members.is_empty()).then_some(Value::Object(members)))
    }

    /// The step's usage split by the model each part counts under, using
    /// `StepServing::usage_by_model`, as `StepEnd::by_model` and `StepRefused::by_model` record it:
    /// `route_model` is the refusal fallback's model when the step was routed there.
    pub(super) fn shares(
        &self,
        admission: &Admission,
        route_model: Option<&broca_protocol::request::ModelHandle>,
        usage: Usage,
    ) -> Vec<broca_session_store::record::ModelStepUsage> {
        let serving = broca_core::refusal_fallback::StepServing {
            route_model,
            served_model: self.served_model.as_deref(),
            usage,
            iterations: self.usage_iterations.as_deref(),
        };
        let variant = admission.variant.as_deref().filter(|v| !v.is_empty());
        serving
            .usage_by_model(&admission.model, variant)
            .into_iter()
            .map(
                |(provider, model, variant, usage)| broca_session_store::record::ModelStepUsage {
                    provider: provider.to_owned(),
                    model: model.to_owned(),
                    variant: variant.map(str::to_owned),
                    usage,
                },
            )
            .collect()
    }

    /// The step's whole usage: the sum over the models that ran when the provider reported
    /// iterations, else `usage`.
    pub(super) fn total(&self, usage: Usage) -> Usage {
        broca_protocol::usage::step_usage(usage, self.usage_iterations.as_deref())
    }
}

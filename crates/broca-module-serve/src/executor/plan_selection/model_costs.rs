use super::*;
use broca_module::model_change::ModelCostTarget;
use broca_protocol::content::MediaKind;
use broca_provider::media_profile::{select_provider_media_profile, MediaCarrier};
use cortexkit_role_llm_runner::{
    causes::{CauseThing, LlmRunnerCause},
    service_tier::ServiceTier,
};

impl LiveLoopExecutor {
    /// Costs are advisory: a cache miss doesn't ask the vault or refresh the catalog.
    pub(in crate::executor) fn cached_model_cost_target(
        &self,
        model: &mut PlanModel,
        tier: Option<ServiceTier>,
    ) -> ModelCostTarget {
        let mut result = ModelCostTarget::default();
        let Ok(catalog) = broca_catalog::catalog() else {
            return result;
        };
        let listing = self.cached_selection_listing();
        let mut plain = model.clone();
        plain.variant = None;
        let Ok(route) = self.resolve_model_selection(&catalog, &plain, listing.as_deref(), None)
        else {
            if catalog.is_withdrawn(&model.provider, &model.model)
                || (catalog.serves_provider(&model.provider)
                    && !catalog.contains_model(&model.provider, &model.model))
            {
                result.unavailable = CauseThing::new(&model.model).ok().map(|name| {
                    Some(LlmRunnerCause::ModelMissing {
                        model: name,
                        provider: CauseThing::new(&model.provider).ok(),
                    })
                });
            }
            return result;
        };
        let Some((provider, spec)) = catalog.model_for_serving(&route.provider, route.model) else {
            return result;
        };
        let derived = broca_provider::variant::derive_variants(
            route.family,
            &spec.reasoning_options,
            spec.limits.max_output,
            None,
        );
        let names = derived.names();
        let default = spec
            .reasoning_default_effort
            .as_deref()
            .filter(|name| names.contains(name));
        if let Some(requested) = model
            .variant
            .as_deref()
            .filter(|name| !names.contains(name))
        {
            if let Some(replacement) = default {
                result.effort_replaced = Some(broca_core::model_change::EffortSubstitution {
                    from: requested.into(),
                    to: replacement.into(),
                });
                model.variant = Some(replacement.into());
            }
        } else if model.variant.is_none() {
            model.variant = default.map(str::to_owned);
        }
        result.context_limit = route
            .method
            .and_then(|method| {
                catalog.context_limit_for_auth_method(
                    method.as_token(),
                    &route.provider,
                    route.model,
                )
            })
            .or_else(|| catalog.context_limit(&route.provider, route.model));
        result.effort_keeps_cache =
            Some(catalog.effort_change_keeps_cache(&route.provider, route.model));
        result.tier_override_supported = tier.is_some_and(|tier| {
            tier.is_standard()
                || (route.family != WireFamilyId::OpenAiResponsesChatgpt || self.routing.is_some())
                    && LogicalServiceTier::parse(tier.as_str())
                        .is_some_and(|level| route.check_tier(&plain.provider, level).is_ok())
        });
        let profile = select_provider_media_profile(route.family, &provider, &spec.id, &spec);
        let max = |kind, rule: &broca_provider::media_profile::KindProfile| {
            if !profile.accepts_modality(kind) || rule.user_message == MediaCarrier::Marker {
                0
            } else {
                rule.max_count.map_or(u64::MAX, u64::from)
            }
        };
        result.pictures = Some(max(MediaKind::Image, &profile.image));
        result.documents = Some(max(MediaKind::Document, &profile.document));
        if self.provider_base_url.is_some() {
            result.unavailable = Some(None);
        } else if let Some(listing) = listing.as_deref() {
            let plan = serde_json::json!({"model": plain});
            result.unavailable =
                match self.validate_plan_selection(&plan, Some(&catalog), Some(listing)) {
                    Ok(_) => Some(None),
                    Err(PlanModelProblem::UnsupportedModel) => CauseThing::new(&model.provider)
                        .ok()
                        .map(|provider| Some(LlmRunnerCause::NoSignIn { provider })),
                    Err(_) => None,
                };
        }
        result
    }
}

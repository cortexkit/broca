use std::borrow::Cow;
use std::sync::Arc;
use std::time::Duration;

use broca_catalog::{
    live::{family_for_method, WireFamilyId},
    CatalogSnapshot,
};
use broca_module::executor::{CreatingPlanSelection, CreatingPlanSelectionError};
use broca_module_serve::auth_routing::{catalog_provider, default_method, CatalogProvider};
use broca_protocol::{request::SubmissionRequest, AuthRequest, LogicalServiceTier};
use broca_provider::service_tier::levels::{routing_wire_api, TierRoute};
use broca_subc::vault::ScopedList;
use cortexkit_role_llm_runner::head_selection::{self, PlanModel, PlanModelProblem};

use super::{
    caller_auth_for_episode, latest_listing, AdmissionList, AuthMethod, EpisodeAuthContext,
    LiveLoopExecutor, RunError, VaultAuth, FALLBACK_METHOD,
};

mod model_costs;

/// Google publishes separate models for the Gemini API and for Code Assist under
/// one provider. A missing subscription must not turn a subscription selection
/// into a paid API call. Only a direct Gemini route selects the API key.
pub(super) fn route_method(
    catalog: &CatalogSnapshot,
    provider: &str,
    model: &str,
    pin: Option<AuthMethod>,
) -> Result<Option<AuthMethod>, String> {
    if provider != "google" {
        return Ok(pin);
    }
    // Code Assist names a backend model per reasoning effort. Check for those
    // names first: older catalogs can also list an endpoint for the same model.
    let required = if catalog
        .routing_facts(provider, model)
        .is_some_and(|facts| facts.reasoning_wire_ids.is_some())
        || catalog
            .code_assist_route_quiet(provider, model, None)
            .is_ok()
    {
        AuthMethod::Antigravity
    } else if matches!(
        catalog.catalog_route(provider, model),
        Ok((WireFamilyId::Gemini, _))
    ) {
        AuthMethod::ApiKey
    } else {
        return Ok(pin);
    };
    if pin.is_some_and(|requested| requested != required) {
        return Err(format!(
            "The selected sign-in cannot serve {provider}/{model}."
        ));
    }
    Ok(Some(required))
}

struct CatalogModelSelection<'a> {
    catalog: &'a CatalogSnapshot,
    provider: Cow<'a, str>,
    model: &'a str,
    method: Option<AuthMethod>,
    family: WireFamilyId,
}

impl CatalogModelSelection<'_> {
    fn wire(&self) -> String {
        routing_wire_api(self.family).into()
    }

    fn check_tier(&self, account_provider: &str, level: LogicalServiceTier) -> Result<(), String> {
        broca_catalog::live::refuse_non_chat_model(self.catalog, &self.provider, self.model)
            .map_err(|error| error.to_string())?;
        let route = TierRoute::new(
            account_provider,
            None,
            self.family,
            self.method != Some(AuthMethod::Gateway),
        );
        broca_catalog::live::check_route_service_tier(
            self.catalog,
            route,
            &self.provider,
            self.model,
            level,
        )
        .map(|_| ())
    }
}

impl LiveLoopExecutor {
    pub(super) fn model_auth_method(
        &self,
        provider: &str,
        model: &str,
        pin: Option<AuthMethod>,
        model_list: &AdmissionList,
    ) -> Result<Option<AuthMethod>, String> {
        if provider != "google" || self.provider_base_url.is_some() {
            return Ok(pin);
        }
        let catalog = model_list.read().map_err(|error| error.to_string())?;
        route_method(catalog, provider, model, pin)
    }

    /// The provider in `catalog` whose rows a fresh run on `provider` borrows: `None` when the
    /// catalog carries `provider` itself, when no vault lists credentials, or on the mock
    /// endpoint (`BROCA_PROVIDER_BASE_URL`), which serves every provider as named. Else the
    /// one catalog provider its active vault credentials serve. Refused when they name none
    /// or several, and as transient while the vault listing hasn't loaded.
    pub(super) async fn served_provider_for(
        &self,
        provider: &str,
        model: &str,
        catalog: Option<&broca_catalog::CatalogSnapshot>,
    ) -> Result<Option<String>, RunError> {
        let Some(vault) = &self.vault else {
            return Ok(None);
        };
        if self.provider_base_url.is_some() {
            return Ok(None);
        }
        // With no catalog loaded nothing can be resolved: leave the provider as named, so
        // the provider resolution below refuses the run with the catalog's own error, in the
        // order admission has always refused it.
        let Some(catalog) = catalog else {
            return Ok(None);
        };
        if catalog.serves_provider(provider) {
            return Ok(None);
        }
        let listing = latest_listing(Arc::clone(vault))
            .await
            .ok_or(RunError::CredentialsUnavailable)?;
        match catalog_provider(&listing, provider, |id| catalog.serves_provider(id)) {
            CatalogProvider::Own => Ok(None),
            CatalogProvider::Borrowed(served) => Ok(Some(served)),
            CatalogProvider::Unresolved(why) => Err(why.refusal(provider, model)),
        }
    }

    pub(super) fn cached_selection_listing(&self) -> Option<Arc<ScopedList>> {
        self.vault
            .as_ref()?
            .listing
            .get()
            .map(|(listing, _)| listing)
    }

    fn resolve_model_selection<'a>(
        &self,
        catalog: &'a CatalogSnapshot,
        selection: &'a PlanModel,
        listing: Option<&ScopedList>,
        auth: Option<&AuthRequest>,
    ) -> Result<CatalogModelSelection<'a>, String> {
        let provider = selection.provider.as_str();
        let model_id = selection.model.as_str();
        let unknown_model = || format!("unknown model {provider}/{model_id}");
        let served = match listing.filter(|_| self.provider_base_url.is_none()) {
            Some(rows) => {
                match catalog_provider(rows, provider, |id| catalog.serves_provider(id)) {
                    CatalogProvider::Own => Cow::Borrowed(provider),
                    CatalogProvider::Borrowed(served) => Cow::Owned(served),
                    CatalogProvider::Unresolved(_) => return Err(unknown_model()),
                }
            }
            None => Cow::Borrowed(provider),
        };
        let (provider_spec, model) = catalog
            .model_for_serving(&served, model_id)
            .ok_or_else(unknown_model)?;
        let (pin, _) = caller_auth_for_episode(auth, EpisodeAuthContext::FreshSession)
            .map_err(|error| error.to_string())?;
        // A route may borrow catalog rows, never the catalog provider's sign-in method.
        let method = if self.provider_base_url.is_some() {
            None
        } else {
            route_method(catalog, provider, model_id, pin)?
                .or_else(|| listing.and_then(|rows| default_method(rows, provider)))
        };
        let family = match method.and_then(family_for_method) {
            Some(family) => family,
            None if catalog.routing_facts(&served, model_id).is_some() => {
                catalog
                    .resolve_route(&served, model_id)
                    .map_err(|error| error.to_string())?
                    .0
            }
            None => provider_spec.wire_family,
        };
        if let Some(variant) = &selection.variant {
            let resolved = broca_provider::variant::resolve_variant(
                family,
                &format!("{served}/{model_id}"),
                &model.reasoning_options,
                model.limits.max_output,
                // Only the names count here, and thinking changes none.
                None,
                variant,
            )
            .map_err(|error| error.to_string())?;
            if family == WireFamilyId::GoogleCodeAssist {
                catalog
                    .routing_facts(&served, model_id)
                    .and_then(|facts| facts.reasoning_wire_ids.as_ref()?.get(&resolved.name))
                    .filter(|id| !id.is_empty())
                    .ok_or_else(|| {
                        format!("unknown wire model for {served}/{model_id} variant {variant}")
                    })?;
            }
        }
        Ok(CatalogModelSelection {
            catalog,
            provider: served,
            model: model_id,
            method,
            family,
        })
    }

    pub(super) fn model_selection_wire(&self, model: &PlanModel) -> Option<String> {
        let catalog = broca_catalog::catalog().ok()?;
        let listing = self.cached_selection_listing();
        self.resolve_model_selection(&catalog, model, listing.as_deref(), None)
            .ok()
            .map(|selection| selection.wire())
    }

    pub(super) fn check_model_service_tier(
        &self,
        request: &SubmissionRequest,
    ) -> Result<(), String> {
        let Some(raw_level) = request.service_tier_level.as_deref() else {
            return Ok(());
        };
        if request.service_tier.is_some() {
            return Err("service_tier_level conflicts with the legacy service_tier member".into());
        }
        let level = LogicalServiceTier::parse(raw_level)
            .ok_or_else(|| format!("service_tier {raw_level:?} is not a service level"))?;
        if level == LogicalServiceTier::Standard {
            return Ok(());
        }
        let catalog = broca_catalog::catalog()
            .map_err(|error| format!("service_tier {raw_level:?}: catalog unavailable: {error}"))?;
        let mut model = PlanModel::new(&request.model.provider_module_id, &request.model.model_id);
        model.variant.clone_from(&request.variant);
        let account_provider = request
            .account_route
            .as_ref()
            .map_or(request.model.provider_module_id.as_str(), |route| {
                route.provider.as_str()
            });
        let listing = self.cached_selection_listing();
        let selected = self
            .resolve_model_selection(&catalog, &model, listing.as_deref(), request.auth.as_ref())
            .map_err(|error| format!("service_tier {raw_level:?}: {error}"))?;
        if selected.family == WireFamilyId::OpenAiResponsesChatgpt && self.routing.is_none() {
            return Err(format!(
                "The {raw_level} service tier needs routing to check the ChatGPT plan."
            ));
        }
        selected.check_tier(account_provider, level)
    }

    pub(super) fn plan_selection_vault(&self, plan: &serde_json::Value) -> Option<&Arc<VaultAuth>> {
        self.vault
            .as_ref()
            .filter(|_| plan.get("model").is_some() && self.provider_base_url.is_none())
    }

    pub(super) async fn creating_plan_selection(
        &self,
        plan: &serde_json::Value,
    ) -> CreatingPlanSelection {
        let invalid = CreatingPlanSelectionError::Invalid;
        let catalog = self.proven_list().await.ok();
        let Some(vault) = self.plan_selection_vault(plan) else {
            return self
                .validate_plan_selection(plan, catalog.as_ref(), None)
                .map_err(invalid);
        };
        let listing = latest_listing(Arc::clone(vault)).await;
        let checked = self.validate_plan_selection(plan, catalog.as_ref(), listing.as_deref());
        // A malformed model is invalid even when the vault listing has not loaded.
        if listing.is_some() || !matches!(&checked, Err(PlanModelProblem::UnsupportedModel)) {
            return checked.map_err(invalid);
        }

        let listing = tokio::time::timeout(crate::VAULT_READY_TIMEOUT, async {
            // The shared cache has no refresh completion signal; poll while it is still empty.
            loop {
                if let Some((listing, _)) = vault.listing.get() {
                    break listing;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .map_err(|_| CreatingPlanSelectionError::CredentialsUnavailable)?;
        let catalog = self.proven_list().await.ok();
        self.validate_plan_selection(plan, catalog.as_ref(), Some(&listing))
            .map_err(invalid)
    }

    pub(super) fn validate_plan_selection(
        &self,
        plan: &serde_json::Value,
        catalog: Option<&CatalogSnapshot>,
        listing: Option<&ScopedList>,
    ) -> Result<Option<PlanModel>, PlanModelProblem> {
        let describe = broca_module_serve::serves::with_account_service_tiers(
            broca_wire::broca_role_describe(env!("CARGO_PKG_VERSION")),
        );
        let selection = head_selection::check_plan(plan, &describe.role, |model| {
            let selected = self
                .resolve_model_selection(catalog?, model, listing, None)
                .ok()?;
            if self.provider_base_url.is_none() {
                let vault = self.vault.as_ref()?;
                let listing = listing?;
                let key = broca_module_serve::auth_routing::resolve_credential_id(
                    &model.provider,
                    Some(selected.method?),
                    None,
                    &vault.methods,
                    FALLBACK_METHOD,
                );
                let resolved = vault.addressing.vault_id_for(&key);
                // Every run asks routing for its account, so any active row routing could
                // pick serves the plan. A subscription row needs its account id; an API
                // key is offered by its credential id when it has none.
                let routed = self.routing.is_some()
                    && listing.credentials.iter().any(|row| {
                        row.state == "active"
                            && row.operations.iter().any(|op| op == "read")
                            && (matches!(key.method, AuthMethod::ApiKey | AuthMethod::Gateway)
                                || row.account_id.is_some())
                            && row.provider_ids.contains(&model.provider)
                            && row.auth_method.as_deref() == Some(key.method.as_token())
                    });
                let available = routed
                    || resolved.ok().flatten().is_some_and(|id| {
                        listing
                            .credentials
                            .iter()
                            .any(|row| row.id == id && row.operations.iter().any(|op| op == "read"))
                    });
                if !available {
                    return None;
                }
            }
            Some(selected.wire())
        })?;
        if let Some(model) = &selection {
            if let Some(tier) = model.service_tier.filter(|tier| !tier.is_standard()) {
                let catalog = catalog.ok_or(PlanModelProblem::UnsupportedModel)?;
                let selected = self
                    .resolve_model_selection(catalog, model, listing, None)
                    .map_err(|_| PlanModelProblem::UnsupportedModel)?;
                if selected.family == WireFamilyId::OpenAiResponsesChatgpt && self.routing.is_none()
                {
                    return Err(PlanModelProblem::UnsupportedTier);
                }
                let level = LogicalServiceTier::parse(tier.as_str())
                    .ok_or(PlanModelProblem::UnsupportedTier)?;
                selected
                    .check_tier(&model.provider, level)
                    .map_err(|_| PlanModelProblem::UnsupportedTier)?;
            }
        }
        Ok(selection)
    }
}

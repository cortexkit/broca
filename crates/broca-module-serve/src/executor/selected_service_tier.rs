use broca_catalog::live::{TierAdmission, WireFamilyId};
use broca_core::{RunError, RunRequest};
use broca_module_serve::{account_routing::AccountChoice, AuthMethod};
use broca_protocol::LogicalServiceTier;
use broca_provider::service_tier::levels::TierRoute;

use super::{AuthMode, AuthResolution, LiveLoopExecutor};

impl LiveLoopExecutor {
    /// The sign-in method a new run will use when routing gave it no account yet. Routing
    /// answered from the same vault listing, so the run can record this method's wire family now,
    /// before any credential is read. `None` for a resumed run, which keeps the one it recorded.
    pub(super) fn expected_method(&self, new_run: bool, req: &RunRequest) -> Option<AuthMethod> {
        self.vault
            .as_ref()
            .filter(|_| new_run)?
            .methods
            .method_for(req.model.provider_module_id.as_str())
    }
}

/// Bind the selected level to the account and wire family this episode will actually use. The
/// original selection stays on the job, and only the catalog turns the approved level into bytes.
/// `new_run` is the run's request, or `None` when the run already recorded what it sends.
#[allow(clippy::too_many_arguments)]
pub(super) fn admission<'a>(
    new_run: Option<&'a RunRequest>,
    vendor: &str,
    base_url: Option<&'a str>,
    auth: &AuthResolution,
    family_override: Option<WireFamilyId>,
    account: &AccountChoice,
    original: Option<&str>,
    pause_only: bool,
) -> Result<Option<TierAdmission<'a>>, RunError> {
    let Some(req) = new_run else {
        return Ok(None);
    };
    if original.is_some() && req.service_tier.is_some() {
        return Err(RunError::Config(
            "service_tier_level conflicts with the legacy service_tier member".into(),
        ));
    }
    // Internal callers using the legacy `ServiceTier::Default` keep their existing bytes.
    if req.service_tier == Some(broca_protocol::request::ServiceTier::Default) {
        return Ok(None);
    }
    let account_provider = req
        .account_route
        .as_ref()
        .map_or(req.model.provider_module_id.as_str(), |route| {
            route.provider.as_str()
        });
    let base_url = base_url.filter(|url| !url.is_empty());
    let catalog = broca_catalog::catalog().ok();
    let model = req.model.model_id.as_str();
    let family = family_override
        .or_else(|| {
            let method = auth.method?;
            broca_catalog::family::credential_persona_route(vendor, method.as_token())
                .map(|(family, _)| family)
        })
        .or_else(|| {
            let catalog = catalog.as_ref()?;
            if catalog.routing_facts(vendor, model).is_some() {
                catalog
                    .catalog_route(vendor, model)
                    .ok()
                    .map(|(family, _)| family)
            } else {
                catalog
                    .model_for_serving(vendor, model)
                    .map(|(provider, _)| provider.wire_family)
            }
        })
        // A test endpoint overriding a model with no catalog row speaks OpenAI Chat. Without
        // such an override the resolver reports the missing or malformed route itself.
        .unwrap_or(WireFamilyId::OpenAiChat);
    let direct =
        auth.method != Some(AuthMethod::Gateway) && !matches!(&auth.mode, AuthMode::Gateway { .. });
    let approved = match account {
        AccountChoice::Routed {
            service_tier_chosen: Some(level),
            ..
        } if req.service_tier.is_none() => {
            Some(LogicalServiceTier::parse(level).ok_or_else(|| {
                RunError::Config(format!(
                    "Routing returned an unknown service tier {level:?}."
                ))
            })?)
        }
        _ => None,
    };
    let chatgpt_pause_only =
        family == WireFamilyId::OpenAiResponsesChatgpt && (pause_only || auth.pause.is_some());
    if family == WireFamilyId::OpenAiResponsesChatgpt
        && original.is_some_and(|level| level != "standard")
        && approved.is_none()
        && !chatgpt_pause_only
    {
        return Err(RunError::Config(
            "Routing did not confirm the requested ChatGPT service tier for this plan.".into(),
        ));
    }
    Ok(Some(TierAdmission {
        route: TierRoute::new(account_provider, None, family, direct),
        approved,
        base_url,
        chatgpt_pause_only,
    }))
}

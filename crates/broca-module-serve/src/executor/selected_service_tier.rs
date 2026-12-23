use broca_catalog::live::{TierAdmission, WireFamilyId};
use broca_core::{RunError, RunRequest};
use broca_module_serve::{
    account_routing::{AccountChoice, TierRefusal},
    AuthMethod,
};
use broca_protocol::LogicalServiceTier;
use broca_provider::service_tier::levels::TierRoute;

use super::{AdmissionList, AuthMode, AuthResolution, LiveLoopExecutor};

pub(super) fn frozen_abstract_routing_tier(
    config: &broca_records::record::RunConfig,
) -> Option<&str> {
    let render = &config.frozen_render_config;
    if let Some(level) = broca_protocol::frozen_applied_service_tier(render) {
        // Recording an automatic Standard send does not make it an explicit routing request.
        return (level != "standard"
            || broca_protocol::frozen_requested_service_tier(render).is_some())
        .then_some(level);
    }
    // Legacy runs were admitted without an abstract routing tier; keep that request tierless.
    if config.service_tier.is_some() {
        return None;
    }
    let tier = broca_protocol::frozen_service_tier(render);
    (tier != "standard").then_some(tier)
}

/// A resumed run keeps the level it froze, so routing's answer must name exactly that level. A
/// slower one, which a new run would take, would leave the run sending at a level routing did
/// not approve. `asked` is the level the readmission named, if any.
pub(super) fn at_frozen_level(
    chosen: Result<AccountChoice, RunError>,
    asked: Option<&str>,
) -> Result<AccountChoice, RunError> {
    match &chosen {
        Ok(AccountChoice::Routed {
            service_tier_chosen,
            ..
        }) if service_tier_chosen.as_deref() != asked => Err(RunError::Config(
            TierRefusal::Answer {
                asked: asked.map(str::to_owned),
                chosen: service_tier_chosen.clone(),
            }
            .to_string(),
        )),
        _ => chosen,
    }
}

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
/// The wire family is read from `model_list`, the list the episode is then resolved from: another
/// list can serve the model on another wire, and the two would refuse each other.
/// `new_run` is the run's request, or `None` when the run already recorded what it sends.
#[allow(clippy::too_many_arguments)]
pub(super) fn admission<'a>(
    new_run: Option<&'a RunRequest>,
    model_list: &AdmissionList,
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
    let catalog = model_list.read().ok();
    let model = req.model.model_id.as_str();
    let family = family_override
        .or_else(|| {
            let method = auth.method?;
            broca_catalog::family::credential_persona_route(vendor, method.as_token())
                .map(|(family, _)| family)
        })
        .or_else(|| {
            let catalog = catalog?;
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
        // The reuse path checked this exact level against the preceding run's credential.
        && !matches!(account, AccountChoice::Reused(..))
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

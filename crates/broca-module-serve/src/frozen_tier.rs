//! Whether a run may still send at the service level it froze. A nonstandard level is sent as an
//! exact request parameter or model id at a price the catalog stated when the run was admitted.
//! The catalog can drop that price or give the level another model id later. The run then sends
//! nothing at that level: not the old request, whose price is gone, and not the new model id,
//! which it never froze.
//!
//! Runs recorded before the level itself was stored are never held back here.

use std::sync::Arc;

use broca_catalog::live::{recheck_frozen_service_tier, FrozenRenderConfig, WireFamilyId};
use broca_core::provider::BeforeAttempt;
use broca_protocol::{ErrorClass, ProviderError};
use broca_provider::service_tier::{levels::TierRoute, SERVICE_TIER_UNAVAILABLE};
use broca_records::record::RunConfig;
use broca_session_loop::account_move::Sending;
use serde::Deserialize;
use serde_json::Value;

/// A request's frozen level, with what its price is looked up by.
struct FrozenTier {
    frozen: FrozenRenderConfig,
    account_provider: String,
    direct: bool,
    vendor: String,
    model: String,
}

impl FrozenTier {
    /// `None` when no catalog change can matter: no recorded level, Standard, or a ChatGPT plan,
    /// which has no price. An unreadable render is refused where the run is built from it.
    fn new(
        render: &Value,
        account_provider: &str,
        auth_method: Option<&str>,
        vendor: &str,
        model: &str,
    ) -> Option<Self> {
        broca_protocol::frozen_applied_service_tier(render).filter(|level| *level != "standard")?;
        let frozen = FrozenRenderConfig::deserialize(render).ok()?;
        (frozen.family_id != WireFamilyId::OpenAiResponsesChatgpt).then(|| Self {
            frozen,
            account_provider: account_provider.to_owned(),
            direct: auth_method != Some("gateway"),
            vendor: vendor.to_owned(),
            model: model.to_owned(),
        })
    }

    fn check_now(&self) -> Result<(), Box<ProviderError>> {
        // The catalog loads shortly after a start. Until then nothing says the level is gone.
        let catalog = broca_catalog::catalog().map_err(|error| {
            refusal(
                ErrorClass::Transient,
                format!("The model catalog can't confirm the run's service tier: {error}"),
            )
        })?;
        let route = TierRoute::new(
            &self.account_provider,
            None,
            self.frozen.family_id,
            self.direct,
        );
        recheck_frozen_service_tier(&catalog, route, &self.vendor, &self.model, &self.frozen)
            .map(|_| ())
            .map_err(|message| refusal(ErrorClass::Permanent, message))
    }
}

fn refusal(class: ErrorClass, message: String) -> Box<ProviderError> {
    Box::new(ProviderError {
        class,
        message,
        provider_code: Some(SERVICE_TIER_UNAVAILABLE.into()),
        status: None,
        retry_after_secs: None,
        cause: None,
        provider_subcode: None,
        refusal: None,
        resets_at_ms: None,
        resets_at_source: None,
        limit_window: None,
        account_ref: None,
        credential_id: None,
        affordable_max_tokens: None,
        provider_details: None,
        account_continue: None,
        media_failure: None,
    })
}

#[async_trait::async_trait]
impl BeforeAttempt for FrozenTier {
    async fn check(&self) -> Result<(), ProviderError> {
        self.check_now().map_err(|error| *error)
    }
}

/// What to ask before each attempt at `sending`: whether the current catalog still sends and
/// prices its frozen level the same way.
pub fn before_attempt(sending: &Sending<'_>) -> Option<Arc<dyn BeforeAttempt>> {
    let admission = sending.admission;
    let provider = admission.model.provider_module_id.as_str();
    let tier = FrozenTier::new(
        sending.render,
        admission
            .account_route
            .as_ref()
            .map_or(provider, |route| route.provider.as_str()),
        sending
            .selection
            .and_then(|selection| selection.auth_method.as_deref()),
        admission.served_provider.as_deref().unwrap_or(provider),
        &sending.model.model_id,
    )?;
    Some(Arc::new(tier))
}

/// The same question once, for a request sent outside the run that froze `config`: a cache warm
/// or a fork.
pub fn check_run(config: &RunConfig) -> Result<(), String> {
    let provider = config.model.provider_module_id.as_str();
    FrozenTier::new(
        &config.frozen_render_config,
        config
            .account_route
            .as_ref()
            .map_or(provider, |route| route.provider.as_str()),
        config
            .auth_selection
            .as_ref()
            .and_then(|selection| selection.auth_method.as_deref()),
        config.served_provider.as_deref().unwrap_or(provider),
        &config.model.model_id,
    )
    .map_or(Ok(()), |tier| {
        tier.check_now().map_err(|error| error.message)
    })
}

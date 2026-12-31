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

    /// Reads the newest list, also for a run frozen under another one: whether the provider
    /// still sells the level is a fact about now, and the answer can only refuse. No price and no
    /// model id of that list enters the run.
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
        pool_reset: None,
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
/// or a fork. With `used_fallback` the request goes to the run's single refusal fallback, so its
/// own model, render and price are the ones that count.
pub fn check_run(config: &RunConfig, used_fallback: bool) -> Result<(), String> {
    let provider = config.model.provider_module_id.as_str();
    let fallback = config
        .frozen_render_config
        .get("refusal_fallback")
        .filter(|fallback| used_fallback && !fallback.is_null());
    let (render, model) = match fallback {
        Some(fallback) => (
            &fallback["frozen"],
            fallback["model"]["model_id"].as_str().unwrap_or_default(),
        ),
        None => (&config.frozen_render_config, config.model.model_id.as_str()),
    };
    FrozenTier::new(
        render,
        config
            .account_route
            .as_ref()
            .map_or(provider, |route| route.provider.as_str()),
        config
            .auth_selection
            .as_ref()
            .and_then(|selection| selection.auth_method.as_deref()),
        config.served_provider.as_deref().unwrap_or(provider),
        model,
    )
    .map_or(Ok(()), |tier| {
        tier.check_now().map_err(|error| error.message)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use broca_catalog::{CatalogCache, CatalogSource};
    use broca_protocol::LogicalServiceTier::Fast;
    use serde_json::json;

    const OWN: &str = "test-own";
    const FALLBACK: &str = "test-fallback";

    /// Makes Fast sold for each of `priced` and for no other model.
    fn sell(priced: &[&str]) {
        let usd = |units: u64| json!({"state": "priced", "currency": "USD", "exponent": 9, "units": units});
        let mut models = json!({});
        for model in [OWN, FALLBACK] {
            let mut row = json!({
                "existence": "present", "limit.context": 200_000, "limit.output": 4096,
                "wire.npm": {"from": "provider", "value": "@ai-sdk/anthropic"},
                "wire.api": {"from": "curated", "value": "https://api.anthropic.com/v1"},
                "rate.input": usd(1), "rate.output": usd(2),
            });
            if priced.contains(&model) {
                row["rate.input.mode.fast"] = usd(3);
                row["rate.output.mode.fast"] = usd(4);
            }
            models[format!("anthropic/{model}")] = row;
        }
        let cache = Arc::new(CatalogCache::empty());
        let response = serde_json::from_value(
            json!({"source": "test", "resolved_at_ms": 0, "catalog_version": 1, "models": models}),
        );
        cache
            .install_for_test(response.unwrap(), CatalogSource::Fusiform)
            .unwrap();
        broca_catalog::install_global_catalog_cache(cache);
    }

    fn fast(model: &str) -> FrozenRenderConfig {
        let mut frozen = broca_provider::families::anthropic_apikey_frozen_config(model);
        frozen.speed = Some("fast".into());
        frozen.service_tier_requested = Some(Fast);
        frozen.service_tier_applied = Some(Fast);
        frozen
    }

    /// The catalog loads a moment after a start. Until then a run may not send, but nothing says
    /// its level is gone, so the refusal must be one a waiting run survives.
    #[test]
    fn a_catalog_not_loaded_yet_refuses_only_for_now() {
        let _gate = broca_catalog::runtime::test_catalog_lock().lock();
        let render = serde_json::to_value(fast(OWN)).unwrap();
        let tier = FrozenTier::new(&render, "anthropic", None, "anthropic", OWN).unwrap();
        broca_catalog::install_global_catalog_cache(Arc::new(CatalogCache::empty()));
        let error = tier.check_now().unwrap_err();
        assert_eq!(error.class, ErrorClass::Transient);
        assert_eq!(
            error.provider_code.as_deref(),
            Some(SERVICE_TIER_UNAVAILABLE)
        );
        sell(&[OWN]);
        tier.check_now().unwrap();
        sell(&[]);
        assert_eq!(tier.check_now().unwrap_err().class, ErrorClass::Permanent);
    }

    /// A warm repeats a request the run already sent, so it needs the level of the model that
    /// request went to: the run's own, or its fallback.
    #[test]
    fn a_warm_needs_the_level_of_the_model_it_goes_to() {
        use broca_provider::wire::{
            CacheClass, CachePolicy, CacheTtl, MarkerSyntax, RefusalFallbackConfig,
        };
        let _gate = broca_catalog::runtime::test_catalog_lock().lock();
        let mut frozen = fast(OWN);
        frozen.cache = Some(CachePolicy {
            version: 1,
            class: CacheClass::Markers {
                syntax: MarkerSyntax::AnthropicCacheControl,
                ttl: CacheTtl::FiveMinutes,
                max_breakpoints: 4,
                lookback_blocks: 20,
                tail: None,
                omit_ttl: false,
            },
        });
        frozen.refusal_fallback = Some(Box::new(RefusalFallbackConfig {
            model: broca_protocol::ModelHandle::new("anthropic", FALLBACK),
            context_limit: None,
            frozen: fast(FALLBACK),
        }));
        let config: RunConfig = serde_json::from_value(json!({
            "model": {"provider_module_id": "anthropic", "model_id": OWN},
            "tools": [], "tool_choice": {"type": "auto"}, "generation": {},
            "response_format": {"type": "text"}, "context_epoch": 0,
            "renderer_version": frozen.renderer_version,
            "frozen_render_config": serde_json::to_value(&frozen).unwrap(),
        }))
        .unwrap();
        for (sold, gone, used_fallback) in [(OWN, FALLBACK, false), (FALLBACK, OWN, true)] {
            sell(&[sold]);
            crate::cache_warm::warmable_config(&config, used_fallback).unwrap();
            sell(&[gone]);
            let Err(broca_module::WarmError::Unsupported(reason)) =
                crate::cache_warm::warmable_config(&config, used_fallback)
            else {
                panic!("a warm of {sold} is refused");
            };
            assert!(reason.contains(&format!("anthropic/{sold}")), "{reason}");
        }
    }
}

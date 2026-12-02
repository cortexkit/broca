use std::collections::BTreeMap;

use super::{FrozenRenderConfig, ServiceTier, WireFamilyId};

/// Freeze the episode's service tier into its render config.
///
/// A resumed episode re-applies exactly the tier it froze, from broca's family table alone, never
/// consulting the catalog. Fresh abstract levels are checked by `apply_queued_service_tier`.
/// A fresh legacy tier needs a wire representation and a priced mode (except for default);
/// otherwise it is refused, never downgraded silently.
pub(super) fn apply_service_tier(
    frozen: &mut FrozenRenderConfig,
    restored: Option<ServiceTier>,
    requested: Option<ServiceTier>,
    queued: Option<&str>,
    provider_id: &str,
    catalog_model: &str,
    modes: TierModes<'_>,
) -> Result<(), String> {
    if let Some(level) = queued {
        if restored.is_some() || requested.is_some() {
            return Err("service_tier_level conflicts with the legacy service_tier member".into());
        }
        return apply_queued_service_tier(frozen, level, provider_id, catalog_model, modes);
    }
    if let Some(restored) = restored {
        return broca_provider::service_tier::freeze_service_tier(frozen, provider_id, restored);
    }
    let Some(requested) = requested else {
        return Ok(());
    };
    let priced_modes = modes.priced;
    // A vendor that offers the tier as a model of its own is asked for it by that model id, with
    // no tier field, and only when the catalog prices the mode on this row. Only OpenAI Chat
    // reports the speed such a step was served at (from `wire_mode`); on another family the
    // run's facts couldn't say it, so the tier is refused there as unmapped.
    let twin = modes.wire_ids.iter().find(|(mode, _)| {
        broca_provider::service_tier::tier_for_mode(mode) == Some(requested)
            && priced_modes.contains(mode)
    });
    if let Some((mode, wire)) = twin.filter(|_| frozen.family_id == WireFamilyId::OpenAiChat) {
        frozen.wire_model_id = wire.clone();
        frozen.wire_mode = Some(mode.clone());
        return Ok(());
    }
    let family = frozen.family_id;
    if let Err(reason) =
        broca_provider::service_tier::tier_offered(provider_id, family, requested, priced_modes)
    {
        return Err(broca_provider::service_tier::refusal_message(
            catalog_model,
            provider_id,
            family,
            requested,
            &reason,
            priced_modes,
        ));
    }
    broca_provider::service_tier::freeze_service_tier(frozen, provider_id, requested)
}

/// Interpret an abstract level without extending the legacy stored enum.
fn apply_queued_service_tier(
    frozen: &mut FrozenRenderConfig,
    level: &str,
    provider_id: &str,
    catalog_model: &str,
    modes: TierModes<'_>,
) -> Result<(), String> {
    // ChatGPT sign-ins use account-plan eligibility, not per-token API rates.
    let chatgpt =
        provider_id == "openai" && frozen.family_id == WireFamilyId::OpenAiResponsesChatgpt;
    let legacy = match level {
        "standard" => {
            // Standard is available even on wires without a service-level request field.
            if broca_provider::service_tier::tier_bytes(
                provider_id,
                frozen.family_id,
                ServiceTier::Default,
            )
            .is_none()
            {
                return Ok(());
            }
            ServiceTier::Default
        }
        "fast" if chatgpt => {
            return broca_provider::service_tier::freeze_service_tier(
                frozen,
                provider_id,
                ServiceTier::Priority,
            );
        }
        "fast" => ServiceTier::Priority,
        "ultrafast"
            if provider_id == "openai"
                && matches!(
                    frozen.family_id,
                    WireFamilyId::OpenAiChat
                        | WireFamilyId::OpenAiResponses
                        | WireFamilyId::OpenAiResponsesChatgpt
                )
                && (chatgpt || modes.priced.iter().any(|mode| mode == "ultrafast")) =>
        {
            frozen.service_tier = Some(level.to_owned());
            return Ok(());
        }
        _ => {
            return Err(format!(
                "service_tier_level {level:?} is unsupported for {catalog_model}"
            ));
        }
    };
    apply_service_tier(
        frozen,
        None,
        Some(legacy),
        None,
        provider_id,
        catalog_model,
        modes,
    )
}

/// What a model's catalog row says about its tiers: the upstream modes it prices
/// (`priced_modes`) and the model ids its route serves modes at (`route.mode_wire_ids`).
#[derive(Clone, Copy)]
pub(super) struct TierModes<'a> {
    pub(super) priced: &'a [String],
    pub(super) wire_ids: &'a BTreeMap<String, String>,
}

impl<'a> TierModes<'a> {
    /// A route with no catalog row: no mode is priced or served as a model.
    pub(super) fn none() -> Self {
        static NONE: BTreeMap<String, String> = BTreeMap::new();
        Self {
            priced: &[],
            wire_ids: &NONE,
        }
    }
}

/// Check an enqueue against its model row and selected family without making a model call.
pub fn check_service_tier_level(
    family: WireFamilyId,
    level: &str,
    provider_id: &str,
    catalog_model: &str,
    priced_modes: &[String],
    mode_wire_ids: &BTreeMap<String, String>,
) -> Result<(), String> {
    let mut frozen = broca_provider::families::frozen_config_for_family(family, catalog_model);
    let modes = TierModes {
        priced: priced_modes,
        wire_ids: mode_wire_ids,
    };
    apply_queued_service_tier(&mut frozen, level, provider_id, catalog_model, modes).map_err(
        |error| {
            tracing::warn!(target: "catalog", model_id = catalog_model, service_tier = ?level, ?error, "could not apply the requested service tier");
            format!("The {level} service tier is not available for {catalog_model}. Choose a supported tier and try again.")
        },
    )
}

#[cfg(test)]
mod tests {
    use super::{apply_queued_service_tier, TierModes, WireFamilyId};
    use broca_provider::families::frozen_config_for_family;

    #[test]
    fn abstract_service_tier_uses_price_only_off_the_chatgpt_route() {
        let chatgpt = WireFamilyId::OpenAiResponsesChatgpt;
        for (level, wire) in [("fast", "priority"), ("ultrafast", "ultrafast")] {
            let mut frozen = frozen_config_for_family(chatgpt, "model");
            apply_queued_service_tier(&mut frozen, level, "openai", "model", TierModes::none())
                .unwrap();
            assert_eq!(frozen.service_tier.as_deref(), Some(wire));

            for (provider, family) in [
                ("openai", WireFamilyId::OpenAiResponses),
                ("openai", WireFamilyId::OpenAiChat),
                ("other", chatgpt),
            ] {
                let mut frozen = frozen_config_for_family(family, "model");
                assert!(apply_queued_service_tier(
                    &mut frozen,
                    level,
                    provider,
                    "model",
                    TierModes::none()
                )
                .is_err());
            }
        }
    }
}

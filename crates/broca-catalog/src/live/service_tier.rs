use std::collections::BTreeMap;

use broca_protocol::LogicalServiceTier;
use broca_provider::service_tier::{
    levels::{resolve_tier, TierPlan, TierReservation, TierRoute},
    tier_bytes, TierBytes,
};

use super::{FrozenRenderConfig, ServiceTier, WireFamilyId};
use crate::CatalogSnapshot;
use broca_provider::spec::CostSchedule;

/// Quote provenance and reservation can differ: Flex and Spot require a priced mode but
/// reserve the Standard schedule.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TierQuote {
    pub mode: Option<&'static str>,
    pub reservation: TierReservation,
}

impl From<TierPlan<'_>> for TierQuote {
    fn from(plan: TierPlan<'_>) -> Self {
        Self {
            mode: plan.quote_mode,
            reservation: plan.reservation,
        }
    }
}

const STANDARD_QUOTE: TierQuote = TierQuote {
    mode: None,
    reservation: TierReservation::Standard,
};

fn tier_plan<'a>(
    route: TierRoute<'_>,
    provider_id: &str,
    catalog_model: &str,
    level: LogicalServiceTier,
    modes: TierModes<'a>,
) -> Result<TierPlan<'a>, String> {
    if route.catalog_vendor() == provider_id {
        if let Some(plan) = resolve_tier(route, level, modes.priced, modes.wire_ids) {
            return Ok(plan);
        }
    }
    Err(format!(
        "The {} service tier is not available for {catalog_model} on {}/{}.",
        level.as_str(),
        route.account_provider,
        route.wire_api
    ))
}

/// Check a fresh request and identify its quote on the selected direct route. On ChatGPT the
/// caller must confirm that the selected account's subscription allows the level before sending.
pub fn check_route_service_tier(
    catalog: &CatalogSnapshot,
    route: TierRoute<'_>,
    provider_id: &str,
    model_id: &str,
    level: LogicalServiceTier,
) -> Result<TierQuote, String> {
    if level == LogicalServiceTier::Standard {
        return Ok(STANDARD_QUOTE);
    }
    if !catalog.contains_model(provider_id, model_id) {
        return Err(format!(
            "The catalog has no model {provider_id}/{model_id} to check for a service tier."
        ));
    }
    tier_plan(
        route,
        provider_id,
        &format!("{provider_id}/{model_id}"),
        level,
        TierModes {
            priced: &catalog.quoted_modes(provider_id, model_id),
            wire_ids: &catalog.mode_wire_ids(provider_id, model_id),
        },
    )
    .map(TierQuote::from)
}

/// Reauthorize a new frozen selection against current prices and the current exact route.
/// If the catalog maps the level to a different twin model ID, refuse instead of sending it.
/// Legacy renders without a logical level have no new quote precondition.
pub fn recheck_frozen_service_tier(
    catalog: &CatalogSnapshot,
    route: TierRoute<'_>,
    provider_id: &str,
    model_id: &str,
    frozen: &FrozenRenderConfig,
) -> Result<Option<TierQuote>, String> {
    let Some(level) = frozen.service_tier_applied else {
        return Ok(None);
    };
    if level == LogicalServiceTier::Standard {
        check_frozen_standard(route, frozen)?;
        return Ok(Some(STANDARD_QUOTE));
    }
    check_family(route, frozen)?;
    let ids = catalog.mode_wire_ids(provider_id, model_id);
    let priced = catalog.quoted_modes(provider_id, model_id);
    let plan = tier_plan(
        route,
        provider_id,
        &format!("{provider_id}/{model_id}"),
        level,
        TierModes {
            priced: &priced,
            wire_ids: &ids,
        },
    )?;
    if !plan.matches_frozen(frozen) {
        return Err(format!("The frozen {} service tier for {provider_id}/{model_id} no longer matches the catalog route.", level.as_str()));
    }
    Ok(Some(plan.into()))
}

/// What a step sent with the recorded `render` reserves on a sign-in that pays per token, at `context` prompt
/// tokens. `None` means the current catalog no longer prices the level as `render` sends it, so
/// nothing may be sent. `vendor` is the catalog provider whose rows price the run.
///
/// A render without a logical level keeps the rates it was always reserved at.
pub fn reserved_rates(
    catalog: &CatalogSnapshot,
    vendor: &str,
    model_id: &str,
    render: &serde_json::Value,
    context: u64,
) -> Option<CostSchedule> {
    let mode_rates = |mode| catalog.spend_mode_rates(vendor, model_id, mode, context);
    let fast_rates = || mode_rates("fast").or_else(|| mode_rates("priority"));
    if broca_protocol::frozen_applied_service_tier(render).is_none() {
        if let Some(mode) = render.get("wire_mode").and_then(serde_json::Value::as_str) {
            return mode_rates(mode);
        }
        return match broca_protocol::frozen_service_tier(render) {
            "fast" => fast_rates(),
            "ultrafast" => mode_rates("ultrafast"),
            _ => None,
        };
    }
    // A level this build can't read is one it can't price either.
    let frozen: FrozenRenderConfig = serde::Deserialize::deserialize(render).ok()?;
    let level = frozen.service_tier_applied?;
    // Only a direct account route can have frozen a nonstandard level, and each wire of a
    // vendor has one kind of account that serves it.
    let account_provider = match (vendor, frozen.family_id) {
        ("openai", WireFamilyId::OpenAiChat | WireFamilyId::OpenAiResponses) => "openai-platform",
        _ => vendor,
    };
    let route = TierRoute::new(account_provider, None, frozen.family_id, true);
    let quote = recheck_frozen_service_tier(catalog, route, vendor, model_id, &frozen).ok()??;
    match quote.reservation {
        TierReservation::Mode(mode) => mode_rates(mode),
        // The estimate picks the context band of this schedule. Without both prices it would
        // reserve nothing for a request that costs money.
        TierReservation::Standard => catalog
            .spend_standard_rates(vendor, model_id, context)
            .filter(|rates| rates.input.is_some() && rates.output.is_some()),
        // The plan covers the level itself. These rates only bound a sign-in whose billing is
        // not known to be covered.
        TierReservation::Subscription if level == LogicalServiceTier::Fast => fast_rates(),
        TierReservation::Subscription => mode_rates(level.as_str()),
    }
}

/// A Standard request can keep the provider's explicit `default` value, but not any
/// nonstandard wire parameters. This check does not need a current catalog snapshot.
pub(super) fn check_frozen_standard(
    route: TierRoute<'_>,
    frozen: &FrozenRenderConfig,
) -> Result<(), String> {
    check_family(route, frozen)?;
    if frozen.wire_mode.is_some()
        || frozen.speed.is_some()
        || !matches!(frozen.service_tier.as_deref(), None | Some("default"))
    {
        return Err("The frozen Standard service tier carries nonstandard request bytes.".into());
    }
    Ok(())
}

fn check_family(route: TierRoute<'_>, frozen: &FrozenRenderConfig) -> Result<(), String> {
    if route.family != frozen.family_id {
        return Err(format!(
            "The service tier route uses {:?}, not the resolved {:?} wire family.",
            route.family, frozen.family_id
        ));
    }
    Ok(())
}

pub(super) fn freeze_route_service_tier(
    frozen: &mut FrozenRenderConfig,
    route: TierRoute<'_>,
    provider_id: &str,
    catalog_model: &str,
    requested: Option<LogicalServiceTier>,
    applied: LogicalServiceTier,
    modes: TierModes<'_>,
) -> Result<(), String> {
    check_family(route, frozen)?;
    if applied == LogicalServiceTier::Standard {
        if requested.is_some() && route.direct && route.catalog_vendor() == provider_id {
            if let Some(TierBytes::BodyServiceTier(value)) =
                tier_bytes(provider_id, route.family, ServiceTier::Default)
            {
                frozen.service_tier = Some(value.into());
            }
        }
        frozen.service_tier_requested = requested;
        frozen.service_tier_applied = Some(applied);
    } else {
        tier_plan(route, provider_id, catalog_model, applied, modes)?.freeze(frozen, requested);
    }
    Ok(())
}

/// Whether routing may approve `approved` for a request at `level`. Only the speeds step down,
/// and only to a slower one. Priority, Flex and Spot are approved exactly or not at all.
fn steps_down(level: LogicalServiceTier, approved: LogicalServiceTier) -> bool {
    use LogicalServiceTier::{Fast, Standard, Ultrafast};
    matches!(
        (level, approved),
        (Ultrafast, Fast | Standard) | (Fast, Standard)
    )
}

/// Freeze the episode's service tier into its render config.
///
/// A resumed episode re-applies exactly the tier it froze, from broca's family table alone, never
/// consulting the catalog. Fresh abstract levels are checked by `apply_queued_service_tier`.
/// A fresh legacy tier needs a wire representation and a priced mode (except for default);
/// otherwise it is refused, never downgraded silently.
pub(super) fn apply_service_tier(
    frozen: &mut FrozenRenderConfig,
    choice: TierChoice<'_>,
    provider_id: &str,
    catalog_model: &str,
    modes: TierModes<'_>,
    route: Option<TierRoute<'_>>,
) -> Result<(), String> {
    let TierChoice {
        restored,
        requested,
        queued,
        approved,
    } = choice;
    if let Some(route) = route {
        check_family(route, frozen)?;
        if queued.is_some() || approved.is_some() || (restored.is_none() && requested.is_none()) {
            if restored.is_some() || requested.is_some() {
                return Err(
                    "service_tier_level conflicts with the legacy service_tier member".into(),
                );
            }
            let level = queued
                .map(|level| {
                    LogicalServiceTier::parse(level).ok_or_else(|| {
                        format!("service_tier_level {level:?} is not a routing level")
                    })
                })
                .transpose()?;
            let selected = level.unwrap_or(LogicalServiceTier::Standard);
            let applied = approved.unwrap_or(selected);
            if selected != applied && !steps_down(selected, applied) {
                return Err(format!(
                    "The approved service tier {:?} does not match the requested {:?}.",
                    applied.as_str(),
                    selected.as_str()
                ));
            }
            return freeze_route_service_tier(
                frozen,
                route,
                provider_id,
                catalog_model,
                level,
                applied,
                modes,
            );
        }
        if restored.is_none() && (!route.direct || route.catalog_vendor() != provider_id) {
            return Err(format!(
                "A legacy service tier cannot use a borrowed or gateway route for {catalog_model}."
            ));
        }
    }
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
        TierChoice {
            requested: Some(legacy),
            ..Default::default()
        },
        provider_id,
        catalog_model,
        modes,
        None,
    )
}

#[derive(Default)]
pub(super) struct TierChoice<'a> {
    pub(super) restored: Option<ServiceTier>,
    pub(super) requested: Option<ServiceTier>,
    pub(super) queued: Option<&'a str>,
    pub(super) approved: Option<LogicalServiceTier>,
}

/// Apply a lower service level that routing approved for a run that has not sent a request yet.
///
/// The run froze the level it asked for. When the request carried no decision id, routing may
/// approve a lower one, and that answer, not the request, decides the first request's bytes. The
/// superseded `speed`, `service_tier`, `service_tier_request` and `wire_mode` are cleared and
/// the approved level is applied by the same rule a fresh admission uses, against the run's
/// recorded catalog provider and model. A route that served the frozen level as a model of its
/// own needs `base_wire_model_id`, the model id it would send without that mode; with none the
/// level cannot be reproduced and this refuses rather than guessing the id. A refusal-fallback
/// config is stepped down the same way, so no request of the run keeps the faster bytes.
/// A render that records its applied level follows [`steps_down`] on the exact account `route`,
/// and keeps the level its request asked for.
/// `catalog` is the model list the run may still take a setting from. Without one no mode is
/// priced, so only a level that needs no priced mode applies.
/// Returns whether anything changed.
pub fn apply_approved_service_tier(
    catalog: Option<&CatalogSnapshot>,
    frozen: &mut FrozenRenderConfig,
    level: &str,
    base_wire_model_id: Option<&str>,
    route: TierRoute<'_>,
    provider_id: &str,
    model_id: &str,
) -> Result<bool, String> {
    if let Some(recorded) = frozen.service_tier_applied {
        let approved = LogicalServiceTier::parse(level)
            .filter(|approved| *approved == recorded || steps_down(recorded, *approved))
            .ok_or_else(|| {
                format!(
                    "the approved service level {level:?} does not match the run's frozen level {:?}",
                    recorded.as_str()
                )
            })?;
        if approved == recorded {
            return Ok(false);
        }
        let mut stepped = without_service_tier(frozen, base_wire_model_id)?;
        let requested = stepped.service_tier_requested;
        let (priced, wire_ids) = catalog.map_or_else(Default::default, |catalog| {
            (
                catalog.quoted_modes(provider_id, model_id),
                catalog.mode_wire_ids(provider_id, model_id),
            )
        });
        freeze_route_service_tier(
            &mut stepped,
            route,
            provider_id,
            &format!("{provider_id}/{model_id}"),
            requested,
            approved,
            TierModes {
                priced: &priced,
                wire_ids: &wire_ids,
            },
        )?;
        step_down_recorded_fallbacks(catalog, &mut stepped, level, route);
        *frozen = stepped;
        return Ok(true);
    }
    let applied = serde_json::to_value(&*frozen).map_err(|error| error.to_string())?;
    let rank = |level: &str| match level {
        "standard" => Some(0),
        "fast" => Some(1),
        "ultrafast" => Some(2),
        _ => None,
    };
    let (Some(approved), Some(frozen_rank)) = (
        rank(level),
        rank(broca_protocol::frozen_service_tier(&applied)),
    ) else {
        return Err(format!(
            "service_tier_level {level:?} is not a routing level"
        ));
    };
    if approved > frozen_rank {
        return Err("the approved service level is faster than the run froze".into());
    }
    if approved == frozen_rank {
        return Ok(false);
    }
    let mut stepped = without_service_tier(frozen, base_wire_model_id)?;
    let (priced, wire_ids) = catalog.map_or_else(Default::default, |catalog| {
        (
            catalog.priced_modes(provider_id, model_id),
            catalog.mode_wire_ids(provider_id, model_id),
        )
    });
    apply_queued_service_tier(
        &mut stepped,
        level,
        provider_id,
        &format!("{provider_id}/{model_id}"),
        TierModes {
            priced: &priced,
            wire_ids: &wire_ids,
        },
    )?;
    step_down_fallback(catalog, &mut stepped, level, route)?;
    *frozen = stepped;
    Ok(true)
}

/// `frozen` with no request bytes for a service tier.
fn without_service_tier(
    frozen: &FrozenRenderConfig,
    base_wire_model_id: Option<&str>,
) -> Result<FrozenRenderConfig, String> {
    let mut cleared = frozen.clone();
    if cleared.wire_mode.take().is_some() {
        cleared.wire_model_id = base_wire_model_id
            .filter(|id| !id.is_empty())
            .ok_or("the model id the run sends without its frozen mode is unknown")?
            .to_owned();
    }
    cleared.speed = None;
    cleared.service_tier = None;
    cleared.service_tier_request = None;
    Ok(cleared)
}

/// Step every frozen fallback down with the run. One that can't be sent at the approved level is
/// dropped, never kept at the faster one; the run's own model does not depend on it.
fn step_down_recorded_fallbacks(
    catalog: Option<&CatalogSnapshot>,
    stepped: &mut FrozenRenderConfig,
    level: &str,
    route: TierRoute<'_>,
) {
    let step = |fallback: &mut broca_provider::wire::RefusalFallbackConfig| {
        let family = fallback.frozen.family_id;
        apply_approved_service_tier(
            catalog,
            &mut fallback.frozen,
            level,
            None,
            TierRoute::new(route.account_provider, None, family, route.direct),
            fallback.model.provider_module_id.as_str(),
            fallback.model.model_id.as_str(),
        )
        .is_ok()
    };
    if (stepped.refusal_fallback.as_deref_mut()).is_some_and(|fallback| !step(fallback)) {
        stepped.refusal_fallback = None;
    }
    let Some(plan) = stepped.refusal_fallback_plan.as_mut() else {
        return;
    };
    plan.targets.retain_mut(step);
    let targets = &plan.targets;
    for route in &mut plan.routes {
        (route.targets).retain(|model| targets.iter().any(|t| t.model.model_id == *model));
    }
    plan.routes.retain(|route| !route.targets.is_empty());
    if plan.routes.is_empty() {
        stepped.refusal_fallback_plan = None;
        stepped.refusal_fallback_mode = None;
    }
}

fn step_down_fallback(
    catalog: Option<&CatalogSnapshot>,
    stepped: &mut FrozenRenderConfig,
    level: &str,
    route: TierRoute<'_>,
) -> Result<(), String> {
    let Some(fallback) = stepped.refusal_fallback.as_mut() else {
        return Ok(());
    };
    let family = fallback.frozen.family_id;
    apply_approved_service_tier(
        catalog,
        &mut fallback.frozen,
        level,
        None,
        TierRoute::new(route.account_provider, None, family, route.direct),
        fallback.model.provider_module_id.as_str(),
        fallback.model.model_id.as_str(),
    )?;
    Ok(())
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
    use super::{
        apply_approved_service_tier, apply_queued_service_tier, TierModes, TierRoute, WireFamilyId,
    };
    use broca_provider::families::frozen_config_for_family;

    fn route() -> TierRoute<'static> {
        TierRoute::new("openai-platform", None, WireFamilyId::OpenAiChat, true)
    }

    #[test]
    fn an_approved_lower_level_replaces_every_superseded_speed_field() {
        let mut frozen = frozen_config_for_family(WireFamilyId::OpenAiChat, "model");
        frozen.service_tier = Some("ultrafast".into());
        let mut fallback = frozen.clone();
        fallback.wire_model_id = "fallback".into();
        frozen.refusal_fallback = Some(Box::new(broca_provider::wire::RefusalFallbackConfig {
            model: broca_protocol::request::ModelHandle::new("openai", "fallback"),
            context_limit: None,
            frozen: fallback,
        }));
        let mut same = frozen.clone();
        assert_eq!(
            apply_approved_service_tier(
                None,
                &mut same,
                "ultrafast",
                None,
                route(),
                "openai",
                "model"
            ),
            Ok(false)
        );
        assert_eq!(
            serde_json::to_value(&same).unwrap(),
            serde_json::to_value(&frozen).unwrap(),
            "the same level changes nothing"
        );

        assert!(apply_approved_service_tier(
            None,
            &mut frozen,
            "standard",
            None,
            route(),
            "openai",
            "model"
        )
        .unwrap());
        for frozen in [&frozen, &frozen.refusal_fallback.as_ref().unwrap().frozen] {
            assert_eq!(frozen.service_tier.as_deref(), Some("default"));
            assert_eq!(frozen.speed, None);
            assert_eq!(frozen.wire_mode, None);
            let request = frozen.service_tier_request.as_ref().unwrap();
            assert_eq!(
                request.tier,
                broca_provider::service_tier::ServiceTier::Default
            );
            assert_eq!(request.provider, "openai");
        }
        assert!(
            apply_approved_service_tier(
                None,
                &mut frozen,
                "fast",
                None,
                route(),
                "openai",
                "model"
            )
            .is_err(),
            "an approval never raises the frozen level"
        );
    }

    #[test]
    fn a_level_served_as_its_own_model_steps_down_only_to_its_known_base_id() {
        let mut twin = frozen_config_for_family(WireFamilyId::OpenAiChat, "model");
        twin.wire_model_id = "model-highspeed".into();
        twin.wire_mode = Some("fast".into());
        let mut unknown = twin.clone();
        assert!(apply_approved_service_tier(
            None,
            &mut unknown,
            "standard",
            None,
            route(),
            "openai",
            "model"
        )
        .is_err());
        assert_eq!(
            serde_json::to_value(&unknown).unwrap(),
            serde_json::to_value(&twin).unwrap(),
            "a refused step leaves the config unchanged"
        );
        assert!(apply_approved_service_tier(
            None,
            &mut twin,
            "standard",
            Some("model"),
            route(),
            "openai",
            "model"
        )
        .unwrap());
        assert_eq!(twin.wire_model_id, "model");
        assert_eq!(twin.wire_mode, None);
        assert_eq!(twin.service_tier.as_deref(), Some("default"));
    }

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

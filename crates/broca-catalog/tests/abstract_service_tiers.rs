use std::sync::{Arc, Once};

use broca_catalog::live::{
    apply_approved_service_tier, check_route_service_tier, recheck_frozen_service_tier,
    resolve_catalog_episode_for_tier, AuthMode, EpisodeRenderConfig, FrozenRenderConfig,
    ResolveOptions, ServiceTier, TierAdmission, WireFamilyId,
};
use broca_catalog::{CatalogCache, CatalogSnapshot, CatalogSource};
use broca_protocol::request::CallOptions;
use broca_protocol::LogicalServiceTier::{self, Fast, Flex, Priority, Spot, Standard, Ultrafast};
use broca_provider::service_tier::levels::{TierReservation, TierRoute};
use serde_json::Value;

const BASE: &str = "accounts/fireworks/models/deepseek-v4p1-flash-1214";
const SPOT_TWIN: &str = "accounts/fireworks/routers/deepseek-v4p1-flash-1214-spot";
const FIREWORKS: &str = "fireworks-ai";

fn fireworks_fixture() -> Value {
    serde_json::from_str(include_str!("fixtures/fireworks_service_levels.json")).unwrap()
}

fn install(value: Value) -> Arc<CatalogCache> {
    let cache = Arc::new(CatalogCache::empty());
    cache
        .install_for_test(
            serde_json::from_value(value).unwrap(),
            CatalogSource::Fusiform,
        )
        .unwrap();
    cache
}

fn set_up() -> CatalogSnapshot {
    static INSTALL: Once = Once::new();
    INSTALL.call_once(|| {
        let mut fixture: Value =
            serde_json::from_str(include_str!("fixtures/fusiform_service_tier_modes.json"))
                .unwrap();
        for (key, row) in fireworks_fixture()["models"].as_object().unwrap() {
            fixture["models"][key] = row.clone();
        }
        let mut openai = fixture["models"]["openai/gpt-5.6-luna"].clone();
        for role in ["input", "output"] {
            let key = format!("rate.{role}.mode.priority");
            openai[&key] = openai[format!("rate.{role}.mode.fast")].clone();
            openai[&key]["units"] = 999_000_000.into();
        }
        fixture["models"]["openai/gpt-5.6-luna"] = openai.clone();
        for role in ["input", "output"] {
            openai
                .as_object_mut()
                .unwrap()
                .remove(&format!("rate.{role}.mode.fast"));
        }
        fixture["models"]["openai/priority-only"] = openai;
        let mut google = fixture["models"]["google/gemini-3.5-flash"].clone();
        for role in ["input", "output"] {
            let price = google[format!("rate.{role}")].clone();
            google[format!("rate.{role}.mode.fast")] = price.clone();
            google[format!("rate.{role}.mode.flex")] = price;
        }
        fixture["models"]["google/gemini-fast-quote-only"] = google.clone();
        for role in ["input", "output"] {
            google[format!("rate.{role}.mode.priority")] = google[format!("rate.{role}")].clone();
        }
        fixture["models"]["google/gemini-3.5-flash"] = google;
        broca_catalog::install_global_catalog_cache(install(fixture));
    });
    broca_catalog::catalog().unwrap()
}

#[test]
fn abstract_tier_quotes_require_the_exact_account_wire_and_catalog_vendor() {
    let catalog = set_up();
    let direct = TierRoute::new("openai-platform", None, WireFamilyId::OpenAiResponses, true);
    for (model, expected) in [("gpt-5.6-luna", "fast"), ("priority-only", "priority")] {
        let quote = check_route_service_tier(&catalog, direct, "openai", model, Fast).unwrap();
        assert_eq!(quote.mode, Some(expected));
        assert_eq!(quote.reservation, TierReservation::Mode(expected));
    }
    assert!(check_route_service_tier(&catalog, direct, "openai", "gpt-5.4-mini", Fast).is_err());
    assert!(
        check_route_service_tier(&catalog, direct, "openai", "gpt-5.6-luna", Priority).is_err()
    );
    assert!(check_route_service_tier(&catalog, direct, "fireworks-ai", BASE, Flex).is_err());
    for denied in [
        TierRoute::new("openai", None, direct.family, true),
        TierRoute::new("openai-platform", None, direct.family, false),
        TierRoute::new(
            "openai-platform",
            Some("openai.chat_completions"),
            direct.family,
            true,
        ),
        TierRoute::new("gateway-example", None, direct.family, true),
        TierRoute::new("xai", None, direct.family, true),
    ] {
        assert!(
            check_route_service_tier(&catalog, denied, "openai", "gpt-5.6-luna", Fast).is_err()
        );
    }
    let anthropic = TierRoute::new(
        "anthropic-platform",
        None,
        WireFamilyId::AnthropicMessages,
        true,
    );
    assert_eq!(
        check_route_service_tier(&catalog, anthropic, "anthropic", "claude-opus-4-8", Fast)
            .unwrap()
            .mode,
        Some("fast")
    );
    let google = TierRoute::new("google", None, WireFamilyId::Gemini, true);
    assert!(check_route_service_tier(
        &catalog,
        google,
        "google",
        "gemini-fast-quote-only",
        Priority
    )
    .is_err());
    assert!(
        check_route_service_tier(&catalog, google, "google", "gemini-3.5-flash", Fast).is_err()
    );
    assert_eq!(
        check_route_service_tier(&catalog, google, "google", "gemini-3.5-flash", Priority)
            .unwrap()
            .mode,
        Some("priority")
    );
    assert_eq!(
        check_route_service_tier(&catalog, google, "google", "gemini-3.5-flash", Flex)
            .unwrap()
            .reservation,
        TierReservation::Standard
    );
}

fn resolve_fireworks(level: LogicalServiceTier) -> (FrozenRenderConfig, Value) {
    let route = TierRoute::new(FIREWORKS, None, WireFamilyId::OpenAiChat, true);
    let resolved = resolve_catalog_episode_for_tier(
        &format!("{FIREWORKS}/{BASE}"),
        None,
        &AuthMode::Secret("synthetic-key".into()),
        &ResolveOptions {
            queued_service_tier: Some(level.as_str()),
            ..Default::default()
        },
        broca_provider::build_provider_http_client(),
        EpisodeRenderConfig::default(),
        TierAdmission {
            chatgpt_pause_only: false,
            route,
            approved: None,
            base_url: None,
        },
    )
    .unwrap();
    (
        serde_json::from_value(resolved.provider.render_config_blob()).unwrap(),
        serde_json::from_slice(
            &resolved
                .provider
                .render_request(&CallOptions::new(Vec::new())),
        )
        .unwrap(),
    )
}

#[test]
fn published_fireworks_variant_ids_are_exact_and_quotes_fail_closed_after_freeze() {
    let catalog = set_up();
    let route = TierRoute::new(FIREWORKS, None, WireFamilyId::OpenAiChat, true);
    for (level, id, reservation) in [
        (
            Flex,
            "accounts/fireworks/routers/deepseek-v4p1-flash-1214-flex",
            TierReservation::Standard,
        ),
        (Spot, SPOT_TWIN, TierReservation::Standard),
        (
            Ultrafast,
            "accounts/fireworks/routers/deepseek-v4p1-flash-1214-ultrafast",
            TierReservation::Mode("ultrafast"),
        ),
    ] {
        let (mut frozen, body) = resolve_fireworks(level);
        assert_eq!(body["model"], id);
        assert!(body.get("service_tier").is_none());
        let quote = recheck_frozen_service_tier(&catalog, route, FIREWORKS, BASE, &frozen)
            .unwrap()
            .unwrap();
        assert_eq!(quote.mode, Some(level.as_str()));
        assert_eq!(quote.reservation, reservation);
        assert_eq!(
            apply_approved_service_tier(
                broca_catalog::catalog().ok().as_ref(),
                &mut frozen,
                level.as_str(),
                Some(BASE),
                route,
                FIREWORKS,
                BASE
            ),
            Ok(false)
        );
        let before = serde_json::to_value(&frozen).unwrap();
        let stepped = apply_approved_service_tier(
            broca_catalog::catalog().ok().as_ref(),
            &mut frozen,
            "standard",
            Some(BASE),
            route,
            FIREWORKS,
            BASE,
        );
        if level == Ultrafast {
            assert_eq!(stepped, Ok(true));
            assert_eq!(frozen.wire_model_id, BASE);
            assert_eq!(frozen.wire_mode, None);
            assert_eq!(frozen.service_tier_requested, Some(Ultrafast));
            assert_eq!(frozen.service_tier_applied, Some(Standard));
        } else {
            assert!(
                stepped.is_err(),
                "{level:?} is approved exactly or not at all"
            );
            assert_eq!(serde_json::to_value(&frozen).unwrap(), before);
        }
    }
    for level in [Fast, Priority] {
        assert!(check_route_service_tier(&catalog, route, FIREWORKS, BASE, level).is_err());
    }
    let (frozen, _) = resolve_fireworks(Spot);
    for change in ["repoint", "unprice"] {
        let mut updated = fireworks_fixture();
        let row = &mut updated["models"][format!("{FIREWORKS}/{BASE}")];
        if change == "repoint" {
            row["route.mode_wire_ids"]["spot"] = "different-twin-id".into();
        } else {
            row.as_object_mut().unwrap().remove("rate.output.mode.spot");
        }
        let updated = install(updated).snapshot().unwrap();
        assert!(recheck_frozen_service_tier(&updated, route, FIREWORKS, BASE, &frozen).is_err());
        let mut legacy = frozen.clone();
        legacy.service_tier_requested = None;
        legacy.service_tier_applied = None;
        assert_eq!(
            recheck_frozen_service_tier(&updated, route, FIREWORKS, BASE, &legacy),
            Ok(None)
        );
    }
    for denied in [
        TierRoute::new(FIREWORKS, None, WireFamilyId::OpenAiChat, false),
        TierRoute::new("other-gateway", None, WireFamilyId::OpenAiChat, true),
    ] {
        for (legacy, queued) in [(None, Some("flex")), (Some(ServiceTier::Flex), None)] {
            let result = resolve_catalog_episode_for_tier(
                &format!("{FIREWORKS}/{BASE}"),
                None,
                &AuthMode::Secret("synthetic-key".into()),
                &ResolveOptions {
                    service_tier: legacy,
                    queued_service_tier: queued,
                    ..Default::default()
                },
                broca_provider::build_provider_http_client(),
                EpisodeRenderConfig::default(),
                TierAdmission {
                    chatgpt_pause_only: false,
                    route: denied,
                    approved: None,
                    base_url: None,
                },
            );
            assert!(result.is_err());
        }
    }
    assert_eq!(
        resolve_fireworks(Standard).0.service_tier_applied,
        Some(Standard)
    );

    let mut priority_only = fireworks_fixture();
    let row = &mut priority_only["models"][format!("{FIREWORKS}/{BASE}")];
    row["route.mode_wire_ids"]["fast"] = "exact-fast-id".into();
    let priority_only = install(priority_only).snapshot().unwrap();
    assert!(
        check_route_service_tier(&priority_only, route, FIREWORKS, BASE, Fast).is_err(),
        "a fast ID does not make the priority quote usable for Fast"
    );
}

#[test]
fn fresh_tier_approval_can_only_step_down_speeds_and_keeps_the_original_request() {
    set_up();
    let route = TierRoute::new("openai-platform", None, WireFamilyId::OpenAiResponses, true);
    let check = |requested: Option<LogicalServiceTier>, approved| {
        resolve_catalog_episode_for_tier(
            "openai/gpt-5.6-luna",
            None,
            &AuthMode::Secret("synthetic-key".into()),
            &ResolveOptions {
                queued_service_tier: requested.map(|level| level.as_str()),
                ..Default::default()
            },
            broca_provider::build_provider_http_client(),
            EpisodeRenderConfig::default(),
            TierAdmission {
                chatgpt_pause_only: false,
                route,
                approved,
                base_url: None,
            },
        )
    };
    for (requested, approved, expected, bytes) in [
        (Some(Ultrafast), Some(Fast), Fast, Some("priority")),
        (Some(Ultrafast), Some(Standard), Standard, Some("default")),
        (Some(Fast), Some(Standard), Standard, Some("default")),
        (Some(Standard), None, Standard, Some("default")),
        (None, Some(Standard), Standard, None),
        (Some(Fast), None, Fast, Some("priority")),
    ] {
        let resolved = check(requested, approved).unwrap();
        let frozen: FrozenRenderConfig =
            serde_json::from_value(resolved.provider.render_config_blob()).unwrap();
        assert_eq!(frozen.service_tier_requested, requested);
        assert_eq!(frozen.service_tier_applied, Some(expected));
        let body: Value =
            serde_json::from_slice(&resolved.provider.render_request(&CallOptions::new(vec![])))
                .unwrap();
        assert_eq!(body.get("service_tier").and_then(Value::as_str), bytes);
    }
    for (requested, approved) in [
        (None, Fast),
        (Some(Standard), Fast),
        (Some(Fast), Ultrafast),
        (Some(Flex), Standard),
        (Some(Spot), Fast),
        (Some(Priority), Flex),
        (Some(Ultrafast), Flex),
    ] {
        assert!(
            check(requested, Some(approved)).is_err(),
            "{requested:?} → {approved:?}"
        );
    }
}

#[test]
fn a_recorded_speed_steps_down_with_its_bytes_and_keeps_the_original_request() {
    set_up();
    let route = TierRoute::new("openai-platform", None, WireFamilyId::OpenAiResponses, true);
    let frozen_at = |level: LogicalServiceTier| -> FrozenRenderConfig {
        let resolved = resolve_catalog_episode_for_tier(
            "openai/gpt-5.6-luna",
            None,
            &AuthMode::Secret("synthetic-key".into()),
            &ResolveOptions {
                queued_service_tier: Some(level.as_str()),
                ..Default::default()
            },
            broca_provider::build_provider_http_client(),
            EpisodeRenderConfig::default(),
            TierAdmission {
                chatgpt_pause_only: false,
                route,
                approved: None,
                base_url: None,
            },
        )
        .unwrap();
        serde_json::from_value(resolved.provider.render_config_blob()).unwrap()
    };
    let approve = |frozen: &mut FrozenRenderConfig, level: LogicalServiceTier, route| {
        apply_approved_service_tier(
            broca_catalog::catalog().ok().as_ref(),
            frozen,
            level.as_str(),
            None,
            route,
            "openai",
            "gpt-5.6-luna",
        )
    };
    let mut frozen = frozen_at(Fast);
    assert_eq!(frozen.service_tier.as_deref(), Some("priority"));
    assert!(approve(&mut frozen, Ultrafast, route).is_err());
    assert_eq!(approve(&mut frozen, Standard, route), Ok(true));
    // The caller named a tier, so its Standard request says so.
    assert_eq!(frozen.service_tier.as_deref(), Some("default"));
    assert_eq!(frozen.service_tier_requested, Some(Fast));
    assert_eq!(frozen.service_tier_applied, Some(Standard));
    assert!(approve(&mut frozen, Fast, route).is_err());

    // Ultrafast to Fast needs the exact account route and a quote for Fast.
    let mut ultrafast = frozen_at(Fast);
    ultrafast.service_tier = Some("ultrafast".into());
    ultrafast.service_tier_requested = Some(Ultrafast);
    ultrafast.service_tier_applied = Some(Ultrafast);
    let gateway = TierRoute::new(
        "openai-platform",
        None,
        WireFamilyId::OpenAiResponses,
        false,
    );
    let mut refused = ultrafast.clone();
    assert!(approve(&mut refused, Fast, gateway).is_err());
    assert_eq!(
        serde_json::to_value(&refused).unwrap(),
        serde_json::to_value(&ultrafast).unwrap()
    );
    assert_eq!(approve(&mut ultrafast, Fast, route), Ok(true));
    assert_eq!(ultrafast.service_tier.as_deref(), Some("priority"));
    assert_eq!(ultrafast.service_tier_requested, Some(Ultrafast));
    assert_eq!(ultrafast.service_tier_applied, Some(Fast));
}

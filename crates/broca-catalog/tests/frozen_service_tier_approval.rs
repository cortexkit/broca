use broca_catalog::live::{
    apply_approved_service_tier, resolve_catalog_episode_for_tier, AuthMode, EpisodeRenderConfig,
    FrozenRenderConfig, ResolveOptions, TierAdmission, WireFamilyId,
};
use broca_protocol::LogicalServiceTier::Standard;
use broca_provider::families::frozen_config_for_family;
use broca_provider::service_tier::levels::TierRoute;
use serde_json::json;

#[test]
fn recorded_service_tier_approval_steps_down_only_the_speeds() {
    for (family, provider, mode, body_tier, level) in [
        (
            WireFamilyId::OpenAiChat,
            "fireworks-ai",
            Some("flex"),
            None,
            "flex",
        ),
        (
            WireFamilyId::OpenAiChat,
            "fireworks-ai",
            Some("spot"),
            None,
            "spot",
        ),
        (
            WireFamilyId::OpenAiChat,
            "fireworks-ai",
            Some("ultrafast"),
            None,
            "ultrafast",
        ),
        (
            WireFamilyId::OpenAiChat,
            "openai-platform",
            None,
            Some("flex"),
            "flex",
        ),
        (
            WireFamilyId::Gemini,
            "google",
            None,
            Some("priority"),
            "priority",
        ),
    ] {
        let mut legacy = frozen_config_for_family(family, "model");
        if let Some(mode) = mode {
            legacy.wire_mode = Some(mode.into());
            legacy.wire_model_id = format!("model-{mode}");
        }
        legacy.service_tier = body_tier.map(str::to_owned);
        let mut saved = serde_json::to_value(&legacy).unwrap();
        assert!(saved.get("service_tier_requested").is_none());
        assert!(saved.get("service_tier_applied").is_none());
        saved["service_tier_requested"] = json!(level);
        saved["service_tier_applied"] = json!(level);
        let mut frozen: FrozenRenderConfig = serde_json::from_value(saved.clone()).unwrap();

        let route = TierRoute::new(provider, None, family, true);
        let vendor = route.catalog_vendor();
        assert_eq!(
            apply_approved_service_tier(&mut frozen, level, Some("model"), route, vendor, "model"),
            Ok(false),
            "{provider}: {level}"
        );
        let stepped = apply_approved_service_tier(
            &mut frozen,
            "standard",
            Some("model"),
            route,
            vendor,
            "model",
        );
        if level == "ultrafast" {
            // Standard needs no catalog price, so it applies with no catalog installed.
            assert_eq!(stepped, Ok(true));
            assert_eq!(frozen.wire_model_id, "model");
            assert_eq!(frozen.service_tier_applied, Some(Standard));
            continue;
        }
        assert!(stepped.is_err(), "{provider}: {level}");
        assert_eq!(serde_json::to_value(frozen).unwrap(), saved);
    }
}

#[test]
fn recorded_standard_refuses_nonstandard_bytes_without_consulting_the_catalog() {
    assert!(
        broca_catalog::catalog().is_err(),
        "no catalog is installed in this test binary"
    );
    let family = WireFamilyId::OpenAiChat;
    let resolve = |recorded: &FrozenRenderConfig| {
        resolve_catalog_episode_for_tier(
            "openai/recorded-model",
            None,
            &AuthMode::Secret("synthetic-key".into()),
            &ResolveOptions::default(),
            broca_provider::build_provider_http_client(),
            EpisodeRenderConfig {
                recorded_config: Some(recorded),
                ..Default::default()
            },
            TierAdmission {
                chatgpt_pause_only: false,
                route: TierRoute::new("openai-platform", None, family, true),
                approved: None,
                base_url: None,
            },
        )
    };

    let mut standard = frozen_config_for_family(family, "recorded-model");
    standard.service_tier_applied = Some(Standard);
    assert!(
        resolve(&standard).is_ok(),
        "implicit Standard needs no catalog"
    );
    standard.service_tier_requested = Some(Standard);
    standard.service_tier = Some("default".into());
    assert!(
        resolve(&standard).is_ok(),
        "explicit Standard keeps the default body value"
    );

    for (field, value) in [
        ("speed", "fast"),
        ("service_tier", "flex"),
        ("wire_mode", "spot"),
    ] {
        let mut encoded = serde_json::to_value(&standard).unwrap();
        encoded[field] = json!(value);
        let conflicting: FrozenRenderConfig = serde_json::from_value(encoded.clone()).unwrap();
        let error = match resolve(&conflicting) {
            Ok(_) => panic!("a recorded Standard selection with {field}={value} was authorized"),
            Err(error) => error.to_string(),
        };
        assert!(
            error.contains("Standard service tier carries nonstandard request bytes"),
            "{error}"
        );

        encoded
            .as_object_mut()
            .unwrap()
            .remove("service_tier_requested");
        encoded
            .as_object_mut()
            .unwrap()
            .remove("service_tier_applied");
        let legacy = serde_json::from_value(encoded).unwrap();
        let resumed = resolve(&legacy).expect("legacy records have no logical tier precondition");
        assert_eq!(resumed.provider.render_config_blob()[field], value);
    }
}

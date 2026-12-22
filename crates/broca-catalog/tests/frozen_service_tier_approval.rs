use broca_catalog::live::{apply_approved_service_tier, FrozenRenderConfig, WireFamilyId};
use broca_provider::families::frozen_config_for_family;
use serde_json::json;

#[test]
fn logical_service_tier_approval_only_confirms_the_frozen_level() {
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

        assert_eq!(
            apply_approved_service_tier(&mut frozen, level, Some("model"), provider, "model"),
            Ok(false),
            "{provider}: {level}"
        );
        assert!(apply_approved_service_tier(
            &mut frozen,
            "standard",
            Some("model"),
            provider,
            "model",
        )
        .is_err());
        assert_eq!(serde_json::to_value(frozen).unwrap(), saved);
    }
}

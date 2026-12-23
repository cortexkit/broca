use super::*;
use crate::families::frozen_config_for_family;
use crate::wire::{AuthHandle, WireFamily};
use broca_protocol::request::CallOptions;
use serde_json::Value;

fn assert_render(
    provider: &str,
    family: WireFamilyId,
    renderer: &dyn WireFamily,
    level: LogicalServiceTier,
    expected: (&str, &str),
    price_keys: &[&str],
) {
    let route = TierRoute::new(provider, None, family, true);
    let mut frozen = frozen_config_for_family(family, "base-model");
    let call = CallOptions::new(Vec::new());
    let baseline = renderer.render(&frozen, &call);
    let prices = price_keys
        .iter()
        .map(|mode| (*mode).to_owned())
        .collect::<Vec<_>>();
    let ids = [(level.as_str().into(), expected.1.into())]
        .into_iter()
        .collect();
    let plan = resolve_tier(route, level, &prices, &ids).expect("route offers this level");
    plan.freeze(&mut frozen, Some(level));
    let mut expected_body: Value = serde_json::from_slice(&baseline).unwrap();
    expected_body[expected.0] = expected.1.into();
    let rendered = renderer.render(&frozen, &call);
    assert_eq!(
        rendered,
        broca_protocol::canonical_json_bytes(&expected_body),
        "{provider} {family:?} {level:?}"
    );
    assert_eq!(frozen.service_tier_applied, Some(level));
    assert_eq!(frozen.service_tier_requested, Some(level));
    assert!(frozen.service_tier_request.is_none());
    if expected.0 == "speed" {
        assert!(renderer
            .endpoint(&frozen, &AuthHandle::None, rendered)
            .headers
            .iter()
            .any(|(name, value)| {
                name == "anthropic-beta"
                    && value
                        .split(',')
                        .any(|beta| beta == super::super::ANTHROPIC_FAST_MODE_BETA)
            }));
    }
}

#[test]
fn each_abstract_row_renders_exact_request_bytes() {
    use WireFamilyId::*;
    for (family, renderer) in [
        (OpenAiChat, &crate::families::OpenAiChat as &dyn WireFamily),
        (
            OpenAiResponses,
            &crate::families::OpenAiResponses as &dyn WireFamily,
        ),
    ] {
        for (level, value, quote) in [
            (Fast, "priority", "fast"),
            (Flex, "flex", "flex"),
            (Ultrafast, "ultrafast", "ultrafast"),
        ] {
            assert_render(
                "openai-platform",
                family,
                renderer,
                level,
                ("service_tier", value),
                &[quote],
            );
        }
    }
    for (level, value) in [(Fast, "priority"), (Ultrafast, "ultrafast")] {
        assert_render(
            "openai",
            OpenAiResponsesChatgpt,
            &crate::families::OpenAiResponsesChatgpt,
            level,
            ("service_tier", value),
            &[],
        );
    }
    for (level, value) in [(Priority, "priority"), (Flex, "flex")] {
        assert_render(
            "google",
            Gemini,
            &crate::families::Gemini,
            level,
            ("service_tier", value),
            &[value],
        );
    }
    for provider in ["anthropic", "anthropic-platform"] {
        assert_render(
            provider,
            AnthropicMessages,
            &crate::families::AnthropicMessages,
            Fast,
            ("speed", "fast"),
            &["fast"],
        );
    }
    for (level, id) in [
        (Fast, "arbitrary-fast-id"),
        (Ultrafast, "published-ultra-id"),
        (Flex, "non-derived-flex-id"),
        (Spot, "exact-spot-id"),
    ] {
        assert_render(
            "fireworks-ai",
            OpenAiChat,
            &crate::families::OpenAiChat,
            level,
            ("model", id),
            &[level.as_str()],
        );
    }
}

#[test]
fn reports_use_the_actual_route_without_discarding_unknown_values() {
    let openai = TierRoute::new("openai-platform", None, WireFamilyId::OpenAiResponses, true);
    let google = TierRoute::new("google", None, WireFamilyId::Gemini, true);
    let fireworks = TierRoute::new("fireworks-ai", None, WireFamilyId::OpenAiChat, true);
    let chatgpt = TierRoute::new("openai", None, WireFamilyId::OpenAiResponsesChatgpt, true);
    assert!(openai.reports_served());
    assert!(google.reports_served());
    assert!(fireworks.reports_served());
    assert!(!chatgpt.reports_served());
    for (route, raw, expected) in [
        (openai, Some("priority"), Some("fast")),
        (openai, Some("default"), Some("standard")),
        (google, Some("priority"), Some("priority")),
        (google, Some("flex"), Some("flex")),
        (fireworks, Some("priority"), Some("priority")),
        (
            openai,
            Some("provider-specific-tier"),
            Some("provider-specific-tier"),
        ),
        (google, None, None),
    ] {
        assert_eq!(project_reported_tier(route, raw), expected);
    }
}

/// Which levels each account provider sells on each wire, with every mode priced and every model
/// ID published. Whatever isn't spelled out here offers none: not a gateway, not another
/// provider's wire, and not xAI, whose Priority only the typed `ServiceTier` can ask for.
#[test]
fn only_the_listed_routes_offer_a_level() {
    use WireFamilyId::*;
    let priced: Vec<String> = LogicalServiceTier::ALL
        .iter()
        .map(|level| level.as_str().to_owned())
        .collect();
    let ids = priced
        .iter()
        .map(|mode| (mode.clone(), format!("model-{mode}")))
        .collect();
    let offered = |route| -> Vec<LogicalServiceTier> {
        LogicalServiceTier::ALL
            .iter()
            .copied()
            .filter(|level| resolve_tier(route, *level, &priced, &ids).is_some())
            .collect()
    };
    let families = [
        AnthropicMessages,
        BedrockConverse,
        Gemini,
        GoogleCodeAssist,
        OpenAiChat,
        OpenAiResponses,
        OpenAiResponsesChatgpt,
    ];
    for provider in [
        "anthropic",
        "anthropic-platform",
        "example-gateway",
        "fireworks-ai",
        "google",
        "google-vertex",
        "openai",
        "openai-platform",
        "openrouter",
        "xai",
    ] {
        for family in families {
            let expected: &[LogicalServiceTier] = match (provider, family) {
                ("openai-platform", OpenAiChat | OpenAiResponses) => &[Fast, Ultrafast, Flex],
                ("openai", OpenAiResponsesChatgpt) => &[Fast, Ultrafast],
                ("google", Gemini) => &[Priority, Flex],
                ("anthropic" | "anthropic-platform", AnthropicMessages) => &[Fast],
                ("fireworks-ai", OpenAiChat) => &[Fast, Ultrafast, Flex, Spot],
                _ => &[],
            };
            let route = TierRoute::new(provider, None, family, true);
            assert_eq!(offered(route), expected, "{provider} {family:?}");
            let gateway = TierRoute::new(provider, None, family, false);
            assert_eq!(
                offered(gateway),
                [],
                "{provider} {family:?} through a gateway"
            );
            for other in families.into_iter().filter(|other| *other != family) {
                let overridden =
                    TierRoute::new(provider, Some(routing_wire_api(other)), family, true);
                assert_eq!(
                    offered(overridden),
                    [],
                    "{provider} {family:?} as {other:?}"
                );
            }
        }
    }
}

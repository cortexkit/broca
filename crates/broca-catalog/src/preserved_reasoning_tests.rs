use super::*;
use broca_protocol::content::{ContentBlock, Message, Role};
use broca_protocol::request::{CallOptions, RenderHistory};
use serde_json::{json, Value};
use std::sync::Arc;

fn row(npm: &str, fact: Option<bool>, canonical: Option<&str>) -> Value {
    let mut row = json!({
        "existence": "present",
        "model.kind": "chat",
        "capability.reasoning": true,
        "wire.npm": {"value": npm, "from": "fixture"},
        "wire.api": {"value": "https://provider.invalid/v1", "from": "fixture"},
    });
    if let Some(fact) = fact {
        row["capability.preserved_reasoning"] = json!(fact);
    }
    if let Some(canonical) = canonical {
        row["model.canonical_id"] = json!(canonical);
    }
    row
}

fn install(models: Value) {
    let response = serde_json::from_value(json!({
        "source": "models.dev", "resolved_at_ms": 100, "catalog_version": 100,
        "models": models, "withheld": [], "uncertain": [],
    }))
    .unwrap();
    let cache = Arc::new(crate::CatalogCache::empty());
    cache
        .install_for_test(response, crate::CatalogSource::Fusiform)
        .unwrap();
    crate::install_global_catalog_cache(cache);
}

fn resolve(model: &str, recorded: Option<&FrozenRenderConfig>) -> ProviderResolution {
    resolve_catalog_episode_with_client(
        model,
        Some(2048),
        &AuthMode::Secret("test-secret".to_string()),
        &ResolveOptions::default(),
        broca_provider::build_provider_http_client(),
        EpisodeRenderConfig {
            recorded_config: recorded,
            ..Default::default()
        },
    )
    .unwrap_or_else(|error| panic!("resolve {model}: {error}"))
}

#[test]
fn preserved_reasoning_follows_a_canonical_model_only_on_the_vendors_wire_family() {
    let _held = crate::test_catalog_lock()
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    install(json!({
        "anthropic/claude-test": row("@ai-sdk/anthropic", Some(false), None),
        "openai/gpt-test": row("@ai-sdk/openai", Some(true), None),
        "reseller/claude-messages": row("@ai-sdk/anthropic", None, Some("anthropic/claude-test")),
        "reseller/claude-responses": row("@ai-sdk/openai", None, Some("anthropic/claude-test")),
        "reseller/gpt-responses": row("@ai-sdk/openai", None, Some("openai/gpt-test")),
        "reseller/gpt-chat": row("@ai-sdk/openai-compatible", None, Some("openai/gpt-test")),
    }));

    for (model, family, fact) in [
        (
            "reseller/claude-messages",
            WireFamilyId::AnthropicMessages,
            Some(false),
        ),
        (
            "reseller/claude-responses",
            WireFamilyId::OpenAiResponses,
            None,
        ),
        (
            "reseller/gpt-responses",
            WireFamilyId::OpenAiResponses,
            Some(true),
        ),
        ("reseller/gpt-chat", WireFamilyId::OpenAiChat, None),
    ] {
        let resolved = resolve(model, None);
        assert_eq!(resolved.family_id, family, "{model}");
        assert_eq!(
            resolved
                .provider
                .render_config_blob()
                .get("preserved_reasoning"),
            fact.map(Value::Bool).as_ref(),
            "{model}"
        );
    }
}

#[test]
fn preserved_reasoning_is_frozen_on_chatgpt_auth_override() {
    let _held = crate::test_catalog_lock()
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    install(json!({
        "openai/gpt-test": row("@ai-sdk/openai", Some(true), None),
        "openai/gpt-alias": row("@ai-sdk/openai-compatible", None, Some("openai/gpt-test")),
    }));
    let resolution = resolve_chatgpt_pause_episode_with_client(
        "openai/gpt-alias",
        None,
        &ResolveOptions {
            family_override: Some(WireFamilyId::OpenAiResponsesChatgpt),
            ..Default::default()
        },
        broca_provider::build_provider_http_client(),
        EpisodeRenderConfig::default(),
    )
    .unwrap();
    assert_eq!(resolution.family_id, WireFamilyId::OpenAiResponsesChatgpt);
    assert_eq!(
        resolution.provider.render_config_blob()["preserved_reasoning"],
        true
    );
}

#[test]
fn preserved_reasoning_admission_and_resume_render_identical_bytes_after_catalog_changes() {
    let _held = crate::test_catalog_lock()
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    let model = "anthropic/claude-test";
    let install_fact = |fact| install(json!({(model): row("@ai-sdk/anthropic", fact, None)}));
    let text = |text: &str| ContentBlock::Text { text: text.into() };
    let mut call = CallOptions::new(vec![
        Message::new(Role::User, vec![text("first question")]),
        Message::new(
            Role::Assistant,
            vec![
                ContentBlock::Reasoning {
                    text: "earlier thinking".into(),
                    signature: Some("fixture-signature".into()),
                },
                text("first answer"),
            ],
        ),
        Message::new(Role::User, vec![text("next question")]),
    ]);
    call.render_episodes = Arc::new(RenderHistory {
        signed_floor: Some(2),
        ..Default::default()
    });

    for (fact, changed_fact) in [
        (Some(false), Some(true)),
        (Some(true), Some(false)),
        (None, Some(false)),
    ] {
        install_fact(fact);
        let fresh = resolve(model, None).provider;
        let recorded = fresh.render_config_blob();
        let body = fresh.render_request(&call);
        assert_eq!(
            String::from_utf8_lossy(&body).contains("fixture-signature"),
            fact == Some(false),
            "admitted fact {fact:?} controls whether earlier reasoning is sent"
        );
        assert_eq!(
            recorded.get("preserved_reasoning"),
            fact.map(Value::Bool).as_ref()
        );
        let frozen: FrozenRenderConfig = serde_json::from_value(recorded.clone()).unwrap();

        install_fact(changed_fact);
        let resumed = resolve(model, Some(&frozen)).provider;
        assert_eq!(resumed.render_config_blob(), recorded);
        assert_eq!(resumed.render_request(&call), body, "fact {fact:?}");
        assert_ne!(resolve(model, None).provider.render_request(&call), body);
    }
}

/// No admission path produces a persistent run yet: a model the catalog says takes persistent
/// reasoning resolves exactly as it did before the fact existed, and asking for the mode by
/// variant is refused as any variant the model doesn't define is.
#[test]
fn a_persistent_reasoning_model_still_admits_only_ordinary_runs() {
    let _held = crate::test_catalog_lock()
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    let model = "openai/gpt-test";
    let fact = |value: Option<bool>| {
        let mut row = row("@ai-sdk/openai", Some(true), None);
        if let Some(value) = value {
            row["capability.persistent_reasoning"] = json!(value);
        }
        row
    };
    install(json!({ (model): fact(None) }));
    let before = resolve(model, None).provider.render_config_blob();
    install(json!({ (model): fact(Some(true)) }));
    let after = resolve(model, None).provider.render_config_blob();
    assert_eq!(after, before);
    assert!(after.get("persistent_reasoning").is_none());
    assert_eq!(
        after["renderer_version"],
        broca_provider::families::renderer_version_for(WireFamilyId::OpenAiResponses)
    );
    let refused = resolve_catalog_episode_with_client(
        model,
        Some(2048),
        &AuthMode::Secret("test-secret".to_string()),
        &ResolveOptions {
            variant: Some("persistent"),
            ..Default::default()
        },
        broca_provider::build_provider_http_client(),
        EpisodeRenderConfig::default(),
    );
    assert!(
        matches!(refused, Err(ResolutionError::VariantUnsupported(_))),
        "{:?}",
        refused.map(|_| ())
    );
}

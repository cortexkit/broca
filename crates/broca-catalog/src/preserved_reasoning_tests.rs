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
        "amazon-bedrock/claude": row("@ai-sdk/amazon-bedrock", None, Some("anthropic/claude-test")),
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
        (
            "amazon-bedrock/claude",
            WireFamilyId::BedrockConverse,
            Some(false),
        ),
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

/// A send that names no reasoning mode is unchanged by the fact: a model the catalog says takes
/// persistent reasoning resolves exactly as it did before the fact existed, and asking for the
/// mode by variant is refused as any variant the model doesn't define is (the mode has its own
/// member, `reasoning_mode`).
#[test]
fn a_persistent_reasoning_model_resolves_a_send_without_the_mode_as_before() {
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

/// An effort brings adaptive thinking where the route's own row says the model takes it, else where
/// the maker's row says so, and for another maker's model. Where the catalog says nothing about a
/// Claude model, its options decide.
#[test]
fn an_effort_thinks_adaptively_where_the_catalog_says_so() {
    let _held = crate::test_catalog_lock()
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    let claude = |fact: Option<bool>, canonical, budget: bool| {
        let mut row = row("@ai-sdk/anthropic", None, canonical);
        let mut options = vec![json!({"type": "effort", "values": ["low", "high"]})];
        if budget {
            options.push(json!({"type": "budget_tokens", "min": 1024}));
        }
        row["capability.reasoning_options"] = json!(options);
        if let Some(fact) = fact {
            row["capability.adaptive_thinking"] = json!(fact);
        }
        row
    };
    let new = Some("anthropic/claude-new");
    install(json!({
        "anthropic/claude-new": claude(Some(true), None, true),
        "anthropic/claude-opus-5-old": claude(Some(false), None, false),
        "reseller/names-the-new-one": claude(None, new, true),
        "reseller/takes-none-itself": claude(Some(false), new, false),
        "reseller/another-makers": claude(None, Some("alibaba/qwen-test"), true),
        "reseller/names-an-unlisted-claude": claude(None, Some("anthropic/claude-gone"), true),
        "reseller/says-nothing": claude(None, None, true),
        "reseller/says-nothing-and-takes-no-budget": claude(None, None, false),
    }));
    for (model, adaptive) in [
        ("anthropic/claude-new", true),
        ("anthropic/claude-opus-5-old", false),
        ("reseller/names-the-new-one", true),
        ("reseller/takes-none-itself", false),
        ("reseller/another-makers", true),
        ("reseller/names-an-unlisted-claude", false),
        ("reseller/says-nothing", false),
        ("reseller/says-nothing-and-takes-no-budget", true),
    ] {
        let resolved = resolve_catalog_episode_with_client(
            model,
            Some(2048),
            &AuthMode::Secret("test-secret".to_string()),
            &ResolveOptions {
                variant: Some("high"),
                ..Default::default()
            },
            broca_provider::build_provider_http_client(),
            EpisodeRenderConfig::default(),
        )
        .unwrap_or_else(|error| panic!("resolve {model}: {error}"));
        let frozen: FrozenRenderConfig =
            serde_json::from_value(resolved.provider.render_config_blob()).unwrap();
        let Some(VariantRequest::Anthropic { thinking, effort }) =
            frozen.variant.map(|variant| variant.request)
        else {
            panic!("{model} froze no Claude effort");
        };
        assert_eq!(effort.as_deref(), Some("high"), "{model}");
        let kind = thinking.map(|thinking| thinking["type"].clone());
        assert_eq!(kind, adaptive.then(|| json!("adaptive")), "{model}");
    }
}

/// A catalog row for a persistent-reasoning test: an OpenAI Responses model with an effort list
/// and a default effort, stating `capability.persistent_reasoning` as `fact` (absent for `None`).
fn persistent_row(npm: &str, fact: Option<bool>) -> Value {
    let mut row = row(npm, None, None);
    row["capability.reasoning_options"] =
        json!([{"type": "effort", "values": ["low", "medium", "high"]}]);
    row["capability.reasoning_default"] = json!({"type": "effort", "value": "medium"});
    if let Some(fact) = fact {
        row["capability.persistent_reasoning"] = json!(fact);
    }
    row
}

fn resolve_mode(
    model: &str,
    mode: &broca_protocol::reasoning_mode::ReasoningMode,
    variant: Option<&str>,
) -> Result<ProviderResolution, ResolutionError> {
    resolve_catalog_episode_with_client(
        model,
        Some(2048),
        &AuthMode::Secret("test-secret".to_string()),
        &ResolveOptions {
            variant,
            reasoning_mode: Some(ReasoningModeAdmission {
                mode,
                chatgpt: None,
            }),
            ..Default::default()
        },
        broca_provider::build_provider_http_client(),
        EpisodeRenderConfig::default(),
    )
}

fn refusal(
    result: Result<ProviderResolution, ResolutionError>,
) -> broca_core::run::ReasoningModeRefusal {
    match result {
        Err(ResolutionError::ReasoningModeRefused(refusal)) => refusal,
        other => panic!(
            "expected a reasoning-mode refusal, got {:?}",
            other.map(|_| ())
        ),
    }
}

/// On an API key, a model the catalog says takes the mode freezes OpenAI's 24-hour deadline at
/// the persistent renderer version, with no effort: not the caller's (none may be named) and not
/// the model's default one, which an ordinary send of the same model takes.
#[test]
fn an_api_key_run_freezes_the_deadline_and_no_effort() {
    use broca_protocol::reasoning_mode::ReasoningMode;
    let _held = crate::test_catalog_lock()
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    let model = "openai/gpt-test";
    install(json!({ (model): persistent_row("@ai-sdk/openai", Some(true)) }));
    let ordinary = resolve(model, None).provider.render_config_blob();
    assert_eq!(ordinary["variant"]["name"], "medium", "{ordinary}");
    let resolved = resolve_mode(model, &ReasoningMode::Persistent, None).unwrap();
    let frozen = resolved.provider.render_config_blob();
    assert_eq!(
        frozen["persistent_reasoning"],
        json!({"route": "api", "deadline": "24h"})
    );
    assert_eq!(
        frozen["renderer_version"],
        broca_provider::persistent_reasoning::RESPONSES_PERSISTENT_RENDERER_VERSION
    );
    assert!(frozen.get("variant").is_none_or(Value::is_null), "{frozen}");
    let body: Value =
        serde_json::from_slice(&resolved.provider.render_request(&CallOptions::new(vec![
            Message::new(
                Role::User,
                vec![ContentBlock::Text {
                    text: "work until done".into(),
                }],
            ),
        ])))
        .unwrap();
    assert_eq!(
        body["reasoning"]["experimental"],
        json!({"persistent": {"deadline": "24h"}})
    );
    assert!(body["reasoning"].get("effort").is_none(), "{body}");
    assert!(body["tools"]
        .as_array()
        .unwrap()
        .contains(&json!({"type": "clock"})));
}

/// The mode is refused by name, before anything is frozen, when the catalog doesn't state the
/// fact as true for the served model, when the route can't carry it, when the send names an
/// effort too, or when the mode is one this build doesn't know.
#[test]
fn a_mode_the_model_or_route_cannot_run_is_refused_by_name() {
    use broca_protocol::reasoning_mode::{ReasoningMode, ReasoningModeProblem};
    let _held = crate::test_catalog_lock()
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    install(json!({
        "openai/gpt-unstated": persistent_row("@ai-sdk/openai", None),
        "openai/gpt-false": persistent_row("@ai-sdk/openai", Some(false)),
        "openai/gpt-test": persistent_row("@ai-sdk/openai", Some(true)),
        "anthropic/claude-test": persistent_row("@ai-sdk/anthropic", Some(true)),
    }));
    let quantum = ReasoningMode::Other("quantum".into());
    let unsupported = |mode: &ReasoningMode| ReasoningModeProblem::Unsupported(mode.clone());
    for (model, mode, variant, problem, says) in [
        (
            "openai/gpt-unstated",
            ReasoningMode::Persistent,
            None,
            unsupported(&ReasoningMode::Persistent),
            "does not state capability.persistent_reasoning",
        ),
        (
            "openai/gpt-false",
            ReasoningMode::Persistent,
            None,
            unsupported(&ReasoningMode::Persistent),
            "states capability.persistent_reasoning: false",
        ),
        (
            "anthropic/claude-test",
            ReasoningMode::Persistent,
            None,
            unsupported(&ReasoningMode::Persistent),
            "AnthropicMessages route",
        ),
        (
            "openai/gpt-test",
            ReasoningMode::Persistent,
            Some("high"),
            ReasoningModeProblem::WithEffort,
            "variant 'high'",
        ),
        // The effort comes first in the contract's order, even on a model without the mode.
        (
            "openai/gpt-unstated",
            ReasoningMode::Persistent,
            Some("high"),
            ReasoningModeProblem::WithEffort,
            "variant 'high'",
        ),
        (
            "openai/gpt-test",
            quantum.clone(),
            None,
            unsupported(&quantum),
            "\"quantum\" is not a mode",
        ),
    ] {
        let refused = refusal(resolve_mode(model, &mode, variant));
        assert_eq!(refused.class(), broca_protocol::ErrorClass::Permanent);
        assert_eq!(refused.model, model);
        assert_eq!(
            refused.kind,
            broca_core::run::ReasoningModeRefusalKind::Problem(problem),
            "{model}"
        );
        assert!(refused.reason.contains(says), "{model}: {}", refused.reason);
    }
}

/// A ChatGPT sign-in freezes the mode only with the texts its models endpoint served: a first
/// resolution without them checks the model and freezes nothing, and one with them freezes the
/// texts, the budget start and the `disabled` effort at the ChatGPT persistent renderer version.
#[test]
fn a_chatgpt_run_freezes_the_texts_it_is_given() {
    use broca_protocol::reasoning_mode::ReasoningMode;
    use broca_provider::persistent_reasoning as persistent;
    let _held = crate::test_catalog_lock()
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    install(json!({ "openai/gpt-test": persistent_row("@ai-sdk/openai", Some(true)) }));
    let chatgpt = persistent::ChatgptPersistent {
        instructions: "Keep working.".into(),
        turn_budget: persistent::TurnBudget {
            instructions: "Check the clock.".into(),
            deadline_template: "Finish by {{ deadline }}.".into(),
            budget_seconds: 86_400,
            refresh_interval_seconds: Some(43_200),
        },
        reminder_interval_seconds: 1,
        budget_start_ms: 1_000,
    };
    let resolve = |texts: Option<&persistent::ChatgptPersistent>| {
        resolve_chatgpt_pause_episode_with_client(
            "openai/gpt-test",
            None,
            &ResolveOptions {
                family_override: Some(WireFamilyId::OpenAiResponsesChatgpt),
                reasoning_mode: Some(ReasoningModeAdmission {
                    mode: &ReasoningMode::Persistent,
                    chatgpt: texts,
                }),
                ..Default::default()
            },
            broca_provider::build_provider_http_client(),
            EpisodeRenderConfig::default(),
        )
        .unwrap()
        .provider
        .render_config_blob()
    };
    let unread = resolve(None);
    assert!(unread.get("persistent_reasoning").is_none(), "{unread}");
    let frozen = resolve(Some(&chatgpt));
    assert_eq!(
        frozen["persistent_reasoning"],
        serde_json::to_value(persistent::PersistentReasoning::Chatgpt(chatgpt)).unwrap()
    );
    assert_eq!(frozen["reasoning_effort"], "disabled");
    assert_eq!(
        frozen["renderer_version"],
        persistent::CHATGPT_PERSISTENT_RENDERER_VERSION
    );
}

/// A variant beside the mode is the contract's first refusal (`invalid_params` on
/// `reasoning_mode`) on every resolution path, including an endpoint override with no catalog
/// row, where the variant could not be checked at all.
#[test]
fn a_variant_beside_the_mode_is_refused_first_on_an_endpoint_override() {
    use broca_protocol::reasoning_mode::{ReasoningMode, ReasoningModeProblem};
    let refused = refusal(crate::live::resolve_provider(
        "openai/not-in-the-catalog",
        Some("http://127.0.0.1:9/v1"),
        2048,
        &AuthMode::Secret("test-secret".to_string()),
        &ResolveOptions {
            variant: Some("no-such-level"),
            reasoning_mode: Some(ReasoningModeAdmission {
                mode: &ReasoningMode::Persistent,
                chatgpt: None,
            }),
            ..Default::default()
        },
    ));
    assert_eq!(
        refused.kind,
        broca_core::run::ReasoningModeRefusalKind::Problem(ReasoningModeProblem::WithEffort)
    );
}

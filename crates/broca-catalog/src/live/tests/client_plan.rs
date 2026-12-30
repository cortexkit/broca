//! Anthropic episode resolution: frozen thinking and `client`-mode refusal fallback plans.

use super::*;
use serde_json::{json, Value};

pub(super) const ADAPTIVE_ONLY_MODELS: [&str; 2] = ["claude-opus-5-6", "claude-sonnet-5-6"];
const EXPLICIT_EFFORTS: [&str; 5] = ["low", "medium", "high", "xhigh", "max"];

pub(super) fn with_thinking_catalog(default: Option<&str>, test: impl FnOnce()) {
    let _catalog = crate::test_catalog_lock()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let mut row = json!({
        "existence": "present",
        "capability.reasoning": true,
        "capability.reasoning_options": [{"type": "effort", "values": EXPLICIT_EFFORTS}],
        "wire.npm": {"value": "@ai-sdk/anthropic", "from": "fixture"},
        "wire.api": {"value": "https://provider.invalid/v1", "from": "fixture"}
    });
    if let Some(effort) = default {
        row["capability.reasoning_default"] = json!({"type": "effort", "value": effort});
    }
    let models: std::collections::BTreeMap<_, _> = ADAPTIVE_ONLY_MODELS
        .into_iter()
        .chain(["claude-opus-5", "claude-opus-4-5"])
        .flat_map(|wire_model| {
            let mut row = row.clone();
            row["capability.preserved_reasoning"] =
                json!(ADAPTIVE_ONLY_MODELS.contains(&wire_model));
            row["capability.adaptive_thinking"] = json!(wire_model != "claude-opus-4-5");
            let mut resold = row.clone();
            resold["model.canonical_id"] = json!(format!("anthropic/{wire_model}"));
            let facts = resold.as_object_mut().unwrap();
            facts.remove("capability.reasoning_default");
            facts.remove("capability.adaptive_thinking");
            [
                (format!("anthropic/{wire_model}"), row),
                (format!("claude-reseller/{wire_model}"), resold),
            ]
        })
        .collect();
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
    let catalog = crate::catalog().unwrap();
    for wire_model in ADAPTIVE_ONLY_MODELS {
        let (_, model) = catalog.model_for_serving("anthropic", wire_model).unwrap();
        assert_eq!(model.reasoning_default_effort.as_deref(), default);
    }
    test();
}

pub(super) fn resolve_thinking_episode(
    wire_model: &str,
    method: AuthMethod,
    variant: Option<&str>,
    recorded: Option<&FrozenRenderConfig>,
) -> Result<ProviderResolution, ResolutionError> {
    resolve_catalog_episode_with_client(
        &format!("anthropic/{wire_model}"),
        None,
        &AuthMode::Secret("test-secret".to_owned()),
        &ResolveOptions {
            auth_method: Some(method),
            claude_code_persona: Some(&test_persona()),
            variant,
            ..ResolveOptions::default()
        },
        broca_provider::build_provider_http_client(),
        EpisodeRenderConfig {
            recorded_config: recorded,
            ..EpisodeRenderConfig::default()
        },
    )
}

/// The fresh run and its resume of a sign-in episode that names no effort.
fn omitted_effort_body(model: &str) -> Value {
    let admitted = resolve_thinking_episode(model, AuthMethod::Oauth, None, None).unwrap();
    let bytes = admitted.provider.render_request(&anthropic_options());
    let blob = admitted.provider.render_config_blob();
    let recorded = serde_json::from_value(blob.clone()).unwrap();
    let resumed =
        resolve_thinking_episode(model, AuthMethod::Oauth, None, Some(&recorded)).unwrap();
    assert_eq!(resumed.provider.render_config_blob(), blob, "{model}");
    assert_eq!(
        resumed.provider.render_request(&anthropic_options()),
        bytes,
        "{model}"
    );
    let mut body: Value = serde_json::from_slice(&bytes).unwrap();
    body["variant"] = blob["variant"].clone();
    body
}

#[test]
fn claude_sign_in_without_an_effort_sends_the_catalog_default() {
    let thinking = json!({"type": "adaptive", "display": "summarized"});
    for default in ["medium", "high"] {
        with_thinking_catalog(Some(default), || {
            for model in ADAPTIVE_ONLY_MODELS.into_iter().chain(["claude-opus-5"]) {
                let body = omitted_effort_body(model);
                assert_eq!(body["thinking"], thinking, "{model}");
                assert_eq!(body["output_config"], json!({"effort": default}), "{model}");
                assert_eq!(
                    body["variant"],
                    json!({"name": default, "request": {
                        "kind": "anthropic", "thinking": thinking, "effort": default
                    }}),
                    "{model}"
                );
            }
        });
    }
}

/// Without a default in the catalog a run keeps the family's fixed budget, and so does a model
/// that takes no adaptive thinking: its effort variant would send no `thinking` at all.
#[test]
fn claude_sign_in_keeps_the_fixed_budget_without_a_usable_default() {
    let manual = json!({"type": "enabled", "budget_tokens": 1024});
    for (default, model) in [(None, "claude-opus-5"), (Some("high"), "claude-opus-4-5")] {
        with_thinking_catalog(default, || {
            let body = omitted_effort_body(model);
            assert_eq!(body["thinking"], manual, "{model}");
            assert!(body.get("output_config").is_none(), "{model}");
            assert!(body["variant"].is_null(), "{model}");
        });
    }
}

/// A reseller's row rarely states a default. Over Anthropic Messages the model is the maker's
/// own, so its maker's default counts.
#[test]
fn a_reseller_of_a_claude_model_reads_its_makers_default() {
    with_thinking_catalog(Some("medium"), || {
        let catalog = crate::catalog().unwrap();
        let default =
            |model, family| catalog.makers_claude_default_effort("claude-reseller", model, family);
        for model in ADAPTIVE_ONLY_MODELS {
            assert_eq!(
                default(model, WireFamilyId::AnthropicMessages),
                Some("medium")
            );
            assert_eq!(default(model, WireFamilyId::OpenAiChat), None);
        }
        assert_eq!(default("unknown", WireFamilyId::AnthropicMessages), None);
    });
}

#[test]
fn claude_56_explicit_effort_still_uses_only_catalog_variants() {
    with_thinking_catalog(Some("high"), || {
        for wire_model in ADAPTIVE_ONLY_MODELS {
            for effort in EXPLICIT_EFFORTS {
                let resolved =
                    resolve_thinking_episode(wire_model, AuthMethod::Oauth, Some(effort), None)
                        .unwrap();
                let bytes = resolved.provider.render_request(&anthropic_options());
                let body: Value = serde_json::from_slice(&bytes).unwrap();
                assert_eq!(
                    body["thinking"],
                    json!({"type": "adaptive", "display": "summarized"}),
                    "{wire_model}/{effort}"
                );
                assert_eq!(
                    body["output_config"],
                    json!({"effort": effort}),
                    "{wire_model}"
                );
            }
            assert!(matches!(
                resolve_thinking_episode(wire_model, AuthMethod::Oauth, Some("adaptive"), None),
                Err(ResolutionError::VariantUnsupported(_))
            ));
        }
    });
}

#[test]
fn claude_56_api_key_omitted_effort_still_sends_no_thinking() {
    with_thinking_catalog(Some("high"), || {
        for wire_model in ADAPTIVE_ONLY_MODELS {
            let resolved =
                resolve_thinking_episode(wire_model, AuthMethod::ApiKey, None, None).unwrap();
            let bytes = resolved.provider.render_request(&anthropic_options());
            let body: Value = serde_json::from_slice(&bytes).unwrap();
            assert!(body.get("thinking").is_none(), "{wire_model}");
            assert!(body.get("output_config").is_none(), "{wire_model}");
            assert!(
                resolved
                    .provider
                    .render_config_blob()
                    .get("variant")
                    .is_none(),
                "{wire_model}"
            );
        }
    });
}

#[test]
fn claude_56_recorded_manual_thinking_resumes_with_the_same_bytes() {
    use broca_provider::families::{anthropic_frozen_config, AnthropicMessages};

    with_thinking_catalog(Some("high"), || {
        for wire_model in ADAPTIVE_ONLY_MODELS {
            let mut legacy = anthropic_frozen_config(wire_model);
            legacy.claude_code_persona = Some(test_persona());
            let opts = anthropic_options();
            let legacy_bytes = AnthropicMessages.render(&legacy, &opts);
            let body: Value = serde_json::from_slice(&legacy_bytes).unwrap();
            assert_eq!(
                body["thinking"],
                json!({"type": "enabled", "budget_tokens": 1024}),
                "{wire_model}"
            );
            assert!(body.get("output_config").is_none(), "{wire_model}");
            let blob = serde_json::to_value(&legacy).unwrap();
            assert!(blob.get("variant").is_none(), "{wire_model}");
            let recorded = serde_json::from_value(blob.clone()).unwrap();
            let resumed =
                resolve_thinking_episode(wire_model, AuthMethod::Oauth, None, Some(&recorded))
                    .unwrap();
            assert_eq!(resumed.provider.render_config_blob(), blob, "{wire_model}");
            assert_eq!(
                resumed.provider.render_request(&opts),
                legacy_bytes,
                "{wire_model}"
            );
        }
    });
}

/// A fresh episode resolved as [`resolve_with_refusal_fallback`] does, asking for a
/// `client`-mode plan when `client` is set.
fn resolve_client_mode(
    model: &str,
    method: AuthMethod,
    client: bool,
) -> (FrozenRenderConfig, Vec<u8>) {
    let _catalog = seed_catalog_for_resolution();
    let persona = test_persona();
    let resolved = resolve_catalog_episode_with_client(
        model,
        None,
        &AuthMode::Secret("test-secret".to_string()),
        &ResolveOptions {
            auth_method: Some(method),
            claude_code_persona: Some(&persona),
            prompt_cache_key: Some("scope"),
            refusal_fallback_client: client,
            ..ResolveOptions::default()
        },
        broca_provider::build_provider_http_client(),
        EpisodeRenderConfig::default(),
    )
    .unwrap_or_else(|error| panic!("resolve {model}: {error}"));
    let frozen = serde_json::from_value(resolved.provider.render_config_blob())
        .expect("resolved provider exposes its frozen config");
    (
        frozen,
        resolved.provider.render_request(&anthropic_options()),
    )
}

/// A `client`-mode episode of a table model freezes each target its table entry names, in
/// the table's order per category, and its request body stays the one it would send
/// without the plan.
#[test]
fn a_client_mode_table_episode_freezes_its_targets_in_table_order() {
    let (plain, plain_bytes) =
        resolve_client_mode("anthropic/claude-opus-5", AuthMethod::Oauth, false);
    let (client, client_bytes) =
        resolve_client_mode("anthropic/claude-opus-5", AuthMethod::Oauth, true);
    assert_eq!(
        client.refusal_fallback_mode,
        Some(broca_core::refusal_fallback::RefusalFallbackMode::Client)
    );
    let plan = client.refusal_fallback_plan.as_deref().expect("a plan");
    for category in ["bio", "cyber"] {
        assert_eq!(
            plan.targets_for(Some(category)),
            ["claude-opus-4-8".to_owned()],
            "{category}"
        );
    }
    assert!(plan.targets_for(Some("other")).is_empty());
    assert!(plan.targets_for(None).is_empty());
    assert_eq!(plan.targets.len(), 1);
    let target = plan
        .target("claude-opus-4-8")
        .expect("the target is frozen");
    assert_eq!(target.frozen.wire_model_id, "claude-opus-4-8");
    assert_eq!(
        target.frozen.claude_code_persona,
        client.claude_code_persona
    );
    assert!(target.frozen.refusal_fallback_plan.is_none());
    assert!(client.refusal_fallback.is_none());
    assert!(!client.server_side_fallback);
    assert_eq!(client_bytes, plain_bytes, "the plan never reaches the body");
    let mut stripped = client.clone();
    stripped.refusal_fallback_mode = None;
    stripped.refusal_fallback_plan = None;
    assert_eq!(stripped, plain);
}

#[test]
fn a_client_mode_episode_keeps_its_plan_and_beta_after_a_grammar_memo_hit() {
    use broca_protocol::structured_output::{SchemaDelivery, StructuredOutput, GRAMMAR_TOO_LARGE};
    use serde_json::json;

    let _catalog = crate::test_catalog_lock()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let row = json!({"tool_call": true, "structured_output": true, "reasoning": true});
    let catalog = crate::Catalog::from_json_str(
        &json!({"anthropic": {
            "npm": "@ai-sdk/anthropic",
            "api": "https://api.anthropic.com/v1",
            "models": {"claude-opus-5-5": row, "claude-opus-5": row, "claude-opus-4-8": row}
        }})
        .to_string(),
        "{}",
    )
    .unwrap();
    let cache = Arc::new(crate::CatalogCache::empty());
    cache.install_parsed_for_test(&catalog, 0, crate::CatalogSource::Fusiform);
    crate::install_global_catalog_cache(cache);

    let persona = test_persona();
    let output: StructuredOutput = serde_json::from_value(json!({
        "mode": "submit_tool",
        "schema": {
            "type": "object",
            "properties": {"client_fallback_answer": {"type": "string"}},
            "required": ["client_fallback_answer"],
            "additionalProperties": false
        }
    }))
    .unwrap();
    let resolve = || -> FrozenRenderConfig {
        let resolved = resolve_catalog_episode_with_client(
            "anthropic/claude-opus-5-5",
            None,
            &AuthMode::Secret("test-secret".into()),
            &ResolveOptions {
                auth_method: Some(AuthMethod::Oauth),
                claude_code_persona: Some(&persona),
                refusal_fallback_client: true,
                structured_output: Some(&output),
                ..ResolveOptions::default()
            },
            broca_provider::build_provider_http_client(),
            EpisodeRenderConfig::default(),
        )
        .unwrap();
        serde_json::from_value(resolved.provider.render_config_blob()).unwrap()
    };

    let strict = resolve();
    let schema = strict.structured_output.as_ref().unwrap();
    assert_eq!(schema.delivery, SchemaDelivery::Strict);
    let strict_plan = strict.refusal_fallback_plan.as_ref().unwrap();
    assert_eq!(strict_plan.targets.len(), 2);
    broca_provider::structured_output::remember_grammar_refusal(
        &strict.wire_model_id,
        &schema.schema_jcs,
    );

    let downgraded = resolve();
    let schema = downgraded.structured_output.as_ref().unwrap();
    assert_eq!(schema.delivery, SchemaDelivery::Unconstrained);
    assert_eq!(schema.reason.as_deref(), Some(GRAMMAR_TOO_LARGE));
    let plan = downgraded
        .refusal_fallback_plan
        .as_ref()
        .expect("a memo hit must not drop the client fallback plan");
    assert_eq!(plan.routes, strict_plan.routes);
    for target in &plan.targets {
        assert_eq!(target.frozen.structured_output.as_ref(), Some(schema));
    }
    let request = anthropic_endpoint(AuthMethod::Oauth, &downgraded);
    assert!(header(&request, "anthropic-beta").is_some_and(|betas| {
        betas
            .split(',')
            .any(|beta| beta.trim() == "server-side-fallback-2026-07-01")
    }));
}

/// A model with no table entry, or an API-key episode, freezes no plan whatever the mode,
/// so its config and request are the ones it has with the fallback switched off.
#[test]
fn a_client_mode_episode_outside_the_table_freezes_nothing() {
    for (model, method) in [
        ("anthropic/claude-opus-4-8", AuthMethod::Oauth),
        ("anthropic/claude-opus-4-5", AuthMethod::Oauth),
        ("anthropic/claude-opus-5", AuthMethod::ApiKey),
    ] {
        let (off, off_bytes) = resolve_client_mode(model, method, false);
        let (on, on_bytes) = resolve_client_mode(model, method, true);
        assert!(on.refusal_fallback_plan.is_none(), "{model}");
        assert_eq!(
            serde_json::to_vec(&on).unwrap(),
            serde_json::to_vec(&off).unwrap(),
            "{model}"
        );
        assert_eq!(on_bytes, off_bytes, "{model}");
    }
}

/// A `client`-mode table episode without a Claude Code persona freezes no plan: its requests
/// couldn't name the fallback beta, so it renders as it would with the fallback off.
#[test]
fn a_client_mode_episode_without_a_persona_freezes_nothing() {
    let _catalog = seed_catalog_for_resolution();
    let resolve = |client| {
        let resolved = resolve_catalog_episode_with_client(
            "anthropic/claude-opus-5",
            None,
            &AuthMode::Secret("test-secret".to_string()),
            &ResolveOptions {
                auth_method: Some(AuthMethod::Oauth),
                prompt_cache_key: Some("scope"),
                refusal_fallback_client: client,
                ..ResolveOptions::default()
            },
            broca_provider::build_provider_http_client(),
            EpisodeRenderConfig::default(),
        )
        .expect("the episode resolves");
        let frozen: FrozenRenderConfig =
            serde_json::from_value(resolved.provider.render_config_blob()).unwrap();
        (
            frozen,
            resolved.provider.render_request(&anthropic_options()),
        )
    };
    let (off, off_bytes) = resolve(false);
    let (on, on_bytes) = resolve(true);
    assert!(on.claude_code_persona.is_none());
    assert!(on.refusal_fallback_plan.is_none());
    assert_eq!(on.refusal_fallback_mode, None);
    assert_eq!(on, off);
    assert_eq!(on_bytes, off_bytes);
}

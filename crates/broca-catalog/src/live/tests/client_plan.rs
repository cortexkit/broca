//! Admission of a `client`-mode episode's refusal fallback plan.

use super::*;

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

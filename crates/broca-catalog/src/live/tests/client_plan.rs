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

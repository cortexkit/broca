//! Where Moonshot's one-hour prompt-cache policy may freeze.

use super::*;

/// Moonshot's one-hour cache policy freezes only on Moonshot's paid API. A session that
/// changes model and keeps its last run's policy, as a message sent into a running turn does
/// when it names no cache policy, freezes no policy on the other route, the Kimi coding plan
/// included, and its request is the one it sends without a policy. A resumed run keeps exactly what it froze.
#[test]
fn a_kimi_hour_policy_freezes_only_on_the_paid_api() {
    use broca_provider::wire::MOONSHOT_HOUR_RETENTION;
    let _catalog = seed_catalog_for_resolution();
    let resolve = |model: &str,
                   base_url: Option<&str>,
                   policy: Option<CachePolicy>,
                   recorded: Option<&FrozenRenderConfig>| {
        let options = ResolveOptions {
            cache_policy: policy,
            ..Default::default()
        };
        match base_url {
            Some(_) => resolve_provider(model, base_url, 2_048, &AuthMode::None, &options),
            None => resolve_catalog_episode_with_client(
                model,
                Some(2_048),
                &AuthMode::None,
                &options,
                broca_provider::build_provider_http_client(),
                EpisodeRenderConfig {
                    recorded_config: recorded,
                    ..Default::default()
                },
            ),
        }
        .unwrap_or_else(|error| panic!("{model} resolves: {error}"))
        .provider
    };
    let hour = CachePolicy {
        version: 1,
        class: CacheClass::Hints {
            cache_key: "session-cache-key".into(),
            retention: Some(MOONSHOT_HOUR_RETENTION.into()),
        },
    };
    let opts = broca_protocol::CallOptions::new(vec![]);
    let body = |provider: &dyn broca_core::provider::Provider| -> serde_json::Value {
        serde_json::from_slice(&provider.render_request(&opts)).unwrap()
    };

    for (model, base_url) in [
        ("moonshotai/kimi-k3", None),
        ("moonshotai-cn/kimi-k3", None),
        ("kimi-k3", Some("https://api.moonshot.ai/v1")),
    ] {
        let provider = resolve(model, base_url, Some(hour.clone()), None);
        assert_eq!(
            provider.render_config_blob()["cache"],
            serde_json::to_value(&hour).unwrap(),
            "{model}"
        );
        assert_eq!(
            body(provider.as_ref())["prompt_cache_options"],
            serde_json::json!({"mode": "implicit", "ttl": "1h"})
        );
    }
    for (model, base_url) in [
        ("kimi-code-plan-global/k3", None),
        ("kimi-code-plan-cn/k3", None),
        ("k3", Some("https://api.kimi.ai/coding/v1")),
        ("302ai/kimi-k3", None),
        ("openai/gpt-4.1", None),
        ("some-model", Some("https://llm.example.test/v1")),
    ] {
        let provider = resolve(model, base_url, Some(hour.clone()), None);
        assert!(
            provider.render_config_blob().get("cache").is_none(),
            "{model}"
        );
        let without = resolve(model, base_url, None, None);
        assert_eq!(
            provider.render_request(&opts),
            without.render_request(&opts)
        );
    }

    let kimi = resolve("moonshotai/kimi-k3", None, Some(hour.clone()), None);
    let recorded: FrozenRenderConfig =
        serde_json::from_value(kimi.render_config_blob()).expect("the blob decodes");
    let resumed = resolve("moonshotai/kimi-k3", None, None, Some(&recorded));
    assert_eq!(resumed.render_config_blob(), kimi.render_config_blob());
    assert_eq!(resumed.render_request(&opts), kimi.render_request(&opts));
    let mut unflagged = recorded;
    unflagged.moonshot_schema_types = false;
    let resumed = resolve("moonshotai/kimi-k3", None, None, Some(&unflagged));
    assert_eq!(
        resumed.render_config_blob()["cache"],
        serde_json::to_value(&hour).unwrap(),
        "a resume never drops a recorded policy"
    );
}

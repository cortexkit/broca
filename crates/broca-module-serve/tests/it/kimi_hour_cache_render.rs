//! A Kimi chat's cache policy from admission to request bytes: `long` asks Moonshot's paid API for
//! its one-hour cache, and `short` or no lifetime leaves the request as it was. The coding plan
//! ignores a requested lifetime, so there every request stays as it was. The steps are the executor's for a fresh episode: read the route from the
//! catalog, resolve the policy, freeze the render config, render.

use broca_catalog::live::{
    resolve_catalog_episode_with_client, AuthMode, EpisodeRenderConfig, ResolveOptions,
};
use broca_module_serve::{cache_routing::cache_key, resolve_cache_policy, CacheTtlTable};
use broca_protocol::{BindIdentity, CallOptions, ContentBlock, Message, Role};
use broca_provider::wire::FrozenRenderConfig;
use cortexkit_role_llm_runner::cache::{Cache, Ttl};
use serde_json::{json, Value};

fn session() -> BindIdentity {
    BindIdentity::new("/tmp/project", "runner", "kimi-session")
}

/// The config an episode on `model` freezes for `ttl`, or resumes when `recorded` is given, and
/// its rendered request.
fn episode(
    model: &str,
    ttl: Option<Ttl>,
    recorded: Option<&FrozenRenderConfig>,
) -> (Value, Vec<u8>) {
    let (provider, model_id) = model.split_once('/').unwrap();
    let catalog = broca_catalog::catalog().unwrap();
    let cache = ttl.map(|ttl| {
        let mut cache = Cache::default();
        cache.ttl = Some(ttl);
        cache
    });
    let options = ResolveOptions {
        cache_policy: resolve_cache_policy(
            catalog.wire_family(provider, model_id).unwrap(),
            provider,
            catalog.is_moonshot_paid_api(provider, model_id),
            cache.as_ref(),
            &CacheTtlTable::shipped_defaults(),
            &session(),
        ),
        ..Default::default()
    };
    let resolved = resolve_catalog_episode_with_client(
        model,
        None,
        &AuthMode::Secret("test-key".into()),
        &options,
        broca_provider::build_provider_http_client(),
        EpisodeRenderConfig {
            recorded_config: recorded,
            ..Default::default()
        },
    )
    .unwrap_or_else(|error| panic!("{model} resolves: {error}"));
    let prompt = vec![Message::new(
        Role::User,
        vec![ContentBlock::Text {
            text: "Hello".into(),
        }],
    )];
    (
        resolved.provider.render_config_blob(),
        resolved.provider.render_request(&CallOptions::new(prompt)),
    )
}

#[test]
fn a_kimi_chat_gets_one_hour_only_for_long_on_the_paid_api_and_resumes_with_its_bytes() {
    crate::common::install_snapshot();
    for model in ["moonshotai/kimi-k3", "moonshotai-cn/kimi-k3"] {
        let (_, default) = episode(model, None, None);
        for ttl in [Ttl::Short, Ttl::None] {
            assert_eq!(episode(model, Some(ttl), None).1, default, "{model}");
        }
        let (blob, long) = episode(model, Some(Ttl::Long), None);
        // Without its two cache members the request equals the one that names no lifetime.
        let mut body: Value = serde_json::from_slice(&long).unwrap();
        let members = body.as_object_mut().unwrap();
        assert_eq!(
            members.remove("prompt_cache_options"),
            Some(json!({"mode": "implicit", "ttl": "1h"})),
            "{model}"
        );
        assert_eq!(
            members.remove("prompt_cache_key"),
            Some(json!(cache_key(&session())))
        );
        assert_eq!(serde_json::to_vec(&body).unwrap(), default);
        // The resumed run asks nothing itself: the recorded config decides.
        let recorded: FrozenRenderConfig = serde_json::from_value(blob.clone()).unwrap();
        assert_eq!(episode(model, None, Some(&recorded)), (blob, long));
    }
    // The coding plan, and a provider that resells Kimi, keep their request and their config.
    for model in [
        "kimi-code-plan-global/k3",
        "kimi-code-plan-cn/k3",
        "302ai/kimi-k3",
    ] {
        let default = episode(model, None, None);
        for ttl in [Ttl::Long, Ttl::Short, Ttl::None] {
            assert_eq!(episode(model, Some(ttl), None), default, "{model}");
        }
    }
}

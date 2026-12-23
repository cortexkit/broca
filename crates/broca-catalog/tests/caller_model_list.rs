//! A caller that already read a model list passes it on, and everything a fresh episode takes from
//! a list then comes from that one, with its trust id, whichever way the episode is resolved.

use std::collections::BTreeMap;
use std::sync::Arc;

use broca_catalog::live::{
    resolve_catalog_episode_at_base_url, resolve_catalog_episode_with_client, AuthMethod, AuthMode,
    EpisodeRenderConfig, ResolveOptions, WireFamilyId,
};
use broca_catalog::{CatalogCache, CatalogSource, FusiformCatalogResponse};
use serde_json::json;

/// A token whose payload names a ChatGPT account, which the ChatGPT wire requires.
const CHATGPT_TOKEN: &str =
    "eyJhbGciOiJub25lIn0.eyJjaGF0Z3B0X2FjY291bnRfaWQiOiAiYWNjdC10ZXN0In0.sig";

fn list(trust_id: &str, model: &str) -> Arc<CatalogCache> {
    let facts = json!({
        "existence": "present",
        "wire.npm": {"value": "@ai-sdk/openai", "from": "provider"},
        "wire.api": {"value": "https://api.openai.com/v1", "from": "provider"},
        "limit.context": 200_000,
        "limit.output": 32_000,
        "capability.tool_call": true,
    });
    let cache = Arc::new(CatalogCache::empty());
    cache
        .install_for_test(
            FusiformCatalogResponse {
                trust_id: Some(trust_id.into()),
                source: "models.dev".into(),
                resolved_at_ms: 1,
                catalog_version: 1,
                models: BTreeMap::from([(
                    model.into(),
                    serde_json::from_value(facts).expect("model facts"),
                )]),
                withheld: Vec::new(),
                uncertain: Vec::new(),
                wire_corrections: Vec::new(),
            },
            CatalogSource::Fusiform,
        )
        .unwrap();
    cache
}

/// The process has moved on to a list without the model. An endpoint of the operator's own and a
/// sign-in that changes the wire still find the model in the caller's list and name that list. An
/// endpoint serving a model no list knows was judged by none, so it names none.
#[test]
fn an_episode_names_the_list_its_caller_passed_however_it_is_resolved() {
    broca_catalog::install_global_catalog_cache(list("list-b", "openai/another"));
    let own = list("list-a", "openai/listed").snapshot().unwrap();
    let endpoint = Some("https://models.example.test/v1");
    let cases = [
        ("the catalog's endpoint", "openai/listed", None, None, true),
        (
            "an operator's endpoint",
            "openai/listed",
            endpoint,
            None,
            true,
        ),
        (
            "a sign-in's own wire",
            "openai/listed",
            None,
            Some(WireFamilyId::OpenAiResponsesChatgpt),
            true,
        ),
        ("an unlisted model", "local/unlisted", endpoint, None, false),
    ];
    for (case, model, base_url, family_override, listed) in cases {
        let opts = ResolveOptions {
            catalog: Some(&own),
            auth_method: Some(if family_override.is_some() {
                AuthMethod::Chatgpt
            } else {
                AuthMethod::ApiKey
            }),
            family_override,
            ..Default::default()
        };
        let auth = AuthMode::Bearer(CHATGPT_TOKEN.into());
        let client = broca_provider::build_provider_http_client();
        let render = EpisodeRenderConfig::default();
        let resolved = match base_url {
            Some(url) => {
                resolve_catalog_episode_at_base_url(model, url, None, &auth, &opts, client, render)
            }
            None => resolve_catalog_episode_with_client(model, None, &auth, &opts, client, render),
        }
        .unwrap_or_else(|error| panic!("{case}: {error}"));
        assert_eq!(
            resolved.trust_id.as_deref(),
            listed.then_some("list-a"),
            "{case}"
        );
        assert_eq!(resolved.context_limit, listed.then_some(200_000), "{case}");
    }
}

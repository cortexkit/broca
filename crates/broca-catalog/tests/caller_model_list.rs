//! A caller that already read a model list passes it on, and everything a fresh episode takes from
//! a list then comes from that one, with its trust id, whichever way the episode is resolved.

use std::collections::BTreeMap;
use std::sync::Arc;

use broca_catalog::live::{
    apply_approved_service_tier, resolve_catalog_episode_at_base_url,
    resolve_catalog_episode_for_tier, resolve_catalog_episode_with_client, AuthMethod, AuthMode,
    EpisodeRenderConfig, FrozenRenderConfig, ResolveOptions, TierAdmission, WireFamilyId,
};
use broca_catalog::{CatalogCache, CatalogSource, FusiformCatalogResponse};
use broca_provider::service_tier::levels::TierRoute;
use serde_json::{json, Value};

/// A token whose payload names a ChatGPT account, which the ChatGPT wire requires.
const CHATGPT_TOKEN: &str =
    "eyJhbGciOiJub25lIn0.eyJjaGF0Z3B0X2FjY291bnRfaWQiOiAiYWNjdC10ZXN0In0.sig";

fn list(trust_id: &str, model: &str) -> Arc<CatalogCache> {
    list_with(trust_id, model, json!({}))
}

/// [`list`] whose model row also has `extra`.
fn list_with(trust_id: &str, model: &str, extra: Value) -> Arc<CatalogCache> {
    let mut facts = json!({
        "existence": "present",
        "wire.npm": {"value": "@ai-sdk/openai", "from": "provider"},
        "wire.api": {"value": "https://api.openai.com/v1", "from": "provider"},
        "limit.context": 200_000,
        "limit.output": 32_000,
        "capability.tool_call": true,
    });
    let row = facts.as_object_mut().unwrap();
    row.extend(extra.as_object().unwrap().clone());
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
/// endpoint serving a model that no list knows takes no setting from the list, but names it, too:
/// its run was admitted under that list and ends with it.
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
        assert_eq!(resolved.trust_id.as_deref(), Some("list-a"), "{case}");
        assert_eq!(resolved.context_limit, listed.then_some(200_000), "{case}");
    }
}

/// Prices of a mode, for a row of [`list_with`].
fn priced(modes: &[&str]) -> Value {
    let price = json!({"currency": "USD", "exponent": 9, "state": "priced", "units": 1_000});
    let mut row = json!({"rate.input": price, "rate.output": price});
    for mode in modes {
        row[format!("rate.input.mode.{mode}")] = price.clone();
        row[format!("rate.output.mode.{mode}")] = price.clone();
    }
    row
}

/// A service level served as a model of its own takes that model's id from the caller's list, at
/// the provider's endpoint and at an operator's, although the process's list knows another id.
#[test]
fn a_service_level_takes_its_model_id_from_the_callers_list() {
    let spot = |trust_id: &str, id: &str| {
        let mut row = priced(&["spot"]);
        row["wire.npm"] = json!({"value": "@ai-sdk/openai-compatible", "from": "provider"});
        row["route.mode_wire_ids"] = json!({"spot": id});
        list_with(trust_id, "fireworks-ai/listed", row)
    };
    let own = spot("list-a", "spot-a").snapshot().unwrap();
    for process in [
        spot("list-b", "spot-b"),
        list("list-b", "fireworks-ai/other"),
    ] {
        broca_catalog::install_global_catalog_cache(process);
        for base_url in [None, Some("https://models.example.test/v1")] {
            let resolved = resolve_catalog_episode_for_tier(
                "fireworks-ai/listed",
                None,
                &AuthMode::Bearer("synthetic-key".into()),
                &ResolveOptions {
                    catalog: Some(&own),
                    auth_method: Some(AuthMethod::ApiKey),
                    queued_service_tier: Some("spot"),
                    ..Default::default()
                },
                broca_provider::build_provider_http_client(),
                EpisodeRenderConfig::default(),
                TierAdmission {
                    route: TierRoute::new("fireworks-ai", None, WireFamilyId::OpenAiChat, true),
                    approved: None,
                    chatgpt_pause_only: false,
                    base_url,
                },
            )
            .unwrap_or_else(|error| panic!("{base_url:?}: {error}"));
            let frozen = resolved.provider.render_config_blob();
            assert_eq!(frozen["wire_model_id"], "spot-a", "{base_url:?}");
            assert_eq!(resolved.trust_id.as_deref(), Some("list-a"), "{base_url:?}");
        }
    }
}

/// Routing approves Fast for a run and its fallback that froze Ultrafast. Whether Fast can be sent
/// is read from the list the caller passed, for both. With none, or with one that doesn't price
/// Fast, nothing changes, although the process's list prices it. A render recorded before levels
/// were stored follows the same rule.
#[test]
fn an_approved_level_is_read_only_from_the_callers_list() {
    use broca_protocol::LogicalServiceTier::Ultrafast;
    let model = "openai/listed";
    broca_catalog::install_global_catalog_cache(list_with("list-b", model, priced(&["fast"])));
    let own = list_with("list-a", model, priced(&["fast"]))
        .snapshot()
        .unwrap();
    let unpriced = list_with("list-a", model, priced(&[])).snapshot().unwrap();
    let family = WireFamilyId::OpenAiResponses;
    let route = TierRoute::new("openai-platform", None, family, true);
    for recorded in [true, false] {
        let mut frozen = broca_provider::families::frozen_config_for_family(family, "listed");
        frozen.service_tier = Some("ultrafast".into());
        if recorded {
            frozen.service_tier_requested = Some(Ultrafast);
            frozen.service_tier_applied = Some(Ultrafast);
        }
        frozen.refusal_fallback = Some(Box::new(broca_provider::wire::RefusalFallbackConfig {
            model: broca_protocol::ModelHandle::new("openai", "listed"),
            context_limit: None,
            frozen: frozen.clone(),
        }));
        let before = serde_json::to_value(&frozen).unwrap();
        let approve = |list, frozen: &mut FrozenRenderConfig| {
            apply_approved_service_tier(list, frozen, "fast", None, route, "openai", "listed")
        };
        for list in [None, Some(&unpriced)] {
            assert!(approve(list, &mut frozen).is_err(), "recorded {recorded}");
            assert_eq!(serde_json::to_value(&frozen).unwrap(), before);
        }
        assert_eq!(approve(Some(&own), &mut frozen), Ok(true));
        assert_eq!(frozen.service_tier.as_deref(), Some("priority"));
        let fallback = &frozen
            .refusal_fallback
            .as_ref()
            .expect("the fallback stays")
            .frozen;
        assert_eq!(fallback.service_tier.as_deref(), Some("priority"));
    }
}

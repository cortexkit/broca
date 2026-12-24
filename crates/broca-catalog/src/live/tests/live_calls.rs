//! Models that only hold live calls: a chat with one is refused, and its row leaves the
//! provider's other models as they are.

use super::*;
use serde_json::{json, Value};

const REFUSAL: &str = "is a model for live calls (model.type \"realtime\"), not a chat model; \
                       session.send serves only chat models";

fn response(version: i64, rows: &[(&str, Value)]) -> crate::FusiformCatalogResponse {
    let models: serde_json::Map<String, Value> = rows
        .iter()
        .map(|(id, row)| ((*id).to_owned(), row.clone()))
        .collect();
    serde_json::from_value(json!({
        "source": "test", "resolved_at_ms": version, "catalog_version": version, "models": models,
    }))
    .expect("test response")
}

fn snapshot(rows: &[(&str, Value)]) -> crate::CatalogSnapshot {
    let cache = crate::CatalogCache::empty();
    cache
        .install_for_test(response(1, rows), crate::CatalogSource::Fusiform)
        .expect("installs");
    cache.snapshot().expect("installed")
}

fn chat_row(npm: &str, api: &str) -> Value {
    json!({
        "existence": "present",
        "capability.reasoning": false,
        "wire.npm": {"value": npm, "from": "test"},
        "wire.api": {"value": api, "from": "test"},
    })
}

/// A chat row that names no route, so it's served in its provider's own format, if there is one.
fn routeless_row() -> Value {
    json!({"existence": "present", "capability.reasoning": false})
}

fn live_row(family: Option<&str>) -> Value {
    let mut row = json!({
        "existence": "present",
        "model.type": "realtime",
        "wire.api": {"value": "https://live.example/v1", "from": "test"},
    });
    if let Some(family) = family {
        row["wire.family"] = json!(family);
    }
    row
}

#[test]
fn a_chat_with_a_model_for_live_calls_is_refused_with_and_without_a_wire_family() {
    assert!(crate::FUSIFORM_FACT_PREFIXES.contains(&"model.type"));
    for family in [Some("openai.responses"), None] {
        let catalog = snapshot(&[
            ("google/gemini-live-1", live_row(family)),
            ("openai/gpt-live-1.2", live_row(family)),
        ]);
        for (model, auth_method, family_override) in [
            ("openai/gpt-live-1.2", AuthMethod::ApiKey, None),
            (
                "openai/gpt-live-1.2",
                AuthMethod::Chatgpt,
                Some(WireFamilyId::OpenAiResponsesChatgpt),
            ),
            ("google/gemini-live-1", AuthMethod::ApiKey, None),
            (
                "google/gemini-live-1",
                AuthMethod::Antigravity,
                Some(WireFamilyId::GoogleCodeAssist),
            ),
        ] {
            let refused = resolve_provider(
                model,
                None,
                2_048,
                &AuthMode::Bearer("test-key".into()),
                &ResolveOptions {
                    catalog: Some(&catalog),
                    auth_method: Some(auth_method),
                    family_override,
                    ..Default::default()
                },
            )
            .err()
            .unwrap_or_else(|| panic!("{model} resolved for a chat"));
            assert_eq!(
                refused.to_string(),
                format!("catalog model '{model}' {REFUSAL}")
            );
            assert_eq!(
                broca_core::RunError::from(refused).admission_error_class(),
                broca_protocol::ErrorClass::Permanent
            );
        }
    }
}

/// Only the exact text `realtime` counts. With any other value the row is read as if the fact
/// were absent.
#[test]
fn any_other_model_type_changes_nothing() {
    let read = |value: Option<Value>| {
        let mut row = chat_row("@ai-sdk/openai", "https://api.openai.com/v1");
        if let Some(value) = &value {
            row["model.type"] = value.clone();
        }
        let catalog = snapshot(&[("openai/gpt-example", row)]);
        refuse_non_chat_model(&catalog, "openai", "gpt-example")
            .unwrap_or_else(|error| panic!("{value:?}: {error}"));
        (
            catalog.model_for_serving("openai", "gpt-example"),
            catalog.catalog_route("openai", "gpt-example"),
        )
    };
    let absent = read(None);
    assert!(absent.0.is_some());
    for value in [
        Value::Null,
        json!("text"),
        json!("Realtime"),
        json!("realtime-audio"),
        json!(true),
        json!(["realtime"]),
    ] {
        assert_eq!(read(Some(value.clone())), absent, "{value}");
    }
}

/// Chat models of three providers, some of which name no route and so depend on the format that
/// another row chose for their provider.
fn chat_models() -> [(&'static str, Value); 5] {
    [
        // Broca knows a format for OpenAI without the catalog, but its rows name another one.
        (
            "openai/gpt-example",
            chat_row("@ai-sdk/openai", "https://api.openai.com/v1"),
        ),
        ("openai/gpt-routeless", routeless_row()),
        // Broca knows this provider only by its rows.
        (
            "reseller/chat",
            chat_row("@ai-sdk/anthropic", "https://reseller.example/v1"),
        ),
        ("reseller/routeless", routeless_row()),
        // No chat row of this provider names a route, so none of them can be served.
        ("unrouted/chat", routeless_row()),
    ]
}

/// How `catalog` serves each of [`chat_models`].
fn served(catalog: &crate::CatalogSnapshot) -> Vec<impl PartialEq + std::fmt::Debug> {
    chat_models()
        .map(|(id, _)| {
            let (provider, model) = id.split_once('/').unwrap();
            (
                id,
                catalog.model_for_serving(provider, model),
                catalog.catalog_route(provider, model),
            )
        })
        .into()
}

/// A row that names no route takes its provider's format, and a provider's first usable row
/// chooses that format. The row of a live-call model never does, wherever it stands in the list.
#[test]
fn a_live_call_row_leaves_the_rest_of_its_provider_as_it_is() {
    let others = chat_models();
    let plain = snapshot(&others);
    assert_eq!(
        others.each_ref().map(|(id, _)| {
            let (provider, model) = id.split_once('/').unwrap();
            plain.model_for_serving(provider, model).is_some()
        }),
        [true, true, true, true, false]
    );
    let without = served(&plain);
    for live_model in ["a-live", "zz-live"] {
        for family in [Some("google.generate_content"), None] {
            let ids = ["openai", "reseller", "unrouted"]
                .map(|provider| format!("{provider}/{live_model}"));
            let mut rows = others.to_vec();
            rows.extend(ids.iter().map(|id| (id.as_str(), live_row(family))));
            let catalog = snapshot(&rows);
            assert_eq!(served(&catalog), without, "{live_model} {family:?}");
            for id in &ids {
                let (provider, model) = id.split_once('/').unwrap();
                assert!(catalog.is_live_call_model(provider, model), "{id}");
            }
        }
    }
}

/// When a row of a new list can't be read, the model that the list before it had is kept, and it
/// stays what it was there: a live-call model still chooses nothing for its provider, and a chat
/// model still does, whatever the unreadable row says about `model.type`.
#[test]
fn a_kept_row_counts_as_a_live_call_as_it_did_before() {
    let unreadable = json!({"existence": "present", "model.kind": true});
    let live_ids = ["openai/a-live", "reseller/a-live", "unrouted/a-live"];
    let others = chat_models();
    let without = served(&snapshot(&others));

    let mut rows = others.to_vec();
    rows.extend(live_ids.map(|id| (id, live_row(Some("google.generate_content")))));
    let cache = crate::CatalogCache::empty();
    cache.refresh(response(1, &rows)).expect("the first list");
    for (id, row) in &mut rows {
        if live_ids.contains(id) {
            *row = unreadable.clone();
        }
    }
    cache.refresh(response(2, &rows)).expect("the second list");
    let catalog = cache.snapshot().unwrap();
    assert_eq!(cache.health(2).unwrap().rows_excluded, live_ids.len());
    for id in live_ids {
        let (provider, model) = id.split_once('/').unwrap();
        assert!(catalog.is_live_call_model(provider, model), "{id}");
    }
    assert_eq!(served(&catalog), without);

    let cache = crate::CatalogCache::empty();
    cache.refresh(response(1, &others)).expect("the first list");
    let mut rows = others.to_vec();
    for (id, row) in &mut rows {
        if *id == "reseller/chat" {
            *row = unreadable.clone();
            row["model.type"] = json!("realtime");
        }
    }
    cache.refresh(response(2, &rows)).expect("the second list");
    assert_eq!(served(&cache.snapshot().unwrap()), without);
}

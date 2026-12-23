//! What each frozen service level reserves for a step paid per token, and when nothing may be
//! reserved because the catalog no longer sells the level as the run froze it.

use std::sync::Arc;

use broca_catalog::live::{reserved_rates, FrozenRenderConfig, WireFamilyId};
use broca_catalog::{CatalogCache, CatalogSnapshot, CatalogSource};
use broca_protocol::LogicalServiceTier::{self, Fast, Flex, Priority, Spot, Ultrafast};
use broca_provider::families::frozen_config_for_family;
use serde_json::{json, Value};

const MODEL: &str = "test-model";

/// A model row whose Standard input costs $1 a million tokens and $2 past 1,000 tokens of
/// context, with each of `modes` at its own input price. Output always costs four times input.
fn row(modes: &[(&str, u64)]) -> Value {
    let usd = |dollars: u64| json!({"state": "priced", "currency": "USD", "exponent": 9, "units": dollars * 1_000_000_000});
    let mut row = json!({
        "existence": "present", "limit.context": 100_000, "limit.output": 4096,
        "rate.input": usd(1), "rate.output": usd(4),
        "rate.input.above_context.1000": usd(2), "rate.output.above_context.1000": usd(8),
    });
    for (mode, dollars) in modes {
        row[format!("rate.input.mode.{mode}")] = usd(*dollars);
        row[format!("rate.output.mode.{mode}")] = usd(4 * dollars);
    }
    row
}

fn wire(mut row: Value, npm: &str, ids: Value) -> Value {
    row["wire.npm"] = json!({"from": "model", "value": npm});
    row["wire.api"] = json!({"from": "model", "value": "https://provider.invalid/v1"});
    if ids != Value::Null {
        row["route.mode_wire_ids"] = ids;
    }
    row
}

fn catalog(vendor: &str, row: Value) -> CatalogSnapshot {
    let cache = Arc::new(CatalogCache::empty());
    let mut models = json!({});
    models[format!("{vendor}/{MODEL}")] = row;
    cache
        .install_for_test(
            serde_json::from_value(json!({"source": "models.dev", "resolved_at_ms": 0,
                "catalog_version": 1, "models": models}))
            .unwrap(),
            CatalogSource::Fusiform,
        )
        .unwrap();
    cache.snapshot().unwrap()
}

/// A run that froze `level`, sent as a body value.
fn body(family: WireFamilyId, level: LogicalServiceTier, value: &str) -> FrozenRenderConfig {
    let mut frozen = frozen_config_for_family(family, MODEL);
    frozen.service_tier = Some(value.into());
    frozen.service_tier_requested = Some(level);
    frozen.service_tier_applied = Some(level);
    frozen
}

/// A run that froze `level`, sent as the model id `id`.
fn twin(level: LogicalServiceTier, id: &str) -> FrozenRenderConfig {
    let mut frozen = frozen_config_for_family(WireFamilyId::OpenAiChat, id);
    frozen.wire_mode = Some(level.as_str().into());
    frozen.service_tier_requested = Some(level);
    frozen.service_tier_applied = Some(level);
    frozen
}

fn legacy(mut frozen: FrozenRenderConfig) -> FrozenRenderConfig {
    frozen.service_tier_requested = None;
    frozen.service_tier_applied = None;
    frozen
}

/// The input price a step of `context` tokens is reserved at.
fn input(
    catalog: &CatalogSnapshot,
    vendor: &str,
    frozen: &FrozenRenderConfig,
    context: u64,
) -> Option<f64> {
    let render = serde_json::to_value(frozen).unwrap();
    let rates = reserved_rates(catalog, vendor, MODEL, &render, context)?;
    // The estimate takes the last context band the prompt reaches.
    let band = rates
        .tiers
        .iter()
        .rev()
        .find(|band| band.min_context <= context);
    band.map_or(rates.input, |band| band.input)
}

#[test]
fn openai_fast_reserves_at_fast_then_priority_and_never_without_either() {
    for family in [WireFamilyId::OpenAiResponses, WireFamilyId::OpenAiChat] {
        let frozen = body(family, Fast, "priority");
        for (modes, expected) in [
            (&[("fast", 10), ("priority", 20)][..], Some(10.0)),
            (&[("priority", 20)][..], Some(20.0)),
            (&[("flex", 1)][..], None),
        ] {
            let catalog = catalog("openai", wire(row(modes), "@ai-sdk/openai", Value::Null));
            assert_eq!(
                input(&catalog, "openai", &frozen, 10),
                expected,
                "{modes:?}"
            );
        }
    }
}

#[test]
fn each_provider_level_reserves_only_at_its_own_quote() {
    let google = |modes: &[_]| catalog("google", wire(row(modes), "@ai-sdk/google", Value::Null));
    let priority = body(WireFamilyId::Gemini, Priority, "priority");
    assert_eq!(
        input(
            &google(&[("fast", 9), ("priority", 7)]),
            "google",
            &priority,
            10
        ),
        Some(7.0)
    );
    assert_eq!(
        input(&google(&[("fast", 9)]), "google", &priority, 10),
        None,
        "a fast price says nothing about Google's Priority"
    );

    let fireworks = |modes: &[_]| {
        let ids = json!({"fast": "m-fast", "ultrafast": "m-ultrafast"});
        catalog(
            "fireworks-ai",
            wire(row(modes), "@ai-sdk/openai-compatible", ids),
        )
    };
    let all = fireworks(&[("fast", 5), ("ultrafast", 6), ("priority", 3)]);
    let fast = twin(Fast, "m-fast");
    assert_eq!(input(&all, "fireworks-ai", &fast, 10), Some(5.0));
    assert_eq!(
        input(&all, "fireworks-ai", &twin(Ultrafast, "m-ultrafast"), 10),
        Some(6.0)
    );
    assert_eq!(
        input(&fireworks(&[("priority", 3)]), "fireworks-ai", &fast, 10),
        None,
        "a priority price does not pay for a fast model id"
    );
}

#[test]
fn flex_and_spot_reserve_the_standard_schedule_with_its_context_band() {
    let ids = json!({"flex": "m-flex", "spot": "m-spot"});
    let twins = |modes: &[_]| {
        catalog(
            "fireworks-ai",
            wire(row(modes), "@ai-sdk/openai-compatible", ids.clone()),
        )
    };
    let openai = |modes: &[_]| catalog("openai", wire(row(modes), "@ai-sdk/openai", Value::Null));
    // Both modes are priced far from Standard, so a mode rate would show.
    let modes = [("flex", 50), ("spot", 60)];
    let body_flex = body(WireFamilyId::OpenAiResponses, Flex, "flex");
    for (catalog, unpriced, vendor, frozen) in [
        (
            twins(&modes),
            twins(&[]),
            "fireworks-ai",
            twin(Flex, "m-flex"),
        ),
        (
            twins(&modes),
            twins(&[]),
            "fireworks-ai",
            twin(Spot, "m-spot"),
        ),
        (openai(&modes), openai(&[]), "openai", body_flex),
    ] {
        assert_eq!(input(&catalog, vendor, &frozen, 10), Some(1.0));
        assert_eq!(input(&catalog, vendor, &frozen, 5_000), Some(2.0));
        assert_eq!(
            input(&unpriced, vendor, &frozen, 10),
            None,
            "the Standard price never stands in for a missing quote"
        );
    }
    let mut no_base = row(&modes);
    no_base.as_object_mut().unwrap().remove("rate.output");
    let catalog = catalog("openai", wire(no_base, "@ai-sdk/openai", Value::Null));
    let frozen = body(WireFamilyId::OpenAiResponses, Flex, "flex");
    assert_eq!(
        input(&catalog, "openai", &frozen, 10),
        None,
        "without a Standard output price the reservation would be too small"
    );
}

#[test]
fn a_twin_id_that_moved_reserves_nothing_even_at_the_same_price() {
    let at = |id: &str| {
        let ids = json!({"ultrafast": id});
        catalog(
            "fireworks-ai",
            wire(row(&[("ultrafast", 6)]), "@ai-sdk/openai-compatible", ids),
        )
    };
    let frozen = twin(Ultrafast, "m-a");
    assert_eq!(input(&at("m-a"), "fireworks-ai", &frozen, 10), Some(6.0));
    assert_eq!(input(&at("m-b"), "fireworks-ai", &frozen, 10), None);
    // A run recorded before the level was stored keeps the price of the mode it recorded.
    assert_eq!(
        input(&at("m-b"), "fireworks-ai", &legacy(frozen), 10),
        Some(6.0)
    );
}

#[test]
fn a_chatgpt_plan_keeps_its_bound_on_an_unconfirmed_sign_in() {
    let catalog = catalog(
        "openai",
        wire(row(&[("priority", 20)]), "@ai-sdk/openai", Value::Null),
    );
    let frozen = body(WireFamilyId::OpenAiResponsesChatgpt, Fast, "priority");
    assert_eq!(input(&catalog, "openai", &frozen, 10), Some(20.0));
    assert_eq!(input(&catalog, "openai", &legacy(frozen), 10), Some(20.0));
}

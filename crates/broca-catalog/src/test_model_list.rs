//! A made-up model list with the shape and size of the Model Catalog's real one, for tests that
//! compare or measure how a whole list is read. The real list is public facts, but it is 18 MB and
//! changes daily, so tests build one instead of keeping a copy.

use serde_json::{json, Map, Value};

/// How many rows the real list had when this shape was taken from it: 16,419, about a quarter of
/// them no longer offered, in 18 MB of JSON.
pub const REAL_ROWS: usize = 16_419;

/// The largest page the Model Catalog sends, in bytes of compact JSON.
pub const PAGE_BYTES: usize = 3 * 1024 * 1024;

/// Providers that broca's own overlay patches or treats specially, so a list exercises them.
const KNOWN_PROVIDERS: [&str; 10] = [
    "amazon-bedrock",
    "anthropic",
    "deepseek",
    "google",
    "google-vertex",
    "moonshotai",
    "openai",
    "opencode-go",
    "openrouter",
    "xai",
];

fn rate(units: usize) -> Value {
    json!({
        "currency": "USD",
        "exponent": 9,
        "state": "priced",
        "unit_provenance": {"kind": "assumed_by_policy", "policy": "models-dev-usd-v1"},
        "units": units as u64 * 1_000_000,
    })
}

fn provider(row: usize) -> String {
    match row % 16 {
        known if known < KNOWN_PROVIDERS.len() => KNOWN_PROVIDERS[known].into(),
        _ => format!("reseller-{:03}", row % 151),
    }
}

/// The facts of one row. `edition` moves a price, as a new catalog version does.
fn facts(row: usize, edition: usize) -> Map<String, Value> {
    let mut facts = Map::new();
    let mut fact = |name: &str, value: Value| {
        facts.insert(name.into(), value);
    };
    // Retired rows keep their other facts in the real list, too.
    fact(
        "existence",
        json!(if row % 4 == 3 { "absent" } else { "present" }),
    );
    if row.is_multiple_of(331) {
        // A hand-kept row states next to nothing.
        fact("model.kind", json!("decision"));
        fact("rate.output", json!({"state": "stated_zero"}));
        return facts;
    }
    fact("capability.attachment", json!(row.is_multiple_of(2)));
    fact(
        "capability.input_modalities",
        if row.is_multiple_of(2) {
            json!(["image", "pdf", "text"])
        } else {
            json!(["text"])
        },
    );
    fact("capability.reasoning", json!(!row.is_multiple_of(3)));
    fact(
        "capability.reasoning_options",
        match row % 5 {
            0 => Value::Null,
            1 => json!([]),
            2 => json!([{"type": "effort", "values": ["low", "medium", "high"]}]),
            _ => json!([
                {"type": "toggle"},
                {"type": "effort", "values": ["low", "high", "max"]},
                {"type": "budget_tokens", "min": 1024, "max": 63999},
            ]),
        },
    );
    if row % 3 != 1 {
        fact("capability.structured_output", json!(row.is_multiple_of(6)));
    }
    fact("capability.temperature", json!(!row.is_multiple_of(7)));
    fact("capability.tool_call", json!(!row.is_multiple_of(9)));
    // A row whose window is not a number can't be used and is left out of the index.
    fact(
        "limit.context",
        match row % 1_999 {
            1 => json!("a lot"),
            2 => Value::Null,
            _ => json!(32_768 + row % 1_000_000),
        },
    );
    fact("limit.output", json!(8_192 + row % 128_000));
    fact(
        "model.canonical_id",
        if row.is_multiple_of(11) {
            Value::Null
        } else {
            json!(format!("vendor-{:02}/model-{}", row % 40, row / 8))
        },
    );
    if row % 10 != 9 {
        fact(
            "model.name",
            json!(format!("Model {} \u{2014} \"{}\"", row / 8, row % 8)),
        );
        fact(
            "provider.name",
            json!(format!("Provider {}", provider(row))),
        );
    }
    for (role, step) in [("input", 3), ("output", 15), ("cache_read", 1)] {
        fact(
            &format!("rate.{role}"),
            rate(step * (row % 900 + 1) + edition),
        );
    }
    if row.is_multiple_of(5) {
        fact("rate.cache_write", rate(row % 700 + 4));
    }
    if row.is_multiple_of(25) {
        for (role, step) in [("input", 6), ("output", 20), ("cache_read", 2)] {
            for threshold in [128_000, 272_000] {
                fact(
                    &format!("rate.{role}.above_context.{threshold}"),
                    rate(step * (row % 900 + 1)),
                );
            }
        }
    }
    if row.is_multiple_of(60) {
        for mode in ["fast", "flex", "priority"] {
            fact(&format!("rate.input.mode.{mode}"), rate(row % 900 + 7));
            fact(&format!("rate.output.mode.{mode}"), rate(row % 900 + 9));
        }
        fact(
            "route.mode_wire_ids",
            json!({"fast": format!("model-{}-highspeed", row / 8)}),
        );
        fact(
            "capability.preserved_reasoning",
            json!(row.is_multiple_of(120)),
        );
        fact("capability.effort_change_cache", json!(true));
        fact(
            "capability.server_side_fallback",
            json!(row.is_multiple_of(180)),
        );
        fact("limit.images_per_request", json!(100));
        fact(
            "limit.images_per_request.counted_kinds",
            json!(["document", "image"]),
        );
        fact("limit.request_bytes", json!(32_000_000));
        fact("limit.image_long_edge_px", json!(8_000));
        fact("limit.image_long_edge_px.above_images.20", json!(2_000));
        fact("limit.temperature_min", json!(0.0));
        fact("limit.temperature_max", json!(1.5));
        fact(
            "route.reasoning_wire_ids",
            json!({"low": format!("model-{}-low", row / 8), "high": format!("model-{}-high", row / 8)}),
        );
        fact("route.reasoning_default", json!("high"));
        fact("successor", json!(format!("model-{}", row / 8 + 1)));
    }
    if row % 8 != 5 {
        fact(
            "wire.api",
            json!({"from": "model", "value": format!("https://api.{}.example/v1", provider(row))}),
        );
        fact("wire.family", json!("openai.chat_completions"));
        let package = match provider(row).as_str() {
            "anthropic" => "@ai-sdk/anthropic",
            "openai" => "@ai-sdk/openai",
            _ => "@ai-sdk/openai-compatible",
        };
        fact("wire.npm", json!({"from": "model", "value": package}));
    }
    facts
}

/// The identity of one row. Some rows are the same model in another region, as resellers of a
/// cloud's regional endpoints list them, and some model ids contain slashes of their own.
fn identity(row: usize) -> String {
    let model = row / 8;
    match row % 8 {
        0 => format!("{}/eu.vendor.model-{model}-v1:{row}", provider(row)),
        1 => format!("{}/us.vendor.model-{model}-v1:{row}", provider(row)),
        2 => format!("{}/vendor/model-{model}-{row}", provider(row)),
        _ => format!("{}/model-{model}-{row}", provider(row)),
    }
}

/// The whole list as one `catalog.get` reply, which is also the form of the saved copy. Two
/// editions list the same models; the later one has a higher version and other prices.
pub fn model_list(rows: usize, edition: usize) -> Value {
    let models: Map<String, Value> = (0..rows)
        .map(|row| (identity(row), Value::Object(facts(row, edition))))
        .collect();
    let corrections: Vec<Value> = (0..rows.min(57))
        .map(|row| {
            json!({
                "established_by": "fusiform",
                "field": "wire.api",
                "model": format!("model-{row}"),
                "provider": provider(row),
                "source_ref": {"commit": "accessed 2026-12-13", "file": "https://docs.example/api"},
                "withheld": false,
            })
        })
        .collect();
    json!({
        "source": "models.dev",
        "resolved_at_ms": 1_798_010_871_244_i64 + edition as i64,
        "catalog_version": 1_798_010_336_310_i64 + edition as i64,
        "models": models,
        "wire_corrections": corrections,
    })
}

/// Splits a whole list into replies of at most `page_bytes` of rows each, as the Model Catalog
/// pages it: every page repeats the list's version and all but the last carry a token.
pub fn pages(list: &Value, page_bytes: usize) -> Vec<Value> {
    let mut whole = list.clone();
    let object = whole.as_object_mut().expect("a list is an object");
    // The saved copy holds this beside the list; a reply never does.
    object.remove("auth_method_context_limits");
    let Some(Value::Object(models)) = object.remove("models") else {
        panic!("a list has models");
    };
    let corrections = object.remove("wire_corrections");
    let mut pages = vec![(Map::new(), 0)];
    for (identity, facts) in models {
        let bytes = identity.len() + facts.to_string().len();
        if pages
            .last()
            .is_some_and(|(rows, used)| !rows.is_empty() && used + bytes > page_bytes)
        {
            pages.push((Map::new(), 0));
        }
        let (rows, used) = pages.last_mut().expect("there is always a page");
        rows.insert(identity, facts);
        *used += bytes;
    }
    let last = pages.len() - 1;
    pages
        .into_iter()
        .enumerate()
        .map(|(number, (rows, _))| {
            let mut page = whole.clone();
            page["models"] = Value::Object(rows);
            if number == 0 {
                page["wire_corrections"] = corrections.clone().unwrap_or_else(|| json!([]));
            }
            if number < last {
                page["next_page_token"] = json!(format!("page-{}", number + 1));
            }
            page
        })
        .collect()
}

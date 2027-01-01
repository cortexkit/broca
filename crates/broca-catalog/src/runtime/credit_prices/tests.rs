use std::sync::Arc;
use std::time::Instant;

use serde_json::{json, Value};

use super::*;
use crate::{CatalogCache, FusiformCatalogResponse};

fn timeline(start: i64) -> CreditPriceInput {
    let entries = json!([{
        "provider_id": "anthropic", "auth_method": "oauth", "basis": "list_price",
        "established_at_ms": start,
        "source": {"ref": "synthetic", "quote": "Billed at list price"}
    }]);
    CreditPriceInput::from_credit_billing("trial-list".into(), &entries.to_string()).unwrap()
}

fn row() -> Value {
    json!({
        "existence": "present", "limit.context": 200_000,
        "rate.input": {"state": "priced", "units": 2, "exponent": 3, "currency": "USD", "unit_provenance": {"kind": "stated"}}
    })
}

fn ordinary() -> FusiformCatalogResponse {
    serde_json::from_value(json!({
        "source": "synthetic", "trust_id": "trial-list", "catalog_version": 7, "resolved_at_ms": 10,
        "models": { "anthropic/claude-test": row() }
    }))
    .unwrap()
}

fn install(cache: &CatalogCache, ordinary: FusiformCatalogResponse, input: CreditPriceInput) {
    cache
        .refresh_polled_with_credit_prices(
            ordinary,
            BTreeMap::new(),
            Some(input),
            1,
            Instant::now(),
            |_| true,
        )
        .unwrap();
}

fn quote(snapshot: &CatalogSnapshot, model: &str, at_ms: i64) -> Option<CreditQuote> {
    snapshot.credit_quote(
        model,
        CreditQuoteInput {
            provider_id: "anthropic",
            auth_method: "oauth",
            at_ms,
            prompt_tokens: 3,
            level: None,
        },
        &[CreditTokenCount {
            class: "rate.input",
            lifetime: None,
            count: 3,
        }],
    )
}

#[test]
fn credit_prices_replace_or_clear_without_rebuilding_the_serving_index() {
    let cache = CatalogCache::empty();
    let ordinary = ordinary();
    install(&cache, ordinary.clone(), timeline(20));
    let first = cache.snapshot().unwrap();
    let priced = Some(CreditQuote {
        total_nanos: 6,
        is_estimate: false,
    });
    assert_eq!(quote(&first, "claude-test", 20), priced);

    install(&cache, ordinary.clone(), timeline(30));
    let second = cache.snapshot().unwrap();
    assert!(Arc::ptr_eq(&first.0.catalog, &second.0.catalog));
    assert_eq!(quote(&first, "claude-test", 20), priced);
    assert_eq!(quote(&second, "claude-test", 20), None);
    assert_eq!(quote(&second, "claude-test", 30), priced);

    cache
        .refresh_polled(ordinary, BTreeMap::new(), 1, Instant::now(), |_| true)
        .unwrap();
    let cleared = cache.snapshot().unwrap();
    assert!(Arc::ptr_eq(&first.0.catalog, &cleared.0.catalog));
    assert_eq!(quote(&cleared, "claude-test", 30), None);
    assert_eq!(quote(&second, "claude-test", 30), priced);
}

#[test]
fn credit_prices_only_keep_usable_fresh_rows_for_providers_in_the_timeline() {
    let cache = CatalogCache::empty();
    let mut ordinary = ordinary();
    install(&cache, ordinary.clone(), timeline(20));
    assert!(quote(&cache.snapshot().unwrap(), "claude-test", 20).is_some());

    ordinary.catalog_version += 1;
    ordinary
        .models
        .get_mut("anthropic/claude-test")
        .unwrap()
        .insert("limit.context".into(), json!("broken"));
    for (model, fact, value) in [
        ("anthropic/absent", "existence", json!("absent")),
        ("anthropic/withdrawn", "existence", json!("withdrawn")),
        ("anthropic/retired", "existence", json!("retired")),
        ("anthropic/malformed", "limit.context", json!("broken")),
        ("anthropic/live", "existence", json!("present")),
        ("openai/not-in-timeline", "existence", json!("present")),
    ] {
        let mut facts = row();
        facts[fact] = value;
        ordinary
            .models
            .insert(model.into(), serde_json::from_value(facts).unwrap());
    }
    install(&cache, ordinary, timeline(20));

    let fresh = cache.snapshot().unwrap();
    assert_eq!(
        fresh.context_limit("anthropic", "claude-test"),
        Some(200_000)
    );
    let prices = fresh.0.credit_prices.as_ref().unwrap();
    assert_eq!(
        prices.rows.keys().map(String::as_str).collect::<Vec<_>>(),
        ["anthropic"]
    );
    assert_eq!(
        prices.rows["anthropic"]
            .keys()
            .map(String::as_str)
            .collect::<Vec<_>>(),
        ["live"]
    );
    assert!(quote(&fresh, "live", 20).is_some());
    assert_eq!(quote(&fresh, "claude-test", 20), None);
}

fn mixed_prices() -> CatalogSnapshot {
    let cache = CatalogCache::empty();
    let mut list = ordinary();
    let model = list.models.get_mut("anthropic/claude-test").unwrap();
    for (class, price) in [
        ("rate.cache_read", 1),
        ("rate.cache_write", 3),
        ("rate.cache_write.ttl.5m", 4),
        ("rate.cache_write.ttl.1h", 5),
        ("rate.output", 6),
        ("rate.output.above_context.9", 7),
        ("rate.reasoning", 8),
        ("rate.input.mode.fast", 10),
    ] {
        let mut amount = row()["rate.input"].clone();
        amount["units"] = json!(price);
        model.insert(class.into(), serde_json::from_value(amount).unwrap());
    }
    install(&cache, list, timeline(20));
    cache.snapshot().unwrap()
}

#[test]
fn credit_estimate_counts_each_token_once_and_uses_the_whole_prompt_for_the_band() {
    let catalog = mixed_prices();
    let mut usage = Usage {
        input_tokens: Some(2),
        cached_input_tokens: Some(3),
        cache_write_tokens: Some(5),
        cache_write_5m_tokens: Some(1),
        cache_write_1h_tokens: Some(4),
        output_tokens: Some(7),
        reasoning_tokens: Some(3),
    };
    let price = |at, level, usage| {
        catalog
            .credit_estimate("anthropic", "claude-test", "oauth", level, at, usage)
            .map(|quote| quote.total_nanos)
    };
    assert_eq!(price(19, None, usage), None);
    // Prompt: 2×2 + 3×1 + 1×4 + 4×5. Output: 4×7 + 3×8.
    assert_eq!(price(20, None, usage), Some(83));
    assert_eq!(price(20, Some("fast"), usage), None);
    usage.cached_input_tokens = Some(2);
    assert_eq!(price(20, None, usage), Some(78));
    usage.cache_write_5m_tokens = None;
    usage.cache_write_1h_tokens = None;
    assert_eq!(price(20, None, usage), Some(69));
    usage.reasoning_tokens = None;
    assert_eq!(price(20, None, usage), Some(63));
    let input_only = Usage {
        input_tokens: Some(2),
        output_tokens: Some(0),
        ..Usage::default()
    };
    assert_eq!(price(20, Some("fast"), input_only), Some(20));
}

#[test]
fn credit_estimate_never_turns_a_partial_or_inconsistent_count_into_a_zero_quote() {
    let catalog = mixed_prices();
    let price =
        |usage| catalog.credit_estimate("anthropic", "claude-test", "oauth", None, 20, usage);
    let zero = Usage {
        input_tokens: Some(0),
        output_tokens: Some(0),
        ..Usage::default()
    };
    assert_eq!(price(zero).unwrap().total_nanos, 0);
    for invalid in [
        Usage::default(),
        Usage {
            input_tokens: None,
            ..zero
        },
        Usage {
            output_tokens: None,
            ..zero
        },
        Usage {
            reasoning_tokens: Some(1),
            ..zero
        },
        Usage {
            input_tokens: Some(u64::MAX),
            cached_input_tokens: Some(1),
            ..zero
        },
        Usage {
            cache_write_tokens: Some(1),
            cache_write_5m_tokens: Some(1),
            ..zero
        },
        Usage {
            cache_write_tokens: Some(3),
            cache_write_5m_tokens: Some(1),
            cache_write_1h_tokens: Some(1),
            ..zero
        },
        Usage {
            cache_write_5m_tokens: Some(u64::MAX),
            cache_write_1h_tokens: Some(1),
            ..zero
        },
    ] {
        assert_eq!(price(invalid), None, "{invalid:?}");
    }
}

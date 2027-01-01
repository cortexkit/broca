use std::collections::BTreeMap;

use broca_catalog::credit::{CreditPrices, CreditQuote, CreditQuoteInput, CreditTokenCount};
use fusiform_protocol::CreditBillingWire;
use serde_json::{json, Value};

fn rule() -> CreditBillingWire {
    serde_json::from_value(json!({
        "provider_id": "vendor",
        "auth_method": "oauth",
        "basis": "list_price",
        "established_at_ms": 10,
        "until_ms": 20,
        "source": {"ref": "example", "quote": "Usage is billed at list price."}
    }))
    .unwrap()
}

fn input(prompt_tokens: u64) -> CreditQuoteInput<'static> {
    CreditQuoteInput {
        provider_id: "vendor",
        auth_method: "oauth",
        at_ms: 10,
        prompt_tokens,
        level: None,
    }
}

fn rate(units: i64, exponent: u8) -> Value {
    json!({
        "state": "priced",
        "units": units,
        "exponent": exponent,
        "currency": "USD",
        "unit_provenance": {"kind": "stated"}
    })
}

fn prices<const N: usize>(facts: [(&str, Value); N]) -> CreditPrices {
    CreditPrices::from_facts(&BTreeMap::from(
        facts.map(|(key, value)| (key.to_owned(), value)),
    ))
}

fn tokens(class: &'static str, count: u64) -> CreditTokenCount<'static> {
    CreditTokenCount {
        class,
        lifetime: None,
        count,
    }
}

fn priced(total_nanos: u64, is_estimate: bool) -> Option<CreditQuote> {
    Some(CreditQuote {
        total_nanos,
        is_estimate,
    })
}

#[test]
fn credit_requires_the_exact_rule_in_force_at_request_time() {
    let prices = prices([("rate.input", rate(2, 3))]);
    let counts = [tokens("rate.input", 2)];
    let rules = [rule()];
    assert_eq!(prices.quote(&[], input(2), &counts), None);
    for (at_ms, expected) in [
        (9, None),
        (10, priced(4, false)),
        (19, priced(4, false)),
        (20, None),
    ] {
        assert_eq!(
            prices.quote(&rules, CreditQuoteInput { at_ms, ..input(2) }, &counts),
            expected
        );
    }
    for request in [
        CreditQuoteInput {
            provider_id: "other",
            ..input(2)
        },
        CreditQuoteInput {
            auth_method: "api_key",
            ..input(2)
        },
    ] {
        assert_eq!(prices.quote(&rules, request, &counts), None);
    }
    let newer = CreditBillingWire {
        established_at_ms: 11,
        basis: "future_rule".into(),
        ..rule()
    };
    assert_eq!(
        prices.quote(
            &[rule(), newer],
            CreditQuoteInput {
                at_ms: 11,
                ..input(2)
            },
            &counts
        ),
        None
    );
    let new_context_rule = CreditBillingWire {
        above_context: Some("future_rule".into()),
        ..rule()
    };
    assert_eq!(prices.quote(&[new_context_rule], input(2), &counts), None);
}

#[test]
fn credit_selects_after_row_and_sign_in_rewrites_and_rounds_each_class() {
    let prices = prices([
        (
            "rate.reasoning",
            json!({"state": "billed_as", "key": "rate.output"}),
        ),
        ("rate.output", rate(50, 3)),
        ("rate.output.mode.fast", rate(5, 4)),
        ("rate.output.above_context.4.mode.fast", rate(10, 3)),
        ("rate.cache_write.mode.fast.ttl.1h", rate(100, 3)),
        ("rate.input.mode.fast", rate(1, 4)),
    ]);
    let mut rule = rule();
    rule.billed_as
        .insert("rate.cache_write".into(), "rate.input".into());
    rule.billed_as
        .insert("rate.reasoning".into(), "rate.input".into());
    let request = CreditQuoteInput {
        level: Some("fast"),
        ..input(4)
    };
    let usage = [
        CreditTokenCount {
            lifetime: Some("1h"),
            ..tokens("rate.cache_write", 4)
        },
        tokens("rate.output", 1),
        tokens("rate.reasoning", 3),
    ];
    // At the threshold the three lines cost 0.4, 0.5 and 1.5 nanos before rounding.
    assert_eq!(prices.quote(&[rule], request, &usage), priced(4, false));
}

#[test]
fn credit_does_not_fall_back_from_a_missing_mode_and_lifetime() {
    let prices = prices([
        ("rate.cache_write", rate(2, 3)),
        ("rate.cache_write.mode.fast", rate(3, 3)),
        ("rate.cache_write.ttl.1h", rate(5, 3)),
        ("rate.cache_write.mode.fast.ttl.5m", rate(7, 3)),
    ]);
    let rules = [rule()];
    let fast = CreditQuoteInput {
        level: Some("fast"),
        ..input(1)
    };
    let write = tokens("rate.cache_write", 1);
    let one_hour = CreditTokenCount {
        lifetime: Some("1h"),
        ..write
    };
    let five_minutes = CreditTokenCount {
        lifetime: Some("5m"),
        ..write
    };
    assert_eq!(
        prices.quote(&rules, fast, &[five_minutes]),
        priced(7, false)
    );
    assert_eq!(prices.quote(&rules, fast, &[write]), priced(3, false));
    assert_eq!(
        prices.quote(&rules, input(1), &[one_hour]),
        priced(5, false)
    );
    assert_eq!(prices.quote(&rules, fast, &[one_hour]), None);
}

#[test]
fn credit_preserves_unavailable_context_bands_and_reports_rule_estimates() {
    let prices = prices([
        ("rate.input", rate(2, 3)),
        ("rate.input.above_context.4", rate(3, 3)),
        (
            "rate.input.above_context.8.mode.fast",
            json!({"state": "unpriced", "reason": "missing_rate"}),
        ),
    ]);
    for (count, expected) in [(4, priced(8, false)), (5, priced(15, false)), (9, None)] {
        assert_eq!(
            prices.quote(&[rule()], input(count), &[tokens("rate.input", count)]),
            expected
        );
    }
    let base = CreditBillingWire {
        above_context: Some("base".into()),
        unstated: vec!["above_context".into()],
        ..rule()
    };
    let base_rules = [base];
    assert_eq!(
        prices.quote(&base_rules, input(4), &[tokens("rate.input", 4)]),
        priced(8, false)
    );
    assert_eq!(
        prices.quote(&base_rules, input(9), &[tokens("rate.input", 9)]),
        priced(18, true)
    );
    let unknown_assumption = CreditBillingWire {
        unstated: vec!["other_rule".into()],
        ..rule()
    };
    assert_eq!(
        prices.quote(&[unknown_assumption], input(4), &[tokens("rate.input", 4)]),
        priced(8, true)
    );
}

#[test]
fn credit_distinguishes_stated_zero_from_missing_or_unmeasured_input() {
    let prices = prices([("rate.input", json!({"state": "stated_zero"}))]);
    let rules = [rule()];
    assert_eq!(prices.quote(&rules, input(0), &[]), None);
    assert_eq!(
        prices.quote(&rules, input(0), &[tokens("rate.input", 0)]),
        priced(0, false)
    );
    assert_eq!(
        prices.quote(
            &rules,
            input(4),
            &[tokens("rate.input", 4), tokens("rate.output", 0)]
        ),
        priced(0, false)
    );
    assert_eq!(
        prices.quote(&rules, input(4), &[tokens("rate.input", 3)]),
        None
    );
    assert_eq!(
        prices.quote(&rules, input(4), &[tokens("rate.input", 0)]),
        None
    );
    assert_eq!(
        prices.quote(
            &rules,
            input(4),
            &[tokens("rate.input", 4), tokens("rate.output", 1)]
        ),
        None
    );
    assert_eq!(
        prices.quote(
            &rules,
            input(4),
            &[tokens("rate.input", 4), tokens("rate.future", 1)]
        ),
        None
    );
}

#[test]
fn credit_rejects_malformed_non_usd_and_unknown_rates() {
    let mut euros = rate(1, 3);
    euros["currency"] = json!("EUR");
    let mut unknown_currency = rate(1, 3);
    unknown_currency["unit_provenance"] = json!({"kind": "unknown"});
    let mut unit_rate = rate(1, 3);
    unit_rate["per"] = json!(1);
    let mut malformed_units = rate(1, 3);
    malformed_units["units"] = json!(1.5);
    let rules = [rule()];
    for value in [
        euros,
        json!({"state": "stated_zero", "currency": "EUR"}),
        json!({"state": "stated_zero", "currency": "USD", "units": 5, "exponent": 2}),
        json!({"state": "stated_zero", "currency": "USD", "units": 0}),
        unknown_currency,
        unit_rate,
        malformed_units,
        rate(-1, 3),
        json!({"state": "future_value"}),
        json!({"state": "priced", "units": 1}),
        json!({"state": "billed_as", "key": "rate.input"}),
    ] {
        let prices = prices([("rate.input", value.clone())]);
        assert_eq!(
            prices.quote(&rules, input(1), &[tokens("rate.input", 1)]),
            None,
            "{value}"
        );
    }
}

#[test]
fn credit_rejects_overflow_of_a_line_or_total_but_keeps_wide_intermediates() {
    let prices = prices([
        ("rate.input", rate(i64::MAX, 3)),
        ("rate.output", rate(i64::MAX, 3)),
        ("rate.cache_read", rate(2_000_000, 9)),
        ("rate.reasoning", rate(1, u8::MAX)),
    ]);
    let rules = [rule()];
    assert_eq!(
        prices.quote(&rules, input(3), &[tokens("rate.input", 3)]),
        None
    );
    assert_eq!(
        prices.quote(
            &rules,
            input(2),
            &[tokens("rate.input", 2), tokens("rate.output", 1)]
        ),
        None
    );
    assert_eq!(
        prices.quote(
            &rules,
            input(u64::MAX),
            &[tokens("rate.cache_read", u64::MAX)]
        ),
        None
    );
    let half = u64::MAX / 2;
    assert_eq!(
        prices.quote(
            &rules,
            input(half),
            &[tokens("rate.cache_read", half), tokens("rate.reasoning", 1)]
        ),
        priced(u64::MAX, false)
    );
}

fn install_queued_ultrafast_catalog() -> TestCatalog {
    install_tier_catalog(false)
}

fn install_tier_catalog(second_provider: bool) -> TestCatalog {
    install_tier_catalog_under(second_provider, None)
}
fn install_tier_catalog_under(second_provider: bool, trust_id: Option<&str>) -> TestCatalog {
    install_catalog(tier_catalog_under(second_provider, trust_id, |_| {}))
}

/// The tier test catalog, with its model rows as `edit` leaves them.
fn tier_catalog(
    second_provider: bool,
    edit: impl FnOnce(&mut serde_json::Value),
) -> Arc<broca_catalog::CatalogCache> {
    tier_catalog_under(second_provider, None, edit)
}

fn tier_catalog_under(
    second_provider: bool,
    trust_id: Option<&str>,
    edit: impl FnOnce(&mut serde_json::Value),
) -> Arc<broca_catalog::CatalogCache> {
    let rate = |units: u64| {
        serde_json::json!({
            "currency": "USD", "exponent": 9, "state": "priced", "units": units
        })
    };
    let mut value = serde_json::json!({
        "source": "test", "resolved_at_ms": 0, "catalog_version": 1,
        "models": {"openai/test-ultrafast": {
            "existence": "present",
            "wire.npm": {"value": "@ai-sdk/openai-compatible", "from": "provider"},
            "wire.api": {"value": "https://api.openai.com/v1", "from": "curated"},
            "limit.context": 200000, "limit.output": 64000,
            "capability.attachment": false, "capability.reasoning": false,
            "capability.tool_call": true,
            "rate.input": rate(1_000_000_000), "rate.output": rate(2_000_000_000),
            "rate.input.mode.fast": rate(2_000_000_000),
            "rate.output.mode.fast": rate(3_000_000_000),
            "rate.input.mode.ultrafast": rate(3_000_000_000),
            "rate.output.mode.ultrafast": rate(4_000_000_000)
        }}
    });
    let mut standard = value["models"]["openai/test-ultrafast"].clone();
    standard.as_object_mut().unwrap().retain(|key, _| !key.contains(".mode."));
    value["models"]["openai/test-standard-only"] = standard;
    let mut fast_only = value["models"]["openai/test-ultrafast"].clone();
    fast_only.as_object_mut().unwrap().retain(|key, _| !key.ends_with(".mode.ultrafast"));
    let mut responses = fast_only.clone();
    responses["wire.npm"] = serde_json::json!({"value":"@ai-sdk/openai","from":"provider"});
    value["models"]["openai/test-fast-responses"] = responses;
    value["models"]["openai/test-fast-only"] = fast_only;
    value["models"]["openai/test-other-fast"] = value["models"]["openai/test-ultrafast"].clone();
    let mut every = value["models"]["openai/test-ultrafast"].clone();
    every["rate.input.mode.flex"] = rate(500_000_000);
    every["rate.output.mode.flex"] = rate(1_000_000_000);
    value["models"]["openai/test-every-tier"] = every;
    if second_provider {
        value["models"]["anthropic/test-ultrafast"] = serde_json::json!({
            "existence":"present", "limit.context":200000, "limit.output":64000,
            "wire.npm":{"value":"@ai-sdk/anthropic","from":"provider"},
            "wire.api":{"value":"https://api.anthropic.com/v1","from":"curated"},
        });
    }
    value["trust_id"] = trust_id.into();
    edit(&mut value["models"]);
    let response = serde_json::from_value(value).unwrap();
    let cache = Arc::new(broca_catalog::CatalogCache::empty());
    cache
        .install_for_test(response, broca_catalog::CatalogSource::Fusiform)
        .unwrap();
    cache
}


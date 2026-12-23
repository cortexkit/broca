use broca_wire::role::{broca_role_describe, RoleDescribeResponse};
use cortexkit_role_llm_runner::describe::check_describe;
use cortexkit_role_llm_runner::service_tier::{
    check_applied, check_send_for_provider, parse_request, ServiceTier, ServiceTierUsage,
};
use serde_json::{json, Value};

/// The shared contract's sample of levels by account provider.
fn provider_levels() -> Value {
    serde_json::from_str(include_str!("fixtures/service-levels/provider-levels.json")).unwrap()
}

/// A runner's description with the sample's support maps; `providers` replaces the provider map,
/// and `None` leaves it out.
fn describe_with(providers: Option<Value>) -> Value {
    let mut describe = serde_json::to_value(broca_role_describe("test")).unwrap();
    describe["service_tiers"] = provider_levels()["service_tiers"].clone();
    if let Some(providers) = providers {
        describe["service_tiers_by_provider"] = providers;
    }
    describe
}

/// Each row of the sample is admitted or denied exactly as it states, by a description that
/// went through this crate's own reply type.
#[test]
fn the_shared_provider_levels_admit_and_deny_exactly_their_rows() {
    let sample = provider_levels();
    let providers = sample["service_tiers_by_provider"].clone();
    let sent = describe_with(Some(providers.clone()));
    check_describe(&sent).unwrap();
    let read: RoleDescribeResponse = serde_json::from_value(sent).unwrap();
    assert_eq!(
        serde_json::to_value(&read).unwrap()["service_tiers_by_provider"],
        providers
    );
    let rows = sample["admit"].as_array().unwrap();
    assert_eq!(rows.len(), 9);
    for row in rows {
        let [provider, wire, level] = [0, 1, 2].map(|index| row[index].as_str().unwrap());
        let level = ServiceTier::parse(level).unwrap();
        let admitted = check_send_for_provider(Some(level), None, provider, wire, &read.role);
        assert_eq!(admitted.is_ok(), row[3].as_bool().unwrap(), "{row}");
    }
}

/// An empty provider map offers Standard alone, a null one is refused, and only a missing one
/// leaves the older speeds of a wire in force.
#[test]
fn an_empty_a_null_and_a_missing_provider_map_mean_three_different_things() {
    let offered = |describe: Value| -> Vec<&'static str> {
        check_describe(&describe).unwrap();
        let read: RoleDescribeResponse = serde_json::from_value(describe).unwrap();
        ServiceTier::ALL
            .iter()
            .filter(|level| {
                check_send_for_provider(
                    Some(**level),
                    None,
                    "example-direct",
                    "openai.responses",
                    &read.role,
                )
                .is_ok()
            })
            .map(ServiceTier::as_str)
            .collect()
    };
    assert_eq!(offered(describe_with(Some(json!({})))), ["standard"]);
    assert_eq!(offered(describe_with(None)), ["standard", "fast"]);
    let null = describe_with(Some(Value::Null));
    assert!(check_describe(&null).is_err());
    assert!(serde_json::from_value::<RoleDescribeResponse>(null).is_err());
}

/// The sample's usage rows, and one from a runner that knows a later level, come back unchanged.
/// Reading a later applied level never turns it into a level a send or a new record may name.
#[test]
fn sampled_usage_keeps_every_reported_string() {
    let mut rows = provider_levels()["usage"].as_array().unwrap().clone();
    assert_eq!(rows.len(), 6);
    rows.push(json!({
        "service_tier_applied": "later-level",
        "service_tier_served": "later-report"
    }));
    for row in rows {
        let mut stored = serde_json::to_value(broca_protocol::usage::RunUsage::new()).unwrap();
        stored
            .as_object_mut()
            .unwrap()
            .extend(row.as_object().unwrap().clone());
        let usage: broca_protocol::usage::RunUsage =
            serde_json::from_value(stored.clone()).unwrap();
        assert_eq!(serde_json::to_value(&usage).unwrap(), stored);
        let step: ServiceTierUsage = serde_json::from_value(row.clone()).unwrap();
        assert_eq!(serde_json::to_value(&step).unwrap(), row);

        let known = row["service_tier_applied"] != "later-level";
        assert_eq!(step.check().is_ok(), known, "{row}");
        assert_eq!(
            check_applied(usage.service_tier_applied.as_deref()).is_ok(),
            known
        );
        assert_eq!(
            parse_request(row.get("service_tier_applied")).is_ok(),
            known
        );
    }
}

#[test]
fn provider_tier_declaration_keeps_legacy_speed_support() {
    let describe = broca_role_describe("test");
    let legacy = serde_json::to_value(&describe).unwrap();
    let map = json!({
        "google": {"google.generate_content": {"levels": ["priority", "flex"], "served": "reported"}}
    });
    let writer = serde_json::to_value(
        describe.with_account_service_tiers(serde_json::from_value(map.clone()).unwrap()),
    )
    .unwrap();
    assert_eq!(writer["service_tiers"], legacy["service_tiers"]);
    assert_eq!(writer["service_tiers_by_provider"], map);
    cortexkit_role_llm_runner::describe::check_describe(&writer).unwrap();
}

#[test]
fn role_describe_reads_provider_tiers_without_advertising_them() {
    let legacy = serde_json::to_value(broca_role_describe("test")).unwrap();
    assert!(legacy.get("service_tiers_by_provider").is_none());

    let mut later: Value = legacy.clone();
    later["service_tiers_by_provider"] = json!({
        "google": {"google.generate_content": {"levels": ["priority", "flex"], "served": "reported"}}
    });
    let read: RoleDescribeResponse = serde_json::from_value(later.clone()).unwrap();
    let encoded = serde_json::to_value(read).unwrap();
    assert_eq!(
        encoded["service_tiers_by_provider"],
        later["service_tiers_by_provider"]
    );
    assert_eq!(encoded["service_tiers"], legacy["service_tiers"]);
}

use broca_wire::role::{broca_role_describe, RoleDescribeResponse};
use serde_json::{json, Value};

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

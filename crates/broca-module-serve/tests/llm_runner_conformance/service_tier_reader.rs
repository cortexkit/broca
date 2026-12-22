use cortexkit_role_llm_runner::describe::check_describe;
use serde_json::{json, Value};

#[test]
fn conformance_describe_distinguishes_empty_and_null_provider_tier_maps() {
    let mut later: Value = serde_json::from_str(include_str!(
        "../../../broca-wire/tests/golden/role_describe.json"
    ))
    .unwrap();
    later["service_tiers_by_provider"] = json!({});
    assert!(
        check_describe(&later).is_ok(),
        "a later runner can declare Standard only"
    );
    later["service_tiers_by_provider"] = Value::Null;
    assert!(
        check_describe(&later).is_err(),
        "null must not fall back to the legacy map"
    );
}

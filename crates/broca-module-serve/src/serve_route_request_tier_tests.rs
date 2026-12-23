use super::take_service_tier;
use serde_json::json;

#[test]
fn role_send_parses_only_the_six_abstract_service_tiers() {
    for level in ["standard", "fast", "ultrafast", "priority", "flex", "spot"] {
        let mut params = json!({"service_tier": level, "prompt": "hello"});
        assert_eq!(
            take_service_tier(&mut params).unwrap().unwrap().as_str(),
            level
        );
        assert_eq!(params, json!({"prompt": "hello"}));
    }
    let mut omitted = json!({"prompt": "hello"});
    assert_eq!(take_service_tier(&mut omitted).unwrap(), None);

    for invalid in [json!("default"), json!("STANDARD"), json!(5)] {
        let mut params = json!({"service_tier": invalid});
        assert!(take_service_tier(&mut params).is_err());
    }
}

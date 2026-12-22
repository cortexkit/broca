use broca_protocol::{
    frozen_applied_service_tier, frozen_requested_service_tier, frozen_service_tier,
    usage::RunUsage, LogicalServiceTier,
};
use serde_json::{json, Value};

#[test]
fn logical_service_tier_recovers_original_and_applied_independently() {
    for (wire, requested, applied) in [
        (json!({"wire_mode": "flex"}), "flex", "flex"),
        (json!({"wire_mode": "spot"}), "spot", "spot"),
        (json!({"wire_mode": "ultrafast"}), "ultrafast", "ultrafast"),
        (json!({"service_tier": "flex"}), "flex", "flex"),
        (json!({"service_tier": "priority"}), "priority", "priority"),
        (json!({"service_tier": "priority"}), "ultrafast", "fast"),
        (json!({"service_tier": "default"}), "standard", "standard"),
    ] {
        let mut render = wire;
        render["service_tier_requested"] = json!(requested);
        render["service_tier_applied"] = json!(applied);
        assert_eq!(frozen_requested_service_tier(&render), Some(requested));
        assert_eq!(frozen_applied_service_tier(&render), Some(applied));
        assert_eq!(frozen_service_tier(&render), applied);
    }
}

#[test]
fn logical_service_tier_absence_keeps_legacy_inference() {
    for (legacy, expected) in [
        (json!({"wire_mode": "flex"}), "standard"),
        (json!({"wire_mode": "spot"}), "standard"),
        (json!({"wire_mode": "ultrafast"}), "standard"),
        (json!({"service_tier": "flex"}), "standard"),
        (json!({"service_tier": "priority"}), "fast"),
        (json!({"service_tier": "ultrafast"}), "ultrafast"),
        (json!({"speed": "fast"}), "fast"),
        (json!({"wire_mode": "priority"}), "fast"),
    ] {
        assert_eq!(frozen_requested_service_tier(&legacy), None);
        assert_eq!(frozen_applied_service_tier(&legacy), None);
        assert_eq!(frozen_service_tier(&legacy), expected);
    }
}

#[test]
fn logical_service_tier_usage_reads_unknown_strings_losslessly() {
    let mut stored = serde_json::to_value(RunUsage::new()).unwrap();
    stored["service_tier_applied"] = json!("future-tier");
    stored["service_tier_served"] = json!("provider-experimental-tier");
    let decoded: RunUsage = serde_json::from_value(stored.clone()).unwrap();
    assert_eq!(decoded.service_tier_applied.as_deref(), Some("future-tier"));
    assert_eq!(
        decoded.service_tier_served.as_deref(),
        Some("provider-experimental-tier")
    );
    assert_eq!(serde_json::to_value(decoded).unwrap(), stored);

    let render: Value = json!({"service_tier_applied": "future-tier", "service_tier": "default"});
    let applied = frozen_service_tier(&render);
    assert_eq!(applied, "future-tier");
    assert_eq!(LogicalServiceTier::parse(applied), None);
}

use super::UsageExportSegment;
use serde_json::{json, Value};

const STAMPS: [&str; 3] = [
    "charge_basis",
    "charge_basis_mapping_version",
    "charge_basis_overrides",
];

// Literal JSON pins field order and the distinction between absent and explicitly unknown.
const HISTORICAL_SEGMENT: &str = concat!(
    r#"{"run_id":"run","session":{"project_root":"/project","harness":"h","session":"s"},"#,
    r#""segment_ordinal":0,"fact_id":"seg","provider":"p","model":"m","auth_selection":null,"#,
    r#""charge_basis":"unknown","charge_basis_mapping_version":1,"usage":{"input_tokens":7},"#,
    r#""retries_used":0,"pricing_at_ms":3,"pricing_at_precision":"exact","occurred_at_ms":4,"#,
    r#""occurred_at_precision":"terminal","terminal_reason":null}"#,
);
const HISTORICAL_ATTEMPT: &str = concat!(
    r#"{"kind":"model_attempt","fact_id":"try","run_id":"run","#,
    r#""session":{"project_root":"/project","harness":"h","session":"s"},"#,
    r#""step_id":1,"attempt":1,"outcome":"complete","provider":"p","model":"m","#,
    r#""reasoning_included_in_output":true,"requested_service_tier":"standard","#,
    r#""content_received":true,"response_bytes":2,"charge_basis":"metered_api","#,
    r#""charge_basis_mapping_version":5,"charge_basis_overrides":"none","recorded_at_ms":4}"#,
);
const HISTORICAL_SYSTEM_ONE: &str = concat!(
    r#"{"kind":"system_one","fact_id":"paid","batch_id":"batch","item_index":0,"#,
    r#""provider":"p","model":"m","flow_id":"flow","charge_basis":"metered_api","#,
    r#""charge_basis_mapping_version":5,"charge_basis_overrides":"none","#,
    r#""usage":{"input_tokens":7},"occurred_at_ms":4}"#,
);

#[test]
fn outbox_replay_preserves_the_batch_admission_beside_the_parent_run() {
    let row = HISTORICAL_SYSTEM_ONE.replace(
        r#""flow_id":"flow""#,
        r#""run_id":"parent","admission_id":"batch-admission""#,
    );
    let fact: UsageExportSegment = serde_json::from_str(&row).unwrap();
    assert_eq!(serde_json::to_string(&fact).unwrap(), row);
}

#[test]
fn usage_fact_historical_bytes_round_trip() {
    let stamped_segment = HISTORICAL_SEGMENT.replace(
        r#""charge_basis_mapping_version":1,"#,
        r#""charge_basis_mapping_version":1,"charge_basis_overrides":"none","#,
    );
    for row in [
        HISTORICAL_SEGMENT,
        &stamped_segment,
        HISTORICAL_ATTEMPT,
        HISTORICAL_SYSTEM_ONE,
    ] {
        let fact: UsageExportSegment = serde_json::from_str(row).unwrap();
        assert_eq!(serde_json::to_string(&fact).unwrap(), row);
    }
    let legacy_null = HISTORICAL_SEGMENT.replace(
        r#""charge_basis_mapping_version":1,"#,
        r#""charge_basis_mapping_version":1,"charge_basis_overrides":null,"#,
    );
    let fact: UsageExportSegment = serde_json::from_str(&legacy_null).unwrap();
    assert_eq!(serde_json::to_string(&fact).unwrap(), HISTORICAL_SEGMENT);
}

#[test]
fn usage_fact_charge_basis_group_requires_complete_or_absent() {
    for (historical, legacy_segment) in [
        (HISTORICAL_SEGMENT, true),
        (HISTORICAL_ATTEMPT, false),
        (HISTORICAL_SYSTEM_ONE, false),
    ] {
        let mut stamped: Value = serde_json::from_str(historical).unwrap();
        stamped[STAMPS[2]] = json!("none");
        for mask in 0..8 {
            let mut row = stamped.clone();
            for (i, key) in STAMPS.iter().enumerate() {
                if mask & (1 << i) == 0 {
                    row.as_object_mut().unwrap().remove(*key);
                }
            }
            let decoded = serde_json::from_value::<UsageExportSegment>(row.clone());
            if mask == 0 || mask == 7 || (legacy_segment && mask == 3) {
                assert_eq!(serde_json::to_value(decoded.unwrap()).unwrap(), row);
            } else {
                assert!(decoded.is_err(), "accepted partial group: {row}");
            }
        }
    }
}

#[test]
fn usage_fact_charge_basis_rejects_bad_types_and_nulls() {
    for historical in [
        HISTORICAL_SEGMENT,
        HISTORICAL_ATTEMPT,
        HISTORICAL_SYSTEM_ONE,
    ] {
        let stamped: Value = serde_json::from_str(historical).unwrap();
        for (key, invalid) in [
            (STAMPS[0], Value::Null),
            (STAMPS[0], json!("unrecognized_basis")),
            (STAMPS[1], Value::Null),
            (STAMPS[1], json!(-1)),
            (STAMPS[1], json!("1")),
            (STAMPS[2], json!(4)),
            ("fact_id", Value::Null),
            ("fact_id", json!(3)),
        ] {
            let mut row = stamped.clone();
            row[key] = invalid;
            assert!(
                serde_json::from_value::<UsageExportSegment>(row.clone()).is_err(),
                "accepted {row}"
            );
        }
        let mut row = stamped;
        for key in STAMPS {
            row.as_object_mut().unwrap().remove(key);
        }
        row[STAMPS[2]] = Value::Null;
        assert!(
            serde_json::from_value::<UsageExportSegment>(row.clone()).is_err(),
            "accepted {row}"
        );
    }
    for historical in [HISTORICAL_ATTEMPT, HISTORICAL_SYSTEM_ONE] {
        let row = historical.replace(
            r#""charge_basis_overrides":"none""#,
            r#""charge_basis_overrides":null"#,
        );
        assert!(
            serde_json::from_str::<UsageExportSegment>(&row).is_err(),
            "accepted {row}"
        );
    }
}

use super::*;
use crate::AccountDecision;
use serde_json::json;

#[test]
fn frozen_account_decisions_store_only_positive_estimates() {
    let legacy =
        r#"{"path":"routed","admission_id":"synthetic-run","decision_id":"synthetic-choice"}"#;
    let mut decision: AccountDecision = serde_json::from_str(legacy).unwrap();
    assert_eq!(decision.paid_credits, None);
    assert_eq!(serde_json::to_string(&decision).unwrap(), legacy);

    decision.paid_credits = Some(PaidCredits);
    let mut marked = serde_json::to_value(&decision).unwrap();
    assert_eq!(marked["paid_credits"], json!(true));
    assert_eq!(
        serde_json::from_value::<AccountDecision>(marked.clone()).unwrap(),
        decision
    );
    marked["paid_credits"] = json!(false);
    assert!(serde_json::from_value::<AccountDecision>(marked).is_err());
}

#[test]
fn missing_or_non_object_billing_has_no_credit_details() {
    for billing in [
        None,
        Some(Json::null()),
        Some(Json::from_value(&json!([true, false]))),
    ] {
        assert_eq!(
            PaidCreditDetails::from_billing(billing.as_ref()),
            PaidCreditDetails::default()
        );
    }
}

#[test]
fn credit_details_are_read_only_at_the_top_level() {
    let billing = Json::from_value(&json!({
        "admission_id": "synthetic-run",
        "envelope": {"paid_credits": true, "provider_paid_credits": true},
    }));
    assert_eq!(
        PaidCreditDetails::from_billing(Some(&billing)),
        PaidCreditDetails::default(),
    );
}

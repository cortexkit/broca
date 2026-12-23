use super::*;
use crate::billing::attempt::check_frozen_attempt_service_tier;
use broca_records::record::{AttemptServiceTierEvidence, AttemptServiceTiers};

#[test]
fn logical_attempt_facts_do_not_borrow_step_end_or_primary_tiers() {
    let mut start = started(10, "run", Some(100));
    let BillingEvent::RunStarted { config, .. } = &mut start.event else {
        unreachable!();
    };
    config.frozen_render_config = json!({
        "service_tier_requested": "ultrafast", "service_tier_applied": "fast"
    });
    let mut failed = attempt(15, 1, 1, "chunk_error", true);
    failed.service_tiers = Some(AttemptServiceTierEvidence {
        tiers: AttemptServiceTiers {
            requested: Some("ultrafast".into()),
            applied: Some("fast".into()),
            served: Some("Future_Tier".into()),
        },
        raw_reported: Some("Future_Tier".into()),
        speed: Some("fast".into()),
    });
    let mut completed = attempt(20, 1, 2, "complete", true);
    completed.service_tiers = Some(AttemptServiceTierEvidence {
        tiers: AttemptServiceTiers {
            requested: Some("ultrafast".into()),
            applied: Some("fast".into()),
            served: None,
        },
        raw_reported: None,
        speed: None,
    });
    let mut not_sent = attempt(25, 1, 3, "connect_error", false);
    not_sent.routed_model = Some(ModelHandle::new("google", "gemini"));
    not_sent.sent_at_ms = None;
    let mut end = step(24, 1, usage(40, 100), 1);
    let BillingEvent::StepFinished {
        speed_used,
        service_tier_used,
        ..
    } = &mut end.event
    else {
        unreachable!();
    };
    *speed_used = Some("standard".into());
    *service_tier_used = Some("default".into());
    let attempts = [failed, completed, not_sent];
    let run = RunId("run".into());
    let records = [start, end, terminal(30, Some(200))];
    let facts = compute_attempt_facts(&records, &run, &attempts, "source");
    let [failed, completed, not_sent] = facts.attempts.as_slice() else {
        panic!("expected one fact for each attempt");
    };
    let failed = serde_json::to_value(failed).unwrap();
    assert_eq!(failed["service_tier_requested"], "ultrafast");
    assert_eq!(failed["service_tier_applied"], "fast");
    assert_eq!(failed["service_tier_served"], "Future_Tier");
    assert_eq!(failed["served_speed"], "fast");
    assert!(failed.get("requested_service_tier").is_none());
    assert_eq!(
        completed.service_tier_requested.as_deref(),
        Some("ultrafast")
    );
    assert_eq!(completed.service_tier_applied.as_deref(), Some("fast"));
    assert_eq!(completed.service_tier_served, None);
    assert_eq!(completed.served_speed, None);
    assert_eq!(
        completed.usage_by_model.as_ref().unwrap()[0].served_service_tier,
        None
    );
    assert_eq!(not_sent.provider, "google");
    assert_eq!(not_sent.service_tier_requested, None);
    assert_eq!(not_sent.service_tier_applied, None);
    assert_eq!(not_sent.requested_service_tier, None);

    let mut live = StepAttemptBilling::new(&records[0], "source").unwrap();
    for evidence in &attempts[..2] {
        live.attempt(evidence.clone());
    }
    assert_eq!(live.apply(&records[1], true), facts.attempts[..2]);
}

#[test]
fn attempt_producer_checks_applied_without_rejecting_explicit_standard() {
    assert!(check_frozen_attempt_service_tier(None).is_ok());
    assert!(check_frozen_attempt_service_tier(Some("standard")).is_ok());
    assert!(check_frozen_attempt_service_tier(Some("spot")).is_ok());
    assert!(check_frozen_attempt_service_tier(Some("future-tier")).is_err());
    assert!(check_frozen_attempt_service_tier(Some("default")).is_err());
}

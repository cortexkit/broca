use broca_protocol::{AttemptOutcome, AttemptTierObservation};
use broca_records::record::AttemptServiceTierEvidence;
use broca_session_store::record::Record;
use serde_json::json;

use super::super::{attempt_record, tests::model_attempt, AttemptContext};
use super::*;

fn tier(account_provider: &str, family: WireFamilyId, applied: LogicalServiceTier) -> TierContext {
    TierContext {
        account_provider: account_provider.into(),
        family,
        direct: true,
        requested: Some(applied),
        applied,
    }
}

fn observation(raw: &str, speed: Option<&str>) -> Box<AttemptTierObservation> {
    Box::new(AttemptTierObservation {
        service_tier_used: Some(raw.into()),
        speed_used: speed.map(str::to_owned),
        provider_paid_credits: None,
    })
}

#[test]
fn logical_attempt_tiers_keep_failed_and_unsent_evidence_separate_on_replay() {
    let context = AttemptContext {
        service_tier: Some(tier(
            "fireworks-ai",
            WireFamilyId::OpenAiChat,
            LogicalServiceTier::Spot,
        )),
        ..Default::default()
    };
    let mut failed = model_attempt(None, false);
    failed.sent_at_ms = Some(10);
    failed.outcome = AttemptOutcome::ProviderError;
    failed.tier_observation = Some(observation("future-raw-tier", Some("spot")));
    let mut retry = model_attempt(None, false);
    retry.attempt = failed.attempt + 1;
    retry.sent_at_ms = Some(11);
    let unsent = model_attempt(None, false);

    let evidence: Vec<_> = [failed, retry, unsent]
        .into_iter()
        .map(|attempt| {
            let record = attempt_record("run", 1, attempt, &context).unwrap();
            let Record::Attempt(attempt) =
                Record::decode(record.kind(), &record.encode_body()).unwrap()
            else {
                panic!("the attempt changed record kind");
            };
            AttemptServiceTierEvidence::from_record(
                attempt.telemetry.as_ref(),
                attempt.billing.as_ref(),
            )
        })
        .collect();
    let failed = evidence[0].as_ref().unwrap();
    assert_eq!(failed.tiers.applied.as_deref(), Some("spot"));
    assert_eq!(failed.tiers.served.as_deref(), Some("future-raw-tier"));
    assert_eq!(failed.raw_reported.as_deref(), Some("future-raw-tier"));
    assert_eq!(failed.speed.as_deref(), Some("spot"));
    let retried = evidence[1].as_ref().unwrap();
    assert_eq!(retried.tiers.applied.as_deref(), Some("spot"));
    assert_eq!(retried.tiers.served, None);
    assert_eq!(retried.raw_reported, None);
    assert_eq!(retried.speed, None);
    assert_eq!(evidence[2], None);
}

#[test]
fn logical_attempt_tiers_project_the_actual_route_and_ignore_the_reserved_provider_key() {
    let mut attempt = model_attempt(None, false);
    attempt.sent_at_ms = Some(10);
    attempt.tier_observation = Some(observation("priority", None));
    for (provider, family, level) in [
        (
            "openai-platform",
            WireFamilyId::OpenAiChat,
            LogicalServiceTier::Fast,
        ),
        ("google", WireFamilyId::Gemini, LogicalServiceTier::Priority),
    ] {
        let mut telemetry = Map::from_iter([("service_tiers".into(), json!({"served":"spot"}))]);
        let mut billing = Map::new();
        record(
            &attempt,
            Some(&tier(provider, family, level)),
            None,
            &mut telemetry,
            &mut billing,
        )
        .unwrap();
        let billing = super::super::billing_json(billing);
        let evidence = AttemptServiceTierEvidence::from_record(
            Some(&Value::Object(telemetry).into()),
            billing.as_ref(),
        )
        .unwrap();
        assert_eq!(evidence.tiers.served.as_deref(), Some(level.as_str()));
        assert_eq!(evidence.raw_reported.as_deref(), Some("priority"));
    }
    let mut telemetry = Map::from_iter([("service_tiers".into(), json!({"applied":"spot"}))]);
    let mut billing = Map::new();
    record(&attempt, None, None, &mut telemetry, &mut billing).unwrap();
    assert!(billing.is_empty());
    assert!(telemetry.is_empty());
}

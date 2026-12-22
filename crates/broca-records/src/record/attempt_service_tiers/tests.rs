use super::*;

#[test]
fn logical_attempt_tiers_read_open_strings_separately_from_raw_evidence() {
    let telemetry = Json::from_text(
        r#"{"unrelated":1,"service_tiers":{"requested":"standard","applied":"future-applied","served":"Future_Tier"}}"#,
    )
    .unwrap();
    let billing = Json::from_text(
        r#"{"envelope":{"service_tier_used":"RAW-EXAMPLE","speed_used":"ultrafast"}}"#,
    )
    .unwrap();
    let evidence = AttemptServiceTierEvidence::from_record(Some(&telemetry), Some(&billing))
        .expect("logical evidence");
    assert_eq!(evidence.tiers.requested.as_deref(), Some("standard"));
    assert_eq!(evidence.tiers.applied.as_deref(), Some("future-applied"));
    assert_eq!(evidence.tiers.served.as_deref(), Some("Future_Tier"));
    assert_eq!(evidence.raw_reported.as_deref(), Some("RAW-EXAMPLE"));
    assert_eq!(evidence.speed.as_deref(), Some("ultrafast"));

    let no_report = Json::from_text(r#"{"service_tiers":{"applied":"standard"}}"#).unwrap();
    let tiers = AttemptServiceTiers::from_telemetry(&no_report).unwrap();
    assert_eq!(
        serde_json::to_string(&tiers).unwrap(),
        r#"{"applied":"standard"}"#
    );
    assert_eq!(
        AttemptServiceTierEvidence::from_record(None, Some(&billing)),
        None
    );
}

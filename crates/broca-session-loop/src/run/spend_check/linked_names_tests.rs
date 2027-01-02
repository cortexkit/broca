use super::{
    encode, lookup, step_question_params as wire, Phase, Question, RunMember, SpendCheckOwner,
    SpendCheckStamp, StepSpendQuestionInput,
};
use broca_protocol::spend_budget::{validate_verdict_request, CardPolicy};
use serde_json::json;

fn tracker(named: bool, named_zero: bool) -> SpendCheckOwner {
    SpendCheckOwner {
        issuer: "tracker".into(),
        instance: None,
        running: true,
        accepts_unpriced: true,
        extends_unpriced: true,
        reports_limits: true,
        approves_runs: named,
        releases_unused: false,
        approves_at_placement: named_zero,
    }
}

fn question(phase: Phase, hold: Option<&str>, member: RunMember<'_>, plain_id: bool) -> Question {
    encode(
        StepSpendQuestionInput {
            run_id: "run".into(),
            step_id: 2,
            placement_id: "placement".into(),
            issuer: "tracker".into(),
            started_at_ms: 100,
            credential_id: "key".into(),
            phase,
        },
        SpendCheckStamp {
            agent_id: Some("payer".into()),
            project_id: Some("project".into()),
            card: Some(CardPolicy::Never),
        },
        Some(100),
        hold,
        member,
        plain_id,
    )
    .unwrap()
}

#[test]
fn linked_placement_and_extension_only_add_run_to_capable_owner() {
    for (phase, hold) in [(Phase::Placement, None), (Phase::Extension, Some("hold"))] {
        let legacy = tracker(false, false);
        let capable = tracker(true, false);
        let before = question(
            phase,
            hold,
            RunMember::for_step(true, true, Some(&legacy), Some(100), "run"),
            false,
        );
        let after = question(
            phase,
            hold,
            RunMember::for_step(true, true, Some(&capable), Some(100), "run"),
            false,
        );
        assert_eq!(before.wire_request_id(), after.wire_request_id());
        assert_eq!(
            validate_verdict_request(&wire(&after))
                .unwrap()
                .run_id
                .as_deref(),
            Some("run")
        );
        let mut expected = wire(&before);
        assert!(expected.get("run_id").is_none());
        expected["run_id"] = json!("run");
        assert_eq!(wire(&after), expected);
        assert_eq!(wire(&after)["card"], "never");
    }
}

#[test]
fn linked_recovery_lookup_requires_the_zero_placement_capability_and_a_saved_name() {
    let old = tracker(true, false);
    let new = tracker(true, true);
    let named = question(Phase::Lookup, None, RunMember::Linked("run"), false);
    let unnamed = question(Phase::Lookup, None, RunMember::Omitted, false);
    let legacy = lookup(&named, old.accepts_named_step(Some(0)));
    assert_eq!(legacy, lookup(&unnamed, new.accepts_named_step(Some(0))));
    assert_eq!(
        legacy,
        json!({
            "request_id":"placement", "kind":"model", "est_cost_nanos":0,
            "agent_id":"payer", "project_id":"project", "card":"never"
        })
    );
    let recovery = lookup(&named, new.accepts_named_step(Some(0)));
    let mut expected = legacy;
    expected["run_id"] = json!("run");
    expected["credential_id"] = json!("key");
    assert_eq!(recovery, expected);
    assert!(validate_verdict_request(&recovery).is_ok());
}

#[test]
fn ordinary_first_step_keeps_its_existing_wire_id_and_lookup() {
    let capable = tracker(true, true);
    let member = RunMember::for_step(false, true, Some(&capable), Some(100), "run");
    let first = question(Phase::Extension, Some("hold"), member, true);
    assert_eq!(first.wire_request_id(), "run:step-2");
    assert_eq!(wire(&first)["run_id"], "run");
    assert_eq!(
        lookup(&first, false),
        lookup(
            &question(Phase::Lookup, None, RunMember::Omitted, false),
            false
        )
    );
    let other = RunMember::for_step(false, false, Some(&capable), Some(100), "run");
    assert!(wire(&question(Phase::Placement, None, other, false))
        .get("run_id")
        .is_none());
}

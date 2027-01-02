//! The `admission_id` of a run's facts: which facts have it, and that it changes no other fact.

use super::*;
use crate::billing::compute_segments_for_run;
use broca_records::record::AuthSelection;

/// The facts of [`run`] as written before facts had an `admission_id`, one per line.
const RECORDED: &str = include_str!("one_admission.jsonl");
const SECOND: &str = "run:0123456789abcdef";

fn selection(account: &str, admission_id: Option<&str>) -> AuthSelection {
    let mut decision = json!({"path": "routed", "decision_id": format!("decision-{account}")});
    if let Some(id) = admission_id {
        decision["admission_id"] = json!(id);
    }
    serde_json::from_value(json!({
        "credential_id": format!("apikey:{account}"), "account_ref": account,
        "auth_method": "apikey", "account_decision": decision,
    }))
    .unwrap()
}

/// A run that tried its first step twice, moved to another account and was warmed once.
fn run(admission_id: Option<&str>) -> (Vec<BillingRecord>, Vec<AttemptEvidence>) {
    let mut start = started(10, "run", Some(100));
    if let BillingEvent::RunStarted { config, .. } = &mut start.event {
        config.auth_selection = Some(selection("first", admission_id));
    }
    let moved = BillingEvent::AuthRefrozen {
        ts_ms: Some(150),
        auth_selection: selection("second", admission_id),
        replacement_admission_id: None,
    };
    let warmed = BillingEvent::Warmed {
        source_payer: None,
        admission_id: None,
        run_id: RunId("run".into()),
        step_id: StepId(2),
        usage: usage(4, 1),
        sent_at_ms: 180,
        envelope: None,
        credit_details: Default::default(),
        trigger: None,
    };
    let records = vec![
        start,
        step(40, 1, usage(10, 2), 1),
        frame(50, moved),
        step(70, 2, usage(20, 3), 0),
        frame(80, warmed),
        terminal(90, Some(200)),
    ];
    let attempts = vec![
        attempt(20, 1, 1, "chunk_error", true),
        attempt(30, 1, 2, "complete", true),
        attempt(60, 2, 1, "complete", true),
    ];
    (records, attempts)
}

/// Every fact that [`run`] exports, as the bytes the export stores: with its attempts, and then as
/// it's exported when they aren't known.
fn facts(admission_id: Option<&str>) -> Vec<String> {
    let (records, attempts) = run(admission_id);
    let run_id = RunId("run".into());
    let known = compute_attempt_facts(&records, &run_id, &attempts, "instance-a");
    assert_eq!((known.segments.len(), known.attempts.len()), (3, 3));
    let unknown = compute_segments_for_run(&records, &run_id, "instance-a");
    let attempts = known.attempts.iter().map(serde_json::to_string);
    [known.segments, unknown]
        .iter()
        .flatten()
        .map(serde_json::to_string)
        .chain(attempts)
        .collect::<Result<_, _>>()
        .unwrap()
}

/// The last id is another run's, as in the config that a fork is billed with.
#[test]
fn a_run_with_one_admission_keeps_the_recorded_bytes() {
    for id in [None, Some("run"), Some("head:0123456789abcdef")] {
        assert_eq!(facts(id).join("\n") + "\n", RECORDED, "{id:?}");
    }
}

/// The member is the only difference, also after the move, and the fact ids stay.
#[test]
fn every_fact_of_a_run_with_a_second_admission_names_it() {
    let named = format!(r#""run_id":"run","admission_id":"{SECOND}","#);
    for (fact, recorded) in facts(Some(SECOND)).iter().zip(RECORDED.lines()) {
        assert_eq!(fact.replacen(&named, r#""run_id":"run","#, 1), recorded);
        assert_ne!(fact, recorded);
    }
}

#[test]
fn the_refresh_has_its_own_reservation_even_on_a_second_admission() {
    let samples = std::env::var_os("BROCA_WARM_SPEND_SAMPLES").map(std::path::PathBuf::from);
    let id = std::env::var("BROCA_WARM_SPEND_REQUEST_ID").unwrap_or_else(|_| "warm-example".into());
    let (mut records, attempts) = run(Some(SECOND));
    for record in &mut records {
        if let BillingEvent::Warmed { admission_id, .. } = &mut record.event {
            *admission_id = Some(id.clone());
        }
        if let BillingEvent::AuthRefrozen { auth_selection, .. } = &mut record.event {
            *auth_selection = selection("anthropic", Some(SECOND));
        }
    }
    let facts = compute_attempt_facts(&records, &RunId("run".into()), &attempts, "instance-a");
    assert_eq!(facts.segments.iter().filter(|s| s.warm).count(), 1);
    for segment in facts.segments {
        let expected = if segment.warm { id.as_str() } else { SECOND };
        assert_eq!(segment.admission_id.as_deref(), Some(expected));
        if let Some(dir) = samples.as_ref().filter(|_| segment.warm) {
            std::fs::write(
                dir.join("warm-fact.json"),
                serde_json::to_vec(&segment).unwrap(),
            )
            .unwrap();
        }
    }
}

/// A run without a sign-in at its start asked for its account under its run id, so its hold has
/// that id, whatever a later selection says.
#[test]
fn only_the_runs_start_names_the_admission() {
    let (mut records, attempts) = run(Some(SECOND));
    if let BillingEvent::RunStarted { config, .. } = &mut records[0].event {
        config.auth_selection = None;
    }
    let facts = compute_attempt_facts(&records, &RunId("run".into()), &attempts, "instance-a");
    assert!(facts
        .segments
        .iter()
        .all(|fact| fact.admission_id.is_none()));
    assert!(facts
        .attempts
        .iter()
        .all(|fact| fact.admission_id.is_none()));
}

#[test]
fn an_attempt_exported_at_its_steps_end_names_the_admission_as_at_the_runs_end() {
    let (records, attempts) = run(Some(SECOND));
    let mut early = StepAttemptBilling::new(&records[0], "instance-a").unwrap();
    let mut exported = Vec::new();
    for record in &records[1..] {
        for attempt in &attempts {
            if attempt.seq + 10 == record.seq || (attempt.seq == 20 && record.seq == 40) {
                early.attempt(attempt.clone());
            }
        }
        exported.extend(early.apply(record, true));
    }
    let settled = compute_attempt_facts(&records, &RunId("run".into()), &attempts, "instance-a");
    assert_eq!(exported, settled.attempts);
    assert_eq!(exported.len(), 3);
}

#[test]
fn replacing_the_admission_moves_only_later_bills_to_the_new_hold() {
    let (mut records, attempts) = run(None);
    let BillingEvent::AuthRefrozen {
        auth_selection,
        replacement_admission_id,
        ..
    } = &mut records[2].event
    else {
        unreachable!()
    };
    *auth_selection = selection("second", Some(SECOND));
    *replacement_admission_id = Some(SECOND.into());

    let mut live = StepAttemptBilling::new(&records[0], "instance-a").unwrap();
    live.attempt(attempts[0].clone());
    live.attempt(attempts[1].clone());
    let mut published = live.apply(&records[1], true);
    assert!(live.apply(&records[2], true).is_empty());
    live.attempt(attempts[2].clone());
    published.extend(live.apply(&records[3], true));

    let run_id = RunId("run".into());
    let settled = compute_attempt_facts(&records, &run_id, &attempts, "instance-a");
    assert_eq!(published, settled.attempts);
    let attempt_ids: Vec<_> = published
        .iter()
        .map(|fact| fact.admission_id.as_deref())
        .collect();
    assert_eq!(attempt_ids, [None, None, Some(SECOND)]);
    for segments in [
        settled.segments,
        compute_segments_for_run(&records, &run_id, "instance-a"),
    ] {
        let segment_ids: Vec<_> = segments
            .iter()
            .filter(|fact| !fact.warm)
            .map(|fact| fact.admission_id.as_deref())
            .collect();
        assert_eq!(segment_ids, [None, Some(SECOND)]);
        let warm_ids: Vec<_> = segments
            .iter()
            .filter(|fact| fact.warm)
            .map(|fact| fact.admission_id.as_deref())
            .collect();
        assert_eq!(warm_ids, [Some(SECOND)]);
    }
}

#[test]
fn a_queued_placement_names_live_attempts_segments_and_only_unreserved_warms() {
    let (mut records, attempts) = run(None);
    let BillingEvent::RunStarted {
        config,
        queued_placement_id,
        ..
    } = &mut records[0].event
    else {
        unreachable!();
    };
    config.auth_selection = None;
    *queued_placement_id = Some(SECOND.into());

    let mut reserved_warm = records[4].clone();
    let BillingEvent::Warmed { admission_id, .. } = &mut reserved_warm.event else {
        unreachable!();
    };
    *admission_id = Some("warm-reservation".into());
    reserved_warm.seq += 1;
    records.insert(5, reserved_warm);

    let mut live = StepAttemptBilling::new(&records[0], "instance-a").unwrap();
    live.attempt(attempts[0].clone());
    live.attempt(attempts[1].clone());
    let mut published = live.apply(&records[1], true);
    assert!(live.apply(&records[2], true).is_empty());
    live.attempt(attempts[2].clone());
    published.extend(live.apply(&records[3], true));

    let settled = compute_attempt_facts(&records, &RunId("run".into()), &attempts, "instance-a");
    assert_eq!(published, settled.attempts);
    assert_eq!(published.len(), 3);
    for fact in published {
        assert_eq!(fact.admission_id.as_deref(), Some(SECOND));
    }
    let (warms, steps): (Vec<_>, Vec<_>) = settled.segments.iter().partition(|fact| fact.warm);
    assert_eq!(warms.len(), 2);
    assert_eq!(warms[0].admission_id.as_deref(), Some(SECOND));
    assert_eq!(warms[1].admission_id.as_deref(), Some("warm-reservation"));
    assert_eq!(steps.len(), 2);
    assert!(steps
        .iter()
        .all(|fact| fact.admission_id.as_deref() == Some(SECOND)));
}

#[test]
fn model_change_attempts_use_their_own_model_sign_in_and_admission() {
    let mut start = started(10, "run", Some(100));
    let BillingEvent::RunStarted { config, .. } = &mut start.event else {
        unreachable!()
    };
    config.model = ModelHandle::new("anthropic", "model-a");
    config.auth_selection = Some(selection("account-a", Some(SECOND)));
    let mut next = config.clone();
    let next_id = "run:fedcba9876543210";
    next.model = ModelHandle::new("openai", "model-b");
    next.served_provider = None;
    next.auth_selection = Some(selection("account-b", Some(next_id)));

    let refused = frame(
        30,
        BillingEvent::StepRefused {
            step_id: StepId(1),
            ts_ms: Some(110),
            usage: usage(3, 0),
            served_model: None,
            usage_iterations: None,
        },
    );
    let changed = frame(
        40,
        BillingEvent::ModelSettings {
            config: next,
            admission_id: Some(next_id.into()),
            ts_ms: 120,
        },
    );
    let answered = step(60, 1, usage(10, 2), 1);
    let attempts = [
        attempt(20, 1, 0, "http_error", false),
        attempt(50, 1, 1, "complete", true),
    ];

    let mut live = StepAttemptBilling::new(&start, "source").unwrap();
    live.attempt(attempts[0].clone());
    assert!(live.apply(&refused, true).is_empty());
    assert!(live.apply(&changed, true).is_empty());
    live.attempt(attempts[1].clone());
    let exported = live.apply(&answered, true);
    let records = [start, refused, changed, answered, terminal(70, Some(150))];
    let replayed = compute_attempt_facts(&records, &RunId("run".into()), &attempts, "source");
    assert_eq!(exported, replayed.attempts);
    assert_eq!(exported.len(), 2);
    assert_eq!(
        (
            &*exported[0].model,
            exported[0].account_ref.as_deref(),
            exported[0].admission_id.as_deref()
        ),
        ("model-a", Some("account-a"), Some(SECOND))
    );
    assert_eq!(
        (
            &*exported[1].model,
            exported[1].account_ref.as_deref(),
            exported[1].admission_id.as_deref()
        ),
        ("model-b", Some("account-b"), Some(next_id))
    );
}

//! Synthetic payer evidence for export readers. Set the two fields only in the test, on the
//! typed facts before serialization. No routing answer or provider reply is implied by a case.

use super::*;
use crate::billing::{tests::config, PaidCredits};
use crate::system_one_fact::UsageExportSegment;
use broca_records::record::AuthSelection;

const AT: u64 = 1_798_848_000_000;

fn selection(method: &str, provider: &str, account: &str) -> AuthSelection {
    let id = format!("{method}:{provider}:{account}");
    serde_json::from_value(json!({
        "credential_id": id,
        "resolved_credential_id": id,
        "account_ref": account,
        "auth_method": method,
        "account_decision": {"path": "routed", "admission_id": format!("credit-{provider}")}
    }))
    .unwrap()
}

fn write_sample(name: &str, lines: Vec<String>) {
    assert!(!lines.is_empty());
    for line in &lines {
        let fact: UsageExportSegment = serde_json::from_str(line).unwrap();
        assert_eq!(serde_json::to_string(&fact).unwrap(), *line);
    }
    if let Some(dir) = std::env::var_os("BROCA_CREDIT_SAMPLES") {
        let file = std::path::PathBuf::from(dir).join(format!("{name}.jsonl"));
        std::fs::write(file, lines.join("\n") + "\n").unwrap();
    }
}

#[test]
fn a_paid_choice_is_not_a_property_of_the_sign_in_or_the_run() {
    let id = RunId("credit-openai".into());
    let mut start = started(10, &id.0, Some(AT));
    let first = selection("chatgpt", "openai", "example-a");
    let second = selection("chatgpt", "openai", "example-b");
    let BillingEvent::RunStarted { config: frozen, .. } = &mut start.event else {
        unreachable!()
    };
    **frozen = config("openai", "gpt-6.3-astra", None);
    frozen.auth_selection = Some(first.clone());
    let change = |seq, auth_selection| {
        frame(
            seq,
            BillingEvent::AuthRefrozen {
                replacement_admission_id: None,
                ts_ms: Some(AT + seq),
                auth_selection,
            },
        )
    };
    let records = [
        start,
        step(30, 1, usage(1_000, 10), 0),
        change(40, first.clone()),
        frame(
            50,
            BillingEvent::StoppedAttempt {
                step_id: StepId(2),
                ts_ms: AT + 50,
                usage: usage(2_000, 20),
                routed_model: None,
            },
        ),
        step(70, 2, usage(3_000, 30), 1),
        frame(
            75,
            BillingEvent::Warmed {
                source_payer: None,
                run_id: id.clone(),
                admission_id: Some("warm-example".into()),
                step_id: StepId(2),
                usage: Usage {
                    cached_input_tokens: Some(3_000),
                    ..usage(3_000, 1)
                },
                sent_at_ms: AT + 75,
                envelope: None,
                credit_details: Default::default(),
                trigger: None,
            },
        ),
        change(80, first),
        step(100, 3, usage(4_000, 40), 0),
        change(110, second),
        step(130, 4, usage(5_000, 50), 0),
        terminal(140, Some(AT + 140)),
    ];
    let mut attempts = [
        attempt(20, 1, 1, "complete", true),
        attempt(50, 2, 1, "sealed_in_flight", true),
        attempt(60, 2, 2, "complete", true),
        attempt(90, 3, 1, "complete", true),
        attempt(120, 4, 1, "complete", true),
    ];
    for a in &mut attempts {
        a.sent_at_ms = Some(AT + a.seq - 1);
        a.recorded_at_ms = AT + a.seq;
    }
    let mut facts = compute_attempt_facts(&records, &id, &attempts, "instance-a");
    assert!(facts.orphan_step.is_none());
    assert_eq!(facts.attempts.len(), 5);
    let (segments, priced) = segment_and_attempt_sums(&facts.segments, &facts.attempts);
    assert_eq!(segments, priced);
    let mut lines = Vec::new();
    assert_eq!(facts.segments.iter().filter(|s| s.warm).count(), 1);
    for segment in &mut facts.segments {
        assert_eq!(segment.usage_in_attempts, !segment.warm);
        assert_eq!(segment.paid_credits, None);
        if segment.warm {
            assert_eq!(segment.admission_id.as_deref(), Some("warm-example"));
            segment.paid_credits = Some(PaidCredits);
        }
        lines.push(serde_json::to_string(segment).unwrap());
    }
    for (i, fact) in facts.attempts.iter_mut().enumerate() {
        assert_eq!(
            fact.account_ref.as_deref(),
            Some(if i == 4 { "example-b" } else { "example-a" })
        );
        assert_eq!(fact.run_id, id);
        assert_eq!(fact.admission_id, None);
        assert_eq!(fact.paid_credits, None);
        assert_eq!(fact.provider_paid_credits, None);
        let old = serde_json::to_value(&*fact).unwrap();
        assert!(old.get("paid_credits").is_none() && old.get("provider_paid_credits").is_none());
        // Same account switches to extras and back, with a retry on the paid choice. The last
        // two calls have explicit, opposite provider observations to test their precedence.
        fact.paid_credits = matches!(i, 1 | 2 | 4).then_some(PaidCredits);
        fact.provider_paid_credits = match i {
            3 => Some(true),
            4 => Some(false),
            _ => None,
        };
        let mut wire = serde_json::to_value(&*fact).unwrap();
        assert_eq!(
            wire.as_object_mut().unwrap().remove("paid_credits"),
            fact.paid_credits.map(|_| json!(true))
        );
        assert_eq!(
            wire.as_object_mut()
                .unwrap()
                .remove("provider_paid_credits"),
            fact.provider_paid_credits.map(serde_json::Value::Bool)
        );
        assert_eq!(wire, old, "identity and usage must not change");
        lines.push(serde_json::to_string(&*fact).unwrap());
        for (field, invalid) in [
            ("paid_credits", json!(false)),
            ("paid_credits", json!(null)),
            ("provider_paid_credits", json!(null)),
        ] {
            let mut bad = old.clone();
            bad[field] = invalid;
            assert!(serde_json::from_value::<AttemptFact>(bad).is_err());
        }
    }
    write_sample("chat-and-refresh", lines);
}

#[test]
fn a_claude_extra_usage_attempt_without_counts_still_names_the_choice() {
    let mut start = started(10, "credit-anthropic", Some(AT));
    let BillingEvent::RunStarted { config: frozen, .. } = &mut start.event else {
        unreachable!()
    };
    **frozen = config("anthropic", "claude-sonnet-5-6", None);
    frozen.auth_selection = Some(selection("oauth", "anthropic", "example-c"));
    let records = [
        start,
        step(40, 1, usage(1_000, 20), 1),
        terminal(50, Some(AT + 50)),
    ];
    let mut attempts = [
        attempt(20, 1, 1, "chunk_error", false),
        attempt(30, 1, 2, "complete", true),
    ];
    for a in &mut attempts {
        a.attempt_id = Some(format!("att_claude_{}", a.seq));
        a.sent_at_ms = Some(AT + a.seq - 1);
        a.recorded_at_ms = AT + a.seq;
    }
    let mut facts = compute_attempt_facts(
        &records,
        &RunId("credit-anthropic".into()),
        &attempts,
        "instance-b",
    );
    assert_eq!(facts.attempts.len(), 2);
    assert!(facts.attempts[0].usage_by_model.is_none());
    assert!(facts.attempts[1].usage_by_model.is_some());
    let mut lines: Vec<_> = facts
        .segments
        .iter()
        .map(|s| serde_json::to_string(s).unwrap())
        .collect();
    for fact in &mut facts.attempts {
        fact.paid_credits = Some(PaidCredits);
        lines.push(serde_json::to_string(&*fact).unwrap());
    }
    write_sample("claude-retry", lines);
}

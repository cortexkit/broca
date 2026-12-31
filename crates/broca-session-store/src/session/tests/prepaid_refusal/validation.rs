use super::*;
use crate::codec::Digest;
use crate::record::{Attempt, BatchEnd, BatchStart, CallOutcome, StepEnd, ToolIntent, ToolOutcome};
use broca_protocol::ids::ToolCallId;
use broca_protocol::usage::Usage;
use serde_json::Value;

fn attempt() -> Box<Attempt> {
    let Record::Attempt(attempt) = marked_attempt() else {
        unreachable!()
    };
    attempt
}

fn assert_decodes_in_attempt_and_checkpoint(attempt: &Attempt) {
    let bytes = attempt.encode();
    assert_eq!(Record::decode(68, &bytes).unwrap().encode_body(), bytes);
    let mut checkpoint = Checkpoint::decode(CHECKPOINT_V30).unwrap();
    checkpoint
        .operational
        .run
        .as_mut()
        .unwrap()
        .pending_prepaid_refusal
        .as_mut()
        .unwrap()
        .refusal = attempt.prepaid_refusal.as_deref().unwrap().clone();
    let bytes = checkpoint.encode();
    assert_eq!(Checkpoint::decode(&bytes).unwrap().encode(), bytes);
}

fn assert_refusal_decode_error(refusal: Vec<u8>, expected: DecodeError) {
    let attempt = replace_len(ATTEMPT_V30, 28, Some(refusal.clone()));
    let run = checkpoint_run(CHECKPOINT_V30);
    let pending = replace_len(nested(run, 37), 3, Some(refusal));
    let run = replace_len(run, 37, Some(pending));
    let operational = replace_len(nested(CHECKPOINT_V30, 4), 1, Some(run));
    let checkpoint = replace_len(CHECKPOINT_V30, 4, Some(operational));
    assert_eq!(Record::decode(68, &attempt).unwrap_err(), expected);
    assert_eq!(Checkpoint::decode(&checkpoint).unwrap_err(), expected);
}

#[test]
fn missing_or_empty_ids_are_refused_in_attempts_and_checkpoints() {
    let fixture = nested(ATTEMPT_V30, 28);
    for (tag, field, reason) in [
        (1, "PrepaidRefusal.credential_id", "empty credential id"),
        (2, "PrepaidRefusal.routed_account", "empty routed account"),
    ] {
        assert_refusal_decode_error(
            omit(fixture, tag),
            DecodeError::new(field, DecodeErrorKind::Missing),
        );
        assert_refusal_decode_error(
            replace_len(fixture, tag, Some(Vec::new())),
            DecodeError::new(field, DecodeErrorKind::BadValue(reason)),
        );
    }
}

#[test]
fn invalid_provider_errors_are_refused_in_attempts_and_checkpoints() {
    let refusal = attempt().prepaid_refusal.unwrap();
    let permanent = "expected a permanent provider error";
    let status = "expected a 4xx HTTP status";
    let code = "expected the billing_exhausted code";
    let lossy = "provider error would lose evidence";
    let foreign = "provider error has quota, affordability or routing evidence";
    for (key, value, reason) in [
        ("class", Some(json!("transient")), permanent),
        ("class", Some(json!("auth_required")), permanent),
        ("class", Some(json!("context_overflow")), permanent),
        ("class", Some(json!("provider_unavailable")), permanent),
        (
            "class",
            Some(json!("synthetic-private-value")),
            "expected a provider error",
        ),
        ("class", None, "expected a provider error"),
        ("status", Some(json!(399)), status),
        ("status", Some(json!(500)), status),
        ("status", None, status),
        (
            "provider_code",
            Some(json!("account_limit_exhausted")),
            code,
        ),
        ("provider_code", None, code),
        ("pool_reset", Some(json!({"accounts": "invalid"})), lossy),
        ("affordable_max_tokens", Some(Value::Null), lossy),
        ("unknown_member", Some(json!(true)), lossy),
        ("manifest", Some(json!({"parts": []})), lossy),
        (
            "credential_id",
            Some(json!("different-key")),
            "credential id differs from the grant",
        ),
        (
            "account_ref",
            Some(json!("different-account")),
            "account reference differs from the grant",
        ),
        ("affordable_max_tokens", Some(json!(1024)), foreign),
        ("limit_window", Some(json!("credit")), foreign),
        ("resets_at_ms", Some(json!(123_456)), foreign),
        ("resets_at_source", Some(json!("header")), foreign),
        (
            "pool_reset",
            Some(json!({"accounts": 2, "resets_at_ms": 123_456, "limit_window": "monthly"})),
            foreign,
        ),
        (
            "account_continue",
            Some(json!({"routing_code": "no_route"})),
            foreign,
        ),
    ] {
        let mut bad = (*refusal).clone();
        let mut json = bad.error.parse();
        if let Some(value) = value {
            json[key] = value;
        } else {
            json.as_object_mut().unwrap().remove(key).unwrap();
        }
        bad.error = json.into();
        assert_refusal_decode_error(
            bad.encode(),
            DecodeError::new("PrepaidRefusal.error", DecodeErrorKind::BadValue(reason)),
        );
    }
}

#[test]
fn http_status_edges_and_optional_matching_error_ids_decode() {
    for (status, named) in [(400, false), (499, true)] {
        let mut attempt = attempt();
        attempt.http_status = Some(status);
        let refusal = attempt.prepaid_refusal.as_mut().unwrap();
        let mut error = refusal.error.parse();
        error["status"] = json!(status);
        if named {
            error["credential_id"] = json!(refusal.credential_id);
            error["account_ref"] = json!(refusal.routed_account);
            attempt.served_account_ref = Some(refusal.routed_account.clone());
        } else {
            refusal.routed_account.clone_from(&refusal.credential_id);
        }
        error["retry_after_secs"] = json!(2.5);
        refusal.error = error.into();
        assert_decodes_in_attempt_and_checkpoint(&attempt);
    }
}

#[test]
fn each_conflicting_attempt_fact_is_refused_only_with_evidence() {
    type Change = (&'static str, fn(&mut Attempt));
    let changes: &[Change] = &[
        ("outcome", |a| a.outcome = "complete".into()),
        ("missing status", |a| a.http_status = None),
        ("other status", |a| a.http_status = Some(403)),
        ("served account", |a| {
            a.served_account_ref = Some("other-account".into())
        }),
        ("warm reservation", |a| {
            a.billing = Some(json!({"reservation": {"warm": true}}).into())
        }),
        ("reached cache", |a| a.reached_cache = Some(true)),
        ("cache lifetime without cache evidence", |a| {
            a.requested_cache_ttl_ms = Some(3_600_000)
        }),
        ("first content time", |a| a.first_content_at_ms = Some(100)),
        ("last content time", |a| a.last_content_at_ms = Some(200)),
        ("stopped usage", |a| {
            a.stopped_usage = Some(Usage::default())
        }),
        ("estimated usage", |a| {
            a.estimated.push("input_tokens".into())
        }),
        ("stopped after start", |a| {
            a.stopped_after_start = Some(true)
        }),
        ("stopped after start present but false", |a| {
            a.stopped_after_start = Some(false)
        }),
        ("WebSocket", |a| a.transport = Some("websocket".into())),
    ];
    for (name, change) in changes {
        let mut attempt = attempt();
        change(&mut attempt);
        let error = Record::decode(68, &attempt.encode()).expect_err(name);
        assert_eq!(error.at, "Attempt.prepaid_refusal", "{name}");
        assert!(matches!(error.kind, DecodeErrorKind::BadValue(_)), "{name}");

        attempt.prepaid_refusal = None;
        let bytes = attempt.encode();
        assert_eq!(
            Record::decode(68, &bytes).expect(name).encode_body(),
            bytes,
            "{name}"
        );
    }
}

cipher_tests!(
    invalid_evidence_refuses_the_whole_append_before_publication,
    invalid_checkpoint_evidence_refuses_the_seal_before_publication,
    refusal_after_completed_tool_history_keeps_other_attempt_facts,
);

fn invalid_evidence_refuses_the_whole_append_before_publication(cipher: Cipher) {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let mut session = Session::create(&store, addr(), triple(), &deployment(cipher), false)
            .await
            .unwrap();
        let saved = super::super::state(&session);
        let head = store.read_head(&addr()).await.unwrap();
        let log = log_bytes(&session).await;
        let first = session.next_seq();
        let mut bad_error = attempt();
        let refusal = bad_error.prepaid_refusal.as_mut().unwrap();
        let mut error = refusal.error.parse();
        error["affordable_max_tokens"] = Value::Null;
        refusal.error = error.into();
        let mut bad_attempt = attempt();
        bad_attempt.requested_cache_ttl_ms = Some(300_000);

        for (invalid, at) in [
            (bad_error, "PrepaidRefusal.error"),
            (bad_attempt, "Attempt.prepaid_refusal"),
        ] {
            let batch = [start(), step_start(), Record::Attempt(invalid)];
            assert!(matches!(
                session.append(&batch, true).await,
                Err(SessionError::InvalidPrepaidRefusal(error)) if error.at == at
            ));
            assert!(!root.names_evidence());
            assert!(!session.head().names(PREPAID_REFUSAL_FEATURE));
            assert_eq!(store.read_head(&addr()).await.unwrap(), head);
            assert_eq!(log_bytes(&session).await, log);
            assert_eq!(super::super::state(&session), saved);
            assert_eq!(session.next_seq(), first);
            assert!(!session.poisoned());
        }
        assert_eq!(
            session
                .append(&[start(), step_start(), marked_attempt()], true)
                .await
                .unwrap(),
            first
        );
        assert!(root.names_evidence());
    });
}

fn invalid_checkpoint_evidence_refuses_the_seal_before_publication(cipher: Cipher) {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let mut session = Session::create(&store, addr(), triple(), &deployment(cipher), false)
            .await
            .unwrap();
        session
            .append(&[start(), step_start()], true)
            .await
            .unwrap();
        let head = store.read_head(&addr()).await.unwrap();
        let log = log_bytes(&session).await;
        let mut pending =
            PendingPrepaidRefusal::decode(nested(checkpoint_run(CHECKPOINT_V30), 37)).unwrap();
        pending.refusal.routed_account.clear();
        session
            .operations
            .run
            .as_mut()
            .unwrap()
            .pending_prepaid_refusal = Some(Box::new(pending));

        assert!(matches!(
            session.seal(None, 42).await,
            Err(SessionError::Checkpoint(error)) if error.at == "PrepaidRefusal.routed_account"
        ));
        assert!(!root.names_evidence());
        assert_eq!(store.read_head(&addr()).await.unwrap(), head);
        assert_eq!(log_bytes(&session).await, log);
        assert!(!session.poisoned());
    });
}

fn refusal_after_completed_tool_history_keeps_other_attempt_facts(cipher: Cipher) {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let key = deployment(cipher);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        let Record::StepStart(mut next_step) = step_start() else {
            unreachable!()
        };
        next_step.step_id = 2;
        let mut attempt = attempt();
        attempt.step_id = 2;
        attempt.request_body_len = 240;
        attempt.response_body_len = 32;
        attempt.tools_digest = Some("c".repeat(64));
        attempt.system_digest = Some("d".repeat(64));
        attempt.telemetry = Some(json!({"error_events": 1}).into());
        attempt.reached_cache = Some(false);
        attempt.billing = Some(
            json!({
                "reservation": {"warm": false, "id": "reserved-A"},
                "envelope": {"version": "owned-by-billing"},
            })
            .into(),
        );
        let refusal = attempt.prepaid_refusal.as_mut().unwrap();
        let mut error = refusal.error.parse();
        error["retry_after_secs"] = json!(2.5);
        refusal.error = error.into();
        let body = attempt.encode();

        let first = session
            .append(&[start(), step_start()], true)
            .await
            .unwrap();
        let tool_step = completed_tool_step();
        session.append(&tool_step, true).await.unwrap();
        let second = session
            .append(
                &[Record::StepStart(next_step), Record::Attempt(attempt)],
                true,
            )
            .await
            .unwrap();
        session.close().await.unwrap();

        let reopened = Session::load(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        assert_eq!(reopened.operations.run.as_ref().unwrap().completed_steps, 1);
        assert!(matches!(
            reopened.ledger_record(first + 5).await.unwrap(),
            Some(Record::ToolOutcome(outcome)) if outcome.outcome == CallOutcome::Completed
        ));
        assert_eq!(
            reopened
                .ledger_record(second + 1)
                .await
                .unwrap()
                .unwrap()
                .encode_body(),
            body
        );
    });
}

fn completed_tool_step() -> [Record; 5] {
    let call_id = ToolCallId("call-1".into());
    [
        Record::StepEnd(StepEnd {
            run_id: "r".into(),
            step_id: 1,
            usage: None,
            finish_reason: None,
            retries_used: 0,
            service_tier_used: None,
            speed_used: None,
            call_count: 1,
            fallback: None,
            hooks: None,
            budget_finalize: None,
            total_usage: None,
            stop_met: None,
            limiting_stop_met: None,
            by_model: Vec::new(),
            estimated: Vec::new(),
            stopped: None,
        }),
        Record::BatchStart(BatchStart {
            run_id: "r".into(),
            batch_id: "b".into(),
            step_id: 1,
            planned: vec![call_id.clone()],
            mid: None,
            shown_tags: Vec::new(),
        }),
        Record::ToolIntent(ToolIntent {
            run_id: "r".into(),
            batch_id: "b".into(),
            tool_call_id: call_id.clone(),
            tool_name: None,
            module_id: None,
            args_digest: Digest([1; 32]),
            args: None,
            call_key: None,
            approval_digest: None,
            dispatched_at_ms: None,
            schema_pin: None,
            hooks: None,
            key_derived: None,
            tool_route: None,
            wake_at_ms: None,
        }),
        Record::ToolOutcome(ToolOutcome {
            run_id: "r".into(),
            batch_id: "b".into(),
            tool_call_id: call_id,
            outcome: CallOutcome::Completed,
            result_digest: Digest([2; 32]),
            is_error: false,
            reason: None,
            finished_at_ms: None,
            detail: None,
            hooks: None,
            call_key: None,
            display_fact: None,
            activity_watermark_ms: None,
            yielded_by: None,
            unsent_intent_key: None,
        }),
        Record::BatchEnd(BatchEnd {
            run_id: "r".into(),
            batch_id: "b".into(),
        }),
    ]
}

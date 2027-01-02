//! Restore boundary (ledger kind 117): its encoding, what the operational fold refuses, and
//! the state it retires without touching anything else.

use super::{
    Attempt, Billed, ModelStepUsage, Pause, Record, RestoreBoundary, Retraction, RunEnd, RunStart,
    StepEnd, StepStart, Warmed,
};
use crate::codec::{hex, Digest, Message as _};
use crate::fold::operations::{FoldError, Operations};
use crate::idindex::record_ids;
use broca_protocol::caller::{PauseReason, RunFinishReason};
use broca_protocol::request::ModelHandle;
use broca_protocol::Usage;

fn run_start(run_id: &str) -> Record {
    Record::RunStart(Box::new(RunStart {
        named_speaker: None,
        kept_notice: None,
        imported_ids: None,
        render_identity: None,
        model_follow: None,
        refuse_spend_limit: None,
        message_marks: None,
        run_id: run_id.into(),
        model: ModelHandle::new("anthropic", "claude-opus-5"),
        setup: Vec::new(),
        renderer_version: 1,
        submission_id: None,
        send_id: None,
        request_identity_digest: None,
        ts_ms: Some(1_000),
        written_at_ms: Some(1_000),
        session_class: None,
        retention_secs: None,
        title: Some(format!("title-{run_id}")),
        context_limit: None,
        service_tier: None,
        route_decision_id: None,
        compaction_plan_version: None,
        auth_selection: None,
        run_choices: None,
        origin: None,
        principal: None,
        scope: Some(serde_json::json!({"kind": "local"})),
        hooks: None,
        keep_warm: None,
        on_restart: None,
        seeded: None,
        refusal_schedule: None,
    }))
}

fn step_start(run_id: &str, step_id: u64) -> Record {
    Record::StepStart(StepStart {
        answer_check: None,
        run_id: run_id.into(),
        step_id,
        mid: None,
        started_at_ms: None,
        account_ref: None,
        steers: Vec::new(),
    })
}

fn step_end(run_id: &str, step_id: u64) -> Record {
    Record::StepEnd(StepEnd {
        run_id: run_id.into(),
        step_id,
        usage: Some(Usage {
            input_tokens: Some(12),
            output_tokens: Some(4),
            ..Usage::default()
        }),
        finish_reason: None,
        retries_used: 0,
        service_tier_used: None,
        speed_used: None,
        call_count: 0,
        fallback: None,
        hooks: None,
        budget_finalize: None,
        total_usage: None,
        stop_met: Some(true),
        limiting_stop_met: None,
        by_model: vec![ModelStepUsage {
            provider: "anthropic".into(),
            model: "claude-opus-5".into(),
            variant: None,
            usage: Usage {
                input_tokens: Some(12),
                output_tokens: Some(4),
                ..Usage::default()
            },
        }],
        estimated: Vec::new(),
        stopped: None,
    })
}

fn attempt(run_id: &str, step_id: u64, digest: u8, sent_at_ms: u64) -> Record {
    Record::Attempt(Box::new(Attempt {
        run_id: run_id.into(),
        step_id,
        attempt: 1,
        attempt_id: None,
        outcome: "complete".into(),
        http_status: Some(200),
        request_body_len: 1_000,
        request_body_sha256: Digest([digest; 32]),
        response_body_len: 200,
        response_body_sha256: Digest([digest.wrapping_add(1); 32]),
        ts_ms: sent_at_ms,
        sent_at_ms: Some(sent_at_ms),
        first_content_at_ms: None,
        last_content_at_ms: None,
        transport: None,
        served_account_ref: None,
        billing: None,
        telemetry: None,
        reached_cache: Some(true),
        requested_cache_ttl_ms: Some(300_000),
        tools_digest: None,
        system_digest: None,
        signed_floor: None,
        removed_reasoning: Vec::new(),
        stopped_usage: None,
        estimated: Vec::new(),
        stopped_after_start: None,
        prepaid_refusal: None,
    }))
}

fn warmed(run_id: &str, step_id: u64, digest: u8, sent_at_ms: u64) -> Record {
    Record::Warmed(Warmed {
        run_id: run_id.into(),
        step_id,
        trigger: Some("source_keep_warm".into()),
        request_body_sha256: Digest([digest; 32]),
        warm_body_sha256: Digest([digest.wrapping_add(5); 32]),
        usage: Usage::default(),
        served_account_ref: None,
        sent_at_ms,
        ttl_ms: Some(300_000),
        expires_at_ms: None,
        attempt_id: None,
        billing: None,
        ratelimit_headers: None,
        reached_cache: Some(true),
        requested_cache_ttl_ms: Some(300_000),
    })
}

fn run_end(run_id: &str) -> Record {
    Record::RunEnd(RunEnd {
        run_id: run_id.into(),
        reason: RunFinishReason::Completed,
        usage: Some(Usage {
            input_tokens: Some(12),
            output_tokens: Some(4),
            ..Usage::default()
        }),
        ts_ms: Some(2_000),
        retries_used: 0,
        interrupt_reason: None,
        error: None,
    })
}

fn billed(run_id: &str) -> Record {
    Record::Billed(Billed {
        run_id: run_id.into(),
    })
}

fn pause(run_id: &str) -> Record {
    Record::Pause(Pause {
        run_id: run_id.into(),
        reason: PauseReason::Restart,
        ts_ms: Some(1_500),
        error: None,
        account_limit: None,
        spend_limit: None,
        unsettled: None,
        routing_admission: None,
    })
}

fn queued(id: &str) -> Record {
    Record::QueuedSend(crate::record::QueuedSend {
        wait_for_account: None,
        replaces_send_id: None,
        refuse_spend_limit: None,
        media: Vec::new(),
        named_speaker: None,
        kept_notice: None,
        message_marks: None,
        submission_id: id.into(),
        send_id: Some(format!("send-{id}")),
        input: Vec::new(),
        setup: Vec::new(),
        written_at_ms: None,
        ts_ms: None,
        request: None,
        receipt: None,
        delivery: None,
    })
}

fn retract(id: &str) -> Record {
    Record::Retraction(Retraction {
        submission_id: id.into(),
        failure: None,
        ended: None,
    })
}

fn boundary(at_ms: u64) -> Record {
    Record::RestoreBoundary(RestoreBoundary { at_ms })
}

fn assert_ops_eq(actual: &Operations, expected: &Operations, why: &str) {
    assert_eq!(actual.encode(), expected.encode(), "{why}: stored fields");
    assert_eq!(
        actual.pending_refusal_time, expected.pending_refusal_time,
        "{why}: runtime fields"
    );
}

fn folded(records: &[Record]) -> Operations {
    let mut operations = Operations::default();
    for record in records {
        operations.apply(record).unwrap();
    }
    operations
}

/// The state a finished, billed-once session has after a second run ends unpaid and its request
/// reached the cache.
fn pre_restore_state() -> Operations {
    folded(&[
        run_start("r0"),
        attempt("r0", 1, 1, 1_100),
        step_end("r0", 1),
        run_end("r0"),
        billed("r0"),
        run_start("r1"),
        attempt("r1", 1, 2, 2_100),
        step_end("r1", 1),
        run_end("r1"),
    ])
}

#[test]
fn the_boundary_has_its_own_kind_and_is_not_chat_activity() {
    let record = boundary(300);
    assert_eq!(record.kind(), 117);
    assert_eq!(record.stream(), crate::record::Stream::Ledger);
    assert_eq!(record.name(), "RestoreBoundary");
    assert_eq!(record.activity_ms(), None);
    assert_eq!(RestoreBoundary::FIELDS, &[(1, "at_ms", false)]);
    assert_eq!(hex(&record.encode_body()), "10ac02");
    assert_eq!(Record::decode(117, &record.encode_body()).unwrap(), record);
    // A required scalar writes nothing at its default (0) and reads back as 0, and refuses a
    // non-varint wire.
    assert_eq!(hex(&boundary(0).encode_body()), "");
    assert_eq!(
        Record::decode(117, &boundary(0).encode_body()).unwrap(),
        boundary(0)
    );
    assert_eq!(Record::decode(117, &[]).unwrap(), boundary(0));
    assert!(
        Record::decode(117, &[0x12, 0x00]).is_err(),
        "at_ms is a varint field"
    );
    assert_eq!(
        crate::record::kind_stream(117),
        Some(crate::record::Stream::Ledger)
    );
    assert_eq!(
        crate::record::kind_stream(121),
        Some(crate::record::Stream::Ledger)
    );
    assert_eq!(
        crate::record::kind_stream(122),
        Some(crate::record::Stream::Ledger)
    );
    assert_eq!(
        crate::record::kind_stream(123),
        Some(crate::record::Stream::Ledger)
    );
    assert_eq!(
        crate::record::kind_stream(124),
        Some(crate::record::Stream::Ledger)
    );
    assert_eq!(
        crate::record::kind_stream(125),
        Some(crate::record::Stream::Ledger)
    );
    assert_eq!(crate::record::kind_stream(126), None);
    assert!(record.setup_parts().refs().is_empty());
    assert!(record_ids(&record).is_empty());
}

#[test]
fn the_fold_refuses_an_unfinished_run_or_queued_sends_without_mutating() {
    let unfinished = folded(&[run_start("r1")]);
    let before = unfinished.clone();
    let mut refused = unfinished.clone();
    assert_eq!(
        refused.apply(&boundary(10)),
        Err(FoldError::RestoreBoundary("the latest run is unfinished"))
    );
    assert_ops_eq(&refused, &before, "a refused fold changes nothing");

    let paused = folded(&[run_start("r1"), pause("r1")]);
    assert!(paused.run.as_ref().unwrap().finished.is_none());
    let mut refused_paused = paused.clone();
    assert!(matches!(
        refused_paused.apply(&boundary(10)),
        Err(FoldError::RestoreBoundary(_))
    ));
    assert_ops_eq(
        &refused_paused,
        &paused,
        "a refused paused fold changes nothing",
    );

    let queued_ops = folded(&[
        run_start("r1"),
        run_end("r1"),
        queued("sub-1"),
        queued("sub-2"),
    ]);
    let mut refused_queue = queued_ops.clone();
    assert_eq!(
        refused_queue.apply(&boundary(10)),
        Err(FoldError::RestoreBoundary("sends are still queued"))
    );
    assert_ops_eq(
        &refused_queue,
        &queued_ops,
        "a refused fold changes nothing",
    );

    // A batch that ends the run and drains the queue first reaches an acceptable state.
    let mut settled = folded(&[
        run_start("r1"),
        queued("sub-1"),
        retract("sub-1"),
        run_end("r1"),
    ]);
    assert!(settled.run.as_ref().unwrap().finished.is_some());
    assert!(settled.queue.is_empty());
    settled.apply(&boundary(11)).unwrap();
}

#[test]
fn a_boundary_retires_only_the_four_fields_and_never_forges_payment() {
    let before = pre_restore_state();
    assert_eq!(before.billing_owed, ["r1"]);
    assert!(before.last_cache_send.is_some());
    assert_eq!(before.last_cache_attempt_digest, Some(Digest([2; 32])));
    assert_eq!(before.last_send_run.as_deref(), Some("r1"));
    assert!(before.session_usage.is_some());

    let mut after = before.clone();
    after.apply(&boundary(9_000)).unwrap();

    let mut expected = before.clone();
    expected.billing_owed.clear();
    expected.last_cache_send = None;
    expected.last_cache_attempt_digest = None;
    expected.last_send_run = None;
    assert_ops_eq(
        &after,
        &expected,
        "only billing_owed and the pre-restore cache/send fields change",
    );
    assert_eq!(
        after.run, before.run,
        "the stored run and its end stay intact"
    );
    assert_eq!(after.session_usage, before.session_usage);

    // Checkpoint encoding carries no extra member and round-trips the retired state.
    let encoded = after.encode();
    assert_ops_eq(
        &Operations::decode(&encoded).unwrap(),
        &after,
        "checkpoint round-trip",
    );

    for (name, reset) in [
        ("last_send_run", "restore_boundary"),
        ("last_cache_send", "restore_boundary"),
        ("last_cache_attempt_digest", "restore_boundary"),
        ("billing_owed", "billed or restore_boundary"),
    ] {
        let field = Operations::SCHEMA
            .iter()
            .find(|field| field.name == name)
            .unwrap_or_else(|| panic!("{name} in schema"));
        assert_eq!(field.reset, reset, "{name}");
    }
}

#[test]
fn normal_attempts_warms_and_billing_work_after_a_boundary() {
    let mut ops = pre_restore_state();
    ops.apply(&boundary(9_000)).unwrap();

    for record in [
        run_start("r2"),
        step_start("r2", 1),
        attempt("r2", 1, 3, 5_000),
    ] {
        ops.apply(&record).unwrap();
    }
    assert_eq!(ops.last_cache_attempt_digest, Some(Digest([3; 32])));
    assert_eq!(ops.last_send_run.as_deref(), Some("r2"));
    assert_eq!(
        ops.last_cache_send.as_ref().map(|send| send.sent_at_ms),
        Some(5_000)
    );

    // A warm that refreshes the new attempt's request advances the cache lifetime.
    ops.apply(&warmed("r2", 1, 3, 6_000)).unwrap();
    assert_eq!(
        ops.last_cache_send.as_ref().map(|send| send.sent_at_ms),
        Some(6_000)
    );

    ops.apply(&step_end("r2", 1)).unwrap();
    ops.apply(&run_end("r2")).unwrap();
    assert_eq!(ops.billing_owed, ["r2"], "only the new run's spend is owed");
    assert_eq!(ops.run.as_ref().unwrap().run_id, "r2");

    ops.apply(&billed("r2")).unwrap();
    assert!(ops.billing_owed.is_empty());
}

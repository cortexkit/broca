//! What a turn's records prove about its model requests, for the two readers that state it: the
//! spending hold that is given back as unused, and the turn's end that says nothing ran. A wrong
//! "nothing was sent" would free money that a request has used.

use super::*;
use crate::store_head::terminal_error::Dispatch;
use broca_protocol::{
    spend_budget::{Period, Scope, SpendLimit, SPEND_LIMIT_REACHED},
    FinishReason, ModelHandle, RunFinishReason, SpendLimitReached,
};
use broca_session_store::codec::{put_one, Digest, Id128, Message as _};
use broca_session_store::record::{
    Attempt, Pause, Resumed, RunEnd, RunStart, SpendLimitPause, StepEnd, StepStart, WriterOpened,
};
use serde_json::{json, Value};

const RUN: &str = "run-dispatch";

fn limit() -> SpendLimitReached {
    SpendLimitReached::new(SpendLimit::new(
        Scope::Overall,
        Period::Day,
        20,
        21,
        1_800_000_000_000,
    ))
}

fn start() -> Record {
    let mut body = Vec::new();
    put_one(&mut body, 1, false, &RUN.to_owned());
    put_one(&mut body, 2, false, &ModelHandle::new("test", "synthetic"));
    put_one(&mut body, 4, false, &1u32);
    Record::RunStart(Box::new(RunStart::decode(&body).unwrap()))
}

fn step(step_id: u64) -> Record {
    Record::StepStart(StepStart {
        run_id: RUN.into(),
        answer_check: None,
        step_id,
        mid: None,
        started_at_ms: None,
        account_ref: None,
        steers: Vec::new(),
    })
}

fn attempt(run_id: &str) -> Record {
    Record::Attempt(Box::new(Attempt {
        run_id: run_id.into(),
        step_id: 1,
        attempt: 1,
        attempt_id: None,
        outcome: "ok".into(),
        http_status: Some(200),
        request_body_len: 1,
        request_body_sha256: Digest([0; 32]),
        response_body_len: 1,
        response_body_sha256: Digest([0; 32]),
        ts_ms: 2,
        sent_at_ms: Some(1),
        first_content_at_ms: None,
        last_content_at_ms: None,
        transport: None,
        served_account_ref: None,
        billing: None,
        telemetry: None,
        reached_cache: None,
        requested_cache_ttl_ms: None,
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

fn step_end() -> Record {
    Record::StepEnd(StepEnd {
        run_id: RUN.into(),
        step_id: 1,
        usage: None,
        finish_reason: Some(FinishReason::ToolCalls),
        retries_used: 0,
        service_tier_used: None,
        speed_used: None,
        call_count: 0,
        hooks: None,
        budget_finalize: None,
        total_usage: None,
        stop_met: None,
        limiting_stop_met: None,
        estimated: Vec::new(),
        stopped: None,
        fallback: None,
        by_model: Vec::new(),
    })
}

/// A pause before a request, at the spending check.
fn at_the_check() -> Record {
    pause(PauseReason::SpendLimit)
}

fn pause(reason: PauseReason) -> Record {
    Record::Pause(Pause {
        run_id: RUN.into(),
        reason,
        ts_ms: Some(1),
        error: None,
        account_limit: None,
        spend_limit: (reason == PauseReason::SpendLimit).then(|| {
            Box::new(SpendLimitPause {
                detail: limit(),
                request_id: "question".into(),
                question: SpendLimitQuestion::BudgetOwner,
            })
        }),
        unsettled: None,
        routing_admission: None,
    })
}

fn resumed() -> Record {
    Record::Resumed(Resumed {
        run_id: RUN.into(),
        resumed_from_seq: 1,
        messages: 0,
        model_steps: 0,
        tool_results: 0,
        redone: Vec::new(),
        indeterminate: Vec::new(),
        terminal_batch: None,
    })
}

fn opened() -> Record {
    Record::WriterOpened(WriterOpened {
        generation: Id128([7; 16]),
        opening_agent_id: None,
    })
}

#[test]
fn only_a_pause_before_the_first_request_proves_that_nothing_was_sent() {
    use ModelDispatch::{NothingSent, Sent, Unknown};
    let check = at_the_check;
    let sign_in = || pause(PauseReason::AuthRequired);
    for (name, records, expected) in [
        (
            "waits at its first check",
            vec![start(), step(1), check()],
            NothingSent,
        ),
        (
            "waits there again after a resume",
            vec![start(), step(1), check(), resumed(), check()],
            NothingSent,
        ),
        (
            "another turn's request doesn't count",
            vec![start(), attempt("another-run"), step(1), check()],
            NothingSent,
        ),
        (
            "waits for a sign-in before its first step",
            vec![start(), sign_in()],
            NothingSent,
        ),
        // A sign-in can also fail after the provider was called.
        (
            "waits for a sign-in in a step",
            vec![start(), step(1), sign_in()],
            Unknown,
        ),
        (
            "a request went out",
            vec![start(), step(1), attempt(RUN), check()],
            Sent,
        ),
        (
            "the step has no end and no wait",
            vec![start(), step(1)],
            Unknown,
        ),
        // The first step may have sent its request and lost the record in a crash.
        (
            "an earlier step is open",
            vec![start(), step(1), step(2), check()],
            Unknown,
        ),
        (
            "resumed out of an open step",
            vec![start(), step(1), resumed(), check()],
            Unknown,
        ),
        (
            "a step is over",
            vec![start(), step(1), step_end(), check()],
            Unknown,
        ),
        (
            "the turn's start isn't among the records",
            vec![step(1), check()],
            Unknown,
        ),
    ] {
        let records: Vec<_> = (1..).zip(records).collect();
        assert_eq!(recovered(RUN, &records), expected, "{name}");
    }
}

#[test]
fn an_ended_turn_says_that_nothing_ran_only_where_its_records_prove_it() {
    let spend = || Some(serde_json::to_value(limit()).unwrap());
    for (name, records, detail, expected) in [
        ("refused before any step", vec![start()], None, true),
        (
            "refused at the first check",
            vec![start(), step(1)],
            spend(),
            true,
        ),
        // Without the spending refusal, the step's request may have left.
        (
            "failed in its first step",
            vec![start(), step(1)],
            None,
            false,
        ),
        (
            "another writer took over an open step",
            vec![start(), step(1), opened()],
            spend(),
            false,
        ),
        (
            "another writer took over a turn that waited at the check",
            vec![start(), step(1), at_the_check(), opened()],
            spend(),
            true,
        ),
        (
            "another writer took over after the wait was over",
            vec![start(), step(1), at_the_check(), resumed(), opened()],
            spend(),
            false,
        ),
        (
            "a request went out",
            vec![start(), step(1), attempt(RUN)],
            spend(),
            false,
        ),
        (
            "a step is over",
            vec![start(), step(1), step_end()],
            spend(),
            false,
        ),
    ] {
        let mut dispatch = Dispatch::default();
        for record in &records {
            dispatch.record(RUN, record);
        }
        assert!(!dispatch.nothing_ran(None, None), "{name}: it goes on");
        dispatch.record(
            RUN,
            &Record::RunEnd(RunEnd {
                run_id: RUN.into(),
                reason: RunFinishReason::Error,
                usage: None,
                ts_ms: Some(9),
                retries_used: 0,
                interrupt_reason: None,
                error: Some(json!({"message": "synthetic"}).into()),
            }),
        );
        let code = detail
            .as_ref()
            .map_or("invalid_params", |_: &Value| SPEND_LIMIT_REACHED);
        assert_eq!(
            dispatch.nothing_ran(Some(code), detail.as_ref()),
            expected,
            "{name}"
        );
    }
}

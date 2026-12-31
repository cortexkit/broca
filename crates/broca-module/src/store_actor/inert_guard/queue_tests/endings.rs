use super::*;
use broca_protocol::spend_budget::{Period, Scope, SpendLimit};
use broca_records::record::{AccountLimitPause, RunCancelAt};
use broca_records::session_storage::StorageClass;
use broca_session_store::codec::Digest;
use broca_session_store::fold::operations::Resolution;
use broca_session_store::record::{
    Assistant, Attempt, BatchStart, PartKind, PrepaidRefusal, SpendLimitPause, SpendLimitQuestion,
    StepEnd, StepStart, StructuredResult, ToolHeld, ToolIntent,
};
use broca_test_support::EVENT_HANG_GUARD;

mod boot;
mod close_out;

pub(super) const RUN: &str = "original";
const BATCH: &str = "original-b1";

#[derive(Clone, Copy, Debug)]
enum Cut {
    Unpaused,
    Paused(PauseReason),
    NaturalEnd,
    UnresolvedCall,
    HeldCall,
    Submit,
}

pub(super) fn step_start() -> Record {
    Record::StepStart(StepStart {
        answer_check: None,
        run_id: RUN.into(),
        step_id: 1,
        mid: None,
        started_at_ms: None,
        account_ref: None,
        steers: Vec::new(),
    })
}

pub(super) fn step_end(tool_calls: u32) -> Record {
    use broca_protocol::content::FinishReason;
    Record::StepEnd(StepEnd {
        run_id: RUN.into(),
        step_id: 1,
        finish_reason: Some(if tool_calls == 0 {
            FinishReason::Stop
        } else {
            FinishReason::ToolCalls
        }),
        call_count: tool_calls,
        usage: None,
        retries_used: 0,
        service_tier_used: None,
        speed_used: None,
        fallback: None,
        hooks: None,
        budget_finalize: None,
        total_usage: None,
        stop_met: None,
        limiting_stop_met: None,
        by_model: Vec::new(),
        estimated: Vec::new(),
        stopped: None,
    })
}

pub(super) fn tool_turn(name: &str) -> Record {
    use broca_protocol::content::{ContentBlock, Message, Role, ToolCall};
    Record::Assistant(Assistant {
        run_id: RUN.into(),
        step_id: 1,
        provider_message_id: broca_protocol::MessageId("assistant-1".into()),
        message: Arc::new(Message::new(
            Role::Assistant,
            vec![ContentBlock::ToolCall(ToolCall {
                tool_call_id: broca_protocol::ToolCallId("call-1".into()),
                tool_name: name.into(),
                input: json!({"answer": 42}).into(),
                thought_signature: None,
                provider_state: None,
            })],
        )),
        usage: None,
        written_at_ms: None,
        last_content_at_ms: None,
        tags_v1: None,
        budget_finalize: None,
        pruned: Vec::new(),
        fallback_reasoning: Vec::new(),
    })
}

pub(super) fn open_call(held: bool) -> Vec<Record> {
    let id = broca_protocol::ToolCallId("call-1".into());
    let mut records = vec![
        Record::BatchStart(BatchStart {
            run_id: RUN.into(),
            batch_id: BATCH.into(),
            step_id: 1,
            planned: vec![id.clone()],
            mid: None,
            shown_tags: Vec::new(),
        }),
        Record::ToolIntent(ToolIntent {
            run_id: RUN.into(),
            batch_id: BATCH.into(),
            tool_call_id: id.clone(),
            tool_name: Some("read".into()),
            module_id: Some("test-tools".into()),
            args_digest: Digest([1; 32]),
            args: None,
            call_key: Some("held-key".into()),
            approval_digest: None,
            dispatched_at_ms: Some(1),
            schema_pin: None,
            hooks: None,
            key_derived: None,
            tool_route: None,
            wake_at_ms: None,
        }),
    ];
    if held {
        records.push(Record::ToolHeld(ToolHeld {
            batch_id: BATCH.into(),
            tool_call_id: id,
            call_key: "held-key".into(),
            module: "test-tools".into(),
            reason: "pending".into(),
            detail_digest: None,
            held_at_ms: 2,
            sequential: false,
        }));
    }
    records
}

pub(super) fn refusal() -> Record {
    Record::Attempt(Box::new(Attempt {
        run_id: RUN.into(),
        step_id: 1,
        attempt: 1,
        attempt_id: None,
        outcome: "http_error".into(),
        http_status: Some(402),
        request_body_len: 0,
        request_body_sha256: Digest([1; 32]),
        response_body_len: 0,
        response_body_sha256: Digest([2; 32]),
        ts_ms: 1,
        sent_at_ms: None,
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
        prepaid_refusal: Some(Box::new(PrepaidRefusal {
            credential_id: "key".into(),
            routed_account: "key".into(),
            observed_at_ms: 1,
            error: json!({
                "class": "permanent", "status": 402, "message": "balance exhausted",
                "provider_code": "billing_exhausted"
            })
            .into(),
        })),
    }))
}

async fn fixture(cut: Cut) -> (Rig, Actor) {
    fixture_with_cipher(cut, Cipher::None).await
}

async fn fixture_with_cipher(cut: Cut, cipher: Cipher) -> (Rig, Actor) {
    use broca_protocol::structured_output::{self, FrozenStructuredOutput};
    let (rig, mut actor, mut start) = ordinary_start(cipher).await;
    let spend = matches!(cut, Cut::Paused(PauseReason::SpendLimit));
    let quota = matches!(cut, Cut::Paused(PauseReason::AccountLimit));
    start.refuse_spend_limit = (!spend).then_some(true);
    if spend {
        start.auth_selection = Some(json!({
            "credential_id": "key", "resolved_credential_id": "key", "auth_method": "apikey",
            "account_decision": {"path": "routed", "admission_id": "admission", "decision_id": "decision",
                "conversation_key": "conversation", "routed_ref": "route"}
        }));
    }
    let submit = matches!(cut, Cut::Submit).then(|| {
        let config = json!({"structured_output": {
            "mode": "submit_tool", "name": "result", "schema_jcs": "{\"type\":\"object\"}",
            "enforcement": "best_effort", "delivery": "unconstrained"
        }});
        start
            .setup
            .retain(|part| part.kind != PartKind::RenderConfig);
        start
            .setup
            .push(actor.parts.put(PartKind::RenderConfig, &config).unwrap());
        FrozenStructuredOutput::from_frozen_render_config(Some(&config)).unwrap()
    });
    append(&mut actor, &[Record::RunStart(start)]).await;
    if spend || quota {
        append(&mut actor, &[step_start()]).await;
    }
    let attempt_seq = actor.session.next_seq();
    let records = match cut {
        Cut::Unpaused => vec![step_start()],
        Cut::Paused(reason) => {
            let mut records = Vec::new();
            if spend {
                records.push(refusal());
            } else if quota {
                let Record::Attempt(mut attempt) = refusal() else {
                    unreachable!()
                };
                attempt.http_status = Some(429);
                attempt.prepaid_refusal = None;
                records.push(Record::Attempt(attempt));
            }
            records.push(Record::Pause(Pause {
                run_id: RUN.into(),
                reason,
                ts_ms: Some(1),
                error: None,
                account_limit: quota.then(|| {
                    serde_json::to_value(AccountLimitPause {
                        failed_step: broca_protocol::StepId(1),
                        failed_attempt_seq: attempt_seq,
                        attempt_id: None,
                        attempt: 1,
                        paused_at_ms: 1,
                        observed_at_ms: 1,
                        auth_method: "oauth".into(),
                        credential_id: "subscription".into(),
                        credential_ref: None,
                        account_ref: None,
                        disposition: broca_protocol::provider::AccountLimitDisposition::ACCOUNT,
                        resets_at_ms: Some(2),
                        retry_after_secs: None,
                        resume_not_before_ms: 2,
                        request_body_len: 0,
                        request_body_sha256: "01".repeat(32),
                        selection_round: 0,
                        next_routing_check_ms: None,
                    })
                    .unwrap()
                    .into()
                }),
                spend_limit: spend.then(|| {
                    Box::new(SpendLimitPause {
                        detail: broca_protocol::SpendLimitReached::new(SpendLimit::new(
                            Scope::Overall,
                            Period::Day,
                            20,
                            21,
                            5,
                        )),
                        question: SpendLimitQuestion::RoutingContinuation {
                            wall_attempt_seq: attempt_seq,
                        },
                        request_id: "admission".into(),
                    })
                }),
                routing_admission: None,
            }));
            records
        }
        Cut::NaturalEnd => vec![step_start(), step_end(0)],
        Cut::UnresolvedCall | Cut::HeldCall => {
            let mut records = vec![step_start(), tool_turn("read"), step_end(1)];
            records.extend(open_call(matches!(cut, Cut::HeldCall)));
            records
        }
        Cut::Submit => vec![
            step_start(),
            tool_turn(broca_protocol::structured_output::SUBMIT_RESULT_TOOL),
            step_end(1),
            Record::StructuredResult(StructuredResult {
                run_id: RUN.into(),
                result: serde_json::to_value(structured_output::result(
                    &submit.unwrap(),
                    true,
                    Some(&json!({"answer":42})),
                    None,
                    Vec::new(),
                ))
                .unwrap(),
            }),
        ],
    };
    append(&mut actor, &records).await;
    let run = actor.unfinished_run().unwrap();
    assert!(run.is_marked());
    match cut {
        Cut::UnresolvedCall => assert!(matches!(run.resolution(), Resolution::Interrupted(_))),
        Cut::HeldCall => assert!(
            matches!(run.resolution(), Resolution::ProviderHeld(calls) if !calls.is_empty())
        ),
        Cut::NaturalEnd => assert_eq!(
            run.resolution(),
            Resolution::Idle(RunFinishReason::Completed)
        ),
        Cut::Submit => assert_eq!(run.resolution(), Resolution::Resume),
        _ => {}
    }
    (rig, actor)
}

#[derive(Clone, Copy, Debug)]
enum Cause {
    Stop(RunCancelAt),
    SavedCancel(CancelPoint),
    Interrupt { reopen: bool },
}

async fn stop(actor: &mut Actor, at: RunCancelAt) -> CancelOutcome {
    let (reply, answer) = oneshot::channel();
    assert!(
        !actor
            .handle(LineageCmd::Cancel {
                run_id: RunId(RUN.into()),
                at,
                reply,
            })
            .await
    );
    answer.await.unwrap()
}

async fn assert_cold_cancel(actor: &Actor) {
    let status = crate::store_status::run_facts(&actor.session, &actor.parts, RUN, false, None)
        .await
        .unwrap();
    let response = crate::store_status::status_response(status, RUN, None).unwrap();
    let json = serde_json::to_value(response).unwrap();
    assert_eq!(json["state"], "cancelled", "{json}");
    assert_eq!(
        crate::store_open::recovery::recovery_owed(
            actor.session.operations(),
            false,
            Some((StorageClass::Ordinary, &actor.parts)),
        ),
        Some("run_cancel")
    );
}

async fn assert_only_cancelled(actor: &mut Actor, before: u64) {
    actor.run_to_end().await;
    let run = actor.session.operations().run.as_ref().unwrap();
    assert_eq!(run.run_id, RUN);
    assert_eq!(run.finished, Some(RunFinishReason::Cancelled), "{run:?}");
    let records = actor.session.open_log_records().await.unwrap();
    assert_eq!(
        records
            .iter()
            .filter(|(_, record)| matches!(record,
                Record::RunEnd(end) if end.run_id == RUN && end.reason == RunFinishReason::Cancelled
            ))
            .count(),
        1
    );
    for (seq, record) in records {
        if seq >= before {
            assert!(
                matches!(
                    record,
                    Record::CancelRequest(_)
                        | Record::QueuedSend(_)
                        | Record::RunEnd(_)
                        | Record::ToolOutcome(_)
                        | Record::ToolReply(_)
                        | Record::BatchEnd(_)
                        | Record::BatchStart(_)
                        | Record::EntryFacts(_)
                        | Record::TurnFacts(_)
                        | Record::WriterOpened(_)
                        | Record::Input(_)
                ),
                "not a cancellation close-out record: {record:?}"
            );
            if let Record::ToolOutcome(outcome) = record {
                assert_ne!(
                    outcome.outcome,
                    broca_session_store::record::CallOutcome::Completed
                );
            }
        }
    }
}

async fn ending(cut: Cut, cause: Cause) {
    let (rig, mut actor) = fixture(cut).await;
    let before = actor.session.next_seq();
    // The provider now reports a different renderer configuration. It is not consulted to close
    // the marked run. Load the override before starting the existing resume executor.
    *rig.executor.next_render_config.lock().unwrap() = Some(json!({"provider":"changed"}));
    if matches!(cause, Cause::Interrupt { .. }) {
        let marked = interrupts::interrupt(&mut actor, "marked", true);
        append(&mut actor, &[marked]).await;
    }
    match cause {
        Cause::Stop(at) => assert!(matches!(stop(&mut actor, at).await, CancelOutcome::Ack)),
        Cause::SavedCancel(at) => {
            append(
                &mut actor,
                &[Record::CancelRequest(CancelRequest {
                    run_id: RUN.into(),
                    at,
                    reason: None,
                })],
            )
            .await;
            actor = rig.reopen(actor).await;
            assert_cold_cancel(&actor).await;
            actor.recover().await;
        }
        Cause::Interrupt { reopen: true } => {
            let ordinary = interrupts::interrupt(&mut actor, "ordinary", false);
            append(&mut actor, &[ordinary]).await;
            actor = rig.reopen(actor).await;
            assert_cold_cancel(&actor).await;
            actor.recover().await;
        }
        Cause::Interrupt { reopen: false } => assert_pending(
            live(&mut actor, "ordinary", Delivery::Interrupt, None).await,
            "ordinary",
        ),
    }
    assert_only_cancelled(&mut actor, before).await;
    assert_eq!(rig.calls(), 0);
    let mut actor = rig.reopen(actor).await;
    actor.recover().await;
    assert_only_cancelled(&mut actor, before).await;
    assert!(matches!(
        stop(&mut actor, RunCancelAt::Now).await,
        CancelOutcome::NotActive
    ));
    if matches!(cause, Cause::Interrupt { .. }) {
        assert_eq!(queue_ids(&actor), [MARKED, "sub-ordinary"]);
        assert_eq!(
            actor.retract(SubmissionId(MARKED.into())).await,
            RetractOutcome::Retracted
        );
        actor.run_to_end().await;
        assert_eq!(rig.calls(), 1);
        let run = actor.session.operations().run.as_ref().unwrap();
        assert_eq!(run.run_id, "ordinary");
        assert_eq!(run.finished, Some(RunFinishReason::Completed));
    }
    actor.session.close().await.unwrap();
}

#[tokio::test]
async fn marked_ending_all_causes_take_the_cancelled_close_out() {
    for cut in [
        Cut::Unpaused,
        Cut::Paused(PauseReason::Restart),
        Cut::Paused(PauseReason::AccountLimit),
        Cut::Paused(PauseReason::AuthRequired),
        Cut::Paused(PauseReason::SpendLimit),
        Cut::NaturalEnd,
        Cut::UnresolvedCall,
    ] {
        for cause in [
            Cause::Stop(RunCancelAt::Now),
            Cause::Stop(RunCancelAt::StepBoundary),
            Cause::SavedCancel(CancelPoint::Now),
            Cause::SavedCancel(CancelPoint::StepBoundary),
            Cause::Interrupt { reopen: false },
            Cause::Interrupt { reopen: true },
        ] {
            broca_test_support::wait_for("the marked run to close out", ending(cut, cause), || {
                format!("{cut:?} did not close out for {cause:?}")
            })
            .await;
        }
    }
}

#[tokio::test]
async fn marked_ending_an_interrupt_never_completes_a_recorded_submit() {
    for reopen in [false, true] {
        broca_test_support::wait_for(
            "the recorded submit to close without completing",
            ending(Cut::Submit, Cause::Interrupt { reopen }),
            || format!("reopen: {reopen}"),
        )
        .await;
    }
}

#[tokio::test]
async fn marked_ending_wrong_preparation_routes_refuse_before_reading() {
    let (rig, mut actor) = fixture(Cut::Paused(PauseReason::SpendLimit)).await;
    let before = actor.session.next_seq();
    let mut run = actor.unfinished_run().unwrap().clone();
    // Keep the refusal evidence, but make reading the start fail with a different error.
    run.start = None;
    assert!(run.is_marked());
    assert!(
        matches!(actor.recovery_start(&run), Err(PartReadError::Damaged(message))
        if message == "a marked run can only be prepared for cancellation")
    );
    assert!(
        matches!(actor.cancelled_recovery_start(&run, &CancellationToken::new()),
        Err(PartReadError::Damaged(message))
        if message == "close-out cannot be prepared before cancellation is requested")
    );

    actor.recover().await;
    assert!(actor.unfinished_run().unwrap().is_marked());
    assert!(actor.run.is_none());
    assert!(actor.restart_retry.at().is_none());
    assert_eq!(actor.session.next_seq(), before);
    assert_eq!(rig.calls(), 0);
    actor.session.close().await.unwrap();
}

#[tokio::test]
async fn marked_ending_ignores_a_cancel_for_another_run() {
    let (rig, mut actor) = fixture(Cut::Unpaused).await;
    append(
        &mut actor,
        &[Record::CancelRequest(CancelRequest {
            run_id: "old-run".into(),
            at: CancelPoint::Now,
            reason: None,
        })],
    )
    .await;
    let mut actor = rig.reopen(actor).await;
    let before = actor.session.next_seq();
    actor.recover().await;
    assert!(actor.unfinished_run().unwrap().cancel.is_none());
    assert!(actor.run.is_none());
    assert_eq!(actor.session.next_seq(), before);
    assert_eq!(rig.calls(), 0);
    actor.session.close().await.unwrap();
}

#[tokio::test]
async fn marked_ending_only_stop_can_end_a_provider_held_call() {
    tokio::time::timeout(EVENT_HANG_GUARD, async {
        let (rig, mut actor) = fixture(Cut::HeldCall).await;
        let marked = interrupts::interrupt(&mut actor, "marked", true);
        append(&mut actor, &[marked]).await;
        assert_pending(
            live(&mut actor, "ordinary", Delivery::Interrupt, None).await,
            "ordinary",
        );
        assert!(actor.run.is_none());
        let mut actor = rig.reopen(actor).await;
        let before = actor.session.next_seq();
        actor.recover().await;
        assert!(actor.run.is_none());
        assert_eq!(actor.session.next_seq(), before);
        assert!(matches!(
            stop(&mut actor, RunCancelAt::Now).await,
            CancelOutcome::Ack
        ));
        assert_only_cancelled(&mut actor, before).await;
        assert!(actor
            .session
            .operations()
            .run
            .as_ref()
            .unwrap()
            .open_batch
            .is_none());
        assert_eq!(queue_ids(&actor), [MARKED, "sub-ordinary"]);
        assert_eq!(rig.calls(), 0);
        actor.session.close().await.unwrap();
    })
    .await
    .expect("the held call and run close without a provider result");
}

#[derive(Clone, Copy)]
enum InterruptTiming {
    BeforeFreeze,
    WhileFrozen,
}

async fn queue_move_interrupts(actor: &mut Actor, checkpoint: bool) {
    let marked = interrupts::interrupt(actor, "marked", true);
    let ordinary = interrupts::interrupt(actor, "ordinary", false);
    append(actor, &[marked, ordinary]).await;
    if checkpoint {
        actor.session.seal(None, 42).await.unwrap();
    }
}

async fn ending_under_freeze(
    cut: Cut,
    cipher: Cipher,
    checkpoint: bool,
    reopen_after_thaw: Option<bool>,
    interrupt_timing: InterruptTiming,
) {
    use crate::harness_move::AbortRequest;
    let (rig, mut actor) = fixture_with_cipher(cut, cipher).await;
    if matches!(interrupt_timing, InterruptTiming::BeforeFreeze) {
        queue_move_interrupts(&mut actor, checkpoint).await;
    }
    let frozen = actor
        .freeze_for_move(FreezeRequest::new("move-one", "freeze-one"))
        .await
        .unwrap();
    assert!(!frozen.idle);
    if matches!(interrupt_timing, InterruptTiming::WhileFrozen) {
        queue_move_interrupts(&mut actor, checkpoint).await;
    }
    let pause = actor.unfinished_run().unwrap().paused;
    let mut actor = rig.reopen(actor).await;
    let before = actor.session.next_seq();
    actor.recover().await;
    assert!(actor.run.is_none());
    assert_eq!(actor.unfinished_run().unwrap().paused, pause);
    assert_eq!(actor.session.next_seq(), before);
    let before = if let Some(reopen) = reopen_after_thaw {
        assert!(actor
            .thaw(AbortRequest {
                move_id: "move-one".into(),
                request_key: "abort-one".into(),
            })
            .await
            .unwrap());
        assert_eq!(actor.session.next_seq(), before + 1);
        let before = actor.session.next_seq();
        if reopen {
            actor = rig.reopen(actor).await;
            assert_cold_cancel(&actor).await;
            actor.recover().await;
        } else {
            actor.go_on_after_thaw().await;
        }
        before
    } else {
        assert!(matches!(
            stop(&mut actor, RunCancelAt::Now).await,
            CancelOutcome::Ack
        ));
        before
    };
    assert_only_cancelled(&mut actor, before).await;
    assert_eq!(queue_ids(&actor), [MARKED, "sub-ordinary"]);
    let mut actor = rig.reopen(actor).await;
    let reopened = actor.session.next_seq();
    actor.recover().await;
    assert_eq!(actor.session.next_seq(), reopened);
    assert_eq!(rig.calls(), 0);
    actor.session.close().await.unwrap();
}

async fn paused_endings_at(interrupt_timing: InterruptTiming) {
    for reason in [PauseReason::AuthRequired, PauseReason::SpendLimit] {
        for cipher in CIPHERS {
            for checkpoint in [false, true] {
                for reopen_after_thaw in [None, Some(false), Some(true)] {
                    tokio::time::timeout(
                        EVENT_HANG_GUARD,
                        ending_under_freeze(
                            Cut::Paused(reason),
                            cipher,
                            checkpoint,
                            reopen_after_thaw,
                            interrupt_timing,
                        ),
                    )
                    .await
                    .expect("freeze leaves the marked run parked only until Stop or thaw");
                }
            }
        }
    }
}

#[tokio::test]
async fn marked_move_paused_ending_rechecks_interrupts_queued_before_freeze() {
    paused_endings_at(InterruptTiming::BeforeFreeze).await;
}

#[tokio::test]
async fn marked_move_paused_ending_rechecks_interrupts_queued_while_frozen() {
    paused_endings_at(InterruptTiming::WhileFrozen).await;
}

#[tokio::test]
async fn marked_move_stop_ends_an_unpaused_run_without_thawing() {
    let (rig, mut actor) = fixture(Cut::Unpaused).await;
    let frozen = actor
        .freeze_for_move(FreezeRequest::new("move-one", "freeze-one"))
        .await
        .unwrap();
    assert!(!frozen.idle);
    let before = actor.session.next_seq();
    assert!(matches!(
        stop(&mut actor, RunCancelAt::Now).await,
        CancelOutcome::Ack
    ));
    assert_only_cancelled(&mut actor, before).await;
    assert!(actor.harness_frozen());
    let mut actor = rig.reopen(actor).await;
    let before = actor.session.next_seq();
    actor.recover().await;
    assert_eq!(actor.session.next_seq(), before);
    assert_eq!(rig.calls(), 0);
    actor.session.close().await.unwrap();
}

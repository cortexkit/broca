use broca_protocol::spend_budget::{Period, Scope, SpendLimit};
use broca_protocol::{PauseReason, RunFinishReason, SpendLimitReached};
use broca_session_store::codec::Digest;
use broca_session_store::record::{
    AuthRefrozen, BatchStart, CallOutcome, Pause, Record, RunEnd, RunStart, SpendLimitPause,
    SpendLimitQuestion, StepStart, ToolHeld, ToolIntent, ToolOutcome,
};
use serde_json::json;

use super::*;

fn recorder() -> (Recorder, &'static Ring<RunOutcome>) {
    let target: &'static Ring<RunOutcome> = Box::leak(Box::new(Ring::new(0)));
    let recorder = Recorder {
        target,
        now_ms: || 42,
        run: None,
        settings: None,
        unsynced: Vec::new(),
    };
    (recorder, target)
}

fn start(run: &str, seeded: bool) -> Record {
    Record::RunStart(Box::new(RunStart {
        imported_ids: None,
        render_identity: None,
        model_follow: None,
        refuse_spend_limit: None,
        message_marks: None,
        named_speaker: None,
        kept_notice: None,
        run_id: run.into(),
        model: serde_json::from_value(json!({"provider_module_id": "anthropic", "model_id": "m"}))
            .unwrap(),
        setup: Vec::new(),
        renderer_version: 1,
        submission_id: None,
        send_id: None,
        request_identity_digest: None,
        ts_ms: Some(1),
        written_at_ms: Some(1),
        session_class: None,
        retention_secs: None,
        title: None,
        context_limit: None,
        service_tier: None,
        route_decision_id: None,
        compaction_plan_version: None,
        auth_selection: Some(json!({"credential_id": "oauth:anthropic:acct1"})),
        run_choices: None,
        origin: None,
        principal: None,
        scope: None,
        hooks: None,
        keep_warm: None,
        on_restart: None,
        seeded: seeded.then_some(true),
        refusal_schedule: None,
    }))
}

fn pause(run: &str, reason: PauseReason, ts_ms: u64) -> Record {
    Record::Pause(Pause {
        run_id: run.into(),
        reason,
        ts_ms: Some(ts_ms),
        error: None,
        account_limit: None,
        spend_limit: None,
        unsettled: None,
        routing_admission: None,
    })
}

fn step(run: &str) -> Record {
    Record::StepStart(StepStart {
        run_id: run.into(),
        answer_check: None,
        step_id: 2,
        mid: None,
        started_at_ms: None,
        account_ref: None,
        steers: Vec::new(),
    })
}

fn end(run: &str, reason: RunFinishReason, error: Option<serde_json::Value>) -> Record {
    Record::RunEnd(RunEnd {
        run_id: run.into(),
        reason,
        usage: None,
        ts_ms: Some(9),
        retries_used: 0,
        interrupt_reason: (reason == RunFinishReason::Interrupted).then(|| "tool_outage".into()),
        error: error.map(|error| broca_protocol::json::Json::from_value(&error)),
    })
}

fn durable(recorder: &mut Recorder, records: &[Record]) {
    told(
        recorder,
        Appended::Records {
            first: 1,
            records,
            durable: true,
        },
    );
}

/// Tells `recorder` of an append without the session's state, on which only a held call's pause
/// depends.
fn told(recorder: &mut Recorder, appended: Appended<'_>) {
    recorder.appended(appended, None);
}

fn outcomes(ring: &Ring<RunOutcome>) -> Vec<RunOutcome> {
    ring.snapshot(0, i64::MAX).unwrap().events
}

fn outcome(at_ms: i64, run: &str, credential: &str, kind: OutcomeKind) -> RunOutcome {
    RunOutcome {
        at_ms,
        run_id: run.into(),
        provider: Some("anthropic".into()),
        model: Some("m".into()),
        credential: Some(credential.into()),
        kind,
    }
}

/// A run's error end carries its provider and model, its credential (the one an account move
/// chose, once there is one), the error's class, provider code and HTTP status, and the last step
/// the run started.
#[test]
fn an_error_end_names_the_provider_model_credential_class_code_status_and_step() {
    let (mut recorder, ring) = recorder();
    let error = json!({"class": "permanent", "message": "no credit",
        "provider_code": "billing_exhausted", "status": 402});
    durable(
        &mut recorder,
        &[
            start("r1", false),
            Record::AuthRefrozen(AuthRefrozen {
                replaces: None,
                run_id: "r1".into(),
                ts_ms: None,
                auth_selection: json!({"credential_id": "oauth:anthropic:acct2"}),
            }),
            step("r1"),
            end("r1", RunFinishReason::Error, Some(error)),
        ],
    );
    assert_eq!(
        outcomes(ring),
        [outcome(
            9,
            "r1",
            "oauth:anthropic:acct2",
            OutcomeKind::Error {
                class: Some("permanent".into()),
                code: Some("billing_exhausted".into()),
                status: Some(402),
                step: Some(2),
            },
        )]
    );
}

/// A reported pause, then the step it resumes with, then a completed end: the pause and its
/// clearing are reported, the completion itself is not. A restart pause is never reported.
#[test]
fn a_sign_in_pause_is_cleared_by_its_resume_and_a_restart_pause_is_not_reported() {
    let (mut recorder, ring) = recorder();
    durable(
        &mut recorder,
        &[
            start("r1", false),
            pause("r1", PauseReason::AuthRequired, 5),
            step("r1"),
            end("r1", RunFinishReason::Completed, None),
            start("r2", false),
            pause("r2", PauseReason::Restart, 6),
            end("r2", RunFinishReason::Completed, None),
        ],
    );
    let acct = "oauth:anthropic:acct1";
    assert_eq!(
        outcomes(ring),
        [
            outcome(
                5,
                "r1",
                acct,
                OutcomeKind::Paused {
                    reason: PauseReason::AuthRequired,
                    asked_at_ms: None,
                }
            ),
            outcome(42, "r1", acct, OutcomeKind::Resumed),
        ]
    );
}

/// An account-limit pause that ends the run another way clears too; an interrupted end carries
/// its reason.
#[test]
fn an_account_limit_pause_cleared_by_its_end_and_an_interruption_with_its_reason() {
    let (mut recorder, ring) = recorder();
    durable(
        &mut recorder,
        &[
            start("r1", false),
            pause("r1", PauseReason::AccountLimit, 5),
            end("r1", RunFinishReason::Cancelled, None),
            start("r2", false),
            end("r2", RunFinishReason::Interrupted, None),
        ],
    );
    let kinds: Vec<_> = outcomes(ring)
        .into_iter()
        .map(|o| (o.run_id, o.kind))
        .collect();
    assert_eq!(
        kinds,
        [
            (
                "r1".to_owned(),
                OutcomeKind::Paused {
                    reason: PauseReason::AccountLimit,
                    asked_at_ms: None,
                }
            ),
            ("r1".to_owned(), OutcomeKind::Resumed),
            (
                "r2".to_owned(),
                OutcomeKind::Interrupted {
                    reason: Some("tool_outage".into())
                }
            ),
        ]
    );
}

/// Nothing is reported before a barrier makes it durable, a revert drops what wasn't yet, and a
/// seeded run (an import or a fork) reports nothing.
#[test]
fn outcomes_wait_for_durability_and_seeded_runs_report_nothing() {
    let (mut recorder, ring) = recorder();
    let unsynced = |first, records| Appended::Records {
        first,
        records,
        durable: false,
    };
    let r1 = [start("r1", false), end("r1", RunFinishReason::Error, None)];
    told(&mut recorder, unsynced(1, &r1));
    assert!(outcomes(ring).is_empty(), "nothing is durable yet");
    told(&mut recorder, Appended::Replaced);
    told(&mut recorder, Appended::Synced);
    assert!(outcomes(ring).is_empty(), "the revert took the end back");
    durable(
        &mut recorder,
        &[start("r2", true), end("r2", RunFinishReason::Error, None)],
    );
    assert!(outcomes(ring).is_empty(), "a seeded run has no outcomes");
    let r3 = [start("r3", false), end("r3", RunFinishReason::Error, None)];
    told(&mut recorder, unsynced(5, &r3));
    told(&mut recorder, Appended::Synced);
    assert_eq!(
        outcomes(ring),
        [outcome(
            9,
            "r3",
            "oauth:anthropic:acct1",
            OutcomeKind::Error {
                class: None,
                code: None,
                status: None,
                step: None,
            },
        )]
    );
}

async fn session() -> Session<&'static broca_session_store::backend::MemoryBackend> {
    let backend: &'static broca_session_store::backend::MemoryBackend = Box::leak(Box::default());
    Session::create(
        backend,
        broca_session_store::backend::SessionAddr("0123456789abcdef".into()),
        broca_session_store::head::SessionTriple {
            project_root: "/project".into(),
            harness: "run-outcomes".into(),
            session: "s1".into(),
        },
        &broca_session_store::keys::DeploymentKey::new(1, &[7; 32]),
        false,
    )
    .await
    .unwrap()
}

/// A session reopened with its run paused for sign-in reports that pause, dated by its pause
/// record, and its observer knows the run: the resume clears the pause and names the run's
/// provider and credential, which no record after the open carries.
#[tokio::test]
async fn a_pause_from_before_the_open_is_reported_and_cleared_by_its_resume() {
    let mut session = session().await;
    session
        .append(
            &[
                start("r1", false),
                pause("r1", PauseReason::AuthRequired, 5),
            ],
            true,
        )
        .await
        .unwrap();
    let acct = "oauth:anthropic:acct1";
    assert_eq!(
        paused_at_open(&session).await.unwrap(),
        Some(outcome(
            5,
            "r1",
            acct,
            OutcomeKind::Paused {
                reason: PauseReason::AuthRequired,
                asked_at_ms: None,
            }
        ))
    );
    let ring = observe_for_test(&mut session);
    session.append(&[step("r1")], true).await.unwrap();
    assert_eq!(
        outcomes(ring),
        [outcome(1, "r1", acct, OutcomeKind::Resumed)]
    );
}

/// A session whose latest run ended, or paused for a restart, has no pause to report at open.
#[tokio::test]
async fn an_ended_run_and_a_restart_pause_are_not_reported_at_open() {
    let mut session = session().await;
    session
        .append(
            &[
                start("r1", false),
                end("r1", RunFinishReason::Completed, None),
            ],
            true,
        )
        .await
        .unwrap();
    assert_eq!(paused_at_open(&session).await.unwrap(), None);
    session
        .append(
            &[start("r2", false), pause("r2", PauseReason::Restart, 6)],
            true,
        )
        .await
        .unwrap();
    assert_eq!(paused_at_open(&session).await.unwrap(), None);
}

/// A pause that only a person ends is reported like one for sign-in, when it is written and when a
/// session opens in it: at a spending limit somebody raises the limit or answers its card.
#[tokio::test]
async fn a_spending_limit_pause_is_reported() {
    let mut session = session().await;
    let ring = observe_for_test(&mut session);
    let records = [start("r1", false), pause("r1", PauseReason::SpendLimit, 5)];
    session.append(&records, true).await.unwrap();
    let paused = outcome(
        5,
        "r1",
        "oauth:anthropic:acct1",
        OutcomeKind::Paused {
            reason: PauseReason::SpendLimit,
            asked_at_ms: None,
        },
    );
    assert_eq!(outcomes(ring), std::slice::from_ref(&paused));
    assert_eq!(paused_at_open(&session).await.unwrap(), Some(paused));

    // This one asks the person on a card.
    let limit = SpendLimit::new(Scope::Overall, Period::Day, 20, 21, 9);
    let limit = SpendLimitPause {
        detail: SpendLimitReached::new(limit).with_card_id("card"),
        request_id: "request".into(),
        question: SpendLimitQuestion::BudgetOwner,
    };
    let mut asks = pause("r1", PauseReason::SpendLimit, 7);
    let Record::Pause(record) = &mut asks else {
        unreachable!("it is a pause");
    };
    record.spend_limit = Some(Box::new(limit));
    session.append(&[asks], true).await.unwrap();
    let asked = OutcomeKind::Paused {
        reason: PauseReason::SpendLimit,
        asked_at_ms: Some(7),
    };
    assert_eq!(outcomes(ring)[1].kind, asked);
    assert_eq!(paused_at_open(&session).await.unwrap().unwrap().kind, asked);
}

fn call_id(id: &str) -> broca_protocol::ToolCallId {
    broca_protocol::ToolCallId(id.into())
}

/// A call of batch `b` that its provider holds for `reason`.
fn held(id: &str, reason: &str) -> [Record; 2] {
    [
        Record::ToolIntent(ToolIntent {
            run_id: "r1".into(),
            batch_id: "b".into(),
            tool_call_id: call_id(id),
            tool_name: Some("tool".into()),
            module_id: Some("tools".into()),
            args_digest: Digest([0; 32]),
            args: None,
            call_key: Some(format!("key:{id}")),
            approval_digest: None,
            dispatched_at_ms: Some(2),
            schema_pin: None,
            hooks: None,
            key_derived: None,
            tool_route: None,
            wake_at_ms: None,
        }),
        Record::ToolHeld(ToolHeld {
            batch_id: "b".into(),
            tool_call_id: call_id(id),
            call_key: format!("key:{id}"),
            module: "tools".into(),
            reason: reason.into(),
            detail_digest: None,
            held_at_ms: 3,
            sequential: false,
        }),
    ]
}

/// A held call is reported while it waits for a person, and not while it only runs on.
#[tokio::test]
async fn a_held_call_is_reported_while_a_person_must_act() {
    let mut session = session().await;
    let ring = observe_for_test(&mut session);
    let mut records = vec![
        start("r1", false),
        Record::BatchStart(BatchStart {
            run_id: "r1".into(),
            batch_id: "b".into(),
            step_id: 1,
            planned: vec![call_id("build"), call_id("ask")],
            mid: None,
            shown_tags: Vec::new(),
        }),
    ];
    records.extend(held("build", "running"));
    records.push(pause("r1", PauseReason::ToolHeld, 5));
    session.append(&records, true).await.unwrap();
    assert_eq!(outcomes(ring), [], "nobody has to act");
    assert_eq!(paused_at_open(&session).await.unwrap(), None);

    let mut records = held("ask", "consent").to_vec();
    records.push(pause("r1", PauseReason::ToolHeld, 6));
    session.append(&records, true).await.unwrap();
    let acct = "oauth:anthropic:acct1";
    let reason = PauseReason::ToolHeld;
    // The call waits since the provider took it, not only since the run paused.
    let asked_at_ms = Some(3);
    let kind = OutcomeKind::Paused {
        reason,
        asked_at_ms,
    };
    let paused = outcome(6, "r1", acct, kind);
    assert_eq!(outcomes(ring), std::slice::from_ref(&paused));
    let at_open = paused_at_open(&session).await.unwrap();
    assert_eq!(at_open.as_ref(), Some(&paused));

    // The person has answered, and the run waits for the other call alone.
    let answered = Record::ToolOutcome(ToolOutcome {
        yielded_by: None,
        display_fact: None,
        activity_watermark_ms: None,
        unsent_intent_key: None,
        run_id: "r1".into(),
        batch_id: "b".into(),
        tool_call_id: call_id("ask"),
        outcome: CallOutcome::Completed,
        result_digest: Digest([0; 32]),
        is_error: false,
        reason: None,
        finished_at_ms: Some(7),
        detail: None,
        hooks: None,
        call_key: None,
    });
    let records = [answered, pause("r1", PauseReason::ToolHeld, 8)];
    session.append(&records, true).await.unwrap();
    let resumed = outcome(8, "r1", acct, OutcomeKind::Resumed);
    assert_eq!(outcomes(ring), [paused, resumed]);
    assert_eq!(paused_at_open(&session).await.unwrap(), None);
}

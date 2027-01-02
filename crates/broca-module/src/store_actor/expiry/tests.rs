//! The actor's retention deadline for a session kept by the older retention seconds.

use std::sync::Arc;

use broca_protocol::{Delivery, PauseReason, Role, RunFinishReason, RunId};
use broca_session_loop::parts::MemoryParts;
use broca_session_store::backend::{MemoryBackend, SessionAddr, SessionBackend};
use broca_session_store::record::{
    CallOutcome, Input, OutcomeDisplayFact, Pause, Placement, QueuedSend, Record, Retention,
    RetentionEvent, Retraction, RunEnd, RunStart, Steer, ToolOutcome,
};
use broca_session_store::session::Session;

use super::super::tests::{bind, deployment, executor, request, triple, ADDR};
use super::super::{LineageCmd, RunKind, StoreActor};
use super::Timer;
use crate::actor::{SendKey, SendOutcome};

const SECONDS: u64 = 60;

fn start(run: &str, ts: u64) -> Record {
    Record::RunStart(Box::new(RunStart {
        imported_ids: None,
        render_identity: None,
        model_follow: None,
        refuse_spend_limit: None,
        message_marks: None,
        named_speaker: None,
        kept_notice: None,
        run_id: run.into(),
        model: serde_json::from_value(
            serde_json::json!({"provider_module_id": "p", "model_id": "m"}),
        )
        .unwrap(),
        setup: Vec::new(),
        renderer_version: 1,
        submission_id: None,
        send_id: None,
        request_identity_digest: None,
        ts_ms: Some(ts),
        written_at_ms: Some(ts),
        session_class: None,
        retention_secs: Some(SECONDS),
        title: None,
        context_limit: None,
        service_tier: None,
        route_decision_id: None,
        compaction_plan_version: None,
        auth_selection: None,
        run_choices: None,
        origin: None,
        principal: None,
        scope: None,
        hooks: None,
        keep_warm: None,
        on_restart: None,
        seeded: None,
        refusal_schedule: None,
    }))
}

fn end(run: &str, ts: u64) -> Record {
    Record::RunEnd(RunEnd {
        run_id: run.into(),
        reason: RunFinishReason::Completed,
        usage: None,
        ts_ms: Some(ts),
        retries_used: 0,
        interrupt_reason: None,
        error: None,
    })
}

/// The deadline of a session kept by the older retention seconds is decided again after every
/// write, from the records appended since the last decision only: over 50 runs each record is
/// read once, rather than the whole session after each run.
#[tokio::test]
async fn the_legacy_deadline_reads_each_record_once() {
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let mut session = Session::create(
        backend,
        SessionAddr(ADDR.into()),
        triple(),
        &deployment(),
        false,
    )
    .await
    .unwrap();
    let clock = broca_core::clock::Clock::default();
    let mut timer = Timer::default();
    for n in 0..50_u64 {
        let run = format!("r{n}");
        let ended = 10_000 + n * 1_000;
        session
            .append(&[start(&run, ended - 500), end(&run, ended)], true)
            .await
            .unwrap();
        assert_eq!(
            timer.deadline(&session, false, Some(&clock)).await,
            Some(ended + SECONDS * 1_000),
            "after {run}"
        );
        // Deciding again with nothing appended reads nothing.
        timer.deadline(&session, false, Some(&clock)).await;
    }
    // The session holds what its creation wrote too, which the first decision read.
    let held = session.records_from(0).await.unwrap().len();
    assert_eq!(timer.records_read, held);
}

#[tokio::test]
async fn first_retained_send_after_open_does_not_read_the_sealed_transcript() {
    const ENTRIES: u64 = 32_000;
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let address = SessionAddr(ADDR.into());
    let key = deployment();
    let mut session = Session::create(backend, address.clone(), triple(), &key, false)
        .await
        .unwrap();
    session
        .append(&[start("first", 10_000)], true)
        .await
        .unwrap();
    for batch in (1..=ENTRIES).step_by(256) {
        let mut records = Vec::new();
        for ordinal in batch..(batch + 256).min(ENTRIES + 1) {
            let mid = session.message_id(records.len() as u64 + 1);
            let role = if ordinal % 2 == 0 {
                Role::Assistant
            } else {
                Role::User
            };
            records.push(Record::Input(Input {
                media: Vec::new(),
                run_id: "first".into(),
                placement: Placement::RunInput,
                message: Arc::new(broca_protocol::Message::new(
                    role,
                    vec![broca_protocol::ContentBlock::Text {
                        text: format!("Synthetic history entry {ordinal}").into(),
                    }],
                )),
                written_at_ms: None,
                submission_id: None,
                notice: None,
                tags_v1: None,
                receipt_seq: None,
                pruned: Vec::new(),
            }));
            records.push(crate::store_media::tests::facts(ordinal, mid));
        }
        session.append(&records, false).await.unwrap();
    }
    session.append(&[end("first", 11_000)], true).await.unwrap();
    let sealed = session
        .seal_at_entry(ENTRIES, &Default::default(), 11_001)
        .await
        .unwrap()
        .unwrap();
    assert!(sealed.transcript_records as u64 >= ENTRIES - 1);
    drop(session);

    let session = Session::load(backend, address, &triple(), &key)
        .await
        .unwrap();
    let open_records = session.open_log_records().await.unwrap().len();
    let mut actor = StoreActor::new(
        bind(),
        session,
        Arc::new(executor(Vec::new(), None)),
        Box::<MemoryParts>::default(),
    );
    let (reply, result) = tokio::sync::oneshot::channel();
    // Refuse the extension before starting a provider run, so only Send's retention admission
    // can account for the reads. The clock stays disabled so expiry cannot prewarm the fold.
    let started = std::time::Instant::now();
    let bytes_before = backend.object_bytes_read();
    let reads_before = backend.object_reads();
    actor
        .handle(LineageCmd::Send {
            send: crate::session_cmd::ActorSend {
                opening_agent_id: None,
                list_wait: Default::default(),
                session_class: None,
                retention: Some(SECONDS + 1),
                stop_sequences_named: false,
                conversation_key: None,
                title: None,
                run_id: Some(RunId("next".into())),
                request: Box::new(request("next")),
                kind: RunKind::FreshOrResume,
                key: SendKey::Minted,
                skip_materialization: false,
                delivery: Delivery::Queue,
                plan: None,
                order: None,
            },
            reply,
        })
        .await;
    let held = started.elapsed();
    assert!(matches!(
        result.await.unwrap(),
        SendOutcome::RetentionInvalid(_)
    ));
    let read = actor.retention_timer.records_read;
    let bytes = backend.object_bytes_read() - bytes_before;
    let reads = backend.object_reads() - reads_before;
    let sealed_ledger = sealed.ledger_records;
    eprintln!("cold Send: {held:?}, retention records read: {read}, open records: {open_records}, sealed ledger records: {sealed_ledger}, object reads: {reads}, bytes: {bytes}");
    assert!(read <= open_records + sealed_ledger, "the first Send read {read} records for {open_records} in the open log and {sealed_ledger} in the sealed ledger (hold: {held:?})");
}

#[tokio::test]
async fn ledger_retention_matches_the_full_fold_across_seal_and_reopen() {
    let backend = MemoryBackend::default();
    let addr = SessionAddr(ADDR.into());
    let key = deployment();
    let mut session = Session::create(&backend, addr.clone(), triple(), &key, false)
        .await
        .unwrap();
    let mut timer = Timer::default();
    let cases = [
        (start("r1", 10_000), 60),
        (
            Record::Steer(Steer {
                input: Vec::new(),
                written_at_ms: None,
                tags_v1: None,
                receipt: Some(serde_json::json!({"retention": 45, "ts_ms": 11_000}).into()),
                media: Vec::new(),
                message_marks: None,
                named_speaker: None,
                kept_notice: None,
            }),
            45,
        ),
        (
            Record::QueuedSend(QueuedSend {
                wait_for_account: None,
                replaces_send_id: None,
                refuse_spend_limit: None,
                submission_id: "sub-queued".into(),
                send_id: None,
                input: Vec::new(),
                setup: Vec::new(),
                written_at_ms: None,
                ts_ms: Some(11_500),
                request: None,
                receipt: Some(serde_json::json!({"retention": 30}).into()),
                delivery: None,
                media: Vec::new(),
                message_marks: None,
                named_speaker: None,
                kept_notice: None,
            }),
            30,
        ),
        (
            Record::Retraction(Retraction {
                submission_id: "sub-queued".into(),
                failure: None,
                ended: None,
            }),
            30,
        ),
        (
            Record::Pause(Pause {
                run_id: "r1".into(),
                reason: PauseReason::Restart,
                ts_ms: Some(12_000),
                error: None,
                account_limit: None,
                spend_limit: None,
                unsettled: None,
                routing_admission: None,
            }),
            30,
        ),
        (end("r1", 11_900), 30),
    ];
    for (record, seconds) in cases {
        session.append(&[record], true).await.unwrap();
        assert_timer_matches_full_fold(&session, &mut timer, seconds).await;
    }
    session
        .seal_carrying(None, &Default::default(), 12_001)
        .await
        .unwrap();
    drop(session);

    let mut session = Session::load(&backend, addr.clone(), &triple(), &key)
        .await
        .unwrap();
    let mut timer = Timer::default();
    let ledger = session.head().ledger_dir.as_ref().unwrap().object.clone();
    let page = backend.get_object(&addr, &ledger).await.unwrap().unwrap();
    backend.set_object(&addr, &ledger, vec![0]);
    assert!(
        timer.seconds(&session).await.is_err(),
        "an unreadable ledger cannot supply a retention answer"
    );
    assert_eq!(
        timer.at, 0,
        "a failed read must leave the cursor ready to retry"
    );
    backend.set_object(&addr, &ledger, page);
    assert_timer_matches_full_fold(&session, &mut timer, 30).await;
    assert_eq!(timer.fold.decided(), (30, 11_900, Some(41_900)));
    session.append(&[start("r2", 12_100)], true).await.unwrap();
    assert_timer_matches_full_fold(&session, &mut timer, 30).await;
    assert_eq!(timer.fold.decided(), (30, 12_100, None));
    session.append(&[end("r2", 12_200)], true).await.unwrap();
    assert_timer_matches_full_fold(&session, &mut timer, 30).await;
    assert_eq!(timer.fold.decided(), (30, 12_200, Some(42_200)));
}

async fn assert_timer_matches_full_fold<B: SessionBackend>(
    session: &Session<B>,
    timer: &mut Timer,
    seconds: u64,
) {
    let full = session.records_from(0).await.unwrap();
    let expected = crate::retention::store::store_policy(&full).unwrap();
    assert_eq!(timer.seconds(session).await.unwrap(), Some(seconds));
    assert_eq!(timer.fold.decided(), expected);
    let clock = broca_core::clock::Clock::default();
    assert_eq!(
        timer.deadline(session, false, Some(&clock)).await,
        expected.2
    );
}

/// The end of the call `id`, at `at`.
fn call_end(id: &str, at: u64) -> Record {
    Record::ToolOutcome(ToolOutcome {
        run_id: "r1".into(),
        batch_id: String::new(),
        tool_call_id: broca_protocol::ToolCallId(id.into()),
        outcome: CallOutcome::Completed,
        result_digest: broca_session_store::codec::Digest([0; 32]),
        is_error: false,
        reason: None,
        finished_at_ms: Some(at),
        detail: None,
        hooks: None,
        call_key: None,
        yielded_by: None,
        unsent_intent_key: None,
        display_fact: Some(OutcomeDisplayFact {
            finished_at_ms: Some(at),
            outcome: Some("ok".into()),
            output_bytes: Some(4),
            unanswered: None,
        }),
        activity_watermark_ms: None,
    })
}

/// Everything that decides or tells how long `session` is kept: the deadline its actor waits
/// for, the one the sweep reads from its records, what its head says, and when a send after its
/// release is told it may be deleted.
async fn kept_until(session: Session<&'static MemoryBackend>) -> (serde_json::Value, u64) {
    let clock = broca_core::clock::Clock::default();
    let deadline = Timer::default()
        .deadline(&session, false, Some(&clock))
        .await;
    let records = session.records_from(0).await.unwrap();
    let swept = crate::retention::store::session_deadline(&records, &session.operations).unwrap();
    let mut head = crate::store_head::build(&session, &MemoryParts::default(), false)
        .await
        .unwrap()
        .reply;
    crate::retention::policy::fill_head(
        &mut head,
        &session.operations,
        broca_records::session_storage::StorageClass::Ephemeral,
        session.open_log_activity_ms(),
    )
    .unwrap();
    let updated_at = head.updated_at.unwrap();
    let actor = StoreActor::new(
        bind(),
        session,
        Arc::new(executor(Vec::new(), None)),
        Box::new(MemoryParts::default()),
    );
    let refused = match actor.admit_policy(None, None) {
        Ok(None) => None,
        Err(SendOutcome::RetentionRefused(crate::retention::policy::Refusal::Released {
            delete_after_ms,
        })) => Some(delete_after_ms),
        other => panic!("{other:?}"),
    };
    let told = serde_json::json!({
        "deadline": deadline, "swept": swept, "policy": head.retention_policy,
        "state": head.retention_state, "released": head.released, "refused": refused,
    });
    (told, updated_at)
}

/// Two calls end at the time the session last changed. However the session is kept, it is due for
/// deletion when it would be had those ends left no mark, as an older build left none, and its
/// head and a refused send say so; also once its records are sealed. The head shows the time the
/// deadline is counted from: a caller adds the session's retention to it to know when it ends.
#[tokio::test]
async fn a_calls_end_keeps_the_heads_time_and_the_deadline_together() {
    use cortexkit_role_llm_runner::session_retention::{Keep, RetentionPolicy};
    const DAY: u64 = 86_400_000;
    for (keep, due) in [
        (None, Some(200 + SECONDS * 1_000)),
        (Some(Keep::days(3)), Some(200 + 3 * DAY)),
        (
            Some(Keep::none()),
            Some(200 + crate::retention::policy::MAX_UNRELEASED_HOLD_MS),
        ),
        (Some(Keep::forever()), None),
    ] {
        for released in [false, true] {
            for sealed in [false, true] {
                let mut kept = Vec::new();
                for marked in [true, false] {
                    let backend: &'static MemoryBackend = Box::leak(Box::default());
                    let mut session = Session::create(
                        backend,
                        SessionAddr(ADDR.into()),
                        triple(),
                        &deployment(),
                        false,
                    )
                    .await
                    .unwrap();
                    let mut records = vec![start("r1", 200)];
                    if let Some(keep) = keep.clone() {
                        let policy = RetentionPolicy::new(keep, 0, false, false);
                        records.push(Record::Retention(Retention {
                            event: RetentionEvent::Set,
                            at_ms: 200,
                            policy: Some(serde_json::to_value(policy).unwrap()),
                        }));
                    }
                    session.append(&records, true).await.unwrap();
                    let mut ends = vec![call_end("a", 200), call_end("b", 200), end("r1", 200)];
                    if marked {
                        session.record_tool_outcome_watermarks(&mut ends).unwrap();
                    } else {
                        for record in &mut ends {
                            if let Record::ToolOutcome(outcome) = record {
                                outcome.display_fact = None;
                            }
                        }
                    }
                    if released {
                        ends.push(Record::Retention(Retention {
                            event: RetentionEvent::Released,
                            at_ms: 190,
                            policy: None,
                        }));
                    }
                    session.append(&ends, true).await.unwrap();
                    if sealed {
                        session.seal(None, 1).await.unwrap();
                    }
                    kept.push(kept_until(session).await);
                }
                let case = format!("{keep:?}, released {released}, sealed {sealed}");
                let [(marked, moved), (older, stayed)] = kept.as_slice() else {
                    unreachable!()
                };
                assert_eq!(marked, older, "{case}");
                let due = if released { Some(200) } else { due };
                assert_eq!(marked["deadline"], serde_json::json!(due), "{case}");
                assert_eq!(marked["swept"], serde_json::json!(due), "{case}");
                let (told, refused) = match released {
                    true => (
                        serde_json::json!({"at_ms": 190, "delete_after_ms": 200}),
                        serde_json::json!(200),
                    ),
                    false => Default::default(),
                };
                assert_eq!(marked["released"], told, "{case}");
                assert_eq!(marked["refused"], refused, "{case}");
                assert_eq!((*moved, *stayed), (200, 200), "{case}");
            }
        }
    }
}

/// A chat frozen for a move to another harness has no deadline from its older retention seconds,
/// and the thaw brings the same deadline back. Its owner's release ends the frozen session: that
/// is how the old session of a chat that moved as a copy goes.
#[tokio::test]
async fn harness_freeze_suspends_the_deadline_of_an_open_session_until_its_release() {
    use broca_session_store::record::{HarnessFrozen, HarnessThawed};
    for released in [false, true] {
        let backend: &'static MemoryBackend = Box::leak(Box::default());
        let address = SessionAddr(ADDR.into());
        let mut session = Session::create(backend, address, triple(), &deployment(), false)
            .await
            .unwrap();
        let mut records = vec![start("r1", 10_000), end("r1", 11_000)];
        if released {
            records.push(Record::Retention(Retention {
                event: RetentionEvent::Released,
                at_ms: 12_000,
                policy: None,
            }));
        }
        session.append(&records, true).await.unwrap();
        let clock = broca_core::clock::Clock::default();
        let mut timer = Timer::default();
        let due = timer.deadline(&session, false, Some(&clock)).await;
        assert!(due.is_some());
        assert_eq!(timer.known(&session), Some(due));

        let freeze = HarnessFrozen {
            move_id: "move-one".into(),
            request_key: "freeze-one".into(),
        };
        session
            .append(&[Record::HarnessFrozen(freeze)], true)
            .await
            .unwrap();
        let frozen = due.filter(|_| released);
        assert_eq!(
            timer.deadline(&session, false, Some(&clock)).await,
            frozen,
            "released: {released}"
        );
        assert_eq!(timer.known(&session), Some(frozen));

        let thaw = HarnessThawed {
            move_id: "move-one".into(),
            request_key: "abort-one".into(),
        };
        session
            .append(&[Record::HarnessThawed(thaw)], true)
            .await
            .unwrap();
        assert_eq!(timer.deadline(&session, false, Some(&clock)).await, due);
        assert_eq!(timer.known(&session), Some(due));
    }
}

/// A laptop is closed while a chat waits for a time of day, and opened hours after that time.
/// Tokio's timers stood still meanwhile, so the wait has to read the clock again to see that its
/// time has come; one sleep over the whole wait would last those hours once more.
#[cfg(feature = "test-clock")]
#[tokio::test(start_paused = true)]
async fn a_wait_ends_soon_after_the_computer_slept_past_its_time() {
    use std::time::Duration;
    const HOUR_MS: u64 = 3_600_000;
    let root = broca_test_support::scratch_root()
        .join(format!("expiry-slept-past-{}", std::process::id()));
    std::fs::create_dir_all(&root).unwrap();
    let set = |now_ms: u64| {
        std::fs::write(root.join("test-clock"), format!(r#"{{"now_ms":{now_ms}}}"#)).unwrap();
    };
    set(0);
    let clock = broca_core::Clock::for_state_root(&root).unwrap();
    let started = tokio::time::Instant::now();
    let wait = super::wait(Some(8 * HOUR_MS), &clock);
    tokio::pin!(wait);
    // Awake for ten minutes, then asleep for ten hours.
    assert!(tokio::time::timeout(Duration::from_secs(600), &mut wait)
        .await
        .is_err());
    set(10 * HOUR_MS);
    clock.refresh().unwrap();
    wait.await;
    assert!(
        started.elapsed() <= Duration::from_secs(660),
        "the wait went on for {:?}",
        started.elapsed()
    );
    std::fs::remove_dir_all(root).unwrap();
}

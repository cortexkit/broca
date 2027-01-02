use super::restore_boundary::{log_bytes, run_end, run_start};
use super::session_hold::Root;
use super::*;
use crate::codec::{Digest, Id128};
use crate::idindex::IdKind;
use crate::record::{
    EntryFacts, Pause, Resumed, Steer, StepEnd, StepRefused, StepStart, ToolIntent, TurnFacts,
};
use crate::session::Carry;
use broca_protocol::caller::{PauseReason, RunFinishReason};
use broca_protocol::ids::ToolCallId;
use broca_records::floor::{RECORD_FIELDS_FEATURE_V6, SPEND_RESUME_FEATURE};
use std::sync::Arc;

mod publication;

cipher_tests!(
    spending_resume_accepts_native_batches,
    spending_resume_closes_a_tool_turn_without_dispatch,
    spending_resume_refuses_ineligible_pauses,
    spending_resume_refuses_invalid_batch_shapes,
    spending_resume_import_and_seal_reject_supplied_marks,
    spending_resume_legacy_paths_do_not_raise_the_feature,
);

const RUN: &str = "r";
const OTHER: &str = "other";

pub(in crate::session) fn pause(run_id: &str, reason: PauseReason) -> Record {
    let spend_limit = (reason == PauseReason::SpendLimit).then(|| {
        serde_json::from_value(serde_json::json!({
            "detail": {
                "limit": {"scope": "project", "id": "test-project", "period": "day",
                    "limit_nanos": 20, "spent_nanos": 19, "resets_at_ms": 80},
                "card_id": "test-card"
            },
            "request_id": "test-continuation",
            "question": {"kind": "routing_continuation", "wall_attempt_seq": 12}
        }))
        .unwrap()
    });
    Record::Pause(Pause {
        run_id: run_id.into(),
        reason,
        ts_ms: Some(50),
        error: None,
        account_limit: None,
        unsettled: None,
        routing_admission: None,
        spend_limit,
    })
}

pub(in crate::session) fn resume(run_id: &str, prev: u64, terminal_batch: Option<bool>) -> Record {
    Record::Resumed(Resumed {
        run_id: run_id.into(),
        resumed_from_seq: prev,
        messages: 0,
        model_steps: 0,
        tool_results: 0,
        redone: vec![],
        indeterminate: vec![],
        terminal_batch,
    })
}

fn cancelled() -> Record {
    let Record::RunEnd(mut end) = run_end(RUN) else {
        unreachable!()
    };
    end.reason = RunFinishReason::Cancelled;
    Record::RunEnd(end)
}

fn step_start() -> Record {
    Record::StepStart(StepStart {
        answer_check: None,
        run_id: RUN.into(),
        step_id: 1,
        mid: None,
        started_at_ms: None,
        account_ref: None,
        steers: vec![],
    })
}

fn step_end(stopped: Option<bool>) -> Record {
    Record::StepEnd(StepEnd {
        run_id: RUN.into(),
        step_id: 1,
        usage: None,
        finish_reason: None,
        retries_used: 0,
        service_tier_used: None,
        speed_used: None,
        call_count: 0,
        fallback: None,
        hooks: None,
        budget_finalize: None,
        total_usage: None,
        stop_met: None,
        limiting_stop_met: None,
        by_model: vec![],
        estimated: vec![],
        stopped,
    })
}

fn step_refused() -> Record {
    Record::StepRefused(StepRefused {
        run_id: RUN.into(),
        step_id: 1,
        usage: Default::default(),
        served_model: None,
        usage_iterations: None,
        discarded_blocks: 0,
        schedule: serde_json::json!({}),
        ts_ms: None,
        by_model: vec![],
        category: None,
        credited: None,
    })
}

fn intent() -> Record {
    Record::ToolIntent(ToolIntent {
        run_id: RUN.into(),
        batch_id: "batch".into(),
        tool_call_id: ToolCallId("call".into()),
        tool_name: None,
        module_id: None,
        args_digest: Digest([0; 32]),
        args: None,
        call_key: Some("not-filed".into()),
        approval_digest: None,
        dispatched_at_ms: None,
        schema_pin: None,
        hooks: None,
        key_derived: None,
        tool_route: None,
        wake_at_ms: None,
    })
}

fn steer() -> Record {
    Record::Steer(Steer {
        input: vec![Message::new(
            Role::User,
            vec![ContentBlock::Text {
                text: "steer".into(),
            }],
        )],
        written_at_ms: None,
        tags_v1: None,
        receipt: None,
        media: vec![],
        message_marks: None,
        named_speaker: None,
        kept_notice: None,
    })
}

fn entry_facts(run_id: Option<&str>, ordinal: u64) -> Record {
    Record::EntryFacts(Arc::new(EntryFacts {
        ordinal,
        written_at_ms: None,
        tag_base: 0,
        notice: None,
        usage: None,
        generated_under: None,
        native: false,
        render_tags: false,
        clean_reply: false,
        mid: "placed".into(),
        run_id: run_id.map(Into::into),
        created_at_ms: None,
        delivery_mode: None,
        delivery_tool_call_id: None,
        client_message_id: None,
        sender: None,
        marks: None,
        no_display_facts: None,
        reasoning_summaries: vec![],
        rich_ui: None,
        runner_tag_base: None,
        legacy_view_seq: None,
        notices: vec![],
        named_speaker: None,
        send_id: None,
        kept_notice: None,
        reply_method: None,
        imported_display: None,
        changed_by: vec![],
        turn_end_word: None,
        reply_cleaning: None,
    }))
}

fn turn_facts() -> Record {
    Record::TurnFacts(Arc::new(TurnFacts {
        ordinal: 1,
        calls: vec![],
    }))
}

pub(in crate::session) async fn paused<B: SessionBackend>(
    backend: B,
    cipher: Cipher,
) -> Session<B> {
    let mut session = Session::create(backend, addr(), triple(), &deployment(cipher), false)
        .await
        .unwrap();
    session
        .append(
            &[
                run_start(RUN),
                input("first"),
                pause(RUN, PauseReason::SpendLimit),
            ],
            true,
        )
        .await
        .unwrap();
    session
}

#[derive(Debug, PartialEq)]
struct Snapshot {
    next: u64,
    log: (Id128, u64),
    bytes: Vec<u8>,
    state: (Vec<u8>, Vec<u8>),
    head: Option<(Vec<u8>, u64)>,
    index: Vec<Vec<u64>>,
    features: Vec<String>,
    format: Option<Vec<u8>>,
}

async fn snapshot(session: &Session<&LocalBackend>, root: &Root) -> Snapshot {
    let index = [
        (IdKind::RunId, RUN),
        (IdKind::RunId, OTHER),
        (IdKind::CallKey, "not-filed"),
    ]
    .into_iter()
    .map(|(kind, id)| {
        session
            .open_ids
            .find(kind, id)
            .into_iter()
            .map(|(seq, _)| seq)
            .collect()
    })
    .collect();
    Snapshot {
        next: session.next_seq(),
        log: session.open_log(),
        bytes: log_bytes(session).await,
        state: state(session),
        head: session.backend.read_head(&addr()).await.unwrap(),
        index,
        features: root.features(),
        format: root.format(),
    }
}

async fn refuse(
    session: &mut Session<&LocalBackend>,
    root: &Root,
    case: &str,
    batch: &[Record],
    synced: bool,
) {
    let before = snapshot(session, root).await;
    let error = session.append(batch, synced).await.unwrap_err();
    assert!(
        matches!(error, SessionError::SpendResumeRefused(_)),
        "{case}: {error:?}"
    );
    assert_eq!(snapshot(session, root).await, before, "{case}");
    assert!(!session.poisoned(), "{case}");
}

fn spending_resume_accepts_native_batches(cipher: Cipher) {
    block_on(async {
        // These are physical appends, including the unsynced nonterminal case.
        for (case, terminal, before, after, synced) in [
            ("bare async", false, vec![], vec![], false),
            ("bare synced", false, vec![], vec![], true),
            (
                "restart pause",
                false,
                vec![],
                vec![pause(RUN, PauseReason::Restart)],
                true,
            ),
            ("step", false, vec![], vec![step_start()], true),
            ("steer before resume", false, vec![steer()], vec![], true),
            ("end", true, vec![], vec![run_end(RUN)], true),
            (
                "stopped step",
                true,
                vec![],
                vec![step_end(Some(true)), run_end(RUN)],
                true,
            ),
            (
                "retained pause",
                true,
                vec![],
                vec![pause(RUN, PauseReason::Restart), run_end(RUN)],
                true,
            ),
            (
                "steer before end",
                true,
                vec![],
                vec![steer(), run_end(RUN)],
                true,
            ),
            (
                "placement",
                true,
                vec![],
                vec![run_end(RUN), entry_facts(Some(RUN), 1)],
                true,
            ),
            (
                "cancel restatement",
                true,
                vec![],
                vec![cancelled(), turn_facts()],
                true,
            ),
            (
                "cancel restatement and placement",
                true,
                vec![],
                vec![cancelled(), turn_facts(), entry_facts(Some(RUN), 1)],
                true,
            ),
        ] {
            let root = Root::new();
            let store = LocalBackend::new(&root.0);
            let mut session = paused(&store, cipher).await;
            assert!(!session.head().names(SPEND_RESUME_FEATURE));
            let first = session.next_seq();
            let mut batch = before;
            let at = first + batch.len() as u64;
            let marked = resume(RUN, first - 1, Some(terminal));
            batch.push(marked.clone());
            batch.extend(after);
            assert_eq!(
                session
                    .append(&batch, synced)
                    .await
                    .unwrap_or_else(|e| panic!("{case}: {e:?}")),
                first
            );
            assert_eq!(
                session.ledger_record(at).await.unwrap(),
                Some(marked),
                "{case}"
            );
            assert!(session.head().names(SPEND_RESUME_FEATURE));
            assert!(root
                .features()
                .iter()
                .any(|name| name == SPEND_RESUME_FEATURE));
            assert_eq!(root.format().unwrap(), b"{\"floors\":{\"sessions\":39}}\n");
            if case == "bare synced" {
                assert_eq!(
                    session.append(&[run_end(RUN)], true).await.unwrap(),
                    first + 1
                );
                let open = session.place().open_log().await.unwrap();
                assert!(open
                    .batches
                    .iter()
                    .any(|b| b.len() == 1 && open.records[b.start].0 == first));
                assert!(open
                    .batches
                    .iter()
                    .any(|b| b.len() == 1 && open.records[b.start].0 == first + 1));
            }
        }
    });
}

fn spending_resume_refuses_ineligible_pauses(cipher: Cipher) {
    block_on(async {
        for case in [
            "no run",
            "wrong run",
            "seeded",
            "no pause",
            "non-spending pause",
            "consumed",
            "finished",
        ] {
            for terminal in [false, true] {
                let root = Root::new();
                let store = LocalBackend::new(&root.0);
                let mut session =
                    Session::create(&store, addr(), triple(), &deployment(cipher), false)
                        .await
                        .unwrap();
                if case != "no run" {
                    let Record::RunStart(mut start) = run_start(RUN) else {
                        unreachable!()
                    };
                    start.seeded = (case == "seeded").then_some(true);
                    session
                        .append(&[Record::RunStart(start)], true)
                        .await
                        .unwrap();
                }
                if !matches!(case, "no run" | "no pause") {
                    let reason = if case == "non-spending pause" {
                        PauseReason::Restart
                    } else {
                        PauseReason::SpendLimit
                    };
                    session.append(&[pause(RUN, reason)], true).await.unwrap();
                }
                if case == "consumed" {
                    session
                        .append(&[resume(RUN, session.next_seq() - 1, None)], true)
                        .await
                        .unwrap();
                    assert!(session.operations.run_going);
                    assert_eq!(
                        session.operations.run.as_ref().unwrap().paused,
                        Some(PauseReason::SpendLimit)
                    );
                }
                if case == "finished" {
                    session.append(&[run_end(RUN)], true).await.unwrap();
                }
                let run = if case == "wrong run" { OTHER } else { RUN };
                let prev = session.next_seq() - 1;
                let mut batch = vec![resume(run, prev, Some(terminal))];
                if terminal {
                    batch.push(run_end(run));
                }
                refuse(&mut session, &root, case, &batch, true).await;
                assert!(!session.head().names(SPEND_RESUME_FEATURE));
                let next = if case == "wrong run" {
                    resume(RUN, prev, Some(false))
                } else {
                    event("writer still usable")
                };
                assert_eq!(session.append(&[next], true).await.unwrap(), prev + 1);
            }
        }
    });
}

fn spending_resume_refuses_invalid_batch_shapes(cipher: Cipher) {
    block_on(async {
        for terminal in [false, true] {
            for (case, before, after) in [
                ("run start", vec![run_start(OTHER)], vec![]),
                ("step start before resume", vec![step_start()], vec![]),
                ("step end before resume", vec![step_end(None)], vec![]),
                (
                    "pause before resume",
                    vec![pause(RUN, PauseReason::Restart)],
                    vec![],
                ),
                ("end before resume", vec![run_end(RUN)], vec![]),
                (
                    "two marked resumes",
                    vec![],
                    vec![resume(RUN, 0, Some(!terminal))],
                ),
                ("marked then unmarked", vec![], vec![resume(RUN, 0, None)]),
                ("unmarked then marked", vec![resume(RUN, 0, None)], vec![]),
            ] {
                let root = Root::new();
                let store = LocalBackend::new(&root.0);
                let mut session = paused(&store, cipher).await;
                let prev = session.next_seq() - 1;
                let mut batch = before;
                batch.push(resume(RUN, prev, Some(terminal)));
                batch.extend(after);
                if terminal {
                    batch.push(run_end(RUN));
                }
                refuse(&mut session, &root, case, &batch, true).await;
                assert_eq!(
                    session
                        .append(&[resume(RUN, prev, Some(false))], true)
                        .await
                        .unwrap(),
                    prev + 1
                );
            }
        }
        for (case, terminal, before, after, synced) in [
            ("false with end", false, vec![], vec![run_end(RUN)], true),
            ("no end", true, vec![], vec![], true),
            ("no barrier", true, vec![], vec![run_end(RUN)], false),
            ("wrong end", true, vec![], vec![run_end(OTHER)], true),
            (
                "second end",
                true,
                vec![],
                vec![run_end(RUN), run_end(RUN)],
                true,
            ),
            (
                "dispatch before resume",
                true,
                vec![intent()],
                vec![run_end(RUN)],
                true,
            ),
            (
                "refusal before resume",
                true,
                vec![step_refused()],
                vec![run_end(RUN)],
                true,
            ),
            (
                "dispatch before end",
                true,
                vec![],
                vec![intent(), run_end(RUN)],
                true,
            ),
            (
                "refusal before end",
                true,
                vec![],
                vec![step_refused(), run_end(RUN)],
                true,
            ),
            (
                "step start before end",
                true,
                vec![],
                vec![step_start(), run_end(RUN)],
                true,
            ),
            (
                "ordinary step end",
                true,
                vec![],
                vec![step_end(None), run_end(RUN)],
                true,
            ),
            (
                "explicit unstopped step end",
                true,
                vec![],
                vec![step_end(Some(false)), run_end(RUN)],
                true,
            ),
            (
                "wrong run facts",
                true,
                vec![],
                vec![run_end(RUN), entry_facts(Some(OTHER), 1)],
                true,
            ),
            (
                "no run facts",
                true,
                vec![],
                vec![run_end(RUN), entry_facts(None, 1)],
                true,
            ),
            (
                "not cancelled",
                true,
                vec![],
                vec![run_end(RUN), turn_facts()],
                true,
            ),
            (
                "second restatement",
                true,
                vec![],
                vec![cancelled(), turn_facts(), turn_facts()],
                true,
            ),
            (
                "late restatement",
                true,
                vec![],
                vec![cancelled(), entry_facts(Some(RUN), 1), turn_facts()],
                true,
            ),
            (
                "trailing step",
                true,
                vec![],
                vec![run_end(RUN), step_start()],
                true,
            ),
            (
                "trailing pause",
                true,
                vec![],
                vec![run_end(RUN), pause(RUN, PauseReason::Restart)],
                true,
            ),
            (
                "trailing steer",
                true,
                vec![],
                vec![run_end(RUN), steer()],
                true,
            ),
        ] {
            let root = Root::new();
            let store = LocalBackend::new(&root.0);
            let mut session = paused(&store, cipher).await;
            let prev = session.next_seq() - 1;
            let mut batch = before;
            batch.push(resume(RUN, prev, Some(terminal)));
            batch.extend(after);
            refuse(&mut session, &root, case, &batch, synced).await;
            assert_eq!(
                session
                    .append(&[resume(RUN, prev, Some(false))], true)
                    .await
                    .unwrap(),
                prev + 1
            );
        }
    });
}

fn spending_resume_closes_a_tool_turn_without_dispatch(cipher: Cipher) {
    use crate::synthetic::{Runs, Shape};

    block_on(async {
        let store = MemoryBackend::default();
        let mut session = Session::create(&store, addr(), triple(), &deployment(cipher), false)
            .await
            .unwrap();
        let mut runs = Runs::new(&Shape::production(4), 0);
        for batch in runs.start(RUN) {
            session.append(&batch, true).await.unwrap();
        }
        let [step, dispatch, answers]: [Vec<Record>; 3] =
            runs.tool_step(RUN, 1, 1).try_into().unwrap();
        session.append(&step, true).await.unwrap();
        let prev = session
            .append(&[pause(RUN, PauseReason::SpendLimit)], true)
            .await
            .unwrap();
        let marked = resume(RUN, prev, Some(true));
        let mut closing = vec![marked.clone(), dispatch.into_iter().next().unwrap()];
        assert!(matches!(closing[1], Record::BatchStart(_)));
        assert!(answers.iter().any(|r| matches!(r, Record::ToolReply(_))));
        assert!(answers.iter().any(|r| matches!(r, Record::ToolOutcome(_))));
        assert!(answers.iter().any(|r| matches!(r, Record::BatchEnd(_))));
        closing.extend(answers);
        closing.push(run_end(RUN));
        session.append(&closing, true).await.unwrap();
        assert_eq!(session.ledger_record(prev + 1).await.unwrap(), Some(marked));
        let run = session.operations.run.as_ref().unwrap();
        assert_eq!(run.finished, Some(RunFinishReason::Completed));
        assert!(run.open_batch.is_none());
    });
}

fn spending_resume_import_and_seal_reject_supplied_marks(cipher: Cipher) {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let mut session = paused(&store, cipher).await;
        let objects = root.0.join("objects").join(&addr().0);
        assert!(!objects.exists());
        let before = snapshot(&session, &root).await;
        let mut seeded = run_start(OTHER);
        if let Record::RunStart(start) = &mut seeded {
            start.seeded = Some(true);
        }
        for terminal in [false, true] {
            let marked = resume(RUN, before.next - 1, Some(terminal));
            let error = session
                .prepare_import_without_receipt(
                    &[seeded.clone(), input("synthetic import"), marked.clone()],
                    vec![],
                    vec![("incoming-id".into(), 1)],
                )
                .await
                .err()
                .expect("import must refuse the mark");
            assert!(
                matches!(
                    error,
                    SessionError::SpendResumeRefused(
                        "an import cannot supply a spending-resume mark"
                    )
                ),
                "{error:?}"
            );
            assert_eq!(snapshot(&session, &root).await, before);
            assert!(!objects.exists());
            let carry = Carry {
                records: std::slice::from_ref(&marked),
                window_repetition: None,
            };
            let error = session.seal_carrying(None, &carry, 200).await.unwrap_err();
            assert!(
                matches!(
                    error,
                    SessionError::SpendResumeRefused("a seal cannot supply a spending-resume mark")
                ),
                "{error:?}"
            );
            assert_eq!(snapshot(&session, &root).await, before);
            assert!(!objects.exists());
        }
        let prepared = session
            .prepare_import_without_receipt(
                &[seeded, input("synthetic import")],
                vec![],
                vec![("incoming-id".into(), 1)],
            )
            .await
            .unwrap();
        for terminal in [false, true] {
            // Legacy import append accepts a caller's batch instead of reading it from the
            // preparation. These are otherwise admissible native appends from this saved pause.
            let mut batch = vec![resume(RUN, before.next - 1, Some(terminal))];
            if terminal {
                batch.push(run_end(RUN));
            }
            let error = session
                .append_import_batch(&prepared, &batch)
                .await
                .unwrap_err();
            assert!(
                matches!(
                    error,
                    SessionError::SpendResumeRefused(
                        "an import cannot supply a spending-resume mark"
                    )
                ),
                "{error:?}"
            );
            assert_eq!(snapshot(&session, &root).await, before);
        }
        assert_eq!(
            session
                .append(&[resume(RUN, before.next - 1, Some(false))], true)
                .await
                .unwrap(),
            before.next
        );
    });
}

fn spending_resume_legacy_paths_do_not_raise_the_feature(cipher: Cipher) {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let key = deployment(cipher);
        paused(&store, cipher).await.close().await.unwrap();
        let mut session = Session::load(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        assert!(!session.head().names(SPEND_RESUME_FEATURE));
        session.seal(None, 200).await.unwrap();
        assert!(!session.head().names(SPEND_RESUME_FEATURE));
        assert_eq!(root.features(), [RECORD_FIELDS_FEATURE_V6]);

        session
            .append(&[run_end(RUN), run_start(OTHER)], true)
            .await
            .unwrap();
        let prev = session.next_seq() - 1;
        let a = resume(OTHER, prev, None);
        let b = resume(RUN, prev, None);
        // A retained pause in this close was never saved before the resume. The unrelated
        // resume and the two unmarked resumes retain the preexisting append behavior.
        let first = session
            .append(
                &[
                    a.clone(),
                    b.clone(),
                    pause(OTHER, PauseReason::SpendLimit),
                    run_end(OTHER),
                ],
                true,
            )
            .await
            .unwrap();
        for (seq, expected) in [(first, a), (first + 1, b)] {
            let actual = session.ledger_record(seq).await.unwrap().unwrap();
            assert_eq!(actual.encode_body(), expected.encode_body());
            assert_eq!(actual, expected);
        }
        assert!(!session.head().names(SPEND_RESUME_FEATURE));
        assert_eq!(root.features(), [RECORD_FIELDS_FEATURE_V6]);
    });
}

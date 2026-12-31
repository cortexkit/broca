use super::*;
use broca_session_store::record::{StepRefused, TurnFacts};
use broca_session_store::session::SessionError;

fn set_mark(batch: &mut [Record], index: usize, mark: Option<bool>) {
    let Record::Resumed(resumed) = &mut batch[index] else {
        panic!("expected a resume at {index}");
    };
    resumed.terminal_batch = mark;
}

pub(super) async fn assert_agreement(
    prefix: &MemoryBackend,
    case: &str,
    batch: &[Record],
    resume_index: usize,
    barrier: bool,
    expected: Option<bool>,
) {
    for candidate in [false, true] {
        let mut session = Session::load(prefix.snapshot(), addr(), &triple(), &key(Cipher::None))
            .await
            .unwrap();
        let first = session.next_seq();
        let mut decided = batch.to_vec();
        set_mark(&mut decided, resume_index, Some(candidate));
        name_resumed_from(&mut decided, &session.operations, first, true);
        for resumed in decided.iter().filter_map(|record| match record {
            Record::Resumed(resumed) => Some(resumed),
            _ => None,
        }) {
            assert_eq!(resumed.resumed_from_seq, first - 1, "{case}");
            assert_eq!(resumed.terminal_batch, expected, "{case}");
        }

        // Ask the store about the explicit candidate, not the writer's decision: a None would
        // bypass admission altogether. Keep other resumes' provisional marks as supplied.
        let mut offered = batch.to_vec();
        set_mark(&mut offered, resume_index, Some(candidate));
        for record in &mut offered {
            if let Record::Resumed(resumed) = record {
                resumed.resumed_from_seq = first - 1;
            }
        }
        let admitted = match session.append(&offered, barrier).await {
            Ok(seq) => {
                assert_eq!(seq, first, "{case}");
                assert!(names_mark_feature(&session), "{case}");
                assert_eq!(
                    session
                        .ledger_record(first + resume_index as u64)
                        .await
                        .unwrap(),
                    Some(offered[resume_index].clone()),
                    "{case}"
                );
                true
            }
            Err(SessionError::SpendResumeRefused(_)) => {
                assert_eq!(session.next_seq(), first, "{case}");
                assert!(!names_mark_feature(&session), "{case}");
                false
            }
            Err(other) => panic!("{case}, explicit {candidate}: not a mark refusal: {other:?}"),
        };
        assert_eq!(
            admitted,
            expected == Some(candidate),
            "{case}, explicit {candidate}"
        );
    }
}

#[tokio::test]
async fn writer_trial_agrees_with_store_on_both_marks_for_each_batch_shape() {
    let store = MemoryBackend::default();
    let (mut session, mut runs) = started(&store, Cipher::None).await;
    let original = session.open_log_records().await.unwrap();
    let start = original
        .iter()
        .find_map(|(_, r)| match r {
            Record::RunStart(start) => Some(start.clone()),
            _ => None,
        })
        .unwrap();
    let facts = original
        .iter()
        .find_map(|(_, r)| match r {
            Record::EntryFacts(facts) => Some(facts.clone()),
            _ => None,
        })
        .unwrap();
    let entry = |run: Option<&str>| {
        let mut facts = facts.as_ref().clone();
        facts.run_id = run.map(Into::into);
        Record::EntryFacts(facts.into())
    };
    let turn = Record::TurnFacts(
        TurnFacts {
            ordinal: 1,
            calls: vec![],
        }
        .into(),
    );
    let end = run_end(&session, RUN, RunFinishReason::Completed, NOW);
    let cancelled = run_end(&session, RUN, RunFinishReason::Cancelled, NOW);
    let wrong_end = run_end(&session, OTHER, RunFinishReason::Completed, NOW);
    let restart = restart_pause(RUN, NOW);
    let steer = steer();
    let [step, dispatch, answers]: [Vec<Record>; 3] = runs.tool_step(RUN, 1, 1).try_into().unwrap();
    let step_start = step
        .iter()
        .find(|r| matches!(r, Record::StepStart(_)))
        .unwrap();
    let step_end = |stopped| {
        let mut step = step
            .iter()
            .find_map(|r| match r {
                Record::StepEnd(step) => Some(step.clone()),
                _ => None,
            })
            .unwrap();
        step.stopped = stopped;
        Record::StepEnd(step)
    };
    let intent = dispatch
        .iter()
        .find(|r| matches!(r, Record::ToolIntent(_)))
        .unwrap();
    let refusal = Record::StepRefused(StepRefused {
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
    });
    let mut other_start = start.clone();
    other_start.run_id = OTHER.into();
    let other_start = Record::RunStart(other_start);
    saved_spend_pause(&mut session).await;
    drop(session);

    for (case, before, after, barrier, expected) in [
        ("bare async", vec![], vec![], false, Some(false)),
        ("bare synced", vec![], vec![], true, Some(false)),
        (
            "restart pause",
            vec![],
            vec![restart.clone()],
            true,
            Some(false),
        ),
        (
            "step after live resume",
            vec![],
            vec![step_start.clone()],
            true,
            Some(false),
        ),
        (
            "steer before live resume",
            vec![steer.clone()],
            vec![],
            true,
            Some(false),
        ),
        ("end", vec![], vec![end.clone()], true, Some(true)),
        (
            "stopped step",
            vec![],
            vec![step_end(Some(true)), end.clone()],
            true,
            Some(true),
        ),
        (
            "retained pause",
            vec![],
            vec![restart.clone(), end.clone()],
            true,
            Some(true),
        ),
        (
            "steer before end",
            vec![],
            vec![steer.clone(), end.clone()],
            true,
            Some(true),
        ),
        (
            "placement",
            vec![],
            vec![end.clone(), entry(Some(RUN))],
            true,
            Some(true),
        ),
        (
            "cancel restatement",
            vec![],
            vec![cancelled.clone(), turn.clone()],
            true,
            Some(true),
        ),
        (
            "cancel restatement with placement",
            vec![],
            vec![cancelled.clone(), turn.clone(), entry(Some(RUN))],
            true,
            Some(true),
        ),
        (
            "run start before",
            vec![other_start.clone()],
            vec![],
            true,
            None,
        ),
        ("run start after", vec![], vec![other_start], true, None),
        (
            "step start before",
            vec![step_start.clone()],
            vec![],
            true,
            None,
        ),
        ("step end before", vec![step_end(None)], vec![], true, None),
        ("pause before", vec![restart.clone()], vec![], true, None),
        ("end before", vec![end.clone()], vec![], true, None),
        ("wrong end", vec![], vec![wrong_end], true, None),
        (
            "second end",
            vec![],
            vec![end.clone(), end.clone()],
            true,
            None,
        ),
        (
            "dispatch before resume",
            vec![intent.clone()],
            vec![end.clone()],
            true,
            None,
        ),
        (
            "refusal before resume",
            vec![refusal.clone()],
            vec![end.clone()],
            true,
            None,
        ),
        (
            "dispatch before end",
            vec![],
            vec![intent.clone(), end.clone()],
            true,
            None,
        ),
        (
            "refusal before end",
            vec![],
            vec![refusal, end.clone()],
            true,
            None,
        ),
        (
            "step start before end",
            vec![],
            vec![step_start.clone(), end.clone()],
            true,
            None,
        ),
        (
            "ordinary step end",
            vec![],
            vec![step_end(None), end.clone()],
            true,
            None,
        ),
        (
            "explicit unstopped step end",
            vec![],
            vec![step_end(Some(false)), end.clone()],
            true,
            None,
        ),
        (
            "wrong run facts",
            vec![],
            vec![end.clone(), entry(Some(OTHER))],
            true,
            None,
        ),
        (
            "no run facts",
            vec![],
            vec![end.clone(), entry(None)],
            true,
            None,
        ),
        (
            "noncancelled restatement",
            vec![],
            vec![end.clone(), turn.clone()],
            true,
            None,
        ),
        (
            "second restatement",
            vec![],
            vec![cancelled.clone(), turn.clone(), turn.clone()],
            true,
            None,
        ),
        (
            "late restatement",
            vec![],
            vec![cancelled, entry(Some(RUN)), turn],
            true,
            None,
        ),
        (
            "trailing step",
            vec![],
            vec![end.clone(), step_start.clone()],
            true,
            None,
        ),
        (
            "trailing pause",
            vec![],
            vec![end.clone(), restart],
            true,
            None,
        ),
        (
            "trailing steer",
            vec![],
            vec![end.clone(), steer],
            true,
            None,
        ),
    ] {
        let index = before.len();
        let batch: Vec<_> = before
            .into_iter()
            .chain([resume(RUN)])
            .chain(after)
            .collect();
        assert_agreement(&store, case, &batch, index, barrier, expected).await;
    }
    for (case, index, other_mark) in [
        ("marked then unmarked", 0, None),
        ("unmarked then marked", 1, None),
        ("both marked", 0, Some(false)),
    ] {
        for ends in [false, true] {
            let mut batch = vec![resume(RUN), resume(RUN)];
            set_mark(&mut batch, 1 - index, other_mark);
            batch.extend(ends.then(|| end.clone()));
            assert_agreement(&store, case, &batch, index, true, None).await;
        }
    }

    let tool_store = MemoryBackend::default();
    let (mut session, _) = started(&tool_store, Cipher::None).await;
    session.append(&step, true).await.unwrap();
    saved_spend_pause(&mut session).await;
    drop(session);
    let mut closing = vec![resume(RUN), dispatch[0].clone()];
    closing.extend(answers);
    closing.push(end);
    assert_agreement(
        &tool_store,
        "turn closes without dispatch",
        &closing,
        0,
        true,
        Some(true),
    )
    .await;

    assert_ineligible_states(&store, start).await;
}

async fn assert_ineligible_states(
    paused: &MemoryBackend,
    start: Box<broca_session_store::record::RunStart>,
) {
    let session = Session::load(paused.snapshot(), addr(), &triple(), &key(Cipher::None))
        .await
        .unwrap();
    let end = run_end(&session, RUN, RunFinishReason::Completed, NOW);
    let wrong_end = run_end(&session, OTHER, RunFinishReason::Completed, NOW);
    for (case, history) in [
        ("no run", vec![]),
        ("seeded", {
            let mut start = start.clone();
            start.seeded = Some(true);
            vec![Record::RunStart(start), Record::Pause(spending_pause())]
        }),
        ("no pause", vec![Record::RunStart(start.clone())]),
        (
            "non-spending pause",
            vec![Record::RunStart(start), restart_pause(RUN, NOW)],
        ),
    ] {
        let store = MemoryBackend::default();
        let mut session = empty(&store, Cipher::None).await;
        if !history.is_empty() {
            session.append(&history, true).await.unwrap();
        }
        drop(session);
        assert_agreement(&store, case, &[resume(RUN), end.clone()], 0, true, None).await;
    }
    let consumed = paused.snapshot();
    let mut session = Session::load(&consumed, addr(), &triple(), &key(Cipher::None))
        .await
        .unwrap();
    session.append(&[resume(RUN)], true).await.unwrap();
    assert!(session.operations.run_going);
    assert_eq!(
        session.operations.run.as_ref().unwrap().paused,
        Some(PauseReason::SpendLimit)
    );
    drop(session);
    let finished = paused.snapshot();
    let mut session = Session::load(&finished, addr(), &triple(), &key(Cipher::None))
        .await
        .unwrap();
    session
        .append(std::slice::from_ref(&end), true)
        .await
        .unwrap();
    drop(session);
    for (case, prefix, batch) in [
        ("consumed", &consumed, vec![resume(RUN), end.clone()]),
        ("finished", &finished, vec![resume(RUN), end]),
        ("wrong run", paused, vec![resume(OTHER), wrong_end]),
    ] {
        assert_agreement(prefix, case, &batch, 0, true, None).await;
    }
}

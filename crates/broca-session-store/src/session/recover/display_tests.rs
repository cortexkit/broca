use super::*;
use crate::record::{OutcomeDisplayFact, Unanswered};
use crate::session::{Carry, Cold};

cipher_tests!(
    recovery_stamps_two_closing_replies_and_keeps_a_surviving_terminal,
    recovery_stamps_unbatched_surviving_replies_and_replyless_outcomes,
    recovery_does_not_assign_a_surviving_repeat_reply_to_the_dispatched_copy,
    recovery_watermark_overflow_leaves_the_store_untouched,
    watermarks_advance_per_terminal_without_changing_real_activity,
    watermark_batch_overflow_does_not_stamp_or_append,
);

fn repair(backend: &MemoryBackend, now: u64, cipher: Cipher) -> Result<Recovery, SessionError> {
    block_on(Session::recover_with_display_facts(
        backend,
        addr(),
        &triple(),
        &deployment(cipher),
        now,
    ))
}

fn facts(at: u64, outcome: &str, bytes: u64, unanswered: Option<Unanswered>) -> OutcomeDisplayFact {
    OutcomeDisplayFact {
        finished_at_ms: Some(at),
        outcome: Some(outcome.into()),
        output_bytes: Some(bytes),
        unanswered,
    }
}

fn outcome(record: &Record) -> &ToolOutcome {
    let Record::ToolOutcome(outcome) = record else {
        panic!("expected a terminal, got {}", record.name());
    };
    outcome
}

fn outcome_mut(record: &mut Record) -> &mut ToolOutcome {
    let Record::ToolOutcome(outcome) = record else {
        panic!("expected a terminal, got {}", record.name());
    };
    outcome
}

fn timed_input(run: &str, at: u64) -> Record {
    let Record::Input(mut input) = input(run, "ask") else {
        unreachable!();
    };
    input.written_at_ms = Some(at);
    Record::Input(input)
}

fn reply(run: &str, id: &str, batch: Option<&str>, output: ToolOutput, at: Option<u64>) -> Record {
    let Record::ToolReply(mut reply) = answered(run, id)[0].clone() else {
        unreachable!();
    };
    reply.batch_id = batch.map(str::to_owned);
    reply.result.is_error = matches!(output, ToolOutput::Error { .. });
    reply.result.output = output;
    reply.finished_at_ms = at;
    Record::ToolReply(reply)
}

fn plan(run: &str, step: u64, batch: &str, ids: &[&str]) -> Vec<Record> {
    let [Record::BatchStart(mut start), ..] = dispatched_at(run, ids[0], step, batch) else {
        unreachable!();
    };
    start.planned = ids.iter().map(|id| ToolCallId((*id).into())).collect();
    let mut records = vec![Record::BatchStart(start)];
    for (pos, id) in ids.iter().enumerate() {
        if !ids[..pos].contains(id) {
            let [_, intent] = dispatched_at(run, id, step, batch);
            records.push(intent);
        }
    }
    records
}

fn check_repair(
    outcome: &ToolOutcome,
    id: &str,
    variant: CallOutcome,
    fact: Option<OutcomeDisplayFact>,
    watermark: Option<u64>,
) {
    assert_eq!(outcome.tool_call_id.0, id);
    assert_eq!(outcome.outcome, variant);
    assert_eq!(outcome.display_fact, fact);
    assert_eq!(outcome.activity_watermark_ms, watermark);
    assert!(outcome.call_key.is_none());
    assert_eq!(outcome.finished_at_ms, Some(1_000));
}

fn repair_records(backend: &MemoryBackend, cipher: Cipher) -> Vec<(u64, Record)> {
    let session = block_on(Session::view(
        backend,
        addr(),
        &triple(),
        &deployment(cipher),
    ))
    .unwrap();
    let records = block_on(session.open_log_records()).unwrap();
    assert!(!records
        .iter()
        .any(|(_, record)| matches!(record, Record::BatchEnd(_) | Record::TurnFacts(_))));
    records
}

fn recovery_stamps_two_closing_replies_and_keeps_a_surviving_terminal(cipher: Cipher) {
    let backend = MemoryBackend::default();
    let (from, kept_seq, kept) = block_on(async {
        let mut session = Session::create(&backend, addr(), triple(), &deployment(cipher), false)
            .await
            .unwrap();
        session
            .append(
                &[
                    start("r"),
                    input("r", "ask"),
                    step("r", 1),
                    assistant("r", 1, vec![call("a"), call("b"), call("c")]),
                ],
                true,
            )
            .await
            .unwrap();
        session
            .append(&plan("r", 1, "b", &["a", "b", "c"]), true)
            .await
            .unwrap();
        let from = session.open_log().1;
        let mut answer = answered("r", "c");
        let kept = outcome_mut(&mut answer[1]);
        kept.display_fact = Some(facts(75, "ok", 4, None));
        kept.activity_watermark_ms = Some(2_000);
        let kept = kept.clone();
        let first = session.append(&answer, false).await.unwrap();
        session.append(&[step("r", 2)], false).await.unwrap();
        (from, first + 1, kept)
    });
    damage(&backend, from + 60, cipher);

    // Both entry points write the same record kinds in the same order.
    let legacy = backend.snapshot();
    recover(&legacy, 1_000, cipher).unwrap();
    repair(&backend, 1_000, cipher).unwrap();
    let session = block_on(Session::view(
        &backend,
        addr(),
        &triple(),
        &deployment(cipher),
    ))
    .unwrap();
    assert_eq!(session.open_log_activity_ms(), Some(1_000));
    assert_eq!(session.operations.activity_watermark_ms, Some(2_002));
    let open = session
        .operations
        .run
        .as_ref()
        .unwrap()
        .open_batch
        .as_ref()
        .unwrap();
    let interrupted = facts(1_000, "interrupted", 132, Some(Unanswered::Interrupted));
    assert_eq!(open.calls[0].display_fact.as_ref(), Some(&interrupted));
    assert_eq!(open.calls[1].display_fact.as_ref(), Some(&interrupted));
    assert_eq!(open.calls[2].display_fact, kept.display_fact);
    assert_eq!(
        block_on(session.ledger_record(kept_seq)).unwrap(),
        Some(Record::ToolOutcome(kept))
    );

    let records = repair_records(&backend, cipher);
    let mut closing = Vec::new();
    for (_, record) in &records {
        match record {
            Record::ToolReply(reply) => {
                let ToolOutput::Error { message, .. } = &reply.result.output else {
                    panic!("not a closing reply");
                };
                closing.push((reply.result.tool_call_id.0.as_str(), message.len()));
            }
            Record::ToolOutcome(_) => assert_eq!(closing, [("a", 132), ("b", 132), ("c", 63)]),
            _ => {}
        }
    }
    let mut repaired = records.iter().filter_map(|(_, record)| match record {
        Record::ToolOutcome(outcome) => Some(outcome),
        _ => None,
    });
    for (id, watermark) in [("a", 2_001), ("b", 2_002)] {
        check_repair(
            repaired.next().unwrap(),
            id,
            CallOutcome::Unknown,
            Some(facts(
                1_000,
                "interrupted",
                132,
                Some(Unanswered::Interrupted),
            )),
            Some(watermark),
        );
    }
    assert!(repaired.next().is_none());
    let legacy_records = repair_records(&legacy, cipher);
    for (_, record) in &legacy_records {
        if let Record::ToolOutcome(outcome) = record {
            assert_eq!(outcome.display_fact, None);
            assert_eq!(outcome.activity_watermark_ms, None);
        }
    }
    let repair_kinds = |records: Vec<(u64, Record)>| {
        records
            .into_iter()
            .map(|(_, record)| record.name())
            .collect::<Vec<_>>()
    };
    assert_eq!(repair_kinds(records), repair_kinds(legacy_records));
}

fn recovery_stamps_unbatched_surviving_replies_and_replyless_outcomes(cipher: Cipher) {
    let backend = MemoryBackend::default();
    let (a_end, b_end) = block_on(async {
        let mut session = Session::create(&backend, addr(), triple(), &deployment(cipher), false)
            .await
            .unwrap();
        session
            .append(
                &[
                    start("r"),
                    input("r", "ask"),
                    step("r", 1),
                    assistant("r", 1, vec![call("a"), call("b")]),
                ],
                true,
            )
            .await
            .unwrap();
        let mut a = answered("r", "a");
        a[0] = reply("r", "a", None, ToolOutput::error("é"), Some(88));
        outcome_mut(&mut a[1]).batch_id.clear();
        session.append(&a, false).await.unwrap();
        let a_end = session.open_log().1;
        let mut b = answered("r", "b");
        b[0] = reply(
            "r",
            "b",
            None,
            ToolOutput::Text {
                text: "kept".into(),
            },
            None,
        );
        outcome_mut(&mut b[1]).batch_id.clear();
        session.append(&b, false).await.unwrap();
        let b_end = session.open_log().1;
        session
            .append(&plan("r", 2, "orphan", &["c"]), false)
            .await
            .unwrap();
        (a_end, b_end)
    });
    damage(&backend, a_end - 20, cipher);
    damage(&backend, b_end - 20, cipher);
    let Recovery::Recovered(recovered) = repair(&backend, 1_000, cipher).unwrap() else {
        panic!("no repair");
    };
    assert_eq!(
        recovered.derived_outcomes,
        [ToolCallId("a".into()), ToolCallId("b".into())]
    );
    assert_eq!(recovered.unknown_calls, [ToolCallId("c".into())]);

    let records = repair_records(&backend, cipher);
    let mut replies = Vec::new();
    let mut repaired = std::collections::BTreeMap::new();
    for (_, record) in &records {
        match record {
            Record::ToolReply(reply) => replies.push(reply.result.tool_call_id.0.as_str()),
            Record::ToolOutcome(outcome) => {
                assert!(repaired
                    .insert(outcome.tool_call_id.0.as_str(), outcome)
                    .is_none());
            }
            _ => {}
        }
    }
    assert_eq!(replies, ["a", "b"]);
    assert_eq!(repaired.len(), 3);
    assert_eq!(repaired["a"].batch_id, "");
    assert_eq!(repaired["b"].batch_id, "");
    assert_eq!(repaired["c"].batch_id, "orphan");
    check_repair(
        repaired["c"],
        "c",
        CallOutcome::Unknown,
        Some(facts(
            1_000,
            "interrupted",
            0,
            Some(Unanswered::Interrupted),
        )),
        Some(1_001),
    );
    check_repair(
        repaired["a"],
        "a",
        CallOutcome::Completed,
        Some(facts(88, "error", 2, None)),
        Some(1_002),
    );
    check_repair(
        repaired["b"],
        "b",
        CallOutcome::Completed,
        Some(facts(1_000, "ok", 4, None)),
        Some(1_003),
    );
}

fn recovery_does_not_assign_a_surviving_repeat_reply_to_the_dispatched_copy(cipher: Cipher) {
    let backend = MemoryBackend::default();
    let cut = block_on(async {
        let mut session = Session::create(&backend, addr(), triple(), &deployment(cipher), false)
            .await
            .unwrap();
        session
            .append(
                &[
                    start("r"),
                    input("r", "ask"),
                    step("r", 1),
                    assistant("r", 1, vec![call("single")]),
                ],
                true,
            )
            .await
            .unwrap();
        session
            .append(&plan("r", 1, "b", &["single"]), true)
            .await
            .unwrap();
        session
            .append(&answered("r", "single"), true)
            .await
            .unwrap();
        session
            .append(
                &[
                    Record::BatchEnd(BatchEnd {
                        run_id: "r".into(),
                        batch_id: "b".into(),
                    }),
                    step("r", 2),
                    assistant("r", 2, vec![call("repeat"), call("repeat"), call("single")]),
                ],
                true,
            )
            .await
            .unwrap();
        session
            .append(&plan("r", 2, "b2", &["repeat", "repeat", "single"]), true)
            .await
            .unwrap();
        let mut cut = Vec::new();
        for (id, output, at, key) in [
            (
                "repeat",
                ToolOutput::Text {
                    text: "first".into(),
                },
                31,
                None,
            ),
            (
                "single",
                ToolOutput::Error {
                    message: "neither sent".into(),
                    module: None,
                    code: None,
                    detail: Some("not counted".into()),
                    nothing_sent: Some(true),
                    retry: None,
                },
                63,
                None,
            ),
            (
                "repeat",
                ToolOutput::error("repeat refused"),
                80,
                Some("repeat-key"),
            ),
        ] {
            let mut answer = answered_in("r", id, "b2");
            answer[0] = reply("r", id, Some("b2"), output, Some(at));
            outcome_mut(&mut answer[1]).call_key = key.map(str::to_owned);
            session.append(&answer, false).await.unwrap();
            cut.push(session.open_log().1 - 20);
        }
        session.append(&[step("r", 3)], false).await.unwrap();
        cut
    });
    for at in cut {
        damage(&backend, at, cipher);
    }
    let Recovery::Recovered(recovered) = repair(&backend, 1_000, cipher).unwrap() else {
        panic!("no repair");
    };
    assert_eq!(
        recovered.derived_outcomes,
        [ToolCallId("repeat".into()), ToolCallId("single".into())]
    );
    let records = block_on(load(&backend, cipher).unwrap().open_log_records()).unwrap();
    let replies: Vec<_> = records
        .iter()
        .filter_map(|(_, record)| match record {
            Record::ToolReply(reply) if reply.batch_id.as_deref() == Some("b2") => Some((
                reply.result.tool_call_id.0.as_str(),
                reply.finished_at_ms.unwrap(),
                reply.result.output.display_bytes(),
            )),
            _ => None,
        })
        .collect();
    assert_eq!(
        replies,
        [("repeat", 31, 5), ("single", 63, 12), ("repeat", 80, 14)]
    );
    let mut repaired = records.iter().filter_map(|(_, record)| match record {
        Record::ToolOutcome(outcome) if outcome.batch_id == "b2" => Some(outcome),
        _ => None,
    });
    check_repair(
        repaired.next().unwrap(),
        "repeat",
        CallOutcome::Completed,
        None,
        None,
    );
    check_repair(
        repaired.next().unwrap(),
        "single",
        CallOutcome::Completed,
        Some(facts(63, "error", 12, Some(Unanswered::NotExecuted))),
        Some(1_001),
    );
    assert!(repaired.next().is_none());
}

fn recovery_watermark_overflow_leaves_the_store_untouched(cipher: Cipher) {
    let backend = MemoryBackend::default();
    let (session, from, to) = block_on(history(&backend, cipher));
    let (log, len) = session.open_log();
    drop(session);
    damage(&backend, from + 60, cipher);
    damage(&backend, to - 20, cipher);
    let before = block_on(backend.read_head(&addr())).unwrap();
    let bytes = block_on(backend.read_log(&addr(), &log, 0..len)).unwrap();
    assert!(matches!(repair(&backend, u64::MAX, cipher),
        Err(SessionError::Fold(message)) if message == "tool outcome activity watermark overflow"));
    assert_eq!(block_on(backend.read_head(&addr())).unwrap(), before);
    assert_eq!(
        block_on(backend.read_log(&addr(), &log, 0..len)).unwrap(),
        bytes
    );
    assert_eq!(backend.log_names(&addr()), [log]);
    assert!(backend.object_names(&addr()).is_empty());
}

fn new_terminal(id: &str, at: u64) -> Record {
    let [_, mut record] = answered("r", id);
    let outcome = outcome_mut(&mut record);
    outcome.display_fact = Some(facts(at, "ok", 4, None));
    outcome.finished_at_ms = Some(at);
    record
}

fn watermarks_advance_per_terminal_without_changing_real_activity(cipher: Cipher) {
    for previous in [None, Some(100)] {
        let backend = MemoryBackend::default();
        block_on(async {
            let mut session =
                Session::create(&backend, addr(), triple(), &deployment(cipher), false)
                    .await
                    .unwrap();
            session
                .append(&[start("r"), timed_input("r", 200)], true)
                .await
                .unwrap();
            if let Some(previous) = previous {
                let mut copied = new_terminal("previous", 100);
                outcome_mut(&mut copied).activity_watermark_ms = Some(previous);
                session.append(&[copied], true).await.unwrap();
            }
            assert_eq!(session.open_log_activity_ms(), Some(200));
            assert_eq!(session.operations.activity_watermark_ms, previous);
            let mut batch = [new_terminal("a", 200), new_terminal("b", 200)];
            session.record_tool_outcome_watermarks(&mut batch).unwrap();
            let first = session.append(&batch, true).await.unwrap();
            for (offset, watermark) in [201, 202].into_iter().enumerate() {
                let stored = session
                    .ledger_record(first + offset as u64)
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(outcome(&stored).activity_watermark_ms, Some(watermark));
                assert_eq!(
                    outcome(&stored).display_fact,
                    Some(facts(200, "ok", 4, None))
                );
                assert_eq!(outcome(&stored).finished_at_ms, Some(200));
            }
            assert_eq!(session.operations.activity_watermark_ms, Some(202));
            assert_eq!(session.open_log_activity_ms(), Some(200));

            let view = Session::view(&backend, addr(), &triple(), &deployment(cipher))
                .await
                .unwrap();
            assert_eq!(view.operations.activity_watermark_ms, Some(202));
            assert_eq!(view.open_log_activity_ms(), Some(200));
            assert!(matches!(
                session.cold(210, 10, &Carry::default()).await.unwrap(),
                Cold::Applied { .. }
            ));
            assert_eq!(session.open_log_activity_ms(), Some(200));
            session.close().await.unwrap();
            let mut session = Session::load(&backend, addr(), &triple(), &deployment(cipher))
                .await
                .unwrap();
            assert_eq!(session.operations.activity_watermark_ms, Some(202));
            assert_eq!(session.open_log_activity_ms(), Some(200));

            let [_, legacy] = answered("r", "old");
            let mut next = [
                new_terminal("c", 202),
                timed_input("r", 212),
                legacy,
                new_terminal("d", 212),
                new_terminal("e", 400),
            ];
            session.record_tool_outcome_watermarks(&mut next).unwrap();
            for (index, watermark) in [(0, Some(203)), (2, None), (3, Some(213)), (4, Some(400))] {
                assert_eq!(outcome(&next[index]).activity_watermark_ms, watermark);
            }
            session.append(&next, true).await.unwrap();
            assert_eq!(session.operations.activity_watermark_ms, Some(400));
            assert_eq!(session.open_log_activity_ms(), Some(400));
        });
    }
}

fn watermark_batch_overflow_does_not_stamp_or_append(cipher: Cipher) {
    let backend = MemoryBackend::default();
    block_on(async {
        let mut session = Session::create(&backend, addr(), triple(), &deployment(cipher), false)
            .await
            .unwrap();
        session
            .append(&[start("r"), timed_input("r", u64::MAX - 1)], true)
            .await
            .unwrap();
        let open = session.open_log();
        let mut batch = [new_terminal("a", 200), new_terminal("b", 200)];
        let original = batch.clone();
        assert!(matches!(session.record_tool_outcome_watermarks(&mut batch),
            Err(SessionError::Fold(message)) if message == "tool outcome activity watermark overflow"));
        assert_eq!(batch, original);
        let view = Session::view(&backend, addr(), &triple(), &deployment(cipher))
            .await
            .unwrap();
        assert_eq!(view.open_log(), open);
        assert_eq!(view.operations.activity_watermark_ms, None);
        assert_eq!(view.open_log_activity_ms(), Some(u64::MAX - 1));
    });
}

use super::*;
use broca_protocol::request::ModelHandle;
use broca_session_store::backend::{MemoryBackend, SessionAddr};
use broca_session_store::codec::{put_nested, put_one, Digest, Message as _};
use broca_session_store::head::SessionTriple;
use broca_session_store::keys::DeploymentKey;
use broca_session_store::record::{Assistant, BatchEnd, BatchStart, RunEnd, RunStart, StepEnd};
use broca_session_store::session::Session;
use serde_json::json;

#[path = "reader_turn_tests/queued_blocked_start.rs"]
mod queued_blocked_start;

fn placed<'a, W: Writer>(inner: &'a mut W) -> Placed<'a, W> {
    Placed {
        inner,
        facts: Tags::default(),
        calls: OpenCalls::default(),
        rich_ui: None,
        reply: PlanReply::default(),
        runner: None,
        floor_mid: Default::default(),
    }
}

fn start() -> Record {
    let mut body = Vec::new();
    put_one(&mut body, 1, false, &"r".to_owned());
    put_one(&mut body, 2, false, &ModelHandle::new("test", "synthetic"));
    put_one(&mut body, 4, false, &1u32);
    Record::RunStart(Box::new(RunStart::decode(&body).unwrap()))
}

fn assistant() -> Message {
    Message::new(
        Role::Assistant,
        ["same", "same", "last"]
            .into_iter()
            .map(|id| {
                serde_json::from_value(json!({
                    "type": "tool_call", "tool_call_id": id, "tool_name": "read", "input": {}
                }))
                .unwrap()
            })
            .collect(),
    )
}

fn pin() -> broca_protocol::json::Json {
    json!({"schema_digest": "a".repeat(64), "semantics": 1, "major": 2}).into()
}

fn open_records(routed: bool) -> Vec<Record> {
    let mut step = Vec::new();
    put_one(&mut step, 1, false, &"r".to_owned());
    put_one(&mut step, 2, false, &1u64);
    let mut end = step.clone();
    put_one(&mut end, 8, false, &3u32);
    vec![
        start(),
        Record::StepStart(broca_session_store::record::StepStart::decode(&step).unwrap()),
        Record::Assistant(Assistant {
            run_id: "r".into(),
            step_id: 1,
            provider_message_id: broca_protocol::ids::MessageId("synthetic".into()),
            message: std::sync::Arc::new(assistant()),
            usage: None,
            written_at_ms: Some(11),
            last_content_at_ms: None,
            tags_v1: None,
            budget_finalize: None,
            pruned: vec![],
            fallback_reasoning: vec![],
        }),
        Record::StepEnd(StepEnd::decode(&end).unwrap()),
        Record::BatchStart(BatchStart {
            run_id: "r".into(),
            batch_id: "b".into(),
            step_id: 1,
            planned: ["same", "same", "last"]
                .into_iter()
                .map(|id| ToolCallId(id.into()))
                .collect(),
            mid: None,
            shown_tags: vec![],
        }),
        Record::ToolIntent(ToolIntent {
            run_id: "r".into(),
            batch_id: "b".into(),
            tool_call_id: ToolCallId("same".into()),
            tool_name: Some("read".into()),
            module_id: Some("synthetic-tool".into()),
            args_digest: Digest([1; 32]),
            args: None,
            call_key: Some("dispatch".into()),
            approval_digest: None,
            dispatched_at_ms: Some(23),
            schema_pin: Some(pin()),
            hooks: None,
            key_derived: None,
            tool_route: routed.then(|| json!({"synthetic": true}).into()),
            wake_at_ms: None,
        }),
    ]
}

fn terminal(id: &str, key: Option<&str>, kind: CallOutcome, old_time: Option<u64>) -> [Record; 2] {
    let detail = (kind == CallOutcome::NotDispatched).then(|| json!({"kind": "denied"}).into());
    [
        Record::ToolReply(ToolReply {
            run_id: "r".into(),
            batch_id: Some("b".into()),
            result: serde_json::from_value(json!({
                "tool_call_id": id, "output": {"kind": "text", "text": "synthetic result"}
            }))
            .unwrap(),
            finished_at_ms: old_time,
            tags_v1: None,
            media: vec![],
        }),
        Record::ToolOutcome(ToolOutcome {
            run_id: "r".into(),
            batch_id: "b".into(),
            tool_call_id: ToolCallId(id.into()),
            outcome: kind,
            result_digest: Digest([9; 32]),
            is_error: false,
            reason: None,
            finished_at_ms: old_time,
            detail,
            hooks: None,
            call_key: key.map(str::to_owned),
            yielded_by: None,
            unsent_intent_key: None,
            display_fact: None,
            activity_watermark_ms: None,
        }),
    ]
}

fn with_display(
    record: &mut Record,
    finish: u64,
    outcome: &str,
    bytes: u64,
    unanswered: Option<Unanswered>,
) {
    let mut body = record.encode_body();
    put_nested(&mut body, 14, false, |body| {
        put_one(body, 1, false, &finish);
        put_one(body, 2, false, &outcome.to_owned());
        put_one(body, 3, false, &bytes);
        if let Some(why) = unanswered {
            put_one(body, 4, false, &why);
        }
    });
    put_one(&mut body, 15, false, &1000u64);
    *record = Record::decode(record.kind(), &body).unwrap();
}

#[tokio::test]
async fn writer_turn_closure_with_and_without_a_seal() {
    for (with_fact, routed) in [(false, false), (true, false), (true, true)] {
        for seal in [false, true] {
            let backend = MemoryBackend::default();
            let addr = SessionAddr("0123456789abcdef".into());
            let triple = SessionTriple {
                project_root: "/synthetic".into(),
                harness: "broca".into(),
                session: "reader".into(),
            };
            let key = DeploymentKey::new(1, &[7; 32]);
            let mut session = Session::create(&backend, addr.clone(), triple.clone(), &key, false)
                .await
                .unwrap();
            let opening = open_records(routed);
            let mut writer = placed(&mut session);
            writer.append(&opening[..4], true).await.unwrap();
            writer.append(&opening[4..], true).await.unwrap();
            // Deliberately settle the repeat first. The fold still sets the scheduler's first
            // terminal bit, but the checkpoint must associate the display fact with the repeat.
            let mut repeat = terminal("same", Some("repeat"), CallOutcome::NotDispatched, Some(41));
            let mut dispatched = terminal(
                "same",
                None,
                if routed {
                    CallOutcome::Interrupted
                } else {
                    CallOutcome::Completed
                },
                Some(31),
            );
            if with_fact {
                with_display(
                    &mut repeat[1],
                    941,
                    "future-status",
                    0,
                    Some(Unanswered::Interrupted),
                );
                with_display(
                    &mut dispatched[1],
                    931,
                    if routed { "interrupted" } else { "ok" },
                    17,
                    routed.then_some(Unanswered::Interrupted),
                );
                if routed {
                    let Record::ToolOutcome(outcome) = &mut dispatched[1] else {
                        unreachable!()
                    };
                    outcome.unsent_intent_key = Some("dispatch".into());
                }
            }
            session.append(&repeat, true).await.unwrap();
            session.append(&dispatched, true).await.unwrap();
            if seal {
                session.seal(None, 42).await.unwrap();
                drop(session);
                session = Session::load(&backend, addr.clone(), &triple, &key)
                    .await
                    .unwrap();
                assert!(!session
                    .open_log_records()
                    .await
                    .unwrap()
                    .iter()
                    .any(|(_, record)| matches!(record, Record::ToolOutcome(_))));
            }
            assert_eq!(
                session.operations.activity_watermark_ms,
                with_fact.then_some(1000)
            );
            let mut closing = terminal("last", None, CallOutcome::Interrupted, Some(51)).to_vec();
            closing.push(Record::BatchEnd(BatchEnd {
                run_id: "r".into(),
                batch_id: "b".into(),
            }));
            let reads = backend.object_reads();
            placed(&mut session).append(&closing, true).await.unwrap();
            if !seal {
                assert_eq!(
                    backend.object_reads(),
                    reads,
                    "the ordinary closure needs no sealed reads"
                );
            }
            let turn = newest_turn(&session.conversation).unwrap();
            let [sent, repeat, closed] = turn.calls.as_slice() else {
                panic!("{turn:?}")
            };
            assert_eq!(sent.call_key, "dispatch");
            assert_eq!(repeat.call_key, "repeat");
            assert_eq!(sent.dispatched_at_ms, Some(23));
            assert_eq!(
                sent.schema_pin.as_deref(),
                Some(&json!(format!("tp2:read:{}:2", "a".repeat(64))))
            );
            assert_eq!(sent.finished_at_ms, (!routed).then_some(31));
            assert_eq!(repeat.dispatched_at_ms, None);
            assert_eq!(repeat.schema_pin, None);
            assert_eq!(
                repeat.finished_at_ms, None,
                "an old unanswered finish stays hidden"
            );
            assert_eq!(closed.finished_at_ms, None);
            assert_eq!(closed.unanswered, Some(Unanswered::Interrupted));
            assert_eq!(
                closed.display_fact.as_deref(),
                Some(&CallDisplayFact {
                    finished_at_ms: Some(51),
                    outcome: Some("interrupted".into()),
                    output_bytes: Some(16),
                })
            );
            if with_fact {
                assert_eq!(sent.unanswered, routed.then_some(Unanswered::Interrupted));
                assert_eq!(
                    sent.display_fact.as_deref(),
                    Some(&CallDisplayFact {
                        finished_at_ms: Some(931),
                        outcome: Some(if routed { "interrupted" } else { "ok" }.into()),
                        output_bytes: Some(17),
                    })
                );
                assert_eq!(repeat.unanswered, Some(Unanswered::Interrupted));
                assert_eq!(
                    repeat.display_fact.as_deref(),
                    Some(&CallDisplayFact {
                        finished_at_ms: Some(941),
                        outcome: Some("future-status".into()),
                        output_bytes: Some(0),
                    })
                );
            } else {
                // This turn has a new fact, so even legacy times are assigned by copy.
                // The old outcomes themselves do not gain any display facts.
                assert_eq!(sent.unanswered, None);
                assert_eq!(repeat.unanswered, Some(Unanswered::Denied));
                assert_eq!(sent.display_fact, None);
                assert_eq!(repeat.display_fact, None);
            }
            let watermark = if with_fact { 1000 } else { 51 };
            assert_eq!(session.operations.activity_watermark_ms, Some(watermark));
            let end = Record::RunEnd(RunEnd {
                run_id: "r".into(),
                reason: broca_protocol::RunFinishReason::Cancelled,
                usage: None,
                ts_ms: Some(91),
                retries_used: 0,
                interrupt_reason: None,
                error: None,
            });
            placed(&mut session).append(&[end], true).await.unwrap();
            drop(session);
            let session = Session::load(&backend, addr, &triple, &key).await.unwrap();
            let mut expected = turn;
            expected.calls[2].unanswered = Some(Unanswered::Cancelled);
            if with_fact {
                expected.calls[1].unanswered = Some(Unanswered::Cancelled);
            }
            if routed {
                expected.calls[0].unanswered = Some(Unanswered::Cancelled);
            }
            assert_eq!(newest_turn(&session.conversation), Some(expected));
            assert_eq!(session.operations.activity_watermark_ms, Some(watermark));
        }
    }
}

#[test]
fn reader_turn_closure_carries_a_checkpoint_fact_without_an_original_terminal() {
    use broca_session_store::checkpoint::Checkpoint;
    use broca_session_store::fold::operations::Call;

    let opening = open_records(false);
    let mut operational = Operations::default();
    for record in opening
        .iter()
        .filter(|record| record.stream() == broca_session_store::record::Stream::Ledger)
    {
        operational.apply(record).unwrap();
    }
    let batch = operational
        .run
        .as_mut()
        .unwrap()
        .open_batch
        .as_mut()
        .unwrap();
    let first = &mut batch.calls[0];
    first.schema_pin = None;
    first.terminal = Some(CallOutcome::NotDispatched);
    let mut body = first.encode();
    put_one(&mut body, 13, false, &pin());
    put_one(&mut body, 14, false, &false);
    *first = Call::decode(&body).unwrap();
    let repeat = &mut batch.calls[1];
    let mut body = repeat.encode();
    put_nested(&mut body, 11, false, |body| {
        put_one(body, 1, false, &721u64);
        put_one(body, 2, false, &"future-outcome".to_owned());
        put_one(body, 3, false, &0u64);
        put_one(body, 4, false, &Unanswered::Denied);
    });
    put_one(&mut body, 12, false, &"checkpoint-repeat".to_owned());
    put_one(&mut body, 14, false, &false);
    *repeat = Call::decode(&body).unwrap();
    let mut body = operational.encode();
    put_one(&mut body, 36, false, &800u64);
    let checkpoint = Checkpoint::decode(
        &Checkpoint {
            covers_through: 10,
            next_seq: 11,
            conversation: Conversation::new(false),
            operational: Operations::decode(&body).unwrap(),
            transcript_base: None,
            ledger_base: None,
            activity_ms: Some(23),
            media: None,
        }
        .encode(),
    )
    .unwrap();
    assert_eq!(checkpoint.operational.activity_watermark_ms, Some(800));
    let batch = checkpoint
        .operational
        .run
        .as_ref()
        .unwrap()
        .open_batch
        .as_ref()
        .unwrap();
    assert_eq!(batch.calls[0].schema_pin.as_ref(), Some(&pin()));
    assert!(!batch.calls[0].display_answered());
    assert!(batch.calls[1].display_answered());
    let Some(Record::ToolIntent(intent)) = opening.last() else {
        unreachable!()
    };
    let turn = turn_facts_with_open(
        1,
        &assistant(),
        &[CallEvent::Intent(Box::new(intent.clone()), Some(6))],
        Some(batch),
        11,
    );
    assert_eq!(turn.calls[0].call_key, "dispatch");
    let repeat = &turn.calls[1];
    assert_eq!(repeat.call_key, "checkpoint-repeat");
    assert_eq!(repeat.finished_at_ms, None);
    assert_eq!(repeat.unanswered, Some(Unanswered::Denied));
    assert_eq!(
        repeat.display_fact.as_deref(),
        Some(&CallDisplayFact {
            finished_at_ms: Some(721),
            outcome: Some("future-outcome".into()),
            output_bytes: Some(0),
        })
    );
}

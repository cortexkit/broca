use super::*;
use broca_protocol::{content::Message, ids::MessageId, request::ModelHandle};
use broca_session_store::checkpoint::Checkpoint;
use broca_session_store::codec::{put_nested, put_one, Message as _};
use broca_session_store::fold::operations::{Call, OpenBatch};
use broca_session_store::record::{
    Assistant, CallFacts, EntryFacts, RunStart, ToolOutcome, ToolReply, TurnFacts, Unanswered,
};
use serde_json::json;

fn assistant() -> Message {
    Message::new(
        broca_protocol::content::Role::Assistant,
        vec![serde_json::from_value(json!({
            "type": "tool_call", "tool_call_id": "same", "tool_name": "read", "input": {}
        }))
        .unwrap()],
    )
}

fn checkpoint(pinned: bool) -> Checkpoint {
    let mut operational = Operations::default();
    operational.apply(&run_start()).unwrap();
    let mut body = Vec::new();
    put_one(&mut body, 1, false, &ToolCallId("same".into()));
    put_one(&mut body, 2, false, &true);
    put_one(&mut body, 5, false, &"dispatch-key".to_owned());
    if pinned {
        let pin: broca_protocol::json::Json = json!({
            "schema_digest": "b".repeat(64), "semantics": 1, "major": 3,
        })
        .into();
        put_one(&mut body, 13, false, &pin);
    }
    operational.run.as_mut().unwrap().open_batch = Some(OpenBatch {
        batch_id: "b".into(),
        step_id: 1,
        calls: vec![Call::decode(&body).unwrap()],
        results_mid: Some("results".into()),
    });
    let mut conversation = Conversation::new(false);
    conversation
        .apply(&Record::Assistant(Assistant {
            run_id: "r".into(),
            step_id: 1,
            provider_message_id: MessageId("synthetic".into()),
            message: Arc::new(assistant()),
            usage: None,
            written_at_ms: Some(19),
            last_content_at_ms: None,
            tags_v1: None,
            budget_finalize: None,
            pruned: vec![],
            fallback_reasoning: vec![],
        }))
        .unwrap();
    body.clear();
    put_one(&mut body, 1, false, &1u64);
    put_one(&mut body, 7, false, &true);
    put_one(&mut body, 10, false, &"assistant".to_owned());
    conversation
        .apply(&Record::EntryFacts(
            EntryFacts::decode(&body).unwrap().into(),
        ))
        .unwrap();
    Checkpoint::decode(
        &Checkpoint {
            covers_through: 10,
            next_seq: 11,
            conversation,
            operational,
            transcript_base: None,
            ledger_base: None,
            activity_ms: Some(19),
            media: None,
        }
        .encode(),
    )
    .unwrap()
}

fn run_start() -> Record {
    let mut body = Vec::new();
    put_one(&mut body, 1, false, &"r".to_owned());
    put_one(&mut body, 2, false, &ModelHandle::new("test", "synthetic"));
    put_one(&mut body, 4, false, &1u32);
    put_one(&mut body, 8, false, &19u64);
    Record::RunStart(Box::new(RunStart::decode(&body).unwrap()))
}

fn recorded_outcome(fact: bool) -> Record {
    let mut body = ToolOutcome {
        run_id: "r".into(),
        batch_id: "b".into(),
        tool_call_id: ToolCallId("same".into()),
        outcome: CallOutcome::Completed,
        result_digest: broca_session_store::codec::Digest([9; 32]),
        is_error: false,
        reason: None,
        finished_at_ms: None,
        detail: None,
        hooks: None,
        call_key: None,
        yielded_by: None,
        unsent_intent_key: None,
        display_fact: None,
        activity_watermark_ms: None,
    }
    .encode();
    if fact {
        put_nested(&mut body, 14, false, |body| {
            put_one(body, 1, false, &999u64);
            put_one(body, 2, false, &"future-outcome".to_owned());
            put_one(body, 3, false, &0u64);
        });
        put_one(&mut body, 15, false, &1000u64);
    }
    Record::ToolOutcome(ToolOutcome::decode(&body).unwrap())
}

#[test]
fn tool_outcomes_live_and_replay_use_recorded_fields_or_legacy_values() {
    let reply = Record::ToolReply(ToolReply {
        run_id: "r".into(),
        batch_id: Some("b".into()),
        result: serde_json::from_value(json!({
            "tool_call_id": "same", "output": {"kind": "text", "text": "abc"}
        }))
        .unwrap(),
        finished_at_ms: None,
        tags_v1: None,
        media: vec![],
    });
    for (recorded, missing) in [
        (false, None),
        (true, None),
        (true, Some("outcome")),
        (true, Some("output_bytes")),
    ] {
        let mut outcome = recorded_outcome(recorded);
        if let Record::ToolOutcome(outcome) = &mut outcome {
            if let Some(fact) = &mut outcome.display_fact {
                match missing {
                    Some("outcome") => fact.outcome = None,
                    Some("output_bytes") => fact.output_bytes = None,
                    _ => {}
                }
            }
        }
        for pinned in [false, true] {
            for live in [false, true] {
                let cp = checkpoint(pinned);
                let mut projector = StoreControl::at_checkpoint(
                    &cp.conversation,
                    &cp.operational,
                    cp.covers_through,
                );
                let mut events = Vec::new();
                let mut results = Vec::new();
                for (seq, record) in [(11, &reply), (12, &outcome)] {
                    let units = if live {
                        projector.project_live(seq, record, None)
                    } else {
                        projector.project(seq, record, None)
                    }
                    .unwrap();
                    results.extend(units.iter().filter_map(|unit| match &unit.unit {
                        Some(ControlUnit::ToolResult { result }) => {
                            assert_eq!(result.output.display_bytes(), 3);
                            Some((unit.seq, unit.sub_index))
                        }
                        _ => None,
                    }));
                    events.extend(units.into_iter().filter_map(|unit| match unit.event {
                        Some(LiveEvent::ToolFinished(event)) => Some(event),
                        _ => None,
                    }));
                }
                assert_eq!(results, [(12, 0)]);
                if missing.is_some() {
                    assert!(events.is_empty(), "{events:?}");
                    continue;
                }
                let [event] = events.as_slice() else {
                    panic!("{events:?}")
                };
                assert_eq!(event.call_key.as_deref(), Some("dispatch-key"));
                assert_eq!(
                    event.schema_pin,
                    pinned.then(|| format!("tp2:read:{}:3", "b".repeat(64)))
                );
                let wire = serde_json::to_value(event).unwrap();
                if recorded {
                    assert_eq!(wire["finished_at"], 999);
                    assert_eq!(wire["outcome"], "future-outcome");
                    assert_eq!(wire["output_bytes"], 0);
                } else {
                    assert!(wire.get("finished_at").is_none());
                    assert_eq!(wire["outcome"], "ok");
                    assert_eq!(wire["output_bytes"], 3);
                }
            }
        }
    }
}

#[tokio::test]
async fn tool_outcomes_advance_only_the_head_activity() {
    use broca_session_store::backend::{MemoryBackend, SessionAddr};
    use broca_session_store::head::SessionTriple;
    use broca_session_store::keys::DeploymentKey;
    use broca_session_store::session::Session;

    let mut session = Session::create(
        MemoryBackend::default(),
        SessionAddr("0123456789abcdef".into()),
        SessionTriple {
            project_root: "/synthetic".into(),
            harness: "broca".into(),
            session: "reader".into(),
        },
        &DeploymentKey::new(1, &[7; 32]),
        false,
    )
    .await
    .unwrap();
    session
        .append(&[run_start(), recorded_outcome(false)], true)
        .await
        .unwrap();
    let parts = broca_session_loop::parts::MemoryParts::default();
    let head = crate::store_head::build(&session, &parts, true)
        .await
        .unwrap();
    assert_eq!(head.reply.updated_at, Some(19));
    session
        .append(&[recorded_outcome(true)], true)
        .await
        .unwrap();
    assert_eq!(session.operations.activity_watermark_ms, Some(1000));
    assert_eq!(session.open_log_activity_ms(), Some(19));
    let head = crate::store_head::build(&session, &parts, true)
        .await
        .unwrap();
    assert_eq!(head.reply.updated_at, Some(1000));
}

#[tokio::test]
async fn tool_outcomes_failed_append_is_not_observed_or_served() {
    use broca_session_store::backend::{MemoryBackend, SessionAddr};
    use broca_session_store::head::SessionTriple;
    use broca_session_store::keys::DeploymentKey;
    use broca_session_store::session::{Appended, Session, SessionError};

    let backend = MemoryBackend::default();
    let addr = SessionAddr("0123456789abcdef".into());
    let triple = SessionTriple {
        project_root: "/synthetic".into(),
        harness: "broca".into(),
        session: "writer".into(),
    };
    let deployment = DeploymentKey::new(1, &[7; 32]);
    let mut session = Session::create(&backend, addr.clone(), triple.clone(), &deployment, false)
        .await
        .unwrap();
    let observed = Arc::new(std::sync::Mutex::new(Vec::new()));
    let captured = Arc::clone(&observed);
    session.observe_appends(Box::new(move |appended| {
        if let Appended::Records {
            records, durable, ..
        } = appended
        {
            assert!(durable);
            captured
                .lock()
                .unwrap()
                .extend(records.iter().filter_map(|record| match record {
                    Record::ToolOutcome(outcome) => outcome.activity_watermark_ms,
                    _ => None,
                }));
        }
    }));
    session
        .append(
            &[
                run_start(),
                recorded_outcome(true),
                Record::RunEnd(broca_session_store::record::RunEnd {
                    run_id: "r".into(),
                    reason: RunFinishReason::Completed,
                    usage: None,
                    ts_ms: Some(19),
                    retries_used: 0,
                    interrupt_reason: None,
                    error: None,
                }),
            ],
            true,
        )
        .await
        .unwrap();
    backend.crash_after(Some(0));
    let mut start = run_start();
    if let Record::RunStart(start) = &mut start {
        start.run_id = "failed-run".into();
    }
    let mut next = recorded_outcome(true);
    if let Record::ToolOutcome(outcome) = &mut next {
        outcome.run_id = "failed-run".into();
        outcome.activity_watermark_ms = Some(1001);
    }
    assert!(session.append(&[start, next], true).await.is_err());
    assert!(session.poisoned());
    assert_eq!(session.operations.activity_watermark_ms, Some(1001));
    assert!(matches!(
        crate::store_reads::durable_for_read(&mut session).await,
        Some(crate::store_reads::StoreReadOutcome::Refused(_))
    ));
    assert!(matches!(
        session.append(&[recorded_outcome(false)], true).await,
        Err(SessionError::Poisoned)
    ));
    assert_eq!(*observed.lock().unwrap(), [1000]);
    backend.crash_after(None);
    let view = Session::view(&backend, addr, &triple, &deployment)
        .await
        .unwrap();
    // A view cannot append, but it can read the durable head of the same session.
    assert!(view.poisoned());
    assert_eq!(view.operations.activity_watermark_ms, Some(1000));
    let head = crate::store_head::build(
        &view,
        &broca_session_loop::parts::MemoryParts::default(),
        false,
    )
    .await
    .unwrap();
    assert_eq!(head.reply.updated_at, Some(1000));
}

#[test]
fn tool_outcomes_keep_closed_legacy_time_and_preserve_recorded_import_facts() {
    for recorded in [false, true] {
        for old_finish in [None, Some(21u64)] {
            let mut body = Vec::new();
            put_one(&mut body, 1, false, &ToolCallId("same".into()));
            put_one(&mut body, 2, false, &"recorded-key".to_owned());
            if recorded {
                put_one(&mut body, 4, false, &"other-runner".to_owned());
            }
            if let Some(time) = old_finish {
                put_one(&mut body, 7, false, &time);
            }
            put_one(&mut body, 8, false, &Unanswered::Denied);
            if recorded {
                put_nested(&mut body, 10, false, |body| {
                    put_one(body, 1, false, &999u64);
                    put_one(body, 2, false, &"future-outcome".to_owned());
                    put_one(body, 3, false, &0u64);
                });
            }
            let turn = TurnFacts {
                ordinal: 1,
                calls: vec![CallFacts::decode(&body).unwrap()],
            };
            let times = crate::store_read::turn_times(&assistant(), &turn);
            let wire = serde_json::to_value(&times[0]).unwrap();
            assert_eq!(wire["unanswered"], "denied");
            if recorded {
                assert_eq!(wire["call_carrier"], "other-runner");
                assert_eq!(wire["finished_at"], 999);
                assert_eq!(wire["outcome"], "future-outcome");
                assert_eq!(wire["output_bytes"], 0);
            } else {
                assert_eq!(
                    wire.get("finished_at"),
                    old_finish.map(|at| json!(at)).as_ref()
                );
                assert!(wire.get("outcome").is_none());
                assert!(wire.get("output_bytes").is_none());
            }
        }
    }
}

#[test]
fn tool_outcomes_history_keeps_repeat_positions_and_carrier_scope() {
    use broca_session_store::record::CallDisplayFact;
    use broca_wire::SessionReadMessage;

    let mut message = assistant();
    message.content.push(message.content[0].clone());
    let local = CallFacts {
        tool_call_id: ToolCallId("same".into()),
        call_key: "shared-key".into(),
        carrier: None,
        schema_pin: None,
        dispatched_to: None,
        tool_route: None,
        dispatched_at_ms: Some(12),
        finished_at_ms: None,
        unanswered: None,
        display_fact: Some(Box::new(CallDisplayFact {
            finished_at_ms: Some(21),
            outcome: Some("ok".into()),
            output_bytes: Some(7),
        })),
    };
    let imported = CallFacts {
        carrier: Some("other-runner".into()),
        dispatched_at_ms: None,
        unanswered: Some(Unanswered::Denied),
        display_fact: Some(Box::new(CallDisplayFact {
            finished_at_ms: None,
            outcome: Some("future-outcome".into()),
            output_bytes: Some(0),
        })),
        ..local.clone()
    };
    let tool_times = crate::store_read::turn_times(
        &message,
        &TurnFacts {
            ordinal: 1,
            calls: vec![local, imported],
        },
    );
    let entry: SessionReadMessage = serde_json::from_value(json!({
        "ordinal": 1, "mid": "m1", "message": message, "tool_times": tool_times,
    }))
    .unwrap();
    let row = serde_json::to_value(crate::history::project(&entry, None)).unwrap();
    let first = &row["parts"][0];
    let second = &row["parts"][1];
    assert_eq!(first["call_key"], "shared-key");
    assert!(first.get("call_carrier").is_none());
    assert_eq!(first["started_at"], 12);
    assert_eq!(first["finished_at"], 21);
    assert_eq!(first["outcome"], "ok");
    assert_eq!(first["output_bytes"], 7);
    assert_eq!(second["call_key"], "shared-key");
    assert_eq!(second["call_carrier"], "other-runner");
    assert!(second.get("started_at").is_none());
    assert!(second.get("finished_at").is_none());
    assert_eq!(second["unanswered"], "denied");
    assert_eq!(second["outcome"], "future-outcome");
    assert_eq!(second["output_bytes"], 0);
}

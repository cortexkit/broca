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

fn recorded_outcome() -> Record {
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
    put_nested(&mut body, 14, false, |body| {
        put_one(body, 1, false, &999u64);
        put_one(body, 2, false, &"future-outcome".to_owned());
        put_one(body, 3, false, &0u64);
    });
    put_one(&mut body, 15, false, &1000u64);
    Record::ToolOutcome(ToolOutcome::decode(&body).unwrap())
}

#[test]
fn reader_outcomes_live_and_replay_keep_legacy_finish_fields() {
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
    let outcome = recorded_outcome();
    for pinned in [false, true] {
        for live in [false, true] {
            let cp = checkpoint(pinned);
            let mut projector =
                StoreControl::at_checkpoint(&cp.conversation, &cp.operational, cp.covers_through);
            let mut events = Vec::new();
            for (seq, record) in [(11, &reply), (12, &outcome)] {
                let units = if live {
                    projector.project_live(seq, record, None)
                } else {
                    projector.project(seq, record, None)
                }
                .unwrap();
                events.extend(units.into_iter().filter_map(|unit| match unit.event {
                    Some(LiveEvent::ToolFinished(event)) => Some(event),
                    _ => None,
                }));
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
            assert!(wire.get("finished_at").is_none());
            assert_eq!(wire["outcome"], "ok");
            assert_eq!(wire["output_bytes"], 3);
        }
    }
}

#[tokio::test]
async fn reader_outcomes_keep_the_watermark_out_of_the_head() {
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
        .append(&[run_start(), recorded_outcome()], true)
        .await
        .unwrap();
    assert_eq!(session.operations.activity_watermark_ms, Some(1000));
    let parts = broca_session_loop::parts::MemoryParts::default();
    let head = crate::store_head::build(&session, &parts, true)
        .await
        .unwrap();
    assert_eq!(head.reply.updated_at, Some(19));
}

#[test]
fn reader_outcomes_serve_an_existing_closed_time_but_not_a_display_time() {
    for old_finish in [None, Some(21u64)] {
        let mut body = Vec::new();
        put_one(&mut body, 1, false, &ToolCallId("same".into()));
        put_one(&mut body, 2, false, &"recorded-key".to_owned());
        if let Some(time) = old_finish {
            put_one(&mut body, 7, false, &time);
        }
        put_one(&mut body, 8, false, &Unanswered::Denied);
        put_nested(&mut body, 10, false, |body| {
            put_one(body, 1, false, &999u64);
            put_one(body, 2, false, &"future-outcome".to_owned());
            put_one(body, 3, false, &0u64);
        });
        let turn = TurnFacts {
            ordinal: 1,
            calls: vec![CallFacts::decode(&body).unwrap()],
        };
        let times = crate::store_read::turn_times(&assistant(), &turn);
        let wire = serde_json::to_value(&times[0]).unwrap();
        assert_eq!(wire["unanswered"], "denied");
        assert_eq!(
            wire.get("finished_at"),
            old_finish.map(|at| json!(at)).as_ref()
        );
        assert!(wire.get("outcome").is_none());
        assert!(wire.get("output_bytes").is_none());
    }
}

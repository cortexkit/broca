use broca_protocol::content::{
    MediaKind, MediaRef, ResultCut, ToolOutput, ToolOutputPart, ToolResult,
};
use broca_protocol::ids::ToolCallId;
use futures::executor::block_on;
use std::sync::Arc;

use super::harness_freeze_tests::{frozen, thawed};
use super::{addr, deployment, end, input, start, triple};
use crate::backend::{MemoryBackend, SessionBackend};
use crate::checkpoint::Checkpoint;
use crate::codec::{hex, DecodeError, DecodeErrorKind, Digest, Message as _};
use crate::fold::conversation::Conversation;
use crate::fold::operations::{CallState, FoldError, OpenBatch, Operations};
use crate::keys::Cipher;
use crate::log::{ChainBase, LogError, LogReader};
use crate::record::{
    BatchEnd, BatchStart, CallOutcome, CancelPoint, CancelRequest, HarnessHeldResult,
    OutcomeDisplayFact, Record, Stream, ToolHeld, ToolIntent, ToolOutcome,
};
use crate::segment::Segment;
use crate::session::{log_bind, Session, SessionError};

mod media_tests;

crate::message! {
    @fixture
    #[derive(Debug)]
    struct PreviousCall {
        1 req id: ToolCallId,
        2 req intent: bool,
        3 opt held: bool,
        4 opt terminal: CallOutcome,
        5 opt key: String,
        6 opt held_reply: ToolHeld,
        7 opt args: broca_protocol::json::Json,
        8 req routed: bool,
        9 opt [must] wake_at_ms: u64,
        10 opt [must] slept_from_ms: u64,
        11 opt display_fact: OutcomeDisplayFact,
        12 opt outcome_call_key: String,
        13 opt schema_pin: broca_protocol::json::Json,
        14 opt legacy_answered: bool,
    }
}

fn id(id: &str) -> ToolCallId {
    ToolCallId(id.into())
}

fn batch_start(batch: &str, planned: &[&str]) -> Record {
    Record::BatchStart(BatchStart {
        run_id: "r".into(),
        batch_id: batch.into(),
        step_id: 1,
        planned: planned.iter().map(|call| id(call)).collect(),
        mid: None,
        shown_tags: Vec::new(),
    })
}

fn held_call(batch: &str, call: &str, key: &str) -> [Record; 2] {
    [
        Record::ToolIntent(ToolIntent {
            run_id: "r".into(),
            batch_id: batch.into(),
            tool_call_id: id(call),
            tool_name: None,
            module_id: Some("tools".into()),
            args_digest: Digest([0; 32]),
            args: None,
            call_key: Some(key.into()),
            approval_digest: None,
            dispatched_at_ms: None,
            schema_pin: None,
            hooks: None,
            key_derived: None,
            tool_route: None,
            wake_at_ms: None,
        }),
        Record::ToolHeld(ToolHeld {
            batch_id: batch.into(),
            tool_call_id: id(call),
            call_key: key.into(),
            module: "tools".into(),
            reason: "waiting".into(),
            detail_digest: None,
            held_at_ms: 10,
            sequential: false,
        }),
    ]
}

fn saved(batch: &str, call: &str, key: &str, event: &str) -> HarnessHeldResult {
    HarnessHeldResult {
        run_id: "r".into(),
        batch_id: batch.into(),
        tool_call_id: id(call),
        call_key: key.into(),
        module: "tools".into(),
        event_id: event.into(),
        result: ToolResult {
            tool_call_id: id(call),
            output: ToolOutput::Parts {
                parts: vec![
                    ToolOutputPart::Text {
                        text: "private payload".into(),
                    },
                    ToolOutputPart::Media {
                        media: MediaRef {
                            kind: MediaKind::Image,
                            mime: "image/png".into(),
                            byte_size: 10,
                            sha256: "ab".repeat(32),
                            width: Some(1),
                            height: Some(1),
                        },
                    },
                ],
            },
            is_error: false,
            cut: Some(ResultCut::new(1, 4)),
            provider_error_code: None,
            refused: false,
        },
        hooked: None,
        media: Vec::new(),
    }
}

fn terminal(batch: &str, call: &str, outcome: CallOutcome) -> Record {
    Record::ToolOutcome(ToolOutcome {
        run_id: "r".into(),
        batch_id: batch.into(),
        tool_call_id: id(call),
        outcome,
        result_digest: Digest([0; 32]),
        is_error: outcome != CallOutcome::Completed,
        reason: None,
        finished_at_ms: None,
        detail: None,
        hooks: None,
        call_key: None,
        yielded_by: None,
        unsent_intent_key: None,
        display_fact: None,
        activity_watermark_ms: None,
    })
}

fn single_hold() -> Vec<Record> {
    let mut records = vec![start("r"), batch_start("first", &["call"])];
    records.extend(held_call("first", "call", "key"));
    records.push(frozen("move", "freeze"));
    records
}

fn fold(records: &[Record]) -> Operations {
    let mut operations = Operations::default();
    for record in records {
        operations.apply(record).unwrap();
    }
    operations
}

fn open_batch(operations: &Operations) -> &OpenBatch {
    operations
        .run
        .as_ref()
        .unwrap()
        .open_batch
        .as_ref()
        .unwrap()
}

fn assert_saved_siblings(operations: &Operations, a: &HarnessHeldResult, b: &HarnessHeldResult) {
    let batch = open_batch(operations);
    assert_eq!(batch.state(0), CallState::ProviderHeld);
    assert_eq!(batch.saved_held_result(0), Some(a));
    assert_eq!(batch.state(1), CallState::NotSent);
    assert_eq!(batch.saved_held_result(1), None);
    assert_eq!(batch.state(2), CallState::ProviderHeld);
    assert_eq!(batch.saved_held_result(2), Some(b));
    assert_eq!(batch.state(3), CallState::NotSent);
    assert_eq!(batch.saved_held_result(3), None);
}

#[test]
fn held_results_reopen_hot_and_sealed_and_survive_thaw_until_each_terminal() {
    block_on(async {
        let backend = MemoryBackend::default();
        let key = deployment(Cipher::XChaCha20Poly1305);
        let mut session = Session::create(&backend, addr(), triple(), &key, false)
            .await
            .unwrap();
        let mut records = vec![
            start("r"),
            input("r", "hello"),
            batch_start("first", &["a", "a", "b", "waiting"]),
        ];
        records.extend(held_call("first", "a", "key-a"));
        records.extend(held_call("first", "b", "key-b"));
        records.push(frozen("move", "freeze"));
        session.append(&records, true).await.unwrap();

        let a = Arc::new(saved("first", "a", "key-a", "task-a:settled"));
        let b = Arc::new(saved("first", "b", "key-b", "task-b:settled"));
        let payloads = [
            Record::HarnessHeldResult(b.clone()),
            Record::HarnessHeldResult(a.clone()),
        ];
        let conversation = session.conversation.encode();
        let features = session.head().features.clone();
        session.append(&payloads, true).await.unwrap();
        assert_eq!(session.head().features, features);
        session.close().await.unwrap();

        let mut session = Session::load(&backend, addr(), &triple(), &key)
            .await
            .unwrap();
        assert_eq!(session.conversation.encode(), conversation);
        assert!(session.operations.harness_freeze.is_some());
        assert_saved_siblings(&session.operations, &a, &b);
        let sealed = session.seal(None, 1_000).await.unwrap().change;
        let name = format!("{}/l", hex(&sealed.0));
        let bytes = backend.get_object(&addr(), &name).await.unwrap().unwrap();
        let frame_key = session.key.frame_key();
        let ledger = Segment::open(&bytes, &frame_key, name.as_bytes()).unwrap();
        let saved_in_segment: Vec<_> = (0..ledger.index.blocks.len())
            .flat_map(|i| ledger.block(i).unwrap())
            .map(|(_, record)| record)
            .filter(|record| matches!(record, Record::HarnessHeldResult(_)))
            .collect();
        assert_eq!(saved_in_segment, payloads);
        assert!(session
            .open_log_records()
            .await
            .unwrap()
            .iter()
            .all(|(_, record)| !matches!(record, Record::HarnessHeldResult(_))));
        session.close().await.unwrap();

        let mut session = Session::load(&backend, addr(), &triple(), &key)
            .await
            .unwrap();
        assert!(session.operations.harness_freeze.is_some());
        assert_saved_siblings(&session.operations, &a, &b);
        session
            .append(&[thawed("move", "abort")], true)
            .await
            .unwrap();
        session.seal(None, 2_000).await.unwrap();
        session.close().await.unwrap();

        let mut session = Session::load(&backend, addr(), &triple(), &key)
            .await
            .unwrap();
        assert!(session.operations.harness_freeze.is_none());
        assert_saved_siblings(&session.operations, &a, &b);
        session
            .append(
                &[
                    terminal("first", "a", CallOutcome::Completed),
                    Record::CancelRequest(CancelRequest {
                        run_id: "r".into(),
                        at: CancelPoint::Now,
                        reason: None,
                    }),
                ],
                true,
            )
            .await
            .unwrap();
        assert_eq!(open_batch(&session.operations).saved_held_result(0), None);
        assert_eq!(
            open_batch(&session.operations).saved_held_result(2),
            Some(b.as_ref())
        );
        session
            .append(&[terminal("first", "b", CallOutcome::Interrupted)], true)
            .await
            .unwrap();
        session.close().await.unwrap();

        let view = Session::view(&backend, addr(), &triple(), &key)
            .await
            .unwrap();
        let batch = open_batch(&view.operations);
        for position in [0, 2] {
            assert_eq!(batch.state(position), CallState::Terminated);
            assert_eq!(batch.saved_held_result(position), None);
        }
    });
}

#[test]
fn held_result_previous_schema_refuses_new_payloads_and_reads_the_unchanged_default() {
    block_on(async {
        let backend = MemoryBackend::default();
        let key = deployment(Cipher::None);
        let mut session = Session::create(&backend, addr(), triple(), &key, false)
            .await
            .unwrap();
        session.append(&single_hold(), true).await.unwrap();
        let (log, before) = session.open_log();
        let call_before = open_batch(&session.operations).calls[0].encode();
        assert_eq!(
            PreviousCall::decode(&call_before).unwrap().encode(),
            call_before
        );

        let saved = saved("first", "call", "key", "provider-event");
        let record = Record::HarnessHeldResult(saved.clone().into());
        assert_eq!(record.kind(), 113);
        assert_eq!(record.stream(), Stream::Ledger);
        assert_eq!(Record::decode(113, &record.encode_body()).unwrap(), record);
        assert!(!format!("{record:?}").contains("private payload"));
        assert!(serde_json::to_value(&record)
            .unwrap()
            .get("result")
            .is_none());
        session.append(&[record], true).await.unwrap();
        let bytes = backend
            .read_log(&addr(), &log, 0..session.open_log().1)
            .await
            .unwrap();
        let frame_key = session.key.frame_key();
        let bind = log_bind(&session.head().session_id, &log);
        let mut reader = LogReader::new(&bytes, &frame_key, &bind, 0, |body| {
            let checkpoint = Checkpoint::decode(body).map_err(|error| error.to_string())?;
            Ok(ChainBase {
                transcript: checkpoint.transcript_base,
                ledger: checkpoint.ledger_base,
            })
        });
        let previous_record = |kind, body: &[u8]| match kind {
            1..=10 | 64..=112 => Record::decode(kind, body),
            _ => Err(DecodeError::new(
                "Record",
                DecodeErrorKind::UnknownVariant(kind.into()),
            )),
        };
        let error = loop {
            match reader.next_batch_decoding(previous_record) {
                Ok(Some(_)) => {}
                Ok(None) => panic!("the older reader silently skipped the saved result"),
                Err(error) => break error,
            }
        };
        assert!(matches!(error, LogError::Undecodable {
            offset, error: DecodeError { kind: DecodeErrorKind::UnknownVariant(113), .. },
        } if offset == before));

        session
            .append(&[thawed("move", "abort")], true)
            .await
            .unwrap();
        let call = &open_batch(&session.operations).calls[0];
        assert_eq!(
            PreviousCall::decode(&call.encode()).unwrap_err(),
            DecodeError::new(
                "PreviousCall",
                DecodeErrorKind::MustUnderstand { field: 15 },
            )
        );
        assert_eq!(call.saved_held_result.as_deref(), Some(&saved));
        session.close().await.unwrap();
    });
}

#[test]
fn held_result_refuses_invalid_hot_transitions_and_identity() {
    let records = single_hold();
    let saved = saved("first", "call", "key", "event");
    let good = Record::HarnessHeldResult(saved.clone().into());
    let prefixes = [
        fold(&records[..4]),                             // Not frozen.
        fold(&[records[4].clone()]),                     // No run.
        fold(&[records[0].clone(), records[4].clone()]), // No batch.
        fold(&[records[0].clone(), records[1].clone(), records[4].clone()]), // Not sent.
        fold(&[
            records[0].clone(),
            records[1].clone(),
            records[2].clone(),
            records[4].clone(),
        ]), // Not held.
        fold(&[records.clone(), vec![end("r")]].concat()), // Finished.
        fold(
            &[
                records.clone(),
                vec![terminal("first", "call", CallOutcome::Interrupted)],
            ]
            .concat(),
        ),
        fold(&[records.clone(), vec![good.clone()]].concat()), // Already saved.
    ];
    for mut operations in prefixes {
        let before = operations.encode();
        assert!(matches!(
            operations.apply(&good),
            Err(FoldError::HarnessHeldResult(_))
        ));
        assert_eq!(operations.encode(), before);
    }

    let mismatches: [fn(&mut HarnessHeldResult); 6] = [
        |saved| saved.run_id = "other-run".into(),
        |saved| saved.batch_id = "other-batch".into(),
        |saved| {
            saved.tool_call_id = id("other-call");
            saved.result.tool_call_id = id("other-call");
        },
        |saved| saved.module = "other-provider".into(),
        |saved| saved.call_key = "other-key".into(),
        |saved| saved.result.tool_call_id = id("other-result"),
    ];
    for change in mismatches {
        let mut bad = saved.clone();
        change(&mut bad);
        let mut operations = fold(&records);
        assert!(matches!(
            operations.apply(&Record::HarnessHeldResult(bad.into())),
            Err(FoldError::HarnessHeldResult(_))
        ));
        assert_eq!(open_batch(&operations).saved_held_result(0), None);
    }
    let mut bad_inner = saved.clone();
    bad_inner.result.tool_call_id = id("other-result");
    assert!(matches!(
        Record::decode(113, &bad_inner.encode()),
        Err(DecodeError {
            at: "HarnessHeldResult.result",
            kind: DecodeErrorKind::BadValue(_),
        })
    ));

    let mut operations = fold(&[records.clone(), vec![good]].concat());
    let mut conflict = saved.clone();
    conflict.event_id = "different-event".into();
    for invalid in [
        Record::HarnessHeldResult(conflict.into()),
        held_call("first", "call", "different-key")[1].clone(),
        records[2].clone(), // A new dispatch cannot supersede a saved result.
        terminal("other-batch", "call", CallOutcome::Completed),
        end("r"),
        start("next-run"),
    ] {
        assert!(matches!(
            operations.apply(&invalid),
            Err(FoldError::HarnessHeldResult(_))
        ));
        assert_eq!(open_batch(&operations).saved_held_result(0), Some(&saved));
    }

    block_on(async {
        let backend = MemoryBackend::default();
        let key = deployment(Cipher::None);
        let mut session = Session::create(&backend, addr(), triple(), &key, false)
            .await
            .unwrap();
        session.append(&records, true).await.unwrap();
        let (log, len) = session.open_log();
        let bad = Record::HarnessHeldResult(
            HarnessHeldResult {
                module: "other-provider".into(),
                ..saved
            }
            .into(),
        );
        // Bypass append validation so the mismatched record is seen only on reopen.
        let bytes = session.encoder.batch(&[bad]).unwrap().bytes;
        backend
            .append_log(&addr(), &log, &bytes, len, session.version, true)
            .await
            .unwrap();
        drop(session);
        assert!(
            matches!(Session::view(&backend, addr(), &triple(), &key).await,
            Err(SessionError::Fold(error)) if error.contains("the saved result does not match the held reply"))
        );
        assert!(
            matches!(Session::load(&backend, addr(), &triple(), &key).await,
            Err(SessionError::Fold(error)) if error.contains("the saved result does not match the held reply"))
        );
    });
}

#[test]
fn held_result_checkpoint_refuses_mismatched_run_batch_payload_and_held_call() {
    let saved = saved("first", "call", "key", "event");
    let mut records = single_hold();
    records[1] = batch_start("first", &["call", "call"]);
    records.push(Record::HarnessHeldResult(saved.clone().into()));
    records.push(thawed("move", "abort"));
    let checkpoint = Checkpoint {
        covers_through: 7,
        next_seq: 8,
        conversation: Conversation::new(false),
        operational: fold(&records),
        transcript_base: None,
        ledger_base: Some(7),
        activity_ms: None,
        media: None,
    };
    let bytes = checkpoint.encode();
    let replayed = Checkpoint::decode(&bytes).unwrap();
    assert!(replayed.operational.harness_freeze.is_none());
    assert_eq!(
        open_batch(&replayed.operational).saved_held_result(0),
        Some(&saved)
    );
    assert_eq!(replayed.encode(), bytes);

    let mismatches: [fn(&mut crate::fold::operations::Run); 10] = [
        |run| run.run_id = "other-run".into(),
        |run| run.finished = Some(broca_protocol::caller::RunFinishReason::Completed),
        |run| run.open_batch.as_mut().unwrap().batch_id = "other-batch".into(),
        |run| run.open_batch.as_mut().unwrap().calls[0].id = id("other-call"),
        |run| run.open_batch.as_mut().unwrap().calls[0].terminal = Some(CallOutcome::Completed),
        |run| run.open_batch.as_mut().unwrap().calls[0].held_reply = None,
        |run| {
            run.open_batch.as_mut().unwrap().calls[0]
                .held_reply
                .as_mut()
                .unwrap()
                .call_key = "other-key".into()
        },
        |run| {
            run.open_batch.as_mut().unwrap().calls[0]
                .held_reply
                .as_mut()
                .unwrap()
                .module = "other-provider".into()
        },
        |run| {
            let calls = &mut run.open_batch.as_mut().unwrap().calls;
            calls[1].saved_held_result = calls[0].saved_held_result.clone();
        },
        |run| {
            let saved = run.open_batch.as_mut().unwrap().calls[0]
                .saved_held_result
                .as_mut()
                .unwrap();
            Arc::make_mut(saved).result.tool_call_id = id("other-result");
        },
    ];
    for (i, change) in mismatches.into_iter().enumerate() {
        let mut bad = checkpoint.clone();
        change(bad.operational.run.as_mut().unwrap());
        let error = Checkpoint::decode(&bad.encode()).unwrap_err();
        assert!(
            matches!(error.kind, DecodeErrorKind::BadValue(_)),
            "case {i}: {error}"
        );
        assert_eq!(
            error.at,
            if i == 9 {
                "HarnessHeldResult.result"
            } else {
                "Call.saved_held_result"
            },
            "case {i}"
        );
    }
}

#[test]
fn held_result_reused_key_and_event_do_not_carry_to_the_next_batch() {
    let first = saved("first", "call", "key", "same-event");
    let mut records = single_hold();
    records.extend([
        Record::HarnessHeldResult(first.clone().into()),
        terminal("first", "call", CallOutcome::Interrupted),
        Record::BatchEnd(BatchEnd {
            run_id: "r".into(),
            batch_id: "first".into(),
        }),
        batch_start("second", &["call"]),
    ]);
    records.extend(held_call("second", "call", "key"));
    let mut operations = fold(&records);
    assert_eq!(open_batch(&operations).state(0), CallState::ProviderHeld);
    assert_eq!(open_batch(&operations).saved_held_result(0), None);
    assert!(matches!(
        operations.apply(&Record::HarnessHeldResult(first.clone().into())),
        Err(FoldError::HarnessHeldResult(
            "the saved result names a different batch"
        ))
    ));
    let second = HarnessHeldResult {
        batch_id: "second".into(),
        ..first
    };
    operations
        .apply(&Record::HarnessHeldResult(second.clone().into()))
        .unwrap();
    assert_eq!(open_batch(&operations).saved_held_result(0), Some(&second));
}

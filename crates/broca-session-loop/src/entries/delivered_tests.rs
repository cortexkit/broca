use broca_protocol::content::{ContentBlock, Message, Role, ToolCall};
use broca_protocol::turn_end_stamp::PlanReply;
use broca_protocol::ToolCallId;
use broca_session_store::fold::operations::{PendingInput, Run};
use broca_session_store::record::{Assistant, Delivery, Input, StepStart};

use super::super::{with_facts, OpenCalls, Placing, Tags};
use super::*;

const RUN: &str = "r1";

fn words() -> Message {
    let text = "words".into();
    Message::new(Role::User, vec![ContentBlock::Text { text }])
}

fn copy(placement: Placement, accepted: u64, submission_id: Option<&str>) -> Record {
    Record::Input(Input {
        run_id: RUN.into(),
        placement,
        message: std::sync::Arc::new(words()),
        written_at_ms: Some(10),
        submission_id: submission_id.map(Into::into),
        notice: None,
        tags_v1: None,
        receipt_seq: Some(accepted),
        media: Vec::new(),
        pruned: Vec::new(),
    })
}

fn delivery(id: &str, call: Option<&str>) -> Record {
    Record::Delivery(Delivery {
        submission_id: id.into(),
        run_id: RUN.into(),
        mode: if call.is_some() {
            "tool_result"
        } else {
            "steer"
        }
        .into(),
        input: Vec::new(),
        tool_call_id: call.map(|call| ToolCallId(call.into())),
        appended_text: None,
        written_at_ms: None,
        tags_v1: None,
        input_listed: None,
        message: None,
    })
}

fn start() -> Record {
    Record::StepStart(StepStart {
        run_id: RUN.into(),
        step_id: 2,
        mid: None,
        started_at_ms: None,
        account_ref: None,
        steers: Vec::new(),
    })
}

/// A running run with a steer waiting for its next step for each of these seqs.
fn running(steers: &[u64]) -> Operations {
    let pending_steers = steers
        .iter()
        .map(|seq| PendingInput {
            changed_by: None,
            seq: Some(*seq),
            placement: Placement::Steer,
            messages: vec![words()],
            written_at_ms: None,
            tags_v1: None,
            submission_id: None,
            sender: None,
            request_identity_digest: None,
            media: Vec::new(),
            message_marks: None,
            named_speaker: None,
            send_id: None,
            kept_notice: None,
        })
        .collect();
    Operations {
        run: Some(Run {
            run_id: RUN.into(),
            finished: None,
            paused: None,
            seeded: false,
            completed_steps: 1,
            tool_call_count: 0,
            usage: Default::default(),
            retries_used: 0,
            last_finish_reason: None,
            natural_end: None,
            open_batch: None,
            unknown: Vec::new(),
            hard_stopped: None,
            pending_steers,
            cancel: None,
            budget: Default::default(),
            last_step_usage: None,
            provider_call_started: false,
            account_limit_pause: None,
            context_ceiling: None,
            output_cap: None,
            structured_downgraded: false,
            refrozen_render: None,
            refrozen_auth: None,
            refused_step: None,
            step_request: None,
            step_attempt: None,
            end_error: None,
            end_usage: None,
            step_mid: None,
            client_step: None,
            removals: Vec::new(),
            warms: Vec::new(),
            keep_warm: None,
            on_restart: None,
            start: None,
            stop_met: false,
            scope_given_up: false,
        }),
        ..Default::default()
    }
}

fn written(batch: Vec<Record>, operations: &Operations) -> Vec<Record> {
    let at = Placing {
        conversation: &Conversation::new(false),
        operations,
        calls: &OpenCalls::default(),
        first_seq: 20,
        prefix: "g",
        session: "synthetic-session",
        tags: Tags::default(),
        view: None,
        rich_ui: None,
        reply: &PlanReply::default(),
        runner: None,
    };
    with_facts(batch, &at).unwrap()
}

fn started(records: &[Record]) -> &StepStart {
    let mut starts = records.iter().filter_map(|record| match record {
        Record::StepStart(start) => Some(start),
        _ => None,
    });
    starts.next().unwrap()
}

fn recorded(records: &[Record]) -> &Option<DeliveredMessage> {
    let mut deliveries = records.iter().filter_map(|record| match record {
        Record::Delivery(delivery) => Some(&delivery.message),
        _ => None,
    });
    deliveries.next().unwrap()
}

/// The ids of the messages the batch placed, in order.
fn ids(records: &[Record]) -> Vec<String> {
    let facts = records.iter().filter_map(|record| match record {
        Record::EntryFacts(facts) => Some(facts.mid.clone()),
        _ => None,
    });
    facts.collect()
}

/// A step's start names, for each steer that waited, its first message, and for one it leaves
/// waiting, that it has none yet. A queued send's delivery names its own first message.
#[test]
fn a_step_records_which_message_each_send_became() {
    let batch = vec![
        delivery("sub-queued", None),
        copy(Placement::Steer, 5, None),
        copy(Placement::Steer, 5, None),
        copy(Placement::Steer, 6, None),
        copy(Placement::Delivered, 20, Some("sub-queued")),
        copy(Placement::Delivered, 20, Some("sub-queued")),
        start(),
    ];
    let operations = running(&[5, 6]);
    let records = written(batch, &operations);
    let ids = ids(&records);
    assert_eq!(ids.len(), 5);
    let place = |seq, mid: Option<&String>| SteerPlace {
        seq,
        mid: mid.cloned(),
    };
    assert_eq!(
        started(&records).steers,
        [place(5, Some(&ids[0])), place(6, Some(&ids[2]))]
    );
    let first = DeliveredMessage {
        mid: Some(ids[3].clone()),
        call_key: None,
    };
    assert_eq!(recorded(&records), &Some(first));

    // A step sent again after an account limit takes no waiting message.
    let again = written(vec![start()], &operations);
    assert_eq!(started(&again).steers, [place(5, None), place(6, None)]);
}

/// A delivery recorded without its message and a step start that lists no steer are the record
/// form an earlier build wrote. They keep that form in the stored bytes, which is what makes
/// their receipts name the run.
#[test]
fn an_old_record_form_keeps_no_message_in_its_stored_bytes() {
    let operations = running(&[5]);
    let batch = vec![
        delivery("sub-queued", None),
        copy(Placement::Delivered, 20, Some("sub-queued")),
        copy(Placement::Steer, 5, None),
        start(),
    ];
    let mut written_batch = written(batch, &operations);
    assert!(recorded(&written_batch).is_some());
    assert!(!started(&written_batch).steers.is_empty());

    for record in &mut written_batch {
        match record {
            Record::Delivery(delivery) => delivery.message = None,
            Record::StepStart(start) => start.steers.clear(),
            _ => {}
        }
    }
    let delivery_bytes = delivery("sub-queued", None).encode_body();
    for record in &written_batch {
        if !matches!(record, Record::Delivery(_) | Record::StepStart(_)) {
            continue;
        }
        let body = record.encode_body();
        let decoded = Record::decode(record.kind(), &body).unwrap();
        assert_eq!(decoded.encode_body(), body);
        if matches!(record, Record::Delivery(_)) {
            assert_eq!(body, delivery_bytes, "the old delivery's stored bytes");
        }
    }
    assert_eq!(recorded(&written_batch), &None);
    assert!(started(&written_batch).steers.is_empty());
}

/// A send that rode on a result whose message still waits for other results records no message id,
/// even when an earlier message of the batch already has one at `counts.placed`.
#[test]
fn a_ride_ahead_of_its_results_message_records_no_id() {
    let call = ToolCall {
        thought_signature: None,
        provider_state: None,
        tool_call_id: ToolCallId("call".into()),
        tool_name: "read".into(),
        input: serde_json::json!({}).into(),
    };
    let calls = Record::Assistant(Assistant {
        run_id: RUN.into(),
        step_id: 1,
        provider_message_id: broca_protocol::MessageId("m".into()),
        message: std::sync::Arc::new(Message::new(
            Role::Assistant,
            vec![ContentBlock::ToolCall(call)],
        )),
        usage: None,
        written_at_ms: Some(11),
        last_content_at_ms: None,
        tags_v1: None,
        budget_finalize: None,
        pruned: Vec::new(),
        fallback_reasoning: Vec::new(),
    });
    // An earlier placed message has facts and an id before the open tool turn, so `counts.placed`
    // names a real id that a wrong `stored` flag would record on the ride.
    let earlier = copy(Placement::Delivered, 20, Some("sub-earlier"));
    let batch = vec![earlier, calls, delivery("sub-ride", Some("call"))];
    let records = written(batch, &running(&[]));
    let earlier_mid = records
        .iter()
        .find_map(|record| match record {
            Record::EntryFacts(facts) if facts.ordinal == 1 => Some(&facts.mid),
            _ => None,
        })
        .expect("the earlier message has entry facts at ordinal 1");
    assert!(!earlier_mid.is_empty(), "the earlier message has an id");
    let waiting = DeliveredMessage {
        mid: None,
        call_key: None,
    };
    assert_eq!(recorded(&records), &Some(waiting));
}

/// A ride delivered when every tool answer is already durable rides in the closing batch on the
/// results message an earlier batch placed, and records that message's id and the call's key.
#[tokio::test]
async fn a_ride_in_a_later_batch_names_the_results_message_it_rode_on() {
    use std::collections::VecDeque;

    use broca_core::stub_plane::StubToolPlane;
    use broca_protocol::content::{AssistantMessage, FinishReason};
    use broca_protocol::provider::{NormalizedEvent, ProviderControl};
    use broca_protocol::request::CallOptions;
    use broca_protocol::{
        BindIdentity, MessageId, RunFinishReason, RunId, StepId, SubmissionRequest, Usage,
    };
    use broca_session_store::backend::{MemoryBackend, SessionAddr, SessionBackend as _};
    use broca_session_store::checkpoint::Checkpoint;
    use broca_session_store::codec::Message as _;
    use broca_session_store::head::SessionTriple;
    use broca_session_store::keys::{Cipher, DataKey, DeploymentKey};
    use broca_session_store::log::{self, ChainBase};
    use broca_session_store::record::{DeliveryOrdered, QueuedSend};
    use broca_session_store::session::Session;
    use tokio::sync::mpsc;

    use crate::parts::MemoryParts;
    use crate::run::Seams;
    use crate::writer::Writer;

    struct Scripted {
        steps: std::sync::Mutex<VecDeque<Vec<NormalizedEvent>>>,
    }

    #[async_trait::async_trait]
    impl broca_core::provider::Provider for Scripted {
        async fn step(
            &self,
            _step_id: StepId,
            _opts: &CallOptions,
        ) -> mpsc::Receiver<NormalizedEvent> {
            let step = self.steps.lock().unwrap().pop_front().unwrap_or_default();
            let (tx, rx) = mpsc::channel(8);
            for event in step {
                tx.try_send(event).unwrap();
            }
            rx
        }
    }

    fn step_with(message: Vec<ContentBlock>, finish_reason: FinishReason) -> Vec<NormalizedEvent> {
        vec![
            NormalizedEvent::Control(ProviderControl::AssistantMessage {
                message: AssistantMessage {
                    message_id: MessageId("m".into()),
                    content: message,
                },
            }),
            NormalizedEvent::Control(ProviderControl::Finished {
                usage: Usage::default(),
                finish_reason,
                retries_used: 0,
            }),
        ]
    }

    let backend = MemoryBackend::default();
    let addr = SessionAddr("0123456789abcdef".into());
    let triple = SessionTriple {
        project_root: "/synthetic".into(),
        harness: "ride-later-batch".into(),
        session: "s1".into(),
    };
    let deployment = DeploymentKey::new(1, &[7; 32]);
    let mut session = Session::create(
        &backend,
        addr.clone(),
        triple,
        &deployment.creating(Cipher::None),
        false,
    )
    .await
    .unwrap();

    // An ordered send that can only ride on a tool result waits in the queue until a tool
    // batch closes.
    let before = [
        Record::DeliveryOrdered(DeliveryOrdered {
            submission_id: "sub-ride".into(),
            order: serde_json::json!({"modes": ["tool_result"]}),
            sent_by: None,
        }),
        Record::QueuedSend(QueuedSend {
            submission_id: "sub-ride".into(),
            send_id: Some("ride-send".into()),
            input: vec![Message::new(
                Role::User,
                vec![ContentBlock::Text {
                    text: "Look at the last page first.".into(),
                }],
            )],
            setup: Vec::new(),
            ts_ms: None,
            written_at_ms: Some(10),
            request: Some(
                serde_json::json!({
                    "model": {"provider_module_id": "stub", "model_id": "m"},
                    "policy_allowed": [],
                    "tool_choice": {"type": "auto"},
                    "generation": {},
                    "stop_when": [],
                })
                .into(),
            ),
            receipt: None,
            delivery: None,
            message_marks: None,
            named_speaker: None,
            kept_notice: None,
            media: Vec::new(),
        }),
    ];
    session.append(&before, true).await.unwrap();

    let provider = Scripted {
        steps: std::sync::Mutex::new(VecDeque::from([
            step_with(
                vec![ContentBlock::ToolCall(ToolCall {
                    thought_signature: None,
                    provider_state: None,
                    tool_call_id: ToolCallId("call-1".into()),
                    tool_name: "read".into(),
                    input: serde_json::json!({}).into(),
                })],
                FinishReason::ToolCalls,
            ),
            step_with(
                vec![ContentBlock::Text {
                    text: "Done.".into(),
                }],
                FinishReason::Stop,
            ),
        ])),
    };
    let bind = BindIdentity::new("/synthetic", "ride-later-batch", "s1");
    let request: SubmissionRequest = serde_json::from_value(serde_json::json!({
        "model": {"provider_module_id": "stub", "model_id": "m"},
        "input": [{"role": "user", "content": [{"type": "text", "text": "read my notes"}]}],
        "tools": [
            {"name": "read", "description": "reads notes", "input_schema": {"type": "object"}},
        ],
    }))
    .unwrap();
    let mut request = broca_core::RunRequest::from_submission(
        request,
        RunId("run-1".into()),
        bind.clone(),
        broca_protocol::SubmissionId(String::new()),
    );
    request.policy_allowed = ["read".to_owned()].into();
    let control = broca_core::RunControl {
        cancel: Some(Default::default()),
        ..Default::default()
    };
    let now = || 1_800_000_000_000;
    let admission = crate::admit::admission(
        &mut request,
        &control,
        &provider,
        Writer::operations(&session),
        Some(now()),
    )
    .unwrap();
    let tools = StubToolPlane::new().with_canned_text("read", "page body");
    let seams = Seams {
        provider: &provider,
        tools: &tools,
        bind,
        out: None,
        ordered: None,
        steer_yields: None,
        cancel: Default::default(),
        stop: Default::default(),
        accepting_drain: None,
        held: None,
        approval: &broca_core::capability::AllowAll,
        hook_plane: None,
        now_ms: &now,
        session_address: None,
        compaction_plane: None,
        compaction_session: None,
        compaction_changes: false,
        keep_warm: None,
        account_reports: None,
        max_same_account_wait: Default::default(),
        auth_selection: None,
        step_progress: None,
        model_call_ready: None,
        shutdown_seal: None,
        pause_for_auth_at_start: None,
        account_continue: None,
    };
    let mut parts = MemoryParts::default();
    let finished = crate::run::run(&mut session, &mut parts, admission, &seams)
        .await
        .expect("the run finishes");
    assert_eq!(finished.reason, RunFinishReason::Completed);

    // Read the open log's batches as they were appended.
    let open = session
        .head()
        .open_log
        .as_ref()
        .expect("an open log")
        .clone();
    let bytes = session
        .backend()
        .read_log(
            &addr,
            &open.change,
            0..session
                .backend()
                .log_end(&addr, &open.change)
                .await
                .unwrap(),
        )
        .await
        .unwrap();
    let mut bind_bytes = session.head().session_id.0.to_vec();
    bind_bytes.extend_from_slice(&open.change.0);
    let chain_base = |body: &[u8]| {
        let checkpoint = Checkpoint::decode(body).map_err(|e| e.to_string())?;
        Ok(ChainBase {
            transcript: checkpoint.transcript_base,
            ledger: checkpoint.ledger_base,
        })
    };
    let read_log = log::read(
        &bytes,
        &DataKey::plain().frame_key(),
        &bind_bytes,
        open.synced_len,
        chain_base,
    )
    .unwrap();

    let mut by_seq = Vec::new();
    for (batch_idx, range) in read_log.batches.iter().enumerate() {
        for (seq, record) in &read_log.records[range.clone()] {
            by_seq.push((batch_idx, *seq, record));
        }
    }
    let deliveries: Vec<_> = by_seq
        .iter()
        .filter(
            |(_, _, record)| matches!(record, Record::Delivery(d) if d.submission_id == "sub-ride"),
        )
        .collect();
    assert_eq!(
        deliveries.len(),
        1,
        "the ride was delivered once: {by_seq:?}"
    );
    let (delivery_batch, delivery_seq, delivery_record) = deliveries[0];
    let Record::Delivery(delivery) = delivery_record else {
        unreachable!()
    };
    let message = delivery
        .message
        .as_ref()
        .expect("the ride's delivery recorded a message");
    let results_mid = message.mid.as_ref().expect("the ride named a message id");
    assert!(message.call_key.is_some(), "the ride named its call's key");

    // The row holding the tool result, as session.entries serves it, carries that same `mid`.
    let entries = session.entries(1, usize::MAX).await.unwrap();
    let result_rows: Vec<_> = entries
        .iter()
        .filter(|entry| {
            entry.message.role == Role::Tool
                && entry.message.content.iter().any(|block| {
                    matches!(block, ContentBlock::ToolResult(r) if r.tool_call_id.0 == "call-1")
                })
        })
        .collect();
    assert_eq!(result_rows.len(), 1, "one results row for the call");
    assert_eq!(
        result_rows[0].state.facts.as_ref().map(|f| f.mid.as_str()),
        Some(results_mid.as_str()),
        "the recorded id is the results row's mid"
    );

    // The results row's first entry facts were placed in an earlier batch than the delivery.
    let placements: Vec<_> = by_seq
        .iter()
        .filter(|(_, _, record)| {
            matches!(record, Record::EntryFacts(facts) if &facts.mid == results_mid && facts.ordinal == result_rows[0].ordinal)
        })
        .collect();
    assert!(
        placements.len() >= 2,
        "placed facts plus restated facts: {placements:?}"
    );
    let placement_batch = placements[0].0;
    assert!(
        placement_batch < *delivery_batch,
        "results placed in batch {placement_batch} (seq {}), delivery in batch {delivery_batch} (seq {delivery_seq})",
        placements[0].1
    );

    // The delivery's own later batch holds an `EntryFacts` for that same message restated with
    // the ride's notice, which is where `Delivering` reads the `mid` from.
    let restated_in_batch = by_seq
        .iter()
        .any(|(batch, _, record)| batch == delivery_batch && matches!(record, Record::EntryFacts(facts) if &facts.mid == results_mid && !facts.notices.is_empty()));
    assert!(
        restated_in_batch,
        "batch {delivery_batch} holds restated facts"
    );
}

use broca_protocol::content::{ContentBlock, Message, Role, ToolCall};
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
        reply_method: None,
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

/// A send that rode on a result whose message still waits for other results records no message id.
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
    let batch = vec![calls, delivery("sub-ride", Some("call"))];
    let records = written(batch, &running(&[]));
    let waiting = DeliveredMessage {
        mid: None,
        call_key: None,
    };
    assert_eq!(recorded(&records), &Some(waiting));
}

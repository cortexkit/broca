use super::{batch, fold, intent, outcome, start};
use crate::checkpoint::Checkpoint;
use crate::codec::{put_nested, put_one, skip_unknown, Fields, Message as _};
use crate::fold::conversation::Conversation;
use crate::fold::operations::{Call, CallState, OpenBatch, Operations};
use crate::record::{
    CallDisplayFact, CallOutcome, OutcomeDisplayFact, Record, TurnFacts, Unanswered,
};

fn reopen(operational: Operations) -> Operations {
    let checkpoint = Checkpoint {
        covers_through: 10,
        next_seq: 11,
        conversation: Conversation::new(false),
        operational,
        transcript_base: None,
        ledger_base: None,
        activity_ms: Some(200),
        media: None,
    };
    let bytes = checkpoint.encode();
    let reopened = Checkpoint::decode(&bytes).unwrap();
    assert_eq!(reopened.encode(), bytes);
    assert_eq!(reopened.activity_ms, Some(200));
    reopened.operational
}

fn open(ops: &Operations) -> &OpenBatch {
    ops.run.as_ref().unwrap().open_batch.as_ref().unwrap()
}

fn dispatch(routed: bool, key: Option<&str>) -> Record {
    let Record::ToolIntent(mut intent) = intent("repeat") else {
        unreachable!()
    };
    intent.call_key = key.map(str::to_owned);
    intent.schema_pin = Some(serde_json::json!({"pin": "from-intent"}).into());
    intent.tool_route = routed.then(|| serde_json::json!({"argument": "host"}).into());
    Record::ToolIntent(intent)
}

fn terminal(
    call_key: Option<&str>,
    unsent_key: Option<&str>,
    batch_id: &str,
    kind: CallOutcome,
) -> Record {
    let Record::ToolOutcome(mut outcome) = outcome("repeat", kind) else {
        unreachable!()
    };
    outcome.batch_id = batch_id.to_owned();
    outcome.call_key = call_key.map(str::to_owned);
    outcome.unsent_intent_key = unsent_key.map(str::to_owned);
    Record::ToolOutcome(outcome)
}

fn with_fact(
    record: Record,
    time: u64,
    name: &str,
    bytes: u64,
    unanswered: Option<Unanswered>,
) -> Record {
    let mut body = record.encode_body();
    put_nested(&mut body, 14, false, |body| {
        put_one(body, 1, false, &time);
        put_one(body, 2, false, &name.to_owned());
        put_one(body, 3, false, &bytes);
        if let Some(unanswered) = unanswered {
            put_one(body, 4, false, &unanswered);
        }
    });
    put_one(&mut body, 15, false, &(time + 10));
    let decoded = Record::decode(record.kind(), &body).unwrap();
    assert_eq!(decoded.encode_body(), body);
    decoded
}

fn assert_fact(call: &Call, time: u64, name: &str, bytes: u64, unanswered: Option<Unanswered>) {
    assert_eq!(
        call.display_fact,
        Some(OutcomeDisplayFact {
            finished_at_ms: Some(time),
            outcome: Some(name.into()),
            output_bytes: Some(bytes),
            unanswered,
        })
    );
}

#[test]
fn display_outcomes_place_a_repeat_before_its_dispatch_without_moving_legacy_terminal() {
    for routed in [false, true] {
        let mut ops = fold(&[
            start(),
            batch(&["repeat", "repeat"]),
            dispatch(routed, Some("sent")),
        ])
        .unwrap();
        let early_repeat = with_fact(
            terminal(Some("refused"), None, "b", CallOutcome::NotDispatched),
            205,
            "denied",
            0,
            Some(Unanswered::Denied),
        );
        ops.apply(&early_repeat).unwrap();
        let mut ops = reopen(ops);
        let batch = open(&ops);
        assert_eq!(batch.state(0), CallState::Terminated);
        assert_eq!(batch.state(1), CallState::NotSent);
        assert_eq!(batch.calls[0].terminal, Some(CallOutcome::NotDispatched));
        assert_eq!(batch.key(0), Some("sent"));
        assert_eq!(batch.key(1), (!routed).then_some("sent"));
        assert_eq!(batch.calls[0].display_fact, None);
        assert_eq!(batch.calls[1].outcome_call_key.as_deref(), Some("refused"));
        assert_fact(&batch.calls[1], 205, "denied", 0, Some(Unanswered::Denied));

        let sent = with_fact(
            terminal(None, None, "b", CallOutcome::Completed),
            210,
            "ok",
            31,
            None,
        );
        ops.apply(&sent).unwrap();
        let ops = reopen(ops);
        let batch = open(&ops);
        assert_eq!(batch.calls[1].terminal, Some(CallOutcome::Completed));
        assert_eq!(
            batch.calls[0].schema_pin.as_ref().unwrap().parse(),
            serde_json::json!({"pin": "from-intent"})
        );
        assert_eq!(batch.calls[1].schema_pin, None);
        assert_eq!(batch.calls[0].outcome_call_key, None);
        assert_eq!(batch.calls[1].outcome_call_key.as_deref(), Some("refused"));
        assert_fact(&batch.calls[0], 210, "ok", 31, None);
        assert_fact(&batch.calls[1], 205, "denied", 0, Some(Unanswered::Denied));
        assert_eq!(ops.activity_watermark_ms, Some(220));
    }
}

#[test]
fn display_outcomes_place_intentless_copies_in_order_and_never_spill_a_duplicate_key() {
    let mut ops = fold(&[start(), batch(&["repeat", "repeat"])]).unwrap();
    let first = with_fact(
        terminal(Some("one"), None, "b", CallOutcome::Completed),
        20,
        "future-status",
        0,
        None,
    );
    let duplicate = with_fact(
        terminal(Some("one"), None, "b", CallOutcome::Completed),
        21,
        "ok",
        999,
        None,
    );
    let second = with_fact(
        terminal(Some("two"), None, "b", CallOutcome::Completed),
        22,
        "ok",
        7,
        None,
    );
    ops.apply(&first).unwrap();
    ops.apply(&duplicate).unwrap();
    let mut ops = reopen(ops);
    assert_eq!(open(&ops).state(1), CallState::Terminated);
    assert_eq!(open(&ops).calls[1].display_fact, None);
    ops.apply(&second).unwrap();
    let ops = reopen(ops);
    let batch = open(&ops);
    assert_eq!(batch.calls[0].outcome_call_key.as_deref(), Some("one"));
    assert_eq!(batch.calls[1].outcome_call_key.as_deref(), Some("two"));
    assert_fact(&batch.calls[0], 20, "future-status", 0, None);
    assert_fact(&batch.calls[1], 22, "ok", 7, None);
}

#[test]
fn display_outcomes_distinguish_legacy_answered_from_misplaced_terminal_after_checkpoint() {
    let legacy = terminal(Some("earlier"), None, "b", CallOutcome::Completed);
    let wrong_batch = with_fact(
        terminal(Some("earlier"), None, "other-batch", CallOutcome::Completed),
        200,
        "ok",
        8,
        None,
    );
    let mut legacy_ops = reopen(fold(&[start(), batch(&["repeat", "repeat"]), legacy]).unwrap());
    let mut foreign_ops =
        reopen(fold(&[start(), batch(&["repeat", "repeat"]), wrong_batch]).unwrap());
    assert_eq!(open(&legacy_ops).calls[0].legacy_answered, None);
    assert_eq!(open(&foreign_ops).calls[0].legacy_answered, Some(false));
    for ops in [&legacy_ops, &foreign_ops] {
        assert_eq!(open(ops).state(0), CallState::Terminated);
        assert_eq!(open(ops).state(1), CallState::NotSent);
        assert_eq!(open(ops).key(0), Some("earlier"));
        assert_eq!(open(ops).calls[0].display_fact, None);
    }

    let next = with_fact(
        terminal(Some("next"), None, "b", CallOutcome::Completed),
        201,
        "ok",
        9,
        None,
    );
    for (ops, owner) in [(&mut legacy_ops, 1), (&mut foreign_ops, 0)] {
        ops.apply(&next).unwrap();
        let batch = open(ops);
        assert_eq!(batch.calls[owner].outcome_call_key.as_deref(), Some("next"));
        assert_eq!(batch.calls[1 - owner].display_fact, None);
        assert_fact(&batch.calls[owner], 201, "ok", 9, None);
    }
}

#[test]
fn display_outcomes_checkpoint_through_legacy_closure_between_new_facts() {
    let initial = fold(&[
        start(),
        batch(&["repeat", "repeat", "repeat"]),
        dispatch(false, Some("sent")),
    ])
    .unwrap();
    let mut writer = reopen(initial);
    writer
        .apply(&with_fact(
            terminal(Some("early-repeat"), None, "b", CallOutcome::NotDispatched),
            30,
            "denied",
            0,
            Some(Unanswered::Denied),
        ))
        .unwrap();

    // The next reader closes the dispatch without a display fact. Its scheduling terminal marks
    // the first repeat, but that repeat still owns the writer's earlier fact.
    let mut reader = reopen(writer);
    reader
        .apply(&terminal(None, None, "b", CallOutcome::Completed))
        .unwrap();
    assert_eq!(open(&reader).calls[0].legacy_answered, Some(true));
    assert_eq!(open(&reader).calls[1].legacy_answered, Some(false));
    assert_eq!(reader.activity_watermark_ms, Some(40));

    let mut writer = reopen(reader);
    writer
        .apply(&with_fact(
            terminal(Some("later-repeat"), None, "b", CallOutcome::Completed),
            31,
            "ok",
            2,
            None,
        ))
        .unwrap();
    let ops = reopen(writer);
    let batch = open(&ops);
    assert_eq!(batch.calls[0].display_fact, None);
    assert_eq!(
        batch.calls[1].outcome_call_key.as_deref(),
        Some("early-repeat")
    );
    assert_eq!(
        batch.calls[2].outcome_call_key.as_deref(),
        Some("later-repeat")
    );
    assert_fact(&batch.calls[1], 30, "denied", 0, Some(Unanswered::Denied));
    assert_fact(&batch.calls[2], 31, "ok", 2, None);
    assert_eq!(ops.activity_watermark_ms, Some(41));
}

#[test]
fn display_outcomes_require_an_exact_unsent_key_or_a_recorded_dispatch() {
    let planned = batch(&["repeat", "repeat"]);
    let keyed = dispatch(true, Some("sent"));
    let wrong_key = with_fact(
        terminal(None, Some("other"), "b", CallOutcome::Interrupted),
        30,
        "interrupted",
        0,
        None,
    );
    let empty_batch_keyed = with_fact(
        terminal(None, Some("sent"), "", CallOutcome::Interrupted),
        31,
        "interrupted",
        0,
        None,
    );
    let explicit = with_fact(
        terminal(None, Some("sent"), "b", CallOutcome::Interrupted),
        33,
        "interrupted",
        2,
        Some(Unanswered::Interrupted),
    );
    let keyless = with_fact(
        terminal(None, None, "", CallOutcome::Unknown),
        32,
        "interrupted",
        0,
        None,
    );
    let missing_dispatch = fold(&[start(), planned.clone(), keyless.clone()]).unwrap();
    assert_eq!(open(&missing_dispatch).calls[0].display_fact, None);
    assert_eq!(missing_dispatch.activity_watermark_ms, Some(42));

    let old_intent = fold(&[start(), planned.clone(), dispatch(false, None), keyless]).unwrap();
    let batch = open(&old_intent);
    assert_eq!(batch.key(0), None);
    assert_eq!(batch.calls[0].outcome_call_key, None);
    assert_fact(&batch.calls[0], 32, "interrupted", 0, None);

    let mut ops = fold(&[start(), planned, keyed, wrong_key, empty_batch_keyed]).unwrap();
    assert!(open(&ops)
        .calls
        .iter()
        .all(|call| call.display_fact.is_none()));
    ops.apply(&explicit).unwrap();
    let mut ops = reopen(ops);
    ops.apply(&with_fact(
        terminal(None, Some("sent"), "b", CallOutcome::Interrupted),
        29,
        "cancelled",
        999,
        None,
    ))
    .unwrap();
    assert_eq!(ops.activity_watermark_ms, Some(43));
    assert_eq!(open(&ops).calls[1].display_fact, None);
    assert_fact(
        &open(&ops).calls[0],
        33,
        "interrupted",
        2,
        Some(Unanswered::Interrupted),
    );
}

#[test]
fn display_outcomes_decode_optional_checkpoint_and_closed_fields_without_filling_holes() {
    let ops = fold(&[start(), batch(&["repeat"])]).unwrap();
    let old_call = &open(&ops).calls[0];
    let mut call_body = old_call.encode();
    put_nested(&mut call_body, 11, false, |body| {
        put_one(body, 3, false, &0_u64);
        put_one(body, 4, false, &Unanswered::NotExecuted);
    });
    put_one(&mut call_body, 12, false, &String::from("recorded"));
    let pin: broca_protocol::json::Json = serde_json::json!({"pin": "checkpoint"}).into();
    put_one(&mut call_body, 13, false, &pin);
    put_one(&mut call_body, 14, false, &false);
    for field in Fields::new(&call_body, "legacy Call") {
        let field = field.unwrap();
        if field.number > 10 {
            skip_unknown(field, "legacy Call").unwrap();
        }
    }
    let call = Call::decode(&call_body).unwrap();
    assert_eq!(call.encode(), call_body);
    assert_eq!(
        call.display_fact,
        Some(OutcomeDisplayFact {
            finished_at_ms: None,
            outcome: None,
            output_bytes: Some(0),
            unanswered: Some(Unanswered::NotExecuted),
        })
    );
    assert_eq!(call.outcome_call_key.as_deref(), Some("recorded"));
    assert_eq!(call.schema_pin, Some(pin));
    assert_eq!(call.legacy_answered, Some(false));
    assert_eq!(call.terminal, None);

    let mut operations = ops.encode();
    put_one(&mut operations, 36, false, &1234_u64);
    let saved = Operations::decode(&operations).unwrap();
    assert_eq!(saved.encode(), operations);
    assert_eq!(reopen(saved).activity_watermark_ms, Some(1234));

    let mut body = Vec::new();
    put_one(&mut body, 1, false, &1_u64);
    put_nested(&mut body, 2, false, |body| {
        put_one(body, 1, false, &String::from("repeat"));
        put_one(body, 2, false, &String::from("recorded"));
        put_one(body, 8, false, &Unanswered::Cancelled);
        put_nested(body, 10, false, |body| {
            put_one(body, 2, false, &String::from("unknown-to-this-build"));
            put_one(body, 3, false, &0_u64);
        });
    });
    let turn = TurnFacts::decode(&body).unwrap();
    assert_eq!(turn.encode(), body);
    let call = &turn.calls[0];
    assert_eq!(call.finished_at_ms, None);
    assert_eq!(call.unanswered, Some(Unanswered::Cancelled));
    assert_eq!(
        call.display_fact.as_deref(),
        Some(&CallDisplayFact {
            finished_at_ms: None,
            outcome: Some("unknown-to-this-build".into()),
            output_bytes: Some(0),
        })
    );
    assert!(serde_json::to_value(call)
        .unwrap()
        .get("display_fact")
        .is_none());
}

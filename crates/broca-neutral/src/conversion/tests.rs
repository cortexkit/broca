//! What a page holds is what comes back, and what can't come back is refused by name.

mod beside_the_message;
mod generated;
mod joined_sends;
mod left_out;
mod own_rows;
mod package;
mod received;
mod reply_model;
mod samples;
mod sessions;
mod signed;

use broca_protocol::content::{MediaKind, ToolOutput};
use broca_protocol::json::Json;
use broca_session_store::record::Unanswered;
use cortexkit_role_compaction::part::{
    Approval, Attachment, AttachmentItem, Delivered, FileMedia, OutputFormat, RideForm, Seal,
    ToolStatus,
};
use cortexkit_role_compaction::read::{HostFrame, HostPart, NoticeOrigin};
use cortexkit_role_compaction::tokens::{ReasoningTokens, TokenCount};
use cortexkit_role_compaction::view::AppliedView;
use serde_json::json;

use super::*;
use crate::{convert, Medium, Options, Results, Unstored};

fn row(ordinal: u64, base: u64, role: Role, parts: Vec<Part>) -> NeutralMessage {
    NeutralMessage {
        entry: Entry::new(ordinal, format!("m{ordinal}-x"), role, 500 + ordinal, parts),
        left_out: BTreeSet::new(),
        tag_base: Some(base),
        facts: Map::new(),
        results: Vec::new(),
        results_inline: false,
        result_forms: Vec::new(),
        media: Vec::new(),
        signatures: Vec::new(),
        listed: true,
    }
}

/// A reader without the files' bytes gets the entries and facts of `messages`, which are what
/// `rows` give with them.
fn assert_reads_closed(rows: &[Row], messages: &[NeutralMessage]) {
    let closed: Vec<_> = rows
        .iter()
        .map(|row| ClosedRow {
            message: &row.message,
            facts: &row.facts,
            turn: row.turn.as_deref(),
        })
        .collect();
    let read = read_closed(&closed).unwrap();
    assert_eq!(read.len(), messages.len());
    for (read, message) in read.into_iter().zip(messages) {
        assert_eq!(read.entry, message.entry);
        assert_eq!(read.left_out, message.left_out);
        assert_eq!(
            (read.facts, read.listed),
            (message.facts.clone(), message.listed)
        );
    }
}

/// The rows of a page whose results stay where the source has them, numbered as the source.
fn encode_page(messages: Vec<NeutralMessage>) -> Result<Vec<Row>, ConvertError> {
    let options = Options {
        first: messages[0].entry.ordinal,
        tag_before: 0,
        results: Results::Inline,
        signatures: Signatures::Drop,
        unstored: Unstored::Refuse,
    };
    convert(messages, options).map(|page| page.rows)
}

fn normalize(message: NeutralMessage) -> Result<NeutralMessage, ConvertError> {
    crate::normalize(message, &Signatures::Drop)
}

fn text(id: &str, words: &str) -> Part {
    let text = words.into();
    Part::new(id, PartBody::Text { text })
}

fn running(id: &str) -> ToolPart {
    ToolPart::new(id, "catalog", json!({"item": 7}), ToolStatus::Running)
}

fn answered(id: &str, status: ToolStatus, output: &str) -> ToolPart {
    ToolPart::new(id, "catalog", json!({"item": 7}), status)
        .with_output(output)
        .with_output_bytes(output.len() as u64)
}

fn done(id: &str, output: &str) -> ToolPart {
    answered(id, ToolStatus::Completed, output)
}

fn call(id: &str, tool: ToolPart) -> Part {
    Part::new(id, PartBody::Tool(tool))
}

fn place(call: u64, call_id: &str, index: usize) -> ResultPlace {
    ResultPlace {
        call,
        call_id: call_id.into(),
        index,
    }
}

/// One item for the call `id`, as both fact lists have it.
fn item(id: &str, more: Value) -> Value {
    let mut item = json!({"tool_call_id": id});
    let more = more.as_object().unwrap().clone();
    item.as_object_mut().unwrap().extend(more);
    item
}

fn set(message: &mut NeutralMessage, facts: Value) {
    message.facts.extend(facts.as_object().unwrap().clone());
}

/// Encode, decode and compare. The stored rows, for a test that looks at their form.
fn round_trip(messages: Vec<NeutralMessage>) -> Vec<Row> {
    let expected: Vec<_> = messages
        .iter()
        .map(|message| normalize(message.clone()).unwrap())
        .collect();
    for message in &expected {
        assert_eq!(&normalize(message.clone()).unwrap(), message);
    }
    let rows = encode_page(messages).unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(decode_page(&rows).unwrap(), expected);
    rows
}

fn refusal(messages: Vec<NeutralMessage>) -> String {
    match encode_page(messages).map(drop) {
        Err(ConvertError::Unsupported { reason, .. }) => reason,
        other => panic!("expected a refusal by name, got {other:?}"),
    }
}

fn marks(row: &Row) -> Value {
    let stored = row.facts.imported_display.as_deref();
    stored.map_or(Value::Null, Json::parse)
}

fn kinds(row: &Row) -> Vec<&'static str> {
    let blocks = row.message.content.iter();
    blocks
        .map(|block| match block {
            ContentBlock::Text { .. } => "text",
            ContentBlock::Reasoning { .. } => "reasoning",
            ContentBlock::RedactedReasoning { .. } => "redacted",
            ContentBlock::ToolCall(_) => "call",
            ContentBlock::ToolResult(_) => "result",
            ContentBlock::Media(_) => "media",
            _ => "other",
        })
        .collect()
}

/// A reply with everything a harness records beside one.
fn full_reply() -> NeutralMessage {
    let reasoning = PartBody::Reasoning {
        text: Some("look it up".into()),
        text_bytes: Some(10),
    };
    let parts = vec![
        Part::new("0", reasoning).with_seal(Seal::Signed),
        text("1", "Here it is.").with_tag(5),
        call("2", done("lookup-1", "7")).with_tag(6),
        call("3", running("lookup-2")).with_tag(8),
    ];
    let mut reply = row(1, 4, Role::Assistant, parts);
    reply.results_inline = true;
    reply.entry = reply
        .entry
        .with_generated_under(AppliedView::new(3, "a".repeat(64)));
    set(
        &mut reply,
        json!({
            "written_at": 501, "created_at": 400, "completed_at": 499,
            "run": {"run_id": "run-1", "episode": "1", "final": true},
            "runner_entry": {"code": "host_stored_no_reply"},
            "host_parts": [{"part": "0", "host_code": "server_fallback"}],
            "part_orders": [{"part": "0", "order": 0}, {"part": "1", "order": 2},
                {"part": "2", "order": 3}, {"part": "3", "order": 9}],
            "model_fallback": {"requested": "one", "answered": "two"},
            "delivered_as": {"mode": "steer"},
            "reply_method": "say",
            "turn_end_word": null,
            "notices": [
                {"part": 2, "call_key": "k-1", "call_carrier": "elsewhere", "send_id": "s-1",
                 "sender": "example-module", "text": "a reminder", "delivered_as": "tool_result"},
                {"part": 2, "call_key": "k-1", "call_carrier": "elsewhere", "send_id": "s-2",
                 "sender": "example-module", "text": "a note", "delivered_as": "turn_system",
                 "speaks_for": {"agent_id": "example-agent", "name": "Example"}}],
            "tool_calls": [
                item("lookup-1", json!({"call_key": "k-1", "call_carrier": "elsewhere",
                    "indeterminate": false, "dispatched_to": "example-tools"})),
                item("lookup-2", json!({"call_key": "k-2", "indeterminate": true}))],
            "tool_times": [
                item("lookup-1", json!({"call_key": "k-1", "call_carrier": "elsewhere",
                    "name": "search", "started_at": 420, "finished_at": 430})),
                item("lookup-2", json!({"call_key": "k-2", "started_at": 431}))],
        }),
    );
    let PartBody::Tool(tool) = &mut reply.entry.parts[2].body else {
        unreachable!()
    };
    tool.set_delivered(vec![
        Delivered::new("example-module", "a reminder"),
        Delivered::new("example-module", "a note"),
    ]);
    reply
}

/// Every member of `imported_display` matters: without it another message comes back.
#[test]
fn a_reply_keeps_every_fact_and_no_stored_member_is_idle() {
    let rows = round_trip(vec![full_reply()]);
    let stored = marks(&rows[0]);
    let members: Vec<_> = stored.as_object().unwrap().keys().cloned().collect();
    assert_eq!(
        members,
        [
            "completed_at",
            "host_parts",
            "model_fallback",
            "notice_modes",
            "part_numbers",
            "part_orders",
            "run",
            "runner_entry",
            "tools"
        ]
    );
    assert_eq!(
        kinds(&rows[0]),
        ["reasoning", "text", "call", "result", "call"]
    );
    assert_eq!(stored["part_numbers"], json!([null, 5, 6, null, 8]));
    assert_eq!(rows[0].facts.notices[0].part, 3, "the result's block");
    let whole = decode_page(&rows).unwrap();
    for member in members {
        let mut less = stored.clone();
        less.as_object_mut().unwrap().remove(&member);
        let mut facts = EntryFacts::clone(&rows[0].facts);
        facts.imported_display = Some(Box::new(Json::from_value(&less)));
        let changed = Row {
            message: rows[0].message.clone(),
            facts: Arc::new(facts),
            turn: rows[0].turn.clone(),
            media: Vec::new(),
        };
        assert_ne!(decode_page(&[changed]).unwrap(), whole, "{member}");
    }
}

#[test]
fn a_result_right_after_its_call_is_not_one_of_a_later_message() {
    let parts = |first: &str| {
        vec![
            call("a", done("a", first)).with_tag(1),
            text("t", "and").with_tag(2),
            call("b", done("b", "two")).with_tag(3),
        ]
    };
    let mut inline = row(1, 0, Role::Assistant, parts("one"));
    inline.results_inline = true;
    let later = row(2, 3, Role::Assistant, {
        let mut parts = parts("three");
        for part in &mut parts {
            part.tag = part.tag.map(|tag| tag + 3);
        }
        parts
    });
    let mut results = row(3, 6, Role::User, Vec::new());
    results.results = vec![place(2, "b", 0), place(2, "a", 1)];
    let rows = round_trip(vec![inline.clone(), later.clone(), results.clone()]);
    assert_eq!(
        kinds(&rows[0]),
        ["call", "result", "text", "call", "result"]
    );
    assert_eq!(kinds(&rows[1]), ["call", "text", "call"]);
    let read = decode_page(&rows).unwrap();
    assert!(read[0].results_inline && !read[1].results_inline);
    // The same calls and results with the wrong claim about where the results stand.
    let mut wrong = later.clone();
    wrong.results_inline = true;
    assert_eq!(
        refusal(vec![inline.clone(), wrong, results]),
        "a call has two results"
    );
    let mut wrong = inline;
    wrong.results_inline = false;
    assert_eq!(
        refusal(vec![wrong]),
        "a call's result is in no message of this page"
    );
}

#[test]
fn two_calls_of_one_message_can_have_the_same_id() {
    let mut reply = row(
        1,
        0,
        Role::Assistant,
        vec![
            call("0", done("same", "one")).with_tag(1),
            call("1", running("same")).with_tag(2),
            call("2", done("same", "three")).with_tag(3),
        ],
    );
    reply.results_inline = true;
    let calls = ["k-1", "k-2", "k-3"];
    let calls = calls.map(|key| item("same", json!({"call_key": key})));
    set(
        &mut reply,
        json!({"tool_calls": calls, "tool_times": [
            item("same", json!({"call_key": "k-1", "started_at": 1})),
            item("same", json!({"call_key": "k-2", "unanswered": "cancelled"})),
            item("same", json!({"call_key": "k-3", "started_at": 3}))]}),
    );
    let rows = round_trip(vec![reply.clone()]);
    assert_eq!(
        kinds(&rows[0]),
        ["call", "result", "call", "call", "result"]
    );
    // A result in a later message couldn't say which of them it answers.
    for part in &mut reply.entry.parts {
        part.body = PartBody::Tool(running("same"));
    }
    reply.results_inline = false;
    assert!(refusal(vec![reply]).contains("repeats"));
}

#[test]
fn a_call_without_a_result_keeps_what_the_harness_knew() {
    let names = ["denied", "cut", "sent", "quiet", "bare"];
    let parts = names.iter().zip(1..);
    let parts = parts.map(|(id, tag)| call(id, running(id)).with_tag(tag));
    let mut reply = row(1, 0, Role::Assistant, parts.collect());
    let calls: Vec<_> = names[..3]
        .iter()
        .map(|id| {
            item(
                id,
                json!({"call_key": format!("k-{id}"), "indeterminate": *id == "sent"}),
            )
        })
        .collect();
    set(
        &mut reply,
        json!({"tool_calls": calls, "tool_times": [
            item("quiet", json!({"unanswered": "cancelled"})),
            item("cut", json!({"unanswered": "not_executed", "reason": "arguments_incomplete"})),
            item("denied", json!({"unanswered": "denied"})),
        ]}),
    );
    let mut rows = round_trip(vec![reply.clone()]);
    let turn = rows[0].turn.clone().unwrap();
    let stored: Vec<_> = turn
        .calls
        .iter()
        .map(|call| (call.call_key.as_str(), call.unanswered.unwrap()))
        .collect();
    assert_eq!(
        stored,
        [
            ("k-denied", Unanswered::Denied),
            ("k-cut", Unanswered::NotExecuted),
            ("k-sent", Unanswered::Interrupted),
            ("closed/1/3", Unanswered::Cancelled),
            ("closed/1/4", Unanswered::Interrupted),
        ]
    );
    assert_eq!(
        marks(&rows[0]),
        json!({"tools": [{"part": 1, "unanswered": "arguments_incomplete"},
            {"part": 2, "indeterminate": true}]})
    );
    // Reads show no key that the harness didn't give, and no reason it didn't record.
    let read = decode_page(&rows).unwrap().remove(0);
    // None of them reads as a call that still runs, whatever ended it.
    for part in &read.entry.parts {
        let PartBody::Tool(tool) = &part.body else {
            panic!("the reply has only calls");
        };
        assert_eq!((&tool.status, &tool.output), (&ToolStatus::Error, &None));
    }
    assert_eq!(read.facts["tool_times"][4], json!({"tool_call_id": "bare"}));
    // The same call in another place would get another key, so this one is nobody's.
    let mut moved = TurnFacts::clone(&turn);
    moved.calls[4].call_key = "closed/2/4".into();
    rows[0].turn = Some(Arc::new(moved));
    let read = decode_page(&rows).unwrap().remove(0);
    assert_eq!(read.facts["tool_times"][4]["call_key"], "closed/2/4");

    let calls = reply.facts["tool_calls"].as_array_mut().unwrap();
    calls[0]["indeterminate"] = json!(true);
    assert!(refusal(vec![reply.clone()]).contains("tool_calls.indeterminate"));
    reply.facts["tool_calls"][0] = item("denied", json!({"call_key": "closed/9/9"}));
    assert!(refusal(vec![reply]).contains("reserved"));
}

/// OpenCode and Pi record calls without a key, and a chat with parts of two runners still has to
/// say which of them recorded each call.
#[test]
fn a_call_without_a_key_names_the_runner_that_recorded_it() {
    let mut reply = row(
        1,
        0,
        Role::Assistant,
        vec![call("a", done("a", "x")).with_tag(1)],
    );
    reply.results_inline = true;
    set(
        &mut reply,
        json!({"tool_calls": [item("a", json!({"call_carrier": "example-runner"}))]}),
    );
    let rows = round_trip(vec![reply]);
    let turn = rows[0].turn.as_ref().unwrap();
    assert_eq!(turn.calls[0].carrier.as_deref(), Some("example-runner"));
    assert!(crate::is_minted(&turn.calls[0].call_key));
}

#[test]
fn a_refused_call_keeps_its_reason_beside_the_text_the_model_got() {
    let mut reply = row(
        1,
        0,
        Role::Assistant,
        vec![
            call("a", answered("a", ToolStatus::Error, "not allowed")).with_tag(1),
            call("b", answered("b", ToolStatus::Denied, "no")).with_tag(2),
            call("c", answered("c", ToolStatus::Error, "gone")).with_tag(3),
        ],
    );
    reply.results_inline = true;
    set(
        &mut reply,
        json!({"tool_times": [item("a", json!({"unanswered": "denied"})), item("b", json!({})),
            item("c", json!({"unanswered": "interrupted"}))]}),
    );
    let rows = round_trip(vec![reply]);
    let calls = &rows[0].turn.as_ref().unwrap().calls;
    let reasons: Vec<_> = calls.iter().map(|call| call.unanswered).collect();
    assert_eq!(
        reasons,
        [
            Some(Unanswered::Denied),
            None,
            Some(Unanswered::Interrupted)
        ]
    );
}

#[test]
fn a_message_can_hold_a_persons_words_beside_earlier_results() {
    let reply = row(
        1,
        0,
        Role::Assistant,
        vec![
            call("a", done("a", "one")).with_tag(1),
            call("b", done("b", "two")).with_tag(2),
        ],
    );
    let words = vec![
        text("0", "first").with_tag(3),
        text("3", "last").with_tag(4),
    ];
    let mut mixed = row(2, 2, Role::User, words);
    mixed.results = vec![place(1, "b", 1), place(1, "a", 2)];
    let rows = round_trip(vec![reply.clone(), mixed.clone()]);
    assert_eq!(rows[1].message.role, StoredRole::User);
    assert_eq!(kinds(&rows[1]), ["text", "result", "result", "text"]);
    assert_eq!(rows[1].facts.imported_display, None);
    mixed.results.swap(0, 1);
    assert!(refusal(vec![reply, mixed]).contains("positions"));
}

#[test]
fn part_numbers_are_stored_only_where_counting_gives_others() {
    let tagged = |tags: &[Option<u64>]| {
        let mut parts: Vec<_> = (0..tags.len())
            .map(|at| text(&at.to_string(), "words"))
            .collect();
        for (part, tag) in parts.iter_mut().zip(tags) {
            part.tag = *tag;
        }
        row(1, 10, Role::User, parts)
    };
    let stored = |message| marks(&round_trip(vec![message])[0]);
    assert_eq!(stored(tagged(&[Some(11), Some(12)])), Value::Null);
    // One off is a gap that has to be kept.
    assert_eq!(
        stored(tagged(&[Some(12), Some(13)])),
        json!({"part_numbers": [12, 13]})
    );
    let mut omitted = tagged(&[Some(11), None, Some(12)]);
    omitted.entry.parts[1].omitted = true;
    assert_eq!(
        stored(omitted),
        json!({"omitted": [1], "part_numbers": [11, null, 12]})
    );
    let mut unknown = tagged(&[None, None]);
    unknown.entry.numbers_unknown = true;
    assert_eq!(stored(unknown.clone()), json!({"numbers_unknown": true}));
    unknown.entry.parts[0].tag = Some(11);
    assert!(refusal(vec![unknown]).contains("unknown part numbers"));
    assert!(refusal(vec![tagged(&[Some(10), Some(11)])]).contains("above"));
    assert!(refusal(vec![tagged(&[Some(12), Some(11)])]).contains("part_numbers"));

    // A reply that was only a part number is empty once it is cleaned.
    let mut empty = tagged(&[Some(11), Some(12)]);
    empty.entry.parts[0] = text("0", "").with_tag(11);
    assert_eq!(stored(empty.clone()), json!({"part_numbers": [null, 12]}));
    let read = decode_page(&encode_page(vec![empty]).unwrap()).unwrap();
    assert_eq!(read[0].entry.parts[0].tag, None);

    // The provider's own calls take no number, but the storage library counts them.
    let search = done("s", "found").with_provider_executed(true);
    let mut reply = row(
        1,
        0,
        Role::Assistant,
        vec![call("s", search), text("1", "words").with_tag(1)],
    );
    reply.results_inline = true;
    let rows = round_trip(vec![reply]);
    assert_eq!(
        marks(&rows[0]),
        json!({"part_numbers": [null, null, 1], "tools": [{"part": 0, "provider_executed": true}]})
    );
    assert_eq!(tag_through(&rows[0].message, &rows[0].facts).unwrap(), 1);
}

#[test]
fn a_message_a_restart_left_behind_stays_unlisted_and_without_facts() {
    let mut parts = vec![text("0", "half a"), call("a", running("a"))];
    for part in &mut parts {
        part.omitted = true;
    }
    let mut left = row(1, 7, Role::Assistant, parts);
    left.listed = false;
    let mut resume = row(2, 7, Role::User, vec![text("text", "go on")]);
    resume.entry.parts[0].omitted = true;
    resume.listed = false;
    resume.entry = resume
        .entry
        .with_notice(NoticeOrigin::new("example-module").with_keep(true));
    resume.entry.host_parts = vec![HostPart::new("text").with_host_code("continued_after_restart")];
    resume.entry.speaks_for = serde_json::from_value(json!({"agent_id": "example-agent"})).unwrap();
    let rows = round_trip(vec![left.clone(), resume]);
    assert_eq!(
        marks(&rows[0]),
        json!({"listed": false, "omitted": [0, 1], "part_numbers": [null, null]})
    );
    let call = &rows[0].turn.as_ref().unwrap().calls[0];
    assert_eq!(call.unanswered, Some(Unanswered::Interrupted));
    set(&mut left, json!({"sender": "example-module"}));
    assert!(refusal_of(left).contains("unlisted"));
}

fn refusal_of(message: NeutralMessage) -> String {
    match normalize(message) {
        Err(ConvertError::Unsupported { reason, .. }) => reason,
        other => panic!("expected a refusal by name, got {other:?}"),
    }
}

/// What a person sent in the middle of a turn was once stored as the system's words.
#[test]
fn only_a_system_message_with_a_persons_framed_words_becomes_theirs() {
    let words = "<sent>please stop</sent>";
    let frame =
        |part: Value| json!({"part": part, "code": "mid_turn", "head_bytes": 6, "tail_bytes": 7});
    let mut framed = row(
        1,
        5,
        Role::System,
        vec![text("0", words), text("1", "rule")],
    );
    framed.entry.host_frame = Some(HostFrame::new("0", "mid_turn", 6, 7));
    set(
        &mut framed,
        json!({"host_frame": frame(json!(0)), "sender": "example-module", "host_parts": [
            {"part": "0#host_frame:head", "host_code": "mid_turn"},
            {"part": "0#host_frame:tail", "host_code": "mid_turn"}]}),
    );
    let plain = row(2, 5, Role::System, vec![text("0", words)]);
    let after = row(3, 5, Role::User, vec![text("0", "next").with_tag(6)]);
    let rows = round_trip(vec![framed.clone(), plain, after]);
    let read = decode_page(&rows).unwrap();
    let roles: Vec<_> = read.iter().map(|message| &message.entry.role).collect();
    assert_eq!(roles, [&Role::User, &Role::System, &Role::User]);
    assert_eq!(rows[1].message.role, StoredRole::System);
    let tags = |message: &NeutralMessage| message.entry.parts.iter().map(|p| p.tag).collect();
    let tags: Vec<Vec<_>> = read.iter().map(tags).collect();
    assert_eq!(tags, [vec![None, None], vec![None], vec![Some(6)]]);
    assert_eq!(
        marks(&rows[0]),
        json!({"host_frames": [frame(json!(0))], "part_numbers": [null, null]})
    );
    let frames = read[0].entry.host_frames.as_ref().unwrap();
    assert_eq!(frames[0].part, "0");
    assert_eq!(read[0].facts["host_frames"], json!([frame(json!(0))]));
    assert_eq!(read[0].facts["host_parts"], framed.facts["host_parts"]);

    // The entry has the frame only for a provider that reads it. The stored form is the same.
    framed.entry.host_frame = None;
    assert_eq!(normalize(framed.clone()).unwrap(), read[0]);
    framed.entry.host_frames = Some(vec![HostFrame::new("1", "mid_turn", 0, 0)]);
    assert!(refusal_of(framed).contains("entry.host_frames"));
}

#[test]
fn what_follows_from_the_message_is_compared_and_not_stored() {
    let reply = || {
        let mut reply = row(
            1,
            0,
            Role::Assistant,
            vec![call("a", done("a", "four")).with_tag(1)],
        );
        reply.results_inline = true;
        reply
    };
    for (name, right, wrong) in [
        ("output_bytes", json!(4), json!(5)),
        ("outcome", json!("ok"), json!("error")),
    ] {
        let mut message = reply();
        set(
            &mut message,
            json!({"tool_times": [item("a", json!({name: right}))]}),
        );
        assert_eq!(marks(&round_trip(vec![message.clone()])[0]), Value::Null);
        message.facts["tool_times"][0][name] = wrong;
        assert!(refusal_of(message).contains(name));
    }
    // The carrier of a notice is that of the call it rode on.
    let mut message = full_reply();
    message.facts["notices"][1]["call_carrier"] = json!("somewhere");
    assert!(refusal(vec![message]).contains("notices"));
    let mut message = full_reply();
    message.facts["notices"][1]["text"] = json!("another note");
    assert!(refusal(vec![message]).contains("delivered"));
}

/// The harness's own time counts, and the runner's where the harness has none.
#[test]
fn a_sealed_message_has_one_written_time() {
    for (entry, read, kept) in [
        (501, Some(501), 501),
        (501, Some(740), 501),
        (501, None, 501),
        (0, Some(740), 740),
    ] {
        let mut message = row(1, 0, Role::User, vec![text("0", "words").with_tag(1)]);
        message.entry.written_at = entry;
        if let Some(read) = read {
            set(&mut message, json!({"written_at": read}));
        }
        let rows = round_trip(vec![message]);
        let message = decode_page(&rows).unwrap().remove(0);
        assert_eq!(message.entry.written_at, kept);
        assert_eq!(message.facts["written_at"], kept);
    }
}

#[test]
fn normalizing_takes_off_only_what_no_reader_misses() {
    let mut reply = full_reply();
    let plain = normalize(reply.clone()).unwrap();
    reply.entry.reasoning_tokens = Some(ReasoningTokens::new(4, false));
    for part in &mut reply.entry.parts {
        part.tokens = None;
        if let PartBody::Tool(tool) = &mut part.body {
            for ride in tool.delivered_mut() {
                *ride = ride
                    .clone()
                    .with_send_id(r#"["example-module","s-1"]"#)
                    .with_template("remind")
                    .with_forms(vec![RideForm::ToolResult])
                    .with_tokens(TokenCount::new(3));
            }
        }
    }
    // One list without its items for a call, the other in another order.
    reply.facts["tool_times"].as_array_mut().unwrap().reverse();
    assert_eq!(normalize(reply).unwrap(), plain);
}

/// Orders name a block by its position. Pi and Claude Code name a call's part by the call.
#[test]
fn orders_find_the_calls_that_a_harness_names_by_their_ids() {
    let orders = |keys: &[&str]| {
        let orders = keys.iter().zip([3, 5, 8, 9]);
        let orders = orders.map(|(part, order)| json!({"part": part, "order": order}));
        orders.collect::<Vec<_>>()
    };
    let reply = |keys: &[&str]| {
        let parts = vec![
            text("0", "one").with_tag(1),
            call("toolu", running("toolu")).with_tag(2),
            text("3", "two").with_tag(3),
        ];
        let mut reply = row(1, 0, Role::Assistant, parts);
        set(&mut reply, json!({"part_orders": orders(keys)}));
        reply
    };
    let read = |message| decode_page(&round_trip(vec![message])).unwrap().remove(0);
    let served = read(reply(&["0", "2", "3"]));
    assert_eq!(served.facts["part_orders"], json!(orders(&["0", "1", "2"])));
    // Block 1 or 2 is a text stored empty, and nothing says which of them is the call.
    assert!(refusal_of(reply(&["0", "1", "2", "3"])).contains("part_orders"));
    assert!(refusal_of(reply(&["0", "3", "2"])).contains("part_orders"));

    // OpenCode names every part by its position, so the empty text is the one without a part.
    let mut plain = reply(&["0", "1", "2", "3"]);
    plain.entry.parts[1].id = "2".into();
    let served = read(plain);
    assert_eq!(
        served.facts["part_orders"],
        json!([{"part": "0", "order": 3}, {"part": "1", "order": 8}, {"part": "2", "order": 9}])
    );
}

#[test]
fn files_keep_their_names_and_an_svg_is_a_document() {
    let svg = b"<svg xmlns='http://www.w3.org/2000/svg'/>".to_vec();
    let file = |name: &str| {
        let mut file = FileMedia::inline("image/svg+xml", None);
        file.name = Some(name.into());
        file
    };
    let medium = |part: &str, attachment: Option<&str>| Medium {
        part: part.into(),
        attachment: attachment.map(str::to_owned),
        mime: "image/svg+xml".into(),
        bytes: svg.clone().into(),
    };
    let long = "é".repeat(600);
    let parts = vec![
        Part::new("file:0", PartBody::File(file("plan.svg"))),
        Part::new("file:1", PartBody::File(file(&long))),
        Part::new("file:2", PartBody::File(file(""))),
    ];
    let mut message = row(1, 0, Role::User, parts);
    for part in ["file:0", "file:1", "file:2"] {
        message.media.push(medium(part, None));
    }
    let rows = round_trip(vec![message]);
    assert_eq!(
        marks(&rows[0]),
        json!({"file_names": [{"part": 0, "name": "plan.svg"}, {"part": 1, "name": "é".repeat(512)}]})
    );
    let ContentBlock::Media(stored) = &rows[0].message.content[0] else {
        panic!("a file is a media block");
    };
    assert_eq!(stored.kind, MediaKind::Document);
    assert_eq!(stored.mime, "image/svg+xml");

    let attached = |tool: ToolPart| {
        let mut file = file("");
        file.name = None;
        let tool = tool.with_attachments(vec![Attachment::new("9", AttachmentItem::File(file))]);
        let mut reply = row(1, 0, Role::Assistant, vec![call("a", tool).with_tag(1)]);
        reply.media.push(medium("a", Some("9")));
        reply.results_inline = true;
        reply
    };
    let json = done("a", r#"{"n":1}"#).with_output_format(OutputFormat::Json);
    let rows = round_trip(vec![attached(json)]);
    assert_eq!(
        marks(&rows[0]),
        json!({"tools": [{"part": 1, "output_format": "json"}]})
    );
    round_trip(vec![attached(answered("a", ToolStatus::Error, ""))]);
    let denied = attached(answered("a", ToolStatus::Denied, "no"));
    assert!(refusal(vec![denied]).contains("denied result with files"));
    let cut = attached(running("a"));
    assert!(refusal(vec![cut]).contains("no result"));
}

#[test]
fn reasoning_without_words_and_odd_json_come_back() {
    let reasoning = |text: Option<&str>, text_bytes| {
        let text = text.map(Into::into);
        PartBody::Reasoning { text, text_bytes }
    };
    let parts = vec![
        Part::new("0", reasoning(None, Some(0))).with_seal(Seal::Encrypted),
        Part::new("1", reasoning(None, None)).with_seal(Seal::Signed),
    ];
    let rows = round_trip(vec![row(1, 0, Role::Assistant, parts)]);
    assert_eq!(kinds(&rows[0]), ["reasoning", "redacted"]);
    let lost = Part::new("0", reasoning(None, Some(4)));
    assert!(refusal(vec![row(1, 0, Role::Assistant, vec![lost])]).contains("reasoning"));

    for (output, status, is_json_block) in [
        (r#"{"a":1}"#, ToolStatus::Completed, true),
        (r#"{ "a": 1 }"#, ToolStatus::Completed, false),
        ("not json", ToolStatus::Completed, false),
        (r#"{"a":1}"#, ToolStatus::Error, false),
        (r#"{"a":1}"#, ToolStatus::Denied, false),
    ] {
        let tool = answered("a", status, output).with_output_format(OutputFormat::Json);
        let mut reply = row(1, 0, Role::Assistant, vec![call("a", tool).with_tag(1)]);
        reply.results_inline = true;
        let rows = round_trip(vec![reply]);
        let ContentBlock::ToolResult(result) = &rows[0].message.content[1] else {
            panic!("the result stands after its call");
        };
        let is_json = matches!(result.output, ToolOutput::Json { .. });
        assert_eq!(is_json, is_json_block, "{output}");
    }
}

#[test]
fn what_has_no_stored_form_is_refused_by_name() {
    let reply = |tool: ToolPart| {
        let mut reply = row(1, 0, Role::Assistant, vec![call("a", tool).with_tag(1)]);
        reply.results_inline = true;
        reply
    };
    let with = |facts: Value| {
        let mut reply = reply(done("a", "x"));
        set(&mut reply, facts);
        reply
    };
    for (message, reason) in [
        (
            reply(done("a", "x").with_approval(Approval::new(true))),
            "approval",
        ),
        (
            reply(done("a", "x").with_delivered(vec![Delivered::new("m", "ride")])),
            "delivered",
        ),
        (with(json!({"part_digests": []})), "part_digests"),
        (
            with(json!({"tool_times": [item("a", json!({"later": 1}))]})),
            "tool_times",
        ),
        (
            with(json!({"tool_times": [item("a", json!({"unanswered": "gone"}))]})),
            "unanswered",
        ),
        (
            with(json!({"tool_calls": [item("b", json!({}))]})),
            "tool_calls",
        ),
        (
            with(json!({"delivered_as": {"mode": "tool_result", "call_key": "k"}})),
            "call_key",
        ),
        (
            with(json!({"run": {"run_id": "r", "episode": "1", "final": true, "extra": 1}})),
            "run",
        ),
    ] {
        let refused = refusal(vec![message]);
        assert!(refused.contains(reason), "{reason}: {refused}");
    }
    // The call that a delivered send names is looked up in the page.
    let mut caller = with(json!({"tool_calls": [item("a", json!({"call_key": "k"}))]}));
    caller.results_inline = true;
    let mut sent = row(2, 1, Role::User, vec![text("0", "words").with_tag(2)]);
    set(
        &mut sent,
        json!({"delivered_as": {"mode": "tool_result", "call_key": "k"}}),
    );
    let rows = round_trip(vec![caller, sent]);
    assert_eq!(rows[1].facts.delivery_tool_call_id.as_deref(), Some("a"));
}

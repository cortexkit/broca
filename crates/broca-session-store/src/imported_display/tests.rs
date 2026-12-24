use broca_protocol::content::{MediaKind, MediaRef, Message, ToolCall, ToolOutput, ToolResult};
use broca_protocol::ids::ToolCallId;
use serde_json::json;

use super::*;
use crate::record::CallFacts;

fn text(text: &str) -> ContentBlock {
    ContentBlock::Text { text: text.into() }
}

fn call(id: &str) -> ContentBlock {
    ContentBlock::ToolCall(ToolCall {
        tool_call_id: ToolCallId(id.into()),
        tool_name: "catalog".into(),
        input: Json::from_value(&json!({})),
        thought_signature: None,
        provider_state: None,
    })
}

fn result(id: &str) -> ContentBlock {
    ContentBlock::ToolResult(ToolResult {
        tool_call_id: ToolCallId(id.into()),
        output: ToolOutput::Text { text: "7".into() },
        is_error: false,
        cut: None,
        provider_error_code: None,
        refused: false,
    })
}

/// Reasoning, text, a call with its result, and three calls without one.
fn reply() -> Message {
    let reasoning = ContentBlock::Reasoning {
        text: "look it up".into(),
        signature: None,
    };
    let blocks = vec![
        reasoning,
        text("One moment."),
        call("answered"),
        result("answered"),
        call("cut"),
        call("lost"),
        call("bare"),
    ];
    Message::new(Role::Assistant, blocks)
}

/// The facts of [`reply`]'s calls: the last one has none.
fn turn() -> TurnFacts {
    let call = |id: &str, unanswered| CallFacts {
        tool_call_id: ToolCallId(id.into()),
        call_key: format!("key-{id}"),
        schema_pin: None,
        carrier: None,
        dispatched_to: None,
        dispatched_at_ms: None,
        finished_at_ms: None,
        unanswered,
        tool_route: None,
        display_fact: None,
    };
    TurnFacts {
        ordinal: 2,
        calls: vec![
            call("answered", None),
            call("cut", Some(Unanswered::NotExecuted)),
            call("lost", Some(Unanswered::Interrupted)),
        ],
    }
}

fn notice() -> RideNotice {
    RideNotice {
        part: 0,
        send_id: "send-1".into(),
        sender: "example-module".into(),
        call_key: "key-answered".into(),
        text: "a reminder".into(),
        speaks_for: None,
        named_speaker: None,
    }
}

fn file(mime: &str) -> ContentBlock {
    ContentBlock::Media(MediaRef {
        kind: MediaKind::Document,
        mime: mime.into(),
        byte_size: 3,
        sha256: "0".repeat(64),
        width: None,
        height: None,
    })
}

/// A person's words in the host's frame, an empty text, and a note.
fn prompt() -> Message {
    let blocks = vec![text("<é>words</é>"), text(""), text("note")];
    Message::new(Role::User, blocks)
}

fn on_reply(value: Value) -> Checked<Json> {
    check(
        &value.to_string(),
        &reply(),
        Some(&turn()),
        &[notice(), notice()],
    )
}

fn on_prompt(value: Value) -> Checked<Json> {
    check(&value.to_string(), &prompt(), None, &[])
}

/// Two files with a text between them.
fn on_files(value: Value) -> Checked<Json> {
    let blocks = vec![file("application/pdf"), text("and"), file("image/svg+xml")];
    check(
        &value.to_string(),
        &Message::new(Role::User, blocks),
        None,
        &[],
    )
}

fn refusal(
    member: Member,
    field: Option<&'static str>,
    block: Option<usize>,
    problem: Problem,
) -> ImportedDisplayError {
    ImportedDisplayError {
        member: Some(member),
        field,
        block,
        problem,
    }
}

#[test]
fn each_member_is_accepted_and_comes_back_as_written() {
    let mut accepted = HashSet::new();
    for value in [
        json!({"completed_at": 0}),
        json!({"completed_at": u64::MAX}),
        json!({"part_keys": ["0", "1", "2", "3", "4", "5", "6"]}),
        json!({"run": {"run_id": "run-1", "episode": "1", "final": false}}),
        json!({"runner_entry": {"code": "host_stored_no_reply"}}),
        json!({"listed": false}),
        json!({"live_id": format!("!~{}", "a".repeat(126))}),
        json!({"omitted": [4, 0, 3]}),
        json!({"left_out": [0]}),
        json!({"left_out": [0], "omitted": [4], "part_numbers": [null, 8, 9, null, null, 10, 11]}),
        json!({"part_numbers": [null, 8, 11, null, null, 12, u64::MAX]}),
        json!({"part_numbers": [null, 8, null, null, null, null, 9], "omitted": [2]}),
        json!({"numbers_unknown": true}),
        json!({"numbers_unknown": true, "part_numbers": [null, null, null, null, null, null, null]}),
        json!({"host_parts": [{"part": "0", "host_code": "server_fallback"}, {"part": "1"}]}),
        json!({"part_orders": [
            {"part": "0", "order": 0}, {"part": "1", "order": 1}, {"part": "2", "order": 7},
            {"part": "4", "order": 8}, {"part": "5", "order": 20}, {"part": "6", "order": 21},
        ]}),
        json!({"model_fallback": {"requested": "acme/one", "answered": "acme/two"}}),
        json!({"notice_modes": [null, "turn_system_cleared"]}),
        json!({"model_fallback": {"requested": "one", "answered": "two", "by": "client",
            "category": "a-b_1", "cause": "round"}}),
        json!({"tools": [
            {"part": 2, "name": "lookup", "provider_executed": true},
            {"part": 3, "output_format": "json"},
            {"part": 5, "indeterminate": true, "unanswered": "gone_quiet"},
            {"part": 4, "unanswered": "arguments_incomplete"},
        ]}),
    ] {
        let stored = on_reply(value.clone()).unwrap_or_else(|error| panic!("{value}: {error}"));
        assert_eq!(stored.parse(), value);
        let again = check(
            stored.text(),
            &reply(),
            Some(&turn()),
            &[notice(), notice()],
        )
        .unwrap();
        assert_eq!(again, stored, "the stored text passes the same check");
        accepted.extend(value.as_object().unwrap().keys().cloned());
    }
    let framed = json!({"host_frames": [
        {"part": 0, "code": "mid_turn", "head_bytes": 4, "tail_bytes": 5},
        {"part": 2, "code": "mid_turn", "head_bytes": 0, "tail_bytes": 4},
    ]});
    assert_eq!(on_prompt(framed.clone()).unwrap().parse(), framed);
    accepted.insert("host_frames".into());
    let joined = json!({"joined_sends": [
        {"part": 0, "start": 4, "end": 9, "sender": "one", "notice": true},
        {"part": 2, "start": 0, "end": 4, "sender": "two"},
    ]});
    assert_eq!(on_prompt(joined.clone()).unwrap().parse(), joined);
    accepted.insert("joined_sends".into());
    let names = json!({"file_names": [{"part": 0, "name": "é".repeat(511) + "ab"}, {"part": 2, "name": "b"}]});
    assert_eq!(on_files(names.clone()).unwrap().parse(), names);
    accepted.insert("file_names".into());
    for member in Member::ALL {
        assert!(accepted.contains(member.as_str()), "{member:?} has no case");
    }
}

#[test]
fn each_member_refuses_what_it_does_not_take() {
    use Member::*;
    use Problem::*;
    let mut refused = HashSet::new();
    for (value, member, field, block, problem) in [
        (json!({"live_id": ""}), LiveId, None, None, BadValue),
        (json!({"live_id": "live 1"}), LiveId, None, None, BadValue),
        (json!({"live_id": "livé"}), LiveId, None, None, BadValue),
        (json!({"live_id": 1}), LiveId, None, None, BadValue),
        (
            json!({"live_id": "a".repeat(129)}),
            LiveId,
            None,
            None,
            BadValue,
        ),
        (
            json!({"completed_at": -1}),
            CompletedAt,
            None,
            None,
            BadValue,
        ),
        (
            json!({"completed_at": 1.0}),
            CompletedAt,
            None,
            None,
            BadValue,
        ),
        (
            json!({"completed_at": null}),
            CompletedAt,
            None,
            None,
            BadValue,
        ),
        (
            json!({"part_keys": ["0"]}),
            PartKeys,
            None,
            None,
            WrongLength,
        ),
        (
            json!({"part_keys": ["0", "1", "2", "3", "4", "5", "06"]}),
            PartKeys,
            None,
            Some(6),
            BadValue,
        ),
        (
            json!({"part_keys": ["0", "1", "2", "3", "4", 5, "6"]}),
            PartKeys,
            None,
            Some(5),
            BadValue,
        ),
        (json!({"run": "run-1"}), Run, None, None, BadValue),
        (
            json!({"run": {"run_id": "run-1", "episode": "1"}}),
            Run,
            Some("final"),
            None,
            MissingMember,
        ),
        (
            json!({"run": {"run_id": 1, "episode": "1", "final": true}}),
            Run,
            Some("run_id"),
            None,
            BadValue,
        ),
        (
            json!({"run": {"run_id": "run-1", "episode": null, "final": true}}),
            Run,
            Some("episode"),
            None,
            BadValue,
        ),
        (
            json!({"runner_entry": {}}),
            RunnerEntry,
            Some("code"),
            None,
            MissingMember,
        ),
        (
            json!({"runner_entry": {"code": ""}}),
            RunnerEntry,
            Some("code"),
            None,
            BadValue,
        ),
        (
            json!({"runner_entry": {"code": "Not A Code"}}),
            RunnerEntry,
            Some("code"),
            None,
            BadValue,
        ),
        (
            json!({"runner_entry": {"code": "a".repeat(65)}}),
            RunnerEntry,
            Some("code"),
            None,
            BadValue,
        ),
        (json!({"listed": true}), Listed, None, None, BadValue),
        (json!({"omitted": []}), Omitted, None, None, Empty),
        (json!({"omitted": [7]}), Omitted, None, Some(7), NoSuchBlock),
        (json!({"omitted": [1, 1]}), Omitted, None, Some(1), Repeated),
        (json!({"omitted": ["1"]}), Omitted, None, None, BadValue),
        (
            json!({"omitted": [1u64 << 32]}),
            Omitted,
            None,
            None,
            BadValue,
        ),
        (json!({"left_out": [1]}), LeftOut, None, Some(1), WrongBlock),
        (
            json!({"joined_sends": []}),
            JoinedSends,
            None,
            None,
            WrongRole,
        ),
        (
            json!({"part_numbers": [null, 1]}),
            PartNumbers,
            None,
            None,
            WrongLength,
        ),
        (
            json!({"part_numbers": [null, 0, null, null, null, null, null]}),
            PartNumbers,
            None,
            Some(1),
            BadValue,
        ),
        (
            json!({"part_numbers": [null, "1", null, null, null, null, null]}),
            PartNumbers,
            None,
            Some(1),
            BadValue,
        ),
        (
            json!({"part_numbers": [null, 5, 5, null, null, null, null]}),
            PartNumbers,
            None,
            Some(2),
            NotAscending,
        ),
        (
            json!({"part_numbers": [null, 5, 4, null, null, null, null]}),
            PartNumbers,
            None,
            Some(2),
            NotAscending,
        ),
        (
            json!({"part_numbers": [1, null, null, null, null, null, null]}),
            PartNumbers,
            None,
            Some(0),
            WrongBlock,
        ),
        (
            json!({"part_numbers": [null, null, 1, 2, null, null, null]}),
            PartNumbers,
            None,
            Some(3),
            WrongBlock,
        ),
        (
            json!({"part_numbers": [null, 1, null, null, null, null, null], "omitted": [1]}),
            PartNumbers,
            None,
            Some(1),
            Contradiction,
        ),
        (
            json!({"part_numbers": [null, 1, null, null, null, null, null], "numbers_unknown": true}),
            PartNumbers,
            None,
            Some(1),
            Contradiction,
        ),
        (
            json!({"numbers_unknown": false}),
            NumbersUnknown,
            None,
            None,
            BadValue,
        ),
        (json!({"host_parts": []}), HostParts, None, None, Empty),
        (
            json!({"host_parts": [{"host_code": "note"}]}),
            HostParts,
            Some("part"),
            None,
            MissingMember,
        ),
        (
            json!({"host_parts": [{"part": 1}]}),
            HostParts,
            Some("part"),
            None,
            BadValue,
        ),
        (
            json!({"host_parts": [{"part": "+1"}]}),
            HostParts,
            Some("part"),
            None,
            BadValue,
        ),
        (
            json!({"host_parts": [{"part": "9"}]}),
            HostParts,
            None,
            Some(9),
            NoSuchBlock,
        ),
        (
            json!({"host_parts": [{"part": "3"}]}),
            HostParts,
            None,
            Some(3),
            WrongBlock,
        ),
        (
            json!({"host_parts": [{"part": "1"}, {"part": "1"}]}),
            HostParts,
            None,
            Some(1),
            Repeated,
        ),
        (
            json!({"host_parts": [{"part": "1"}, {"part": "0"}]}),
            HostParts,
            None,
            Some(0),
            NotAscending,
        ),
        (
            json!({"host_parts": [{"part": "1", "host_code": "a b"}]}),
            HostParts,
            Some("host_code"),
            Some(1),
            BadValue,
        ),
        (
            json!({"host_frames": [{"part": 0, "code": "mid_turn", "head_bytes": 0, "tail_bytes": 0}]}),
            HostFrames,
            None,
            Some(0),
            WrongBlock,
        ),
        (json!({"part_orders": []}), PartOrders, None, None, Empty),
        (
            json!({"part_orders": [{"part": "1", "order": 0}]}),
            PartOrders,
            None,
            Some(1),
            WrongBlock,
        ),
        (
            json!({"part_orders": [{"part": "0", "order": 0}]}),
            PartOrders,
            None,
            None,
            WrongLength,
        ),
        (
            json!({"part_orders": [{"part": "0", "order": 3}, {"part": "1", "order": 3}]}),
            PartOrders,
            None,
            Some(1),
            Repeated,
        ),
        (
            json!({"part_orders": [{"part": "0", "order": 3}, {"part": "1", "order": 2}]}),
            PartOrders,
            None,
            Some(1),
            NotAscending,
        ),
        (
            json!({"part_orders": [{"part": "0", "order": 0}, {"part": "1", "order": 1},
            {"part": "2", "order": 2}, {"part": "3", "order": 3}]}),
            PartOrders,
            None,
            Some(3),
            WrongBlock,
        ),
        (
            json!({"part_orders": [{"part": "0"}]}),
            PartOrders,
            Some("order"),
            Some(0),
            MissingMember,
        ),
        (
            json!({"model_fallback": {"requested": "one"}}),
            ModelFallback,
            Some("answered"),
            None,
            MissingMember,
        ),
        (
            json!({"model_fallback": {"requested": "", "answered": "two"}}),
            ModelFallback,
            Some("requested"),
            None,
            BadValue,
        ),
        (
            json!({"model_fallback": {"requested": "one", "answered": "one"}}),
            ModelFallback,
            None,
            None,
            Contradiction,
        ),
        (
            json!({"model_fallback": {"requested": "one", "answered": "two", "by": "client"}}),
            ModelFallback,
            None,
            None,
            Contradiction,
        ),
        (
            json!({"model_fallback": {"requested": "one", "answered": "two", "category": "x"}}),
            ModelFallback,
            None,
            None,
            Contradiction,
        ),
        (
            json!({"model_fallback": {"requested": "one", "answered": "two", "by": "someone", "cause": "round"}}),
            ModelFallback,
            Some("by"),
            None,
            BadValue,
        ),
        (json!({"notice_modes": []}), NoticeModes, None, None, Empty),
        (
            json!({"notice_modes": [null, null]}),
            NoticeModes,
            None,
            None,
            Empty,
        ),
        (
            json!({"notice_modes": ["turn_system"]}),
            NoticeModes,
            None,
            None,
            WrongLength,
        ),
        (
            json!({"notice_modes": [null, "tool_result"]}),
            NoticeModes,
            None,
            None,
            BadValue,
        ),
        (
            json!({"notice_modes": [null, "Turn System"]}),
            NoticeModes,
            None,
            None,
            BadValue,
        ),
        (
            json!({"notice_modes": [1, null]}),
            NoticeModes,
            None,
            None,
            BadValue,
        ),
        (
            json!({"file_names": [{"part": 1, "name": "a"}]}),
            FileNames,
            None,
            Some(1),
            WrongBlock,
        ),
        (json!({"tools": []}), Tools, None, None, Empty),
        (
            json!({"tools": [{"part": 2}]}),
            Tools,
            None,
            Some(2),
            MissingMember,
        ),
        (
            json!({"tools": [{"part": 0, "name": "lookup"}]}),
            Tools,
            None,
            Some(0),
            WrongBlock,
        ),
        (
            json!({"tools": [{"part": 7, "name": "lookup"}]}),
            Tools,
            None,
            Some(7),
            NoSuchBlock,
        ),
        (
            json!({"tools": [{"part": "2", "name": "lookup"}]}),
            Tools,
            Some("part"),
            None,
            BadValue,
        ),
        (
            json!({"tools": [{"part": 2, "name": "a"}, {"part": 2, "name": "b"}]}),
            Tools,
            None,
            Some(2),
            Repeated,
        ),
        (
            json!({"tools": [{"part": 2, "name": ""}]}),
            Tools,
            Some("name"),
            Some(2),
            BadValue,
        ),
        (
            json!({"tools": [{"part": 2, "provider_executed": false}]}),
            Tools,
            Some("provider_executed"),
            Some(2),
            BadValue,
        ),
        (
            json!({"tools": [{"part": 2, "output_format": "text"}]}),
            Tools,
            Some("output_format"),
            Some(2),
            WrongBlock,
        ),
        (
            json!({"tools": [{"part": 3, "name": "lookup"}]}),
            Tools,
            Some("name"),
            Some(3),
            WrongBlock,
        ),
        (
            json!({"tools": [{"part": 3, "output_format": "yaml"}]}),
            Tools,
            Some("output_format"),
            Some(3),
            BadValue,
        ),
        (
            json!({"tools": [{"part": 5, "indeterminate": false}]}),
            Tools,
            Some("indeterminate"),
            Some(5),
            BadValue,
        ),
        (
            json!({"tools": [{"part": 4, "indeterminate": true}]}),
            Tools,
            Some("indeterminate"),
            Some(4),
            Contradiction,
        ),
        (
            json!({"tools": [{"part": 2, "unanswered": "arguments_incomplete"}]}),
            Tools,
            Some("unanswered"),
            Some(2),
            Contradiction,
        ),
        (
            json!({"tools": [{"part": 6, "unanswered": "arguments_incomplete"}]}),
            Tools,
            Some("unanswered"),
            Some(6),
            Contradiction,
        ),
        (
            json!({"tools": [{"part": 4, "unanswered": "Cut Off"}]}),
            Tools,
            Some("unanswered"),
            Some(4),
            BadValue,
        ),
    ] {
        assert_eq!(
            on_reply(value.clone()),
            Err(refusal(member, field, block, problem)),
            "{value}"
        );
        refused.insert(member);
    }
    for word in ["denied", "not_executed", "interrupted", "cancelled"] {
        let value = json!({"tools": [{"part": 4, "unanswered": word}]});
        let expected = refusal(Tools, Some("unanswered"), Some(4), BadValue);
        assert_eq!(
            on_reply(value),
            Err(expected),
            "the stored word is repeated"
        );
    }
    for member in Member::ALL {
        assert!(refused.contains(member), "{member:?} has no case");
    }
}

/// Each rule about blocks that never belonged to their message refuses a value that breaks only that
/// rule. The first value breaks none.
#[test]
fn a_left_out_block_is_unsigned_reasoning_that_nothing_else_names() {
    use Problem::*;
    let reasoning = |signature: Option<&str>| ContentBlock::Reasoning {
        text: "look it up".into(),
        signature: signature.map(Into::into),
    };
    let withheld = |provider_format| ContentBlock::RedactedReasoning {
        data: String::new().into(),
        provider_format,
    };
    let blocks = vec![
        reasoning(None),
        text("One moment."),
        reasoning(None),
        reasoning(Some("signed")),
        withheld(None),
        withheld(Some(
            broca_protocol::content::EncryptedReasoningFormat::OpenAiResponses,
        )),
        call("a"),
        result("a"),
        file("image/svg+xml"),
    ];
    let checked = |role, value: &Value| {
        let message = Message::new(role, blocks.clone());
        check(&value.to_string(), &message, None, &[]).map(drop)
    };
    let of = |block, problem| Err(refusal(Member::LeftOut, None, block, problem));
    for (value, expected) in [
        (
            json!({"left_out": [0, 2], "omitted": [3], "host_parts": [{"part": "2"}]}),
            Ok(()),
        ),
        (json!({"left_out": []}), of(None, Empty)),
        (json!({"left_out": 0}), of(None, BadValue)),
        (json!({"left_out": ["0"]}), of(None, BadValue)),
        (json!({"left_out": [2, 0]}), of(Some(0), NotAscending)),
        (json!({"left_out": [0, 0]}), of(Some(0), Repeated)),
        (json!({"left_out": [9]}), of(Some(9), NoSuchBlock)),
        (json!({"left_out": [1]}), of(Some(1), WrongBlock)),
        (json!({"left_out": [3]}), of(Some(3), WrongBlock)),
        (json!({"left_out": [4]}), of(Some(4), WrongBlock)),
        (json!({"left_out": [5]}), of(Some(5), WrongBlock)),
        (json!({"left_out": [6]}), of(Some(6), WrongBlock)),
        (json!({"left_out": [7]}), of(Some(7), WrongBlock)),
        (json!({"left_out": [8]}), of(Some(8), WrongBlock)),
        (
            json!({"left_out": [0, 2], "omitted": [3, 2]}),
            of(Some(2), Contradiction),
        ),
        (
            json!({"left_out": [0, 2],
                "part_numbers": [null, 1, 2, null, null, null, 3, null, null]}),
            of(Some(2), Contradiction),
        ),
    ] {
        assert_eq!(checked(Role::Assistant, &value), expected, "{value}");
    }
    let only = json!({"left_out": [0]});
    for role in [Role::User, Role::System, Role::Tool] {
        assert_eq!(checked(role, &only), of(None, WrongRole), "{role:?}");
    }
}

/// A message that holds the words of several sends, in a text and in a framed one, with a picture
/// between them.
fn joined_message() -> Message {
    let blocks = vec![
        text("Größe?\n\nAnd the colour."),
        file("image/svg+xml"),
        text("<é>words</é>"),
        text(""),
    ];
    Message::new(Role::User, blocks)
}

/// The sends of [`joined_message`].
fn joined() -> Value {
    json!([
        {"part": 0, "start": 0, "end": 8, "sender": "app", "send_id": "send 1",
            "client_message_id": "Ab_9-z", "notice": true,
            "speaks_for": {"agent_id": "agent one", "name": "Ada L."}},
        {"part": 0, "start": 10, "end": 25, "sender": "app"},
        {"part": 2, "start": 4, "end": 9, "sender": "other app"},
    ])
}

/// Each rule about the sends of a joined message refuses a list that breaks only that rule. The
/// lists that `Ok` stands beside break none.
#[test]
fn a_joined_send_has_a_range_of_its_own_and_the_marks_of_a_message() {
    use Problem::*;
    type Change = fn(&mut Value);
    type Refused = (Option<&'static str>, Option<usize>, Problem);
    let long = |bytes: usize| "a".repeat(bytes);
    let frame = json!([{"part": 2, "code": "mid_turn", "head_bytes": 4, "tail_bytes": 5}]);
    let checked = |sends: Value, frames: Option<&Value>, role| {
        let mut value = json!({"joined_sends": sends});
        if let Some(frames) = frames {
            value["host_frames"] = frames.clone();
        }
        let message = Message::new(role, joined_message().content);
        check(&value.to_string(), &message, None, &[]).map(drop)
    };
    let changes: Vec<(Change, Result<(), Refused>)> = vec![
        (|_| {}, Ok(())),
        (|all| *all = json!([]), Err((None, None, Empty))),
        (|all| *all = json!([all[0]]), Err((None, None, TooFew))),
        (
            |all| *all = json!({"0": all[0]}),
            Err((None, None, BadValue)),
        ),
        (
            |all| all[0]["x"] = json!(1),
            Err((None, None, UnknownMember)),
        ),
        (
            |all| all[0]["part"] = json!("0"),
            Err((Some("part"), None, BadValue)),
        ),
        (
            |all| all[2]["part"] = json!(4),
            Err((None, Some(4), NoSuchBlock)),
        ),
        (
            |all| all[2]["part"] = json!(1),
            Err((None, Some(1), WrongBlock)),
        ),
        // The ranges: one byte too far, inside a character, and empty.
        (
            |all| all[1]["end"] = json!(26),
            Err((None, Some(0), Contradiction)),
        ),
        (
            |all| all[0]["start"] = json!(3),
            Err((None, Some(0), Contradiction)),
        ),
        (
            |all| all[0]["end"] = json!(3),
            Err((None, Some(0), Contradiction)),
        ),
        (
            |all| all[0]["end"] = json!(0),
            Err((Some("end"), Some(0), BadValue)),
        ),
        (
            |all| all[1]["start"] = json!(25),
            Err((Some("end"), Some(0), BadValue)),
        ),
        (
            |all| all[1]["start"] = json!(26),
            Err((Some("end"), Some(0), BadValue)),
        ),
        (
            |all| all[0]["start"] = json!(-1),
            Err((Some("start"), Some(0), BadValue)),
        ),
        (
            |all| drop(all[0].as_object_mut().unwrap().remove("start")),
            Err((Some("start"), Some(0), MissingMember)),
        ),
        (
            |all| drop(all[0].as_object_mut().unwrap().remove("end")),
            Err((Some("end"), Some(0), MissingMember)),
        ),
        // Their order. Two ranges may touch.
        (|all| all[1]["start"] = json!(8), Ok(())),
        (
            |all| all[1]["start"] = json!(7),
            Err((None, Some(0), Overlap)),
        ),
        (
            |all| all[1]["start"] = json!(0),
            Err((None, Some(0), Overlap)),
        ),
        (
            |all| all.as_array_mut().unwrap().swap(0, 1),
            Err((None, Some(0), NotAscending)),
        ),
        (
            |all| all.as_array_mut().unwrap().swap(1, 2),
            Err((None, Some(0), NotAscending)),
        ),
        // What it says of the sender.
        (
            |all| drop(all[1].as_object_mut().unwrap().remove("sender")),
            Err((Some("sender"), Some(0), MissingMember)),
        ),
        (
            |all| all[1]["sender"] = json!(""),
            Err((Some("sender"), Some(0), BadValue)),
        ),
        (
            |all| all[0]["send_id"] = json!(""),
            Err((Some("send_id"), Some(0), BadValue)),
        ),
        (
            |all| all[0]["client_message_id"] = json!(""),
            Err((Some("client_message_id"), Some(0), BadValue)),
        ),
        (
            |all| all[0]["client_message_id"] = json!("a b"),
            Err((Some("client_message_id"), Some(0), BadValue)),
        ),
        (
            |all| all[0]["notice"] = json!(false),
            Err((Some("notice"), Some(0), BadValue)),
        ),
        (
            |all| all[0]["speaks_for"] = json!("Ada"),
            Err((Some("speaks_for"), Some(0), BadValue)),
        ),
        (
            |all| all[0]["speaks_for"] = json!({"name": "Ada"}),
            Err((Some("agent_id"), Some(0), MissingMember)),
        ),
        (
            |all| all[0]["speaks_for"]["x"] = json!(1),
            Err((Some("speaks_for"), Some(0), UnknownMember)),
        ),
        (
            |all| all[0]["speaks_for"]["agent_id"] = json!("é"),
            Err((Some("agent_id"), Some(0), BadValue)),
        ),
        (
            |all| all[0]["speaks_for"]["name"] = json!(""),
            Err((Some("name"), Some(0), BadValue)),
        ),
    ];
    let refused =
        |(field, block, problem): Refused| Err(refusal(Member::JoinedSends, field, block, problem));
    for (nth, (change, expected)) in changes.into_iter().enumerate() {
        let mut sends = joined();
        change(&mut sends);
        let expected = expected.or_else(refused);
        assert_eq!(
            checked(sends.clone(), None, Role::User),
            expected,
            "{nth}: {sends}"
        );
    }
    for (member, bytes) in [("client_message_id", 64), ("agent_id", 128), ("name", 64)] {
        for (bytes, takes) in [(bytes, true), (bytes + 1, false)] {
            let mut sends = joined();
            if member == "client_message_id" {
                sends[0][member] = json!(long(bytes));
            } else {
                sends[0]["speaks_for"][member] = json!(long(bytes));
            }
            let refused = refused((Some(member), Some(0), BadValue));
            let expected = if takes { Ok(()) } else { refused };
            assert_eq!(checked(sends, None, Role::User), expected, "{member}");
        }
    }
    for role in [Role::Assistant, Role::System, Role::Tool] {
        assert_eq!(
            checked(joined(), None, role),
            refused((None, None, WrongRole)),
            "{role:?}"
        );
    }

    // The words in a frame are one send, all of them.
    assert_eq!(checked(joined(), Some(&frame), Role::User), Ok(()));
    let changes: [Change; 4] = [
        |all| all[2]["start"] = json!(5),
        |all| all[2]["end"] = json!(8),
        |all| drop(all.as_array_mut().unwrap().pop()),
        |all| {
            let mut second = all[2].clone();
            second["start"] = json!(9);
            second["end"] = json!(10);
            all.as_array_mut().unwrap().push(second);
        },
    ];
    for change in changes {
        let mut sends = joined();
        change(&mut sends);
        assert_eq!(checked(sends.clone(), None, Role::User), Ok(()), "{sends}");
        let expected = refused((None, Some(2), Contradiction));
        assert_eq!(
            checked(sends.clone(), Some(&frame), Role::User),
            expected,
            "{sends}"
        );
    }
}

/// The message's own sender, ids and marks are together those of one send in its list.
#[test]
fn a_joined_message_names_one_of_its_sends_itself() {
    let display = json!({"joined_sends": joined()});
    let display = check(&display.to_string(), &joined_message(), None, &[]).unwrap();
    let mut whole = no_facts();
    whole.imported_display = Some(Box::new(display));
    whole.sender = Some("app".into());
    whole.send_id = Some("send 1".into());
    whole.client_message_id = Some("Ab_9-z".into());
    let speaker = json!({"agent_id": "agent one", "name": "Ada L."});
    whole.marks = Some(json!({"notice": true, "speaks_for": speaker}).into());
    assert_eq!(check_own_send(&whole), Ok(()));
    let mut other = no_facts();
    other.imported_display.clone_from(&whole.imported_display);
    other.sender = Some("other app".into());
    assert_eq!(check_own_send(&other), Ok(()));

    let refused = Err(refusal(
        Member::JoinedSends,
        None,
        None,
        Problem::Contradiction,
    ));
    let changes: [fn(&mut EntryFacts); 7] = [
        |facts| facts.sender = None,
        |facts| facts.sender = Some("other app".into()),
        |facts| facts.send_id = None,
        |facts| facts.client_message_id = Some("Ab_9-y".into()),
        |facts| facts.marks = None,
        |facts| facts.marks = Some(json!({"notice": true}).into()),
        |facts| {
            let speaker = json!({"agent_id": "agent one", "name": "Ada L."});
            facts.marks = Some(json!({"speaks_for": speaker}).into());
        },
    ];
    for (nth, change) in changes.into_iter().enumerate() {
        let mut facts = whole.clone();
        change(&mut facts);
        assert_eq!(check_own_send(&facts), refused, "{nth}");
    }
    // The rule is about messages with a list only.
    whole.imported_display = None;
    whole.sender = None;
    assert_eq!(check_own_send(&whole), Ok(()));
}

fn no_facts() -> EntryFacts {
    let change = crate::codec::Id128([0; 16]);
    let record = crate::record::Record::ChangeAborted(crate::record::ChangeAborted { change });
    crate::placement::entry_facts(&record, 1, "m".into(), None, 0, false)
}

#[test]
fn the_words_of_a_joined_send_are_those_of_its_range() {
    let message = joined_message();
    let display = json!({"joined_sends": joined()});
    let display = check(&display.to_string(), &message, None, &[]).unwrap();
    assert!(needs_second_version(&display));
    let mut facts = no_facts();
    assert_eq!(joined_sends(&facts), []);
    facts.imported_display = Some(Box::new(display));
    let sends = joined_sends(&facts);
    let said: Vec<_> = sends
        .iter()
        .map(|send| {
            let id = send.client_message_id.as_deref();
            (send.sender.as_str(), id, send.words_in(&message))
        })
        .collect();
    assert_eq!(
        said,
        [
            ("app", Some("Ab_9-z"), Some("Größe?")),
            ("app", None, Some("And the colour.")),
            ("other app", None, Some("words")),
        ]
    );
    let live = check(r#"{"live_id": "live-1"}"#, &message, None, &[]).unwrap();
    assert!(needs_second_version(&live));
    for other in [
        json!({"omitted": [0]}),
        json!({"file_names": [{"part": 1, "name": "joined_sends"}]}),
    ] {
        let display = check(&other.to_string(), &message, None, &[]).unwrap();
        assert!(!needs_second_version(&display), "{other}");
    }
}

#[test]
fn a_member_stays_on_the_messages_it_is_for() {
    let facts: [(Value, Member); 4] = [
        (json!({"host_parts": [{"part": "0"}]}), Member::HostParts),
        (
            json!({"host_frames": [{"part": 0, "code": "x", "head_bytes": 0, "tail_bytes": 0}]}),
            Member::HostFrames,
        ),
        (
            json!({"part_orders": [{"part": "0", "order": 0}]}),
            Member::PartOrders,
        ),
        (
            json!({"model_fallback": {"requested": "a", "answered": "b"}}),
            Member::ModelFallback,
        ),
    ];
    for (role, takes) in [
        (Role::User, [true, true, false, false]),
        (Role::Assistant, [true, true, true, true]),
        (Role::System, [false; 4]),
        (Role::Tool, [false; 4]),
    ] {
        let message = Message::new(role, vec![text("hello")]);
        for ((value, member), takes) in facts.iter().zip(takes) {
            let expected = refusal(*member, None, None, Problem::WrongRole);
            let checked = check(&value.to_string(), &message, None, &[]);
            assert_eq!(
                checked.map(drop),
                if takes { Ok(()) } else { Err(expected) },
                "{role:?}"
            );
        }
    }
    let named = json!({"tools": [{"part": 0, "name": "lookup"}]});
    let expected = refusal(Member::Tools, None, None, Problem::NoSuchBlock);
    assert_eq!(on_prompt(named), Err(expected));
    // A system message's text and a tool message's results take no number.
    for (role, block) in [
        (Role::System, text("rule")),
        (Role::Tool, result("answered")),
    ] {
        let numbered = json!({"part_numbers": [1]}).to_string();
        let expected = refusal(Member::PartNumbers, None, Some(0), Problem::WrongBlock);
        let message = Message::new(role, vec![block]);
        assert_eq!(check(&numbered, &message, None, &[]), Err(expected));
    }
    // The same result block may be marked in a message that isn't the call's own.
    let results = Message::new(Role::User, vec![text("and"), result("answered")]);
    check(r#"{"host_parts":[{"part":"1"}]}"#, &results, None, &[]).unwrap();
    check(
        r#"{"tools":[{"part":1,"output_format":"text"}]}"#,
        &results,
        None,
        &[],
    )
    .unwrap();
}

#[test]
fn a_frame_lies_inside_its_text_and_leaves_whole_characters() {
    let frame = |part: u32, head: u32, tail: u32| json!({"part": part, "code": "mid_turn", "head_bytes": head, "tail_bytes": tail});
    let at = |block| {
        refusal(
            Member::HostFrames,
            None,
            Some(block),
            Problem::Contradiction,
        )
    };
    // The letter has two bytes. Each of the first two frames would cut it in half.
    assert_eq!(
        on_prompt(json!({"host_frames": [frame(0, 2, 5)]})),
        Err(at(0))
    );
    assert_eq!(
        on_prompt(json!({"host_frames": [frame(0, 4, 2)]})),
        Err(at(0))
    );
    assert_eq!(
        on_prompt(json!({"host_frames": [frame(2, 3, 2)]})),
        Err(at(2))
    );
    assert_eq!(
        on_prompt(json!({"host_frames": [frame(2, 0, 5)]})),
        Err(at(2))
    );
    let twice = json!({"host_frames": [frame(0, 0, 0), frame(0, 0, 0)]});
    let expected = refusal(Member::HostFrames, None, Some(0), Problem::Repeated);
    assert_eq!(on_prompt(twice), Err(expected));
    let mut bad = frame(0, 0, 0);
    bad["code"] = json!("Mid Turn");
    let expected = refusal(Member::HostFrames, Some("code"), Some(0), Problem::BadValue);
    assert_eq!(on_prompt(json!({"host_frames": [bad]})), Err(expected));
}

#[test]
fn a_file_name_has_1_to_1024_bytes_and_stays_in_block_order() {
    use Problem::*;
    let long = "é".repeat(512) + "a";
    for (names, field, block, problem) in [
        (json!([]), None, None, Empty),
        (
            json!([{"part": 0, "name": ""}]),
            Some("name"),
            Some(0),
            BadValue,
        ),
        (
            json!([{"part": 0, "name": long}]),
            Some("name"),
            Some(0),
            BadValue,
        ),
        (
            json!([{"part": 0, "name": null}]),
            Some("name"),
            Some(0),
            BadValue,
        ),
        (json!([{"part": 0}]), Some("name"), Some(0), MissingMember),
        (
            json!([{"part": "0", "name": "a"}]),
            Some("part"),
            None,
            BadValue,
        ),
        (
            json!([{"part": 3, "name": "a"}]),
            None,
            Some(3),
            NoSuchBlock,
        ),
        (
            json!([{"part": 2, "name": "a"}, {"part": 0, "name": "b"}]),
            None,
            Some(0),
            NotAscending,
        ),
        (
            json!([{"part": 2, "name": "a"}, {"part": 2, "name": "b"}]),
            None,
            Some(2),
            Repeated,
        ),
    ] {
        let expected = refusal(Member::FileNames, field, block, problem);
        assert_eq!(
            on_files(json!({"file_names": names})),
            Err(expected),
            "{names}"
        );
    }
}

/// Three calls share one model ID, so only their order tells whose reason is whose.
#[test]
fn calls_with_one_id_keep_their_own_reasons() {
    let message = Message::new(
        Role::Assistant,
        vec![call("same"), text("then"), call("same"), call("same")],
    );
    let fact = |key: &str, unanswered| CallFacts {
        call_key: key.into(),
        unanswered: Some(unanswered),
        ..turn().calls[0].clone()
    };
    let facts = TurnFacts {
        ordinal: 2,
        calls: [
            ("key-0", Unanswered::Interrupted),
            ("key-1", Unanswered::Cancelled),
            ("key-2", Unanswered::Denied),
        ]
        .map(|(key, reason)| CallFacts {
            tool_call_id: ToolCallId("same".into()),
            ..fact(key, reason)
        })
        .into(),
    };
    let at = |part: u32| json!({"tools": [{"part": part, "indeterminate": true}]}).to_string();
    check(&at(0), &message, Some(&facts), &[]).unwrap();
    for part in [2, 3] {
        assert_eq!(
            check(&at(part), &message, Some(&facts), &[]),
            Err(refusal(
                Member::Tools,
                Some("indeterminate"),
                Some(part as usize),
                Problem::Contradiction
            ))
        );
    }
}

/// An empty text block isn't a numbered part, so no number can name it.
#[test]
fn an_empty_text_takes_no_number() {
    on_prompt(json!({"part_numbers": [1, null, 2]})).unwrap();
    let expected = refusal(Member::PartNumbers, None, Some(1), Problem::WrongBlock);
    assert_eq!(on_prompt(json!({"part_numbers": [1, 2, 3]})), Err(expected));
}

#[test]
fn a_member_written_twice_is_refused_at_every_depth() {
    let duplicate = |member| ImportedDisplayError {
        member,
        field: None,
        block: None,
        problem: Problem::DuplicateMember,
    };
    for (value, member) in [
        (
            r#"{"completed_at":1,"completed_at":1}"#,
            Some(Member::CompletedAt),
        ),
        // The same name in another spelling.
        (
            r#"{"listed":false,"li\u0073ted":false}"#,
            Some(Member::Listed),
        ),
        (
            r#"{"runner_entry":{"code":"a","code":"b"}}"#,
            Some(Member::RunnerEntry),
        ),
        (
            r#"{"tools":[{"part":2,"name":"a"},{"part":5,"name":"b","part":5}]}"#,
            Some(Member::Tools),
        ),
        // Found before the unknown members around it.
        (r#"{"new":{"a":[{"b":1,"b":1}]}}"#, None),
    ] {
        assert_eq!(
            check(value, &reply(), Some(&turn()), &[]),
            Err(duplicate(member)),
            "{value}"
        );
    }
}

#[test]
fn an_unknown_member_is_refused_at_every_depth() {
    let whole = ImportedDisplayError {
        member: None,
        field: None,
        block: None,
        problem: Problem::UnknownMember,
    };
    assert_eq!(
        on_reply(json!({"listed": false, "title": "private words"})),
        Err(whole)
    );
    for (value, member) in [
        (
            json!({"run": {"run_id": "r", "episode": "1", "final": true, "x": 1}}),
            Member::Run,
        ),
        (
            json!({"runner_entry": {"code": "a", "x": 1}}),
            Member::RunnerEntry,
        ),
        (
            json!({"host_parts": [{"part": "1", "x": 1}]}),
            Member::HostParts,
        ),
        (
            json!({"part_orders": [{"part": "0", "order": 0, "x": 1}]}),
            Member::PartOrders,
        ),
        (
            json!({"model_fallback": {"requested": "a", "answered": "b", "x": 1}}),
            Member::ModelFallback,
        ),
        (
            json!({"tools": [{"part": 2, "name": "a", "x": 1}]}),
            Member::Tools,
        ),
        (
            json!({"file_names": [{"part": 0, "name": "a", "x": 1}]}),
            Member::FileNames,
        ),
    ] {
        let expected = refusal(member, None, None, Problem::UnknownMember);
        assert_eq!(on_reply(value.clone()), Err(expected), "{value}");
    }
    let framed = json!({"host_frames": [
        {"part": 0, "code": "x", "head_bytes": 0, "tail_bytes": 0, "x": 1}]});
    let expected = refusal(Member::HostFrames, None, None, Problem::UnknownMember);
    assert_eq!(on_prompt(framed), Err(expected));
}

#[test]
fn the_value_is_one_object_with_members() {
    for (value, problem) in [
        ("", Problem::NotJson),
        ("{", Problem::NotJson),
        (r#"{"listed":false} {}"#, Problem::NotJson),
        (r#"{"listed":false,}"#, Problem::NotJson),
        ("{}", Problem::NotAnObject),
        ("[]", Problem::NotAnObject),
        ("null", Problem::NotAnObject),
    ] {
        let refused = check(value, &reply(), None, &[]).unwrap_err();
        assert_eq!(
            (refused.member, refused.problem),
            (None, problem),
            "{value}"
        );
    }
    let spaced = check(" { \"listed\" : false } ", &reply(), None, &[]).unwrap();
    assert_eq!(spaced.text(), r#"{"listed":false}"#);
}

#[test]
fn the_stored_text_is_at_most_one_mebibyte() {
    let named = |bytes: usize| json!({"tools": [{"part": 2, "name": "n".repeat(bytes)}]});
    let room = MAX_BYTES - named(0).to_string().len();
    let stored = on_reply(named(room)).unwrap();
    assert_eq!(stored.text().len(), 1_048_576);
    assert_eq!(
        on_reply(named(room + 1)).unwrap_err().problem,
        Problem::TooLarge
    );
    // What isn't stored doesn't count.
    let spaced = format!("{}{}", " ".repeat(8), named(room));
    assert_eq!(
        check(&spaced, &reply(), Some(&turn()), &[]).unwrap(),
        stored
    );
}

#[test]
fn an_array_has_at_most_65_535_items() {
    let message = Message::new(Role::User, vec![text("a"); MAX_ITEMS + 1]);
    let omitted = |items: usize| json!({"omitted": (0..items).collect::<Vec<_>>()}).to_string();
    check(&omitted(MAX_ITEMS), &message, None, &[]).unwrap();
    let expected = refusal(Member::Omitted, None, None, Problem::TooMany);
    assert_eq!(
        check(&omitted(MAX_ITEMS + 1), &message, None, &[]),
        Err(expected)
    );
}

#[test]
fn a_refusal_names_the_place_and_nothing_the_caller_wrote() {
    let value = json!({"tools": [{"part": 4, "unanswered": "private words"}]});
    let refused = on_reply(value).unwrap_err().to_string();
    assert_eq!(
        refused,
        "imported_display.tools.unanswered at block 4: a value the member doesn't take"
    );
    let refused = on_reply(json!({"private words": 1}))
        .unwrap_err()
        .to_string();
    assert_eq!(refused, "imported_display: a member isn't in the list");
}

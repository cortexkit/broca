//! How a closed row's own facts show on a page.

use cortexkit_role_llm_runner::attribution::host_frames::{
    CLAUDE_CODE_MID_TURN, CLAUDE_CODE_MID_TURN_HEAD, CLAUDE_CODE_MID_TURN_TAIL,
};
use serde_json::json;

use super::*;

const ORDINAL: u64 = 8;

/// Message 8, with a framed text, a framed one whose frame only a later build knows, a file, a
/// text the host wrote, and a call that the model provider ran; and the row's facts about them.
fn row() -> (SessionReadMessage, Facts) {
    let framed = format!("{CLAUDE_CODE_MID_TURN_HEAD}hurry up{CLAUDE_CODE_MID_TURN_TAIL}");
    let file = json!({
        "type": "media", "kind": "document", "mime": "application/pdf", "byte_size": 3,
        "sha256": "ab".repeat(32),
    });
    let message = json!({
        "ordinal": ORDINAL, "mid": "m",
        "message": {"role": "user", "content": [
            {"type": "text", "text": framed},
            {"type": "text", "text": "<<later>>"},
            file,
            {"type": "text", "text": "added by the host"},
            {"type": "tool_call", "tool_call_id": "c", "tool_name": "search", "input": {}},
        ]},
    });
    let frame = |part: u32, code: &str, head: usize, tail: usize| json!({"part": part, "code": code, "head_bytes": head, "tail_bytes": tail});
    let (head, tail) = (
        CLAUDE_CODE_MID_TURN_HEAD.len(),
        CLAUDE_CODE_MID_TURN_TAIL.len(),
    );
    let facts = json!({
        "host_frames": [frame(0, CLAUDE_CODE_MID_TURN, head, tail), frame(1, "a_later_one", 2, 2)],
        "host_parts": [
            {"part": "0#host_frame:head", "host_code": CLAUDE_CODE_MID_TURN},
            {"part": "0#host_frame:tail", "host_code": CLAUDE_CODE_MID_TURN},
            {"part": "1#host_frame:head", "host_code": "a_later_one"},
            {"part": "1#host_frame:tail", "host_code": "a_later_one"},
            {"part": "3"},
        ],
        "part_orders": [{"part": "0", "order": 0}, {"part": "4", "order": 9}],
        "file_names": [{"part": 2, "name": "plan.pdf"}],
        "tool_times": [{"tool_call_id": "c", "name": "web.search", "provider_executed": true}],
    });
    (
        serde_json::from_value(message).unwrap(),
        serde_json::from_value(facts).unwrap(),
    )
}

/// A page names the parts as this module's own rows do, and only a frame that the text really has
/// is told of.
#[test]
fn the_facts_name_the_parts_as_own_rows_do() {
    let (message, mut facts) = row();
    name_parts(&mut facts, ORDINAL).unwrap();
    keep_frames_that_fit(&mut facts, &message.message, ORDINAL);
    let hosts: Vec<&str> = facts.host_parts.iter().map(|host| &*host.part).collect();
    let expected = ["m7#0#host_frame:head", "m7#0#host_frame:tail", "m7#3"];
    assert_eq!(hosts, expected);
    let frames = facts.host_frames.as_ref().unwrap();
    assert_eq!(frames.iter().map(|at| at.part).collect::<Vec<_>>(), [0]);
    let orders: Vec<&str> = facts.part_orders.iter().map(|at| &*at.part).collect();
    assert_eq!(orders, ["m7#0", "m7#4"]);
    let own = broca_wire::part_keys(ORDINAL - 1, &message.message);
    assert_eq!(own[4], orders[1]);

    facts.part_orders[0].part = "text".into();
    assert_eq!(name_parts(&mut facts, ORDINAL), None);
}

/// A display row shows the person's words as the person's, what a host wrote as a host's, and a
/// file under its name.
#[test]
fn a_display_row_shows_what_the_row_says_of_its_parts() {
    let (mut message, mut facts) = row();
    name_parts(&mut facts, ORDINAL).unwrap();
    keep_frames_that_fit(&mut facts, &message.message, ORDINAL);
    message.host_parts = facts.host_parts;
    message.host_frames = facts.host_frames;
    message.file_names = facts.file_names;
    message.tool_times = facts.tool_times;
    let mut shown = crate::history::project(&message, None);
    display(&message, &mut shown);
    let shown = serde_json::to_value(shown).unwrap();
    let parts = shown["parts"].as_array().unwrap();
    let said = |at: usize| {
        let part = &parts[at];
        json!([
            part["part"],
            part.get("text"),
            part.get("host_code"),
            part.get("host")
        ])
    };
    let code = CLAUDE_CODE_MID_TURN;
    let head = CLAUDE_CODE_MID_TURN_HEAD;
    let tail = CLAUDE_CODE_MID_TURN_TAIL;
    assert_eq!(said(0), json!(["m7#0#host_frame:head", head, code, true]));
    assert_eq!(said(1), json!(["m7#0", "hurry up", null, null]));
    assert_eq!(said(2), json!(["m7#0#host_frame:tail", tail, code, true]));
    assert_eq!(said(3), json!(["m7#1", "<<later>>", null, null]));
    assert_eq!(parts[4]["filename"], "plan.pdf");
    assert_eq!(said(5), json!(["m7#3", "added by the host", null, true]));
    assert_eq!(parts[6]["provider_executed"], true);
    assert_eq!(parts[6]["name"], "web.search");
    assert_eq!(shown["text"], "hurry up");
    assert_eq!(shown["role"], "user");
    assert_eq!(shown["host_frames"].as_array().unwrap().len(), 1);
}

/// A closed reply keeps the end-of-turn word of its own plan, and says it only to who asks.
#[test]
fn a_closed_reply_says_the_word_of_its_plan() {
    for (fact, expected) in [
        (Some(json!("sent")), Some(json!("sent"))),
        (Some(Value::Null), Some(Value::Null)),
        (None, None),
    ] {
        for asked in [true, false] {
            let mut message: SessionReadMessage = serde_json::from_value(json!({
                "ordinal": ORDINAL, "mid": "m", "message": {"role": "assistant", "content": []},
            }))
            .unwrap();
            let facts = fact
                .iter()
                .map(|word| ("turn_end_word".to_owned(), word.clone()));
            let request = crate::store_reads::PageRequest {
                include_turn_end_word: asked,
                ..Default::default()
            };
            let mut facts: Facts = serde_json::from_value(Value::Object(facts.collect())).unwrap();
            name_parts(&mut facts, ORDINAL).unwrap();
            set(&mut message, facts, &request);
            assert_eq!(
                json!(message).get("turn_end_word"),
                expected.as_ref().filter(|_| asked)
            );
        }
    }
}

use super::*;
use crate::content::{ToolCall, ToolOutput, ToolResult};
use crate::ids::ToolCallId;

fn assistant(calls: &[&str]) -> Message {
    let mut content = vec![ContentBlock::Text {
        text: "calls".into(),
    }];
    content.extend(calls.iter().map(|id| {
        ContentBlock::ToolCall(ToolCall {
            tool_call_id: ToolCallId((*id).into()),
            tool_name: "probe".into(),
            input: serde_json::json!({}).into(),
            thought_signature: None,
            provider_state: None,
        })
    }));
    Message::new(Role::Assistant, content)
}

fn tool(results: &[&str]) -> Message {
    Message::new(
        Role::Tool,
        results
            .iter()
            .map(|id| {
                ContentBlock::ToolResult(ToolResult {
                    tool_call_id: ToolCallId((*id).into()),
                    output: ToolOutput::Text {
                        text: format!("result {id}").into(),
                    },
                    is_error: false,
                    cut: None,
                    provider_error_code: None,
                    refused: false,
                })
            })
            .collect(),
    )
}

fn pairs(assistant: &Message, rows: &[Message]) -> Vec<(usize, usize, usize)> {
    paired_results(assistant, rows)
        .into_iter()
        .map(|pair| (pair.call, pair.row, pair.block))
        .collect()
}

#[test]
fn a_turn_with_every_result_in_one_row_spans_that_row() {
    let call = assistant(&["a", "b"]);
    let rows = [tool(&["b", "a"]), tool(&["a"])];
    assert_eq!(result_rows(&call, &rows), 1);
    assert_eq!(pairs(&call, &rows[..1]), [(1, 0, 1), (2, 0, 0)]);
}

#[test]
fn split_results_span_consecutive_rows_in_result_order() {
    let call = assistant(&["a", "b", "c"]);
    let rows = [tool(&["b"]), tool(&["c", "a"]), tool(&["a"])];
    assert_eq!(result_rows(&call, &rows), 2);
    assert_eq!(pairs(&call, &rows[..2]), [(1, 1, 1), (2, 0, 0), (3, 1, 0)]);
}

#[test]
fn an_unrelated_malformed_or_non_tool_row_ends_the_turn() {
    let call = assistant(&["a", "b"]);
    // Another turn's result, a repeated result, an empty row and a user row each stop it.
    for boundary in [
        tool(&["x"]),
        tool(&["b"]),
        tool(&["a", "x"]),
        Message::new(Role::Tool, Vec::new()),
        Message::new(Role::User, vec![ContentBlock::Text { text: "a".into() }]),
    ] {
        let rows = [tool(&["b"]), boundary, tool(&["a"])];
        assert_eq!(result_rows(&call, &rows), 1, "{:?}", rows[1]);
    }
}

#[test]
fn a_first_row_that_is_not_wholly_the_turns_never_spans_further() {
    let call = assistant(&["a", "b"]);
    // The first row is always the turn's, as before; only a clean one lets it go on.
    for first in [tool(&["b", "x"]), Message::new(Role::Tool, Vec::new())] {
        let rows = [first, tool(&["a"])];
        assert_eq!(result_rows(&call, &rows), 1);
    }
    let rows = [assistant(&["a"]), tool(&["a"])];
    assert_eq!(result_rows(&call, &rows), 0);
    assert_eq!(result_rows(&call, &[]), 0);
}

#[test]
fn a_turn_spans_no_more_rows_than_it_made_calls() {
    let call = assistant(&["a", "a"]);
    let rows = [tool(&["a"]), tool(&["a"]), tool(&["a"])];
    assert_eq!(result_rows(&call, &rows), 2);
    assert_eq!(pairs(&call, &rows[..2]), [(1, 0, 0), (2, 1, 0)]);
}

#[test]
fn the_common_path_shortcut_counts_as_feeding_every_row_does() {
    let fed = |assistant: &Message, rows: &[Message]| {
        let mut turn = TurnRows::new(assistant);
        for row in rows {
            if !turn.accept(row) || !turn.wants_more() {
                break;
            }
        }
        turn.rows()
    };
    let user = Message::new(Role::User, vec![ContentBlock::Text { text: "u".into() }]);
    let cases: Vec<(Message, Vec<Message>)> = vec![
        (assistant(&["a", "b"]), vec![]),
        (assistant(&["a", "b"]), vec![user.clone()]),
        (assistant(&["a", "b"]), vec![tool(&["b"])]),
        (assistant(&["a", "b"]), vec![tool(&["b"]), user.clone()]),
        (
            assistant(&["a", "b"]),
            vec![tool(&["b", "a"]), tool(&["a"])],
        ),
        (
            assistant(&["a", "b"]),
            vec![tool(&["b", "x"]), tool(&["a"])],
        ),
        (assistant(&["a", "b"]), vec![tool(&["b"]), tool(&["a"])]),
        (
            assistant(&["a", "b", "c"]),
            vec![tool(&["b"]), tool(&["c", "a"])],
        ),
        (
            assistant(&[]),
            vec![Message::new(Role::Tool, Vec::new()), tool(&["a"])],
        ),
        (assistant(&[]), vec![tool(&["a"]), tool(&["a"])]),
    ];
    for (call, rows) in cases {
        assert_eq!(result_rows(&call, &rows), fed(&call, &rows), "{rows:?}");
    }
}

#[test]
fn a_repeated_call_id_counts_its_uses_and_skips_taken_ids() {
    let ids = ["call", "call-2", "call-3", "call-3-2"];
    let new = |count| super::repeated_call_id("call", count, |id| ids.contains(&id));
    assert_eq!(new(2), "call-2-2");
    assert_eq!(new(3), "call-3-3");
    assert_eq!(new(4), "call-4");
}

use broca_protocol::content::{
    MediaKind, MediaRef, TextProviderFormat, TextProviderState, ToolCall, ToolOutput, ToolResult,
};

use super::{CallErrorKind::*, *};
use crate::record::Unanswered::{self, *};

const FIRST: u64 = 901;

struct Row {
    message: Message,
    entry: EntryFacts,
    turn: Option<TurnFacts>,
}

impl Row {
    fn new(ordinal: u64, role: Role, content: Vec<ContentBlock>) -> Self {
        Self {
            message: Message::new(role, content),
            entry: EntryFacts {
                ordinal,
                written_at_ms: Some(2000),
                tag_base: 12,
                notice: None,
                usage: None,
                generated_under: None,
                native: false,
                render_tags: false,
                clean_reply: false,
                mid: format!("synthetic-{ordinal}"),
                run_id: None,
                created_at_ms: Some(1000),
                delivery_mode: None,
                delivery_tool_call_id: None,
                client_message_id: None,
                sender: None,
                marks: None,
                no_display_facts: None,
                reasoning_summaries: Vec::new(),
                rich_ui: None,
                runner_tag_base: Some(10),
                legacy_view_seq: None,
                notices: Vec::new(),
                named_speaker: None,
                send_id: None,
                kept_notice: None,
                reply_method: None,
                turn_end_word: None,
                imported_display: None,
                changed_by: Vec::new(),
                reply_cleaning: None,
            },
            turn: None,
        }
    }

    fn facts(mut self, calls: Vec<CallFacts>) -> Self {
        self.turn = Some(TurnFacts {
            ordinal: self.entry.ordinal,
            calls,
        });
        self
    }

    fn view(&self) -> ImportedRow<'_> {
        ImportedRow {
            ordinal: self.entry.ordinal,
            message: &self.message,
            entry_facts: &self.entry,
            turn_facts: self.turn.as_ref(),
        }
    }
}

fn assistant(content: Vec<ContentBlock>) -> Row {
    Row::new(FIRST, Role::Assistant, content)
}

fn text() -> ContentBlock {
    ContentBlock::Text {
        text: "synthetic private chat text".into(),
    }
}

fn image() -> ContentBlock {
    ContentBlock::Media(MediaRef {
        kind: MediaKind::Image,
        mime: "image/png".into(),
        byte_size: 1,
        sha256: "00".repeat(32),
        width: Some(1),
        height: Some(1),
    })
}

fn call(id: &str) -> ContentBlock {
    ContentBlock::ToolCall(ToolCall {
        tool_call_id: ToolCallId(id.into()),
        tool_name: "example".into(),
        input: broca_protocol::json::Json::from_text("{}").unwrap(),
        thought_signature: None,
        provider_state: None,
    })
}

fn result(id: &str) -> ContentBlock {
    ContentBlock::ToolResult(ToolResult {
        tool_call_id: ToolCallId(id.into()),
        output: ToolOutput::Text {
            text: "synthetic private output".into(),
        },
        is_error: false,
        cut: None,
        provider_error_code: None,
        refused: false,
    })
}

fn fact(id: &str, key: &str, unanswered: Option<Unanswered>) -> CallFacts {
    CallFacts {
        tool_call_id: ToolCallId(id.into()),
        call_key: key.into(),
        schema_pin: None,
        carrier: None,
        dispatched_to: None,
        dispatched_at_ms: Some(1100),
        finished_at_ms: Some(1200),
        unanswered,
        tool_route: None,
        display_fact: None,
    }
}

fn check(rows: &[Row]) -> Result<(), CallError> {
    let mut check = CallCheck::default();
    for row in rows {
        check.push(row.view())?;
    }
    check.finish()
}

fn refuse(rows: &[Row], ordinal: u64, block: Option<usize>, kind: CallErrorKind) {
    assert_eq!(
        check(rows),
        Err(CallError {
            ordinal,
            block,
            kind
        })
    );
}

#[test]
fn every_call_answered_inline() {
    let row = assistant(vec![
        text(),
        call("a"),
        result("a"),
        image(),
        call("b"),
        result("b"),
        text(),
    ]);
    assert_eq!(
        inline_pairs(&row.message).collect::<Vec<_>>(),
        [(1, 2), (4, 5)]
    );
    assert_eq!(check(&[row]), Ok(()));
}

#[test]
fn all_calls_before_inline_results_is_refused() {
    let row = assistant(vec![call("a"), call("b"), result("a"), result("b")]);
    refuse(&[row], FIRST, Some(2), InlineResultIdMismatch);
}

#[test]
fn text_breaks_inline_adjacency() {
    let row = assistant(vec![call("a"), text(), result("a")]);
    refuse(&[row], FIRST, Some(2), InlineResultNotAdjacent);
}

#[test]
fn media_breaks_inline_adjacency() {
    let row = assistant(vec![call("a"), image(), result("a")]);
    refuse(&[row], FIRST, Some(2), InlineResultNotAdjacent);
}

#[test]
fn some_inline_answers_and_some_explicit_reasons() {
    let row = assistant(vec![call("a"), result("a"), call("b")]).facts(vec![fact(
        "b",
        "key-b",
        Some(Denied),
    )]);
    assert_eq!(check(&[row]), Ok(()));
}

#[test]
fn some_separate_answers_and_some_explicit_reasons() {
    let rows = [
        assistant(vec![call("a"), call("b"), call("c")]).facts(vec![
            fact("c", "key-c", Some(Interrupted)),
            fact("a", "key-a", None),
        ]),
        Row::new(FIRST + 1, Role::Tool, vec![result("b"), result("a")]),
    ];
    assert_eq!(check(&rows), Ok(()));
}

#[test]
fn all_four_explicit_reasons_close_calls() {
    let row = assistant(vec![call("a"), call("b"), call("c"), call("d")]).facts(vec![
        fact("a", "key-a", Some(Denied)),
        fact("b", "key-b", Some(NotExecuted)),
        fact("c", "key-c", Some(Interrupted)),
        fact("d", "key-d", Some(Cancelled)),
    ]);
    assert_eq!(check(&[row]), Ok(()));
}

#[test]
fn mixed_result_forms_in_one_turn_are_refused() {
    let rows = [
        assistant(vec![call("a"), result("a"), call("b")]),
        Row::new(FIRST + 1, Role::Tool, vec![result("b")]),
    ];
    refuse(&rows, FIRST + 1, Some(0), MixedResultForms);
}

#[test]
fn different_turns_can_use_different_result_forms_across_batches() {
    let rows = [
        assistant(vec![call("a"), result("a")]),
        Row::new(FIRST + 1, Role::Assistant, vec![call("a"), call("b")]),
        Row::new(FIRST + 2, Role::User, vec![text(), result("b"), image()]),
        Row::new(FIRST + 3, Role::Tool, vec![result("a")]),
    ];
    let mut check = CallCheck::default();
    for batch in [&rows[..2], &rows[2..3], &rows[3..]] {
        for row in batch {
            check.push(row.view()).unwrap();
        }
    }
    assert_eq!(check.finish(), Ok(()));
}

#[test]
fn unanswered_without_facts_is_refused_at_group_end() {
    let row = assistant(vec![text(), call("a")]);
    let mut check = CallCheck::default();
    check.push(row.view()).unwrap();
    assert_eq!(
        check.finish(),
        Err(CallError {
            ordinal: FIRST,
            block: Some(1),
            kind: MissingOutcome
        })
    );
}

#[test]
fn a_key_does_not_replace_an_explicit_reason() {
    let row = assistant(vec![call("a")]).facts(vec![fact("a", "key-a", None)]);
    refuse(&[row], FIRST, Some(0), MissingOutcome);
}

#[test]
fn a_new_message_cannot_hide_a_pending_call() {
    let rows = [
        assistant(vec![call("a")]),
        Row::new(FIRST + 1, Role::User, vec![text()]),
        Row::new(FIRST + 2, Role::Tool, vec![result("a")]),
    ];
    refuse(&rows, FIRST, Some(0), MissingOutcome);
}

#[test]
fn all_four_reasons_can_accompany_inline_results() {
    for reason in [Denied, NotExecuted, Interrupted, Cancelled] {
        let row =
            assistant(vec![call("a"), result("a")]).facts(vec![fact("a", "key-a", Some(reason))]);
        assert_eq!(check(&[row]), Ok(()), "{reason:?}");
    }
}

#[test]
fn all_four_reasons_can_accompany_separate_results() {
    for reason in [Denied, NotExecuted, Interrupted, Cancelled] {
        let rows = [
            assistant(vec![call("a")]).facts(vec![fact("a", "key-a", Some(reason))]),
            Row::new(FIRST + 1, Role::Tool, vec![result("a")]),
        ];
        assert_eq!(check(&rows), Ok(()), "{reason:?}");
    }
}

#[test]
fn a_call_needs_an_outcome_even_when_another_is_answered_inline() {
    let row = assistant(vec![call("a"), result("a"), call("b")]);
    refuse(&[row], FIRST, Some(2), MissingOutcome);
}

#[test]
fn a_call_needs_an_outcome_even_when_another_has_a_separate_result() {
    let rows = [
        assistant(vec![call("a"), call("b")]),
        Row::new(FIRST + 1, Role::Tool, vec![result("a")]),
    ];
    refuse(&rows, FIRST, Some(1), MissingOutcome);
}

#[test]
fn a_reason_needs_a_key_even_with_a_result() {
    let row = assistant(vec![call("a"), result("a")]).facts(vec![fact("a", "", Some(Denied))]);
    refuse(&[row], FIRST, Some(0), EmptyCallKey);
    let rows = [
        assistant(vec![call("a")]).facts(vec![fact("a", "", Some(Interrupted))]),
        Row::new(FIRST + 1, Role::Tool, vec![result("a")]),
    ];
    refuse(&rows, FIRST, Some(0), EmptyCallKey);
}

#[test]
fn a_reason_does_not_relax_result_placement() {
    let row = assistant(vec![call("a"), text(), result("a")]).facts(vec![fact(
        "a",
        "key-a",
        Some(Denied),
    )]);
    refuse(&[row], FIRST, Some(2), InlineResultNotAdjacent);
    let rows = [
        assistant(vec![call("a"), result("a"), call("b")]).facts(vec![
            fact("a", "key-a", Some(Denied)),
            fact("b", "key-b", Some(Interrupted)),
        ]),
        Row::new(FIRST + 1, Role::Tool, vec![result("b")]),
    ];
    refuse(&rows, FIRST + 1, Some(0), MixedResultForms);
}

#[test]
fn a_second_result_is_refused_even_on_a_later_result_row() {
    let rows = [
        assistant(vec![call("a")]),
        Row::new(FIRST + 1, Role::Tool, vec![result("a")]),
        Row::new(FIRST + 2, Role::User, vec![image(), result("a")]),
    ];
    refuse(&rows, FIRST + 2, Some(1), DuplicateResult);
}

#[test]
fn a_second_inline_result_is_not_a_pair() {
    let row = assistant(vec![call("a"), result("a"), result("a")]);
    assert_eq!(inline_pairs(&row.message).collect::<Vec<_>>(), [(0, 1)]);
    refuse(&[row], FIRST, Some(2), InlineResultNotAdjacent);
}

#[test]
fn repeated_inline_pairs_have_distinct_positions_keys_and_reasons() {
    let row = assistant(vec![
        text(),
        call("a"),
        result("a"),
        image(),
        call("a"),
        result("a"),
        text(),
    ])
    .facts(vec![
        fact("a", "first-a", Some(Denied)),
        CallFacts {
            finished_at_ms: Some(1300),
            ..fact("a", "second-a", None)
        },
    ]);
    assert_eq!(
        inline_pairs(&row.message).collect::<Vec<_>>(),
        [(1, 2), (4, 5)]
    );
    assert_eq!(check(&[row]), Ok(()));
}

#[test]
fn repeated_ids_allow_a_reason_at_the_unanswered_position() {
    let row = assistant(vec![call("a"), result("a"), text(), call("a")]).facts(vec![
        fact("a", "first-a", None),
        fact("a", "second-a", Some(Cancelled)),
    ]);
    assert_eq!(check(&[row]), Ok(()));
}

#[test]
fn a_reason_at_one_position_does_not_close_another_call_with_the_same_id() {
    let row = assistant(vec![call("a"), result("a"), text(), call("a")]).facts(vec![
        fact("a", "first-a", Some(Cancelled)),
        fact("a", "second-a", None),
    ]);
    refuse(&[row], FIRST, Some(3), MissingOutcome);
}

#[test]
fn every_call_on_a_repeated_id_row_needs_a_key() {
    let row = assistant(vec![
        call("a"),
        result("a"),
        call("a"),
        result("a"),
        call("b"),
        result("b"),
    ])
    .facts(vec![
        fact("a", "first-a", None),
        fact("a", "second-a", None),
    ]);
    refuse(&[row], FIRST, Some(4), MissingPositionalCallFact);
}

#[test]
fn each_repeated_row_fact_has_to_find_its_id_in_block_order() {
    let row = assistant(vec![
        call("a"),
        result("a"),
        call("b"),
        result("b"),
        call("a"),
        result("a"),
    ])
    .facts(vec![
        fact("a", "first-a", None),
        fact("a", "second-a", None),
        fact("b", "key-b", None),
    ]);
    refuse(&[row], FIRST, Some(2), PositionalCallFactMismatch);
}

#[test]
fn repeated_ids_cannot_be_answered_by_tool_rows() {
    let rows = [
        assistant(vec![call("a"), call("a")]).facts(vec![
            fact("a", "first-a", Some(Denied)),
            fact("a", "second-a", None),
        ]),
        Row::new(FIRST + 1, Role::Tool, vec![result("a")]),
    ];
    refuse(&rows, FIRST + 1, Some(0), RepeatedIdWithSeparateResults);
}

#[test]
fn repeated_ids_cannot_be_answered_by_user_rows() {
    let rows = [
        assistant(vec![call("a"), call("a")]).facts(vec![
            fact("a", "first-a", None),
            fact("a", "second-a", None),
        ]),
        Row::new(FIRST + 1, Role::User, vec![text(), image(), result("a")]),
    ];
    refuse(&rows, FIRST + 1, Some(2), RepeatedIdWithSeparateResults);
}

#[test]
fn an_unanswered_call_needs_a_nonempty_key() {
    let row = assistant(vec![call("a")]).facts(vec![fact("a", "", Some(Denied))]);
    refuse(&[row], FIRST, Some(0), EmptyCallKey);
}

#[test]
fn an_answered_call_on_a_repeated_id_row_needs_a_nonempty_key() {
    let row = assistant(vec![call("a"), result("a"), call("a"), result("a")])
        .facts(vec![fact("a", "first-a", None), fact("a", "", None)]);
    refuse(&[row], FIRST, Some(2), EmptyCallKey);
}

#[test]
fn a_key_may_not_repeat_under_the_same_carrier() {
    for carrier in [None, Some("synthetic-carrier")] {
        let row = assistant(vec![call("a"), call("b")]).facts(vec![
            CallFacts {
                carrier: carrier.map(Into::into),
                ..fact("a", "key", Some(Denied))
            },
            CallFacts {
                carrier: carrier.map(Into::into),
                ..fact("b", "key", Some(Denied))
            },
        ]);
        refuse(&[row], FIRST, Some(1), DuplicateCallKey);
    }
}

#[test]
fn different_carriers_can_use_the_same_key() {
    let row = assistant(vec![call("a"), call("b")]).facts(vec![
        fact("a", "key", Some(Denied)),
        CallFacts {
            carrier: Some("synthetic-carrier".into()),
            ..fact("b", "key", Some(Denied))
        },
    ]);
    assert_eq!(check(&[row]), Ok(()));
}

#[test]
fn a_separate_result_with_the_wrong_id_is_refused_without_chat_text_in_the_error() {
    let rows = [
        assistant(vec![text(), call("synthetic private call ID")]),
        Row::new(
            FIRST + 1,
            Role::Tool,
            vec![result("synthetic private wrong ID")],
        ),
    ];
    let error = check(&rows).unwrap_err();
    assert_eq!(
        error,
        CallError {
            ordinal: FIRST + 1,
            block: Some(0),
            kind: UnmatchedSeparateResult
        }
    );
    assert_eq!(
        error.to_string(),
        "imported row 902, block 0: result names no call in the current turn"
    );
}

#[test]
fn empty_model_call_and_result_ids_are_refused() {
    let row = assistant(vec![call(""), result("")]);
    assert_eq!(inline_pairs(&row.message).count(), 0);
    refuse(&[row], FIRST, Some(0), EmptyCallId);
    refuse(
        &[assistant(vec![call("a"), result("")])],
        FIRST,
        Some(1),
        EmptyResultId,
    );
    refuse(
        &[
            assistant(vec![call("a")]),
            Row::new(FIRST + 1, Role::Tool, vec![result("")]),
        ],
        FIRST + 1,
        Some(0),
        EmptyResultId,
    );
}

#[test]
fn native_entry_facts_are_refused() {
    let mut row = assistant(vec![text()]);
    row.entry.native = true;
    refuse(&[row], FIRST, None, NativeRow);
}

#[test]
fn run_id_in_entry_facts_is_refused() {
    let mut row = assistant(vec![text()]);
    row.entry.run_id = Some("synthetic-run".into());
    refuse(&[row], FIRST, None, RunIdOnRow);
}

#[test]
fn facts_must_belong_to_their_row() {
    let row = assistant(vec![call("a")]).facts(vec![fact("a", "key", Some(Denied))]);
    let mut check = CallCheck::default();
    assert_eq!(
        check.push(ImportedRow {
            ordinal: FIRST + 1,
            ..row.view()
        }),
        Err(CallError {
            ordinal: FIRST + 1,
            block: None,
            kind: EntryFactsOrdinal
        })
    );
    let wrong_turn = TurnFacts {
        ordinal: FIRST + 1,
        calls: Vec::new(),
    };
    assert_eq!(
        check.push(ImportedRow {
            turn_facts: Some(&wrong_turn),
            ..row.view()
        }),
        Err(CallError {
            ordinal: FIRST,
            block: None,
            kind: TurnFactsOrdinal
        })
    );
}

#[test]
fn unique_id_facts_must_name_calls_without_repeating_an_entry() {
    let row = assistant(vec![call("a"), result("a")]).facts(vec![fact("b", "key-b", Some(Denied))]);
    refuse(&[row], FIRST, None, UnknownCallFact);
    let row = assistant(vec![call("a"), result("a")]).facts(vec![
        fact("a", "first-a", None),
        fact("a", "second-a", None),
    ]);
    refuse(&[row], FIRST, Some(0), DuplicateCallFact);
}

#[test]
fn a_group_cannot_start_with_a_result_row() {
    for role in [Role::Tool, Role::User] {
        let row = Row::new(FIRST, role, vec![result("a")]);
        refuse(&[row], FIRST, Some(0), ResultWithoutTurn);
    }
}

#[test]
fn tool_rows_must_have_only_results_and_at_least_one() {
    let rows = [
        assistant(vec![call("a")]),
        Row::new(FIRST + 1, Role::Tool, vec![]),
    ];
    refuse(&rows, FIRST + 1, None, EmptyToolRow);
    let rows = [
        assistant(vec![call("a")]),
        Row::new(FIRST + 1, Role::Tool, vec![result("a"), text()]),
    ];
    refuse(&rows, FIRST + 1, Some(1), NonResultOnToolRow);
}

#[test]
fn provider_state_is_not_user_result_text() {
    let provider_text = ContentBlock::TextWithState {
        text: "synthetic text".into(),
        provider_state: TextProviderState {
            format: TextProviderFormat::OpenAiResponses,
            data: "{}".into(),
        },
    };
    let rows = [
        assistant(vec![call("a")]),
        Row::new(FIRST + 1, Role::User, vec![result("a"), provider_text]),
    ];
    refuse(&rows, FIRST + 1, Some(1), InvalidUserResultBlock);
}

#[test]
fn an_unlisted_role_cannot_use_tool_blocks() {
    refuse(
        &[Row::new(FIRST, Role::User, vec![call("a")])],
        FIRST,
        Some(0),
        CallOutsideAssistant,
    );
    let row = Row::new(FIRST, Role::System, vec![result("a")]);
    refuse(&[row], FIRST, Some(0), ResultOutsideCarrier);
    let pair = Message::new(Role::User, vec![call("a"), result("a")]);
    assert_eq!(inline_pairs(&pair).count(), 0);
}

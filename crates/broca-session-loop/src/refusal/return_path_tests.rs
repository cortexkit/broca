use super::*;
use broca_protocol::content::{ToolCall, ToolOutput, ToolResult};
use broca_protocol::ids::{MessageId, ToolCallId};
use broca_protocol::request::ModelHandle;
use broca_session_store::record::{Assistant, EntryFacts, Input, Placement, Record, ToolReply};
use std::sync::Arc;

fn thinking(signature: &str) -> ContentBlock {
    ContentBlock::Reasoning {
        text: "thought".into(),
        signature: Some(signature.into()),
    }
}

fn text(text: &str) -> ContentBlock {
    ContentBlock::Text { text: text.into() }
}

fn call(id: &str) -> ContentBlock {
    ContentBlock::ToolCall(ToolCall {
        tool_call_id: ToolCallId(id.into()),
        tool_name: "read".into(),
        input: serde_json::json!({}).into(),
        thought_signature: None,
        provider_state: None,
    })
}

fn user(words: &str) -> Record {
    Record::Input(Input {
        media: Vec::new(),
        run_id: "r".into(),
        placement: Placement::RunInput,
        message: Arc::new(Message::new(Role::User, vec![text(words)])),
        written_at_ms: None,
        submission_id: None,
        notice: None,
        tags_v1: None,
        receipt_seq: None,
        pruned: Vec::new(),
    })
}

fn assistant(step: u64, content: Vec<ContentBlock>, fallback_reasoning: Vec<u32>) -> Record {
    Record::Assistant(Assistant {
        run_id: "r".into(),
        step_id: step,
        provider_message_id: MessageId(format!("p{step}")),
        message: Arc::new(Message::assistant_from(
            content,
            ModelHandle::new("anthropic", "claude-fable-5"),
        )),
        usage: None,
        written_at_ms: None,
        last_content_at_ms: None,
        budget_finalize: None,
        tags_v1: None,
        pruned: Vec::new(),
        fallback_reasoning,
    })
}

fn reply(id: &str) -> Record {
    Record::ToolReply(ToolReply {
        run_id: "r".into(),
        batch_id: Some("b".into()),
        result: ToolResult {
            tool_call_id: ToolCallId(id.into()),
            output: ToolOutput::Text { text: "ok".into() },
            cut: None,
            provider_error_code: None,
            refused: false,
            is_error: false,
        },
        finished_at_ms: None,
        tags_v1: None,
        media: Vec::new(),
    })
}

fn facts(ordinal: u64) -> Record {
    Record::EntryFacts(Arc::new(EntryFacts {
        send_id: None,
        named_speaker: None,
        kept_notice: None,
        client_message_id: None,
        sender: None,
        marks: None,
        no_display_facts: None,
        reasoning_summaries: Vec::new(),
        rich_ui: None,
        reply_method: None,
        imported_display: None,
        changed_by: Vec::new(),
        reply_cleaning: None,
        turn_end_word: None,
        runner_tag_base: None,
        legacy_view_seq: None,
        ordinal,
        written_at_ms: Some(1_000 + ordinal),
        tag_base: ordinal * 10,
        notice: None,
        usage: None,
        generated_under: None,
        native: true,
        render_tags: true,
        clean_reply: true,
        mid: format!("m{ordinal}"),
        run_id: None,
        created_at_ms: None,
        delivery_mode: None,
        delivery_tool_call_id: None,
        notices: Vec::new(),
    }))
}

/// The conversation `records` fold to, with entry facts for its first `with_facts` messages, and
/// the prompt a request copies from its window.
fn conversation(records: Vec<Record>, with_facts: u64) -> (Conversation, Vec<Message>) {
    let mut conversation = Conversation::new(false);
    for record in &records {
        conversation.apply(record).expect("the records fold");
    }
    for ordinal in 1..=with_facts {
        conversation.apply(&facts(ordinal)).expect("facts fold");
    }
    let prompt = conversation
        .held_messages()
        .expect("the window is held")
        .iter()
        .enumerate()
        .map(|(index, message)| {
            let mut message = Message::clone(message);
            message.ordinal = Some(index as u64);
            message
        })
        .collect();
    (conversation, prompt)
}

/// A turn: the user asks, the run's own model thinks and calls a tool, and a round step on a
/// fallback target answers after the result with thinking of its own.
fn round_after_own_thinking(marks: Vec<u32>) -> Vec<Record> {
    vec![
        user("read a"),
        assistant(1, vec![thinking("own"), call("c1")], Vec::new()),
        reply("c1"),
        assistant(2, vec![thinking("fallback"), text("done")], marks),
    ]
}

/// The target's thinking after the own model's in the same turn is left out, declared by its
/// entry id and stored position; everything else stays.
#[test]
fn fallback_thinking_after_own_thinking_in_a_turn_is_left_out() {
    let (conversation, mut prompt) = conversation(round_after_own_thinking(vec![0]), 4);
    let before = prompt.clone();
    let removed = strip(&conversation, &[], &mut prompt);
    assert_eq!(
        removed,
        [RemovedReasoning {
            mid: "m4".into(),
            part: 0,
        }]
    );
    assert_eq!(prompt[3].content, [text("done")]);
    assert_eq!(prompt[..3], before[..3]);
}

/// The conversation and prompt of [`conversation`], with the content of message `hidden` released
/// from memory: a compaction view hid the message before, and now the prompt sends it again.
fn hidden_before(records: Vec<Record>, hidden: u64) -> (Conversation, Vec<Message>) {
    let count = records.iter().filter(|record| places(record)).count() as u64;
    let (_, prompt) = conversation(records.clone(), count);
    let mut folded = Conversation::new(false);
    for (seq, record) in records.iter().enumerate() {
        folded.apply_at(Some(seq as u64 + 1), record).unwrap();
    }
    for ordinal in 1..=count {
        folded.apply(&facts(ordinal)).unwrap();
    }
    assert!(folded.release(hidden, &[0, 1, 2, 3]));
    assert!(folded.window_message(hidden).unwrap().is_released());
    (folded, prompt)
}

fn places(record: &Record) -> bool {
    matches!(
        record,
        Record::Input(_) | Record::Assistant(_) | Record::ToolReply(_)
    )
}

/// The target's thinking is still known by its place after its message left memory, and is left
/// out of the request that sends the message again. Other thinking at that place stays.
#[test]
fn fallback_thinking_of_a_message_hidden_before_is_left_out_too() {
    let mut records = round_after_own_thinking(vec![0]);
    records.push(user("next"));
    let (folded, sent) = hidden_before(records, 4);
    let mut prompt = sent.clone();
    let removed = strip(&folded, &[], &mut prompt);
    assert_eq!(
        removed,
        [RemovedReasoning {
            mid: "m4".into(),
            part: 0,
        }]
    );
    assert_eq!(prompt[3].content, [text("done")]);
    let mut other = sent;
    other[3].content[0] = thinking("other");
    assert!(strip(&folded, &[], &mut other).is_empty());
}

/// So is the run's own thinking in an answer that the target continued.
#[test]
fn a_continued_answer_hidden_before_still_holds_the_own_models_thinking() {
    let answer = |own| vec![own, text("first"), thinking("fallback"), text("rest")];
    let source = ModelHandle::new("anthropic", "claude-opus-5");
    for (first, holds) in [(thinking("own"), true), (text("plain"), false)] {
        let records = vec![
            user("explain"),
            assistant(1, answer(first), vec![2]),
            user("next"),
        ];
        let (folded, prompt) = hidden_before(records, 2);
        assert_eq!(
            latest_has_source_reasoning(&folded, &prompt, &source),
            holds
        );
    }
}

/// A user message starts a new turn, so the target's thinking leading it stays.
#[test]
fn fallback_thinking_leading_its_own_turn_stays() {
    let mut records = round_after_own_thinking(vec![0]);
    records.insert(3, user("and now?"));
    let (conversation, mut prompt) = conversation(records, 5);
    let before = prompt.clone();
    assert!(strip(&conversation, &[], &mut prompt).is_empty());
    assert_eq!(prompt, before);
}

/// Without marks (a state written by a build that didn't keep them) or without the entry's id,
/// nothing is left out of the request.
#[test]
fn missing_marks_or_ids_leave_everything_in() {
    for (marks, with_facts) in [(Vec::new(), 4), (vec![0], 0)] {
        let (conversation, mut prompt) = conversation(round_after_own_thinking(marks), with_facts);
        let before = prompt.clone();
        assert!(strip(&conversation, &[], &mut prompt).is_empty());
        assert_eq!(prompt, before);
    }
}

/// A message holding only the target's thinking keeps it: an assistant message can't be empty.
#[test]
fn a_message_holding_only_fallback_thinking_keeps_it() {
    let mut records = round_after_own_thinking(vec![0]);
    records[3] = assistant(2, vec![thinking("fallback")], vec![0]);
    let (conversation, mut prompt) = conversation(records, 4);
    assert!(strip(&conversation, &[], &mut prompt).is_empty());
    assert_eq!(prompt[3].content, [thinking("fallback")]);
}

/// A continuation joins the own model's thinking and the target's in one answer: the target's
/// part is left out, and the declared cache prefix moves with the blocks before it.
#[test]
fn a_continued_answer_loses_the_targets_thinking_after_the_own_models() {
    let records = vec![
        user("explain"),
        assistant(
            1,
            vec![
                thinking("own"),
                text("first"),
                thinking("fallback"),
                text("rest"),
            ],
            vec![2],
        ),
    ];
    let (conversation, mut prompt) = conversation(records, 2);
    prompt[1].cache_prefix_blocks = Some(4);
    let removed = strip(&conversation, &[], &mut prompt);
    assert_eq!(removed.len(), 1);
    assert_eq!(removed[0].part, 2);
    assert_eq!(
        prompt[1].content,
        [thinking("own"), text("first"), text("rest")]
    );
    assert_eq!(prompt[1].cache_prefix_blocks, Some(3));
}

/// A message the request sends rewritten (here a view dropped a block ahead of the marked one)
/// no longer lines up with the stored message, so its marks aren't applied: the own model's
/// thinking that moved to the marked position stays, and so does everything else.
#[test]
fn a_rewritten_message_keeps_every_block() {
    let records = vec![
        user("explain"),
        assistant(
            1,
            vec![
                thinking("own"),
                text("aside"),
                thinking("fallback"),
                thinking("own again"),
            ],
            vec![2],
        ),
    ];
    let (folded, mut prompt) = conversation(records, 2);
    prompt[1].content.remove(1);
    let before = prompt.clone();
    assert!(strip(&folded, &[], &mut prompt).is_empty());
    assert_eq!(prompt, before);
    assert_eq!(prompt[1].content[2], thinking("own again"));
    // Same length but another block where the mark points: not applied either.
    let (folded, mut prompt) = conversation(
        vec![
            user("explain"),
            assistant(1, vec![thinking("own"), thinking("fallback")], vec![1]),
        ],
        2,
    );
    prompt[1].content[1] = thinking("other");
    assert!(strip(&folded, &[], &mut prompt).is_empty());
}

/// A message whose blocks no longer line up with its stored marks counts every reasoning block it
/// sends as the run's own model's, even when the stored answer was the fallback target's alone,
/// so the target's marked thinking in a later message of the turn is left out. That errs toward
/// removing: only blocks the marks name as the target's are ever left out, so the own model's
/// signed thinking is never touched, and the request can't end up holding the target's thinking
/// after the own model's in one turn, which Anthropic rejects. The cost is at most cache bytes.
#[test]
fn an_unaligned_message_counts_as_the_own_models_and_later_marked_thinking_goes() {
    let records = vec![
        user("read a"),
        assistant(1, vec![thinking("fallback one"), call("c1")], vec![0]),
        reply("c1"),
        assistant(2, vec![thinking("fallback two"), text("done")], vec![0]),
    ];
    let (folded, mut prompt) = conversation(records, 4);
    // A rewrite leaves the first answer's marked block as other reasoning.
    prompt[1].content[0] = thinking("rewritten");
    let removed = strip(&folded, &[], &mut prompt);
    assert_eq!(
        removed,
        [RemovedReasoning {
            mid: "m4".into(),
            part: 0,
        }]
    );
    assert_eq!(prompt[1].content[0], thinking("rewritten"));
    assert_eq!(prompt[3].content, [text("done")]);
}

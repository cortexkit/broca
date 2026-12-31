//! Building durable entry facts for messages placed by the runner or by log recovery.

use broca_protocol::content::{ContentBlock, Role};
use broca_protocol::tags::compaction::{numbered_parts, numbered_parts_of, NumberingKind};
use broca_protocol::tags::{number_kinds, part_kind};

use crate::fold::conversation::{BlockKind, Conversation, HighMarks, WindowMessage};
use crate::fold::operations::Operations;
use crate::record::{EntryFacts, Input, Notice, Placement, Record};
use crate::session::highest_after;

/// The identity and baseline facts shared by placement writers. Optional display and run facts
/// belong to the writer that has evidence for them.
pub fn entry_facts(
    record: &Record,
    ordinal: u64,
    mid: String,
    written_at_ms: Option<u64>,
    tag_base: u64,
    render_tags: bool,
) -> EntryFacts {
    EntryFacts {
        ordinal,
        written_at_ms,
        tag_base,
        notice: None,
        usage: None,
        generated_under: None,
        native: native(record),
        render_tags,
        clean_reply: false,
        mid,
        run_id: None,
        created_at_ms: None,
        delivery_mode: None,
        delivery_tool_call_id: None,
        client_message_id: None,
        sender: None,
        marks: None,
        no_display_facts: None,
        reasoning_summaries: Vec::new(),
        rich_ui: None,
        reply_method: None,
        turn_end_word: None,
        imported_display: None,
        changed_by: Vec::new(),
        reply_cleaning: None,
        runner_tag_base: None,
        legacy_view_seq: None,
        notices: Vec::new(),
        named_speaker: None,
        send_id: None,
        kept_notice: None,
    }
}

/// A model step, a tool-results message or a notice from broca, rather than caller input.
pub fn native(record: &Record) -> bool {
    match record {
        Record::Input(input) => matches!(
            input.placement,
            Placement::BudgetNudge | Placement::DamageNotice | Placement::AnswerCheck
        ),
        Record::Assistant(_) | Record::ToolReply(_) => true,
        _ => false,
    }
}

/// Checks the shape of the reminder itself, also on transcript-only copies that have no step
/// start beside it. Only a fresh append can check the id against the run that is starting a step.
pub(crate) fn validate_answer_check_input(input: &Input) -> Result<(), &'static str> {
    if input.run_id.is_empty() {
        return Err("the answer-check input has no run id");
    }
    if input.message.role != Role::User {
        return Err("the answer-check input must have the user role");
    }
    let [ContentBlock::Text { text }] = input.message.content.as_slice() else {
        return Err("the answer-check input must contain one plain text block");
    };
    if text.len() > 2048 || text.trim().is_empty() {
        return Err("the answer-check text must be nonblank and at most 2048 bytes");
    }
    if input.notice.is_some()
        || input.submission_id.is_some()
        || input.tags_v1.is_some()
        || input.receipt_seq.is_some()
        || !input.pruned.is_empty()
        || !input.media.is_empty()
    {
        return Err("the answer-check input cannot carry notice, submission, tag, receipt, pruning or media fields");
    }
    Ok(())
}

pub fn runner_notice() -> Notice {
    Notice {
        sender: "broca".into(),
        template: None,
        answer_check: None,
    }
}

/// How many compaction part numbers a message takes, whether or not its content is held.
pub fn window_numbered_parts(message: &WindowMessage) -> u64 {
    numbered_parts_of(
        message.role(),
        message.blocks().map(|block| match block.kind() {
            BlockKind::Text | BlockKind::TextWithState if !block.text_empty() => {
                NumberingKind::Text
            }
            BlockKind::ToolCall => NumberingKind::ToolCall,
            _ => NumberingKind::Other,
        }),
    )
}

/// The highest part number a message shows in either numbering, from its `facts` and its place
/// in `conversation`. A runner's numbering also counts parts the compaction numbering doesn't,
/// under rules only the run's config states, so every part any rule numbers counts here. That
/// can only skip numbers, never repeat one.
fn highest_shown(conversation: &Conversation, facts: &EntryFacts) -> u64 {
    let (own, kinds): (u64, Vec<_>) = match conversation.open_tool_turn() {
        Some(message) if facts.ordinal == conversation.placed + 1 => (
            numbered_parts(message),
            message
                .content
                .iter()
                .map(|block| part_kind(message.role, block, None))
                .collect(),
        ),
        _ => match conversation.window_message(facts.ordinal) {
            Some(message) => (
                window_numbered_parts(message),
                message
                    .blocks()
                    .map(|block| block.runner_kind(message.role(), None))
                    .collect(),
            ),
            None => (0, Vec::new()),
        },
    };
    // Numbered from 0 as a run that shows numbers does, the last number is how many it gives.
    // `kinds` are few, so numbering them can't overflow.
    let runner = number_kinds(kinds, true, 0)
        .unwrap_or_default()
        .into_iter()
        .flatten()
        .max()
        .unwrap_or(0);
    let runner = facts
        .runner_tag_base
        .map_or(0, |base| base.saturating_add(own.max(runner)));
    highest_after(facts, || own).max(runner)
}

/// How far the part numbers of an archive have come once `conversation` holds `facts`, which it
/// has just folded, when they had come to `marks` before.
pub(crate) fn marks_after(
    conversation: &Conversation,
    marks: HighMarks,
    facts: &EntryFacts,
) -> HighMarks {
    marks.after(facts, || match conversation.open_tool_turn() {
        Some(message) if facts.ordinal == conversation.placed + 1 => numbered_parts(message),
        _ => conversation
            .window_message(facts.ordinal)
            .map_or(0, window_numbered_parts),
    })
}

/// Folds `record`, which `conversation` has just folded, into the highest part number an archive
/// session has given (see `SessionFacts::archive`). Every other session keeps the mark as its
/// enrollment and its reverts set it.
///
/// A chat can have given numbers to messages that are gone, above those of every message it
/// brings along. The start of its import names the highest one ever given, as the checkpoint its
/// run counts parts on from, and no message may get one of them again.
pub(crate) fn raise_tag_high(
    conversation: &Conversation,
    operations: &mut Operations,
    record: &Record,
) {
    if !conversation.session.archive {
        return;
    }
    let given = match record {
        Record::EntryFacts(facts) => highest_shown(conversation, facts),
        Record::RunStart(start) if start.imported_ids.is_some() => start
            .run_choices
            .as_ref()
            .and_then(|choices| {
                choices
                    .pointer("/config/computed_tags/checkpoint")?
                    .as_u64()
            })
            .unwrap_or(0),
        _ => return,
    };
    operations.tag_high_water = operations.tag_high_water.max(given);
}

/// The highest part number any message of the window shows, in either numbering.
pub(crate) fn window_tag_high(conversation: &Conversation) -> u64 {
    conversation
        .entries
        .iter()
        .chain(&conversation.open_entry)
        .filter_map(|entry| entry.facts.as_ref())
        .map(|facts| highest_shown(conversation, facts))
        .max()
        .unwrap_or(0)
}

/// The highest part number the session has taken: the highest number the newest entry lists, or
/// its base plus its numbered parts, or the marker's checkpoint with no window, never below the
/// enrollment or revert floor. An archive session keeps every number it gave in that floor, in
/// both numberings, those before its first message included, so sealed messages count too.
///
/// No other entry of the window needs a look: every entry's base is at or above all earlier
/// numbers, which an import checks for its rows (see `session::import::numbers`) and a message
/// numbered after this value keeps.
pub fn lifetime_tag_high(
    conversation: &Conversation,
    operations: &Operations,
) -> Result<u64, String> {
    let newest = match (&conversation.open_entry, conversation.open_tool_turn()) {
        (Some(entry), Some(message)) => {
            Some((conversation.placed + 1, numbered_parts(message), entry))
        }
        _ => conversation
            .messages
            .last()
            .zip(conversation.entries.last())
            .map(|(message, entry)| (conversation.placed, window_numbered_parts(message), entry)),
    };
    let high = match (newest, operations.enrolled.as_ref()) {
        // Enrollment counted older entries whose facts don't carry compaction numbers.
        (Some((ordinal, _, _)), Some(enrolled)) if ordinal <= enrolled.through_ordinal => {
            enrolled.tag_high
        }
        (Some((_, parts, entry)), _) => {
            let facts = entry
                .facts
                .as_ref()
                .ok_or("entry facts: the newest message has none")?;
            highest_after(facts, || parts)
        }
        (None, _) => conversation
            .marker
            .as_ref()
            .map_or(0, |marker| marker.checkpoint),
    };
    Ok(high.max(operations.tag_high_water))
}

/// The highest part number given before message `ordinal`, as [`lifetime_tag_high`] finds it for
/// the end of the session. Every window message before it has its facts.
pub(crate) fn tag_high_before(
    conversation: &Conversation,
    operations: &Operations,
    ordinal: u64,
) -> Result<u64, String> {
    let previous = ordinal - 1;
    let high = match (
        conversation.window_message(previous),
        operations.enrolled.as_ref(),
    ) {
        (_, Some(enrolled)) if previous <= enrolled.through_ordinal => enrolled.tag_high,
        (Some(message), _) => {
            let at = (previous - conversation.window_start()) as usize;
            let facts = conversation.entries[at]
                .facts
                .as_ref()
                .ok_or_else(|| format!("entry facts: message {previous} has none"))?;
            highest_after(facts, || window_numbered_parts(message))
        }
        (None, _) => conversation
            .marker
            .as_ref()
            .map_or(0, |marker| marker.checkpoint),
    };
    Ok(high.max(operations.tag_high_water))
}

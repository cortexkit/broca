//! Which rows after an assistant message hold the results of its tool calls.
//!
//! A broca run stores every result of a tool turn in the one tool message after the call. A
//! head import can store each result in a tool message of its own, so a turn's results span
//! several consecutive tool rows. Every reader that pairs calls with results (the compaction
//! projection, the request render, the delivery-only render and the memory release) resolves
//! the rows through [`TurnRows`], so they all agree on which rows belong to a turn.
//!
//! The first tool row after the call is the turn's, as it always was, whatever it holds. A
//! further row belongs only while the rows before it held nothing but results answering the
//! turn's calls and some calls are still unanswered, and only when every block of it answers
//! one of those remaining calls. A row that does not is a boundary: nothing past it is looked
//! at. Each further row answers at least one call, so a turn never spans more rows than it
//! made calls.

use std::collections::HashMap;

use crate::content::{ContentBlock, Message, Role};

/// The id for the `count`-th call that uses the model's id `source`, where a result in another row
/// has to find its call by the id alone: `<source>-<count>`, or that with the first further
/// number from 2 on that `taken` doesn't have. Every import of another runner's history gives the
/// same new ids.
pub fn repeated_call_id(source: &str, count: usize, taken: impl Fn(&str) -> bool) -> String {
    let id = format!("{source}-{count}");
    if !taken(&id) {
        return id;
    }
    (2usize..)
        .map(|further| format!("{id}-{further}"))
        .find(|id| !taken(id))
        .expect("only finitely many ids are taken")
}

/// The rows of one tool turn, fed one at a time in their physical order (see the module notes).
#[derive(Debug, Clone)]
pub struct TurnRows {
    /// How many results each call id still waits for.
    pending: HashMap<String, usize>,
    /// How many rows the turn holds so far.
    rows: usize,
    /// Whether a further row may still belong to the turn.
    open: bool,
}

impl TurnRows {
    /// The turn of `assistant`'s calls, before any row after it was looked at.
    pub fn new(assistant: &Message) -> Self {
        let mut pending = HashMap::new();
        for block in &assistant.content {
            if let ContentBlock::ToolCall(call) = block {
                *pending.entry(call.tool_call_id.0.clone()).or_insert(0) += 1;
            }
        }
        Self {
            pending,
            rows: 0,
            open: true,
        }
    }

    /// Whether `row`, the next row after the ones already accepted, belongs to the turn.
    pub fn accept(&mut self, row: &Message) -> bool {
        if !self.open || row.role != Role::Tool {
            self.open = false;
            return false;
        }
        if self.rows == 0 {
            // The first tool row belongs to the turn whatever it holds. Only a row of nothing but
            // results answering the turn's calls lets the turn go on past it.
            self.rows = 1;
            self.open = self.answers(row);
            if self.open {
                self.consume(row);
            }
            self.open &= !self.pending.is_empty();
            return true;
        }
        if !self.answers(row) {
            self.open = false;
            return false;
        }
        self.consume(row);
        self.rows += 1;
        self.open = !self.pending.is_empty();
        true
    }

    /// Whether a further row may still belong to the turn.
    pub fn wants_more(&self) -> bool {
        self.open
    }

    /// How many rows the turn holds so far.
    pub fn rows(&self) -> usize {
        self.rows
    }

    /// Whether every block of `row` is a result answering a call still waiting for one, with
    /// no call answered more often than it waits. An empty row answers nothing.
    fn answers(&self, row: &Message) -> bool {
        if row.content.is_empty() {
            return false;
        }
        let mut answered: HashMap<&str, usize> = HashMap::new();
        row.content.iter().all(|block| {
            let ContentBlock::ToolResult(result) = block else {
                return false;
            };
            let id = result.tool_call_id.0.as_str();
            let count = answered.entry(id).or_insert(0);
            *count += 1;
            self.pending.get(id).is_some_and(|left| *count <= *left)
        })
    }

    /// Takes the calls `row` answers off the pending ones; `row` was checked with
    /// [`Self::answers`].
    fn consume(&mut self, row: &Message) {
        for block in &row.content {
            if let ContentBlock::ToolResult(result) = block {
                let id = result.tool_call_id.0.as_str();
                if let Some(left) = self.pending.get_mut(id) {
                    *left -= 1;
                    if *left == 0 {
                        self.pending.remove(id);
                    }
                }
            }
        }
    }
}

/// How many of `following`, the rows after `assistant` in order, hold the results of its tool
/// calls: none when the first is not a tool row, one for a turn whose results share a row.
pub fn result_rows(assistant: &Message, following: &[Message]) -> usize {
    let Some(first) = following.first().filter(|first| first.role == Role::Tool) else {
        return 0;
    };
    // The usual turn: no tool row after the first, or a first row with at least as many blocks
    // as calls, which either answers every call or isn't wholly the turn's. Neither spans
    // further, so neither needs the pending calls counted.
    let calls = assistant
        .content
        .iter()
        .filter(|block| matches!(block, ContentBlock::ToolCall(_)))
        .count();
    if following.get(1).is_none_or(|next| next.role != Role::Tool) || first.content.len() >= calls {
        return 1;
    }
    let mut turn = TurnRows::new(assistant);
    for row in following {
        if !turn.accept(row) || !turn.wants_more() {
            break;
        }
    }
    turn.rows()
}

/// One call of a tool turn with the result that answers it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PairedResult {
    /// The call's block index in the assistant message.
    pub call: usize,
    /// The result's row among the turn's rows, from 0 for the first row after the call.
    pub row: usize,
    /// The result's block index in its row.
    pub block: usize,
}

/// Each tool call of `assistant` with the result in `rows` (the turn's rows, as
/// [`result_rows`] counts them) that answers it: by call id, the calls in their order taking
/// the results with their id in row and block order. A call without a result is left out.
pub fn paired_results(assistant: &Message, rows: &[Message]) -> Vec<PairedResult> {
    let mut queues: HashMap<&str, std::collections::VecDeque<(usize, usize)>> = HashMap::new();
    for (row, message) in rows.iter().enumerate() {
        for (block, content) in message.content.iter().enumerate() {
            if let ContentBlock::ToolResult(result) = content {
                queues
                    .entry(result.tool_call_id.0.as_str())
                    .or_default()
                    .push_back((row, block));
            }
        }
    }
    assistant
        .content
        .iter()
        .enumerate()
        .filter_map(|(call, block)| match block {
            ContentBlock::ToolCall(tool_call) => queues
                .get_mut(tool_call.tool_call_id.0.as_str())
                .and_then(std::collections::VecDeque::pop_front)
                .map(|(row, block)| PairedResult { call, row, block }),
            _ => None,
        })
        .collect()
}

#[cfg(test)]
#[path = "tool_turn_tests.rs"]
mod tests;

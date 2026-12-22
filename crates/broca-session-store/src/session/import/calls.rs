//! Tool-call outcomes in one imported group of a sealed archive.

#![cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "archive preparation and sealing do not call this yet"
    )
)]

use std::collections::{HashMap, HashSet};
use std::fmt;

use broca_protocol::content::{ContentBlock, Message, Role};
use broca_protocol::ids::ToolCallId;

use crate::record::{CallFacts, EntryFacts, TurnFacts};

/// A row and its facts, already gathered in record order by the caller.
pub(in crate::session) struct ImportedRow<'a> {
    pub ordinal: u64,
    pub message: &'a Message,
    pub entry_facts: &'a EntryFacts,
    pub turn_facts: Option<&'a TurnFacts>,
}

#[derive(Debug, PartialEq, Eq)]
pub(in crate::session) struct CallError {
    pub ordinal: u64,
    /// Zero-based original block position, absent for facts with no corresponding block
    /// and for row-level violations.
    pub block: Option<usize>,
    pub kind: CallErrorKind,
}

#[derive(Debug, PartialEq, Eq)]
pub(in crate::session) enum CallErrorKind {
    EntryFactsOrdinal,
    TurnFactsOrdinal,
    NativeRow,
    RunIdOnRow,
    CallOutsideAssistant,
    ResultOutsideCarrier,
    EmptyCallId,
    EmptyResultId,
    InlineResultNotAdjacent,
    InlineResultIdMismatch,
    EmptyToolRow,
    NonResultOnToolRow,
    InvalidUserResultBlock,
    ResultWithoutTurn,
    MixedResultForms,
    RepeatedIdWithSeparateResults,
    UnmatchedSeparateResult,
    DuplicateResult,
    MissingOutcome,
    UnknownCallFact,
    DuplicateCallFact,
    MissingPositionalCallFact,
    PositionalCallFactMismatch,
    EmptyCallKey,
    DuplicateCallKey,
}

impl fmt::Display for CallError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        use CallErrorKind::*;

        write!(f, "imported row {}", self.ordinal)?;
        if let Some(block) = self.block {
            write!(f, ", block {block}")?;
        }
        let reason = match self.kind {
            EntryFactsOrdinal => "entry facts belong to a different row",
            TurnFactsOrdinal => "turn facts belong to a different row",
            NativeRow => "entry facts mark the row as native",
            RunIdOnRow => "entry facts name an owning run",
            CallOutsideAssistant => "only assistant rows may make tool calls",
            ResultOutsideCarrier => "this role may not carry tool results",
            EmptyCallId => "tool call has no model call ID",
            EmptyResultId => "tool result has no model call ID",
            InlineResultNotAdjacent => "inline result does not immediately follow a call",
            InlineResultIdMismatch => "inline result does not match the preceding call's ID",
            EmptyToolRow => "tool row holds no results",
            NonResultOnToolRow => "tool row holds a block other than a result",
            InvalidUserResultBlock => {
                "user result row holds a block other than text, media or a result"
            }
            ResultWithoutTurn => "separate result follows no tool turn",
            MixedResultForms => "tool turn mixes inline and separate results",
            RepeatedIdWithSeparateResults => "separate results cannot resolve repeated call IDs",
            UnmatchedSeparateResult => "result names no call in the current turn",
            DuplicateResult => "call already has a result",
            MissingOutcome => "call has neither a result nor an unanswered reason",
            UnknownCallFact => "turn facts name a call the row does not make",
            DuplicateCallFact => "turn facts name the same call twice",
            MissingPositionalCallFact => {
                "row with repeated call IDs lacks keyed facts for this call"
            }
            PositionalCallFactMismatch => "turn facts do not match this call's ID in block order",
            EmptyCallKey => "call facts hold an empty key",
            DuplicateCallKey => "call key and carrier are already used on this row",
        };
        write!(f, ": {reason}")
    }
}

impl std::error::Error for CallError {}

/// Adjacent matching inline pairs, as zero-based (call, result) block positions in source order.
pub(in crate::session) fn inline_pairs(
    message: &Message,
) -> impl Iterator<Item = (usize, usize)> + '_ {
    message
        .content
        .windows(2)
        .enumerate()
        .filter_map(|(block, pair)| match pair {
            [ContentBlock::ToolCall(call), ContentBlock::ToolResult(result)]
                if message.role == Role::Assistant
                    && !call.tool_call_id.0.is_empty()
                    && call.tool_call_id == result.tool_call_id =>
            {
                Some((block, block + 1))
            }
            _ => None,
        })
}

/// Checks one import group in row order. Keep the same checker across batches, with the
/// source rows borrowed for the duration of the check. Discard the checker if `push` returns
/// an error.
#[derive(Default)]
pub(in crate::session) struct CallCheck<'a> {
    turn: Option<Turn<'a>>,
}

impl<'a> CallCheck<'a> {
    pub(in crate::session) fn push(&mut self, row: ImportedRow<'a>) -> Result<(), CallError> {
        use CallErrorKind::*;

        let row_error = |kind| error(row.ordinal, None, kind);
        if row.entry_facts.ordinal != row.ordinal {
            return Err(row_error(EntryFactsOrdinal));
        }
        if row.entry_facts.native {
            return Err(row_error(NativeRow));
        }
        if row.entry_facts.run_id.is_some() {
            return Err(row_error(RunIdOnRow));
        }
        let facts = if let Some(facts) = row.turn_facts {
            if facts.ordinal != row.ordinal {
                return Err(row_error(TurnFactsOrdinal));
            }
            facts.calls.as_slice()
        } else {
            &[]
        };

        let separate = row.message.role == Role::Tool
            || (row.message.role == Role::User
                && row
                    .message
                    .content
                    .iter()
                    .any(|block| matches!(block, ContentBlock::ToolResult(_))));
        if separate {
            if !facts.is_empty() {
                return Err(row_error(UnknownCallFact));
            }
            return self.separate_results(&row);
        }

        self.check_closed()?;
        let mut turn = Turn::read_calls(&row)?;
        turn.check_facts(facts)?;
        self.turn = (!turn.calls.is_empty()).then_some(turn);
        Ok(())
    }

    /// Refuses an unfinished call at the end of the group, not at a batch boundary.
    pub(in crate::session) fn finish(self) -> Result<(), CallError> {
        self.check_closed()
    }

    fn check_closed(&self) -> Result<(), CallError> {
        self.turn.as_ref().map_or(Ok(()), Turn::check_closed)
    }

    fn separate_results(&mut self, row: &ImportedRow<'_>) -> Result<(), CallError> {
        use CallErrorKind::*;

        let content = &row.message.content;
        if content.is_empty() {
            return Err(error(row.ordinal, None, EmptyToolRow));
        }
        for (block, part) in content.iter().enumerate() {
            let at = |kind| error(row.ordinal, Some(block), kind);
            match part {
                ContentBlock::ToolResult(result) => {
                    let Some(turn) = &mut self.turn else {
                        return Err(at(ResultWithoutTurn));
                    };
                    turn.answer(&result.tool_call_id).map_err(at)?;
                }
                ContentBlock::Text { .. } | ContentBlock::Media(_)
                    if row.message.role == Role::User => {}
                _ if row.message.role == Role::Tool => return Err(at(NonResultOnToolRow)),
                _ => return Err(at(InvalidUserResultBlock)),
            }
        }
        Ok(())
    }
}

fn error(ordinal: u64, block: Option<usize>, kind: CallErrorKind) -> CallError {
    CallError {
        ordinal,
        block,
        kind,
    }
}

struct Turn<'a> {
    ordinal: u64,
    calls: Vec<Call<'a>>,
    by_id: HashMap<&'a ToolCallId, usize>,
    repeated: bool,
    has_inline: bool,
}

struct Call<'a> {
    id: &'a ToolCallId,
    block: usize,
    has_result: bool,
    // A result can be a runner's message to the model even though the tool itself never answered.
    has_reason: bool,
}

impl<'a> Turn<'a> {
    fn read_calls(row: &ImportedRow<'a>) -> Result<Self, CallError> {
        use CallErrorKind::*;

        let mut turn = Self {
            ordinal: row.ordinal,
            calls: Vec::new(),
            by_id: HashMap::new(),
            repeated: false,
            has_inline: false,
        };
        let mut pairs = inline_pairs(row.message).peekable();
        for (block, part) in row.message.content.iter().enumerate() {
            let at = |kind| error(row.ordinal, Some(block), kind);
            match part {
                ContentBlock::ToolCall(call) => {
                    if row.message.role != Role::Assistant {
                        return Err(at(CallOutsideAssistant));
                    }
                    let id = &call.tool_call_id;
                    if id.0.is_empty() {
                        return Err(at(EmptyCallId));
                    }
                    turn.repeated |= turn.by_id.insert(id, turn.calls.len()).is_some();
                    turn.calls.push(Call {
                        id,
                        block,
                        has_result: pairs.peek().is_some_and(|&(call, _)| call == block),
                        has_reason: false,
                    });
                }
                ContentBlock::ToolResult(result) => {
                    if row.message.role != Role::Assistant {
                        return Err(at(ResultOutsideCarrier));
                    }
                    if result.tool_call_id.0.is_empty() {
                        return Err(at(EmptyResultId));
                    }
                    if pairs.next().is_none_or(|(_, result)| result != block) {
                        let preceding_call = block.checked_sub(1).is_some_and(|previous| {
                            matches!(row.message.content[previous], ContentBlock::ToolCall(_))
                        });
                        return Err(at(if preceding_call {
                            InlineResultIdMismatch
                        } else {
                            InlineResultNotAdjacent
                        }));
                    }
                    turn.has_inline = true;
                }
                _ => {}
            }
        }
        Ok(turn)
    }

    fn check_facts(&mut self, facts: &[CallFacts]) -> Result<(), CallError> {
        use CallErrorKind::*;

        let mut matched = HashSet::new();
        let mut keys = HashSet::new();
        for (index, fact) in facts.iter().enumerate() {
            // Separate rows can only name a call by ID. On a row with repeated IDs, only the
            // ordered list of facts can distinguish the calls, even if some have inline results.
            let call = if self.repeated {
                self.calls.get_mut(index)
            } else {
                self.by_id
                    .get(&fact.tool_call_id)
                    .map(|&i| &mut self.calls[i])
            }
            .ok_or_else(|| error(self.ordinal, None, UnknownCallFact))?;
            let at = |kind| error(self.ordinal, Some(call.block), kind);
            if call.id != &fact.tool_call_id {
                return Err(at(PositionalCallFactMismatch));
            }
            if !matched.insert(call.block) {
                return Err(at(DuplicateCallFact));
            }
            if fact.call_key.is_empty() {
                return Err(at(EmptyCallKey));
            }
            if !keys.insert((fact.call_key.as_str(), fact.carrier.as_deref())) {
                return Err(at(DuplicateCallKey));
            }
            call.has_reason = fact.unanswered.is_some();
        }
        if let (true, Some(call)) = (self.repeated, self.calls.get(facts.len())) {
            return Err(error(
                self.ordinal,
                Some(call.block),
                MissingPositionalCallFact,
            ));
        }
        Ok(())
    }

    fn check_closed(&self) -> Result<(), CallError> {
        match self
            .calls
            .iter()
            .find(|call| !call.has_result && !call.has_reason)
        {
            None => Ok(()),
            Some(call) => Err(error(
                self.ordinal,
                Some(call.block),
                CallErrorKind::MissingOutcome,
            )),
        }
    }

    fn answer(&mut self, id: &ToolCallId) -> Result<(), CallErrorKind> {
        use CallErrorKind::*;

        if id.0.is_empty() {
            return Err(EmptyResultId);
        }
        if self.has_inline {
            return Err(MixedResultForms);
        }
        if self.repeated {
            return Err(RepeatedIdWithSeparateResults);
        }
        let &index = self.by_id.get(id).ok_or(UnmatchedSeparateResult)?;
        let call = &mut self.calls[index];
        if call.has_result {
            return Err(DuplicateResult);
        }
        call.has_result = true;
        Ok(())
    }
}

#[cfg(test)]
mod tests;

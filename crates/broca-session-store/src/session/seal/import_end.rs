//! Sealing the end of an imported history: the whole window of a session that holds only closed
//! imported groups leaves the open log in one cut, so the session's next log starts with nothing
//! but its checkpoint.
//!
//! An archive session holds an import and nothing else, and reads it back from sealed history.
//! An ordinary cut can't do this: it must name a record that starts an entry, so it always keeps
//! at least one message, and it prunes finished runs' opaque reasoning from what it seals. This
//! cut names the open log's next seq, the first seq no record holds, so every transcript record is
//! sealed, and it prunes nothing: the archive keeps every byte the import stored.
//!
//! It refuses before it writes anything unless the open log holds only whole imported groups, as
//! [`Session::append_import`] writes them: a seeded run's start naming its id map, then imported
//! input rows each followed by its entry facts (and the turn facts of its calls, when it has any),
//! then the run's completed end, with no facts claiming a row was written by a run broca executed.
//! Every tool call an imported assistant row makes must have a non-empty id and be answered by
//! exactly one result block with that id in the tool rows right after it; the results may come
//! in any order of calls and be split over any number of rows, and no turn facts may mark an
//! answered call unanswered. The checks read only the open log and the session's folded state,
//! never sealed history.
//!
//! In a session [`Session::create_at_ordinal`] made, the open log is checked instead by the rules
//! its imports were checked by (`import::archive`), with the id maps those imports stored. They
//! also allow a call answered on its own row or by a user row, a call without a result whose turn
//! facts say why it has none (`CallFacts::unanswered`), and rows with display facts
//! (`EntryFacts::imported_display`), which are checked again as stored.

use broca_protocol::caller::RunFinishReason;
use broca_protocol::content::{ContentBlock, Message, Role};
use broca_protocol::ids::ToolCallId;

use crate::backend::SessionBackend;
use crate::head::Residence;
use crate::record::{ChangeKind, EntryFacts, Placement, Record, Stream, TurnFacts};

use super::{Carry, Pruning, Sealed, Session, SessionError};

impl<B: SessionBackend> Session<B> {
    /// Seals the whole window of a session whose open log holds only closed imported groups (see
    /// the module doc), with nothing pruned. Afterwards no message is in the window, which starts
    /// at the ordinal after the last one placed, and the new open log holds only its checkpoint.
    /// The change is an ordinary cut (`ChangeKind::Cut`) at the open log's next seq, written,
    /// committed and undone after a failure as every seal is.
    ///
    /// Refuses with nothing written when the writer is poisoned or a change is open, when the
    /// session isn't held here, when the session names compaction views a seal would have to
    /// carry, when queued or pending work or an unfinished, non-seeded or non-imported run is
    /// left, when a tool turn is open, and when the open log holds anything but whole imported
    /// groups, or none.
    pub async fn seal_import_end(&mut self, now_ms: u64) -> Result<Sealed, SessionError> {
        // Sealing owns several copies of folded state; keep that future off callers' stacks.
        Box::pin(async move {
            if self.poisoned {
                return Err(SessionError::Poisoned);
            }
            if self.operations.open_change.is_some() {
                return Err(SessionError::ChangeOpen);
            }
            if !matches!(self.head.residence, Residence::Local(())) {
                return Err(refused("the session isn't held here"));
            }
            self.check_views_carried(&Carry::default())?;
            let run_id = self.check_import_end_state()?;
            let open = if self.head.takes_imported_displays() {
                self.read_imported_log().await?
            } else {
                self.read_open_log().await?
            };
            let (records, _, checkpoint) = &open;
            let placed = checkpoint.conversation.placed;
            let closed = if self.head.start.is_some() {
                let ids = checkpoint.operational.imported_ids.as_ref();
                let (run_id, placed) = self
                    .check_archive_log(&checkpoint.conversation, ids, records, refused)
                    .await?;
                ClosedImports { run_id, placed }
            } else {
                closed_imports(records, placed)?
            };
            if closed.run_id != run_id {
                return Err(refused(
                    "the session's latest run isn't the last imported group's",
                ));
            }
            if closed.placed != self.conversation.placed {
                return Err(refused(format!(
                    "the imported rows place through message {}, the session through {}",
                    closed.placed, self.conversation.placed
                )));
            }
            let cut = self.encoder.next_seq();
            self.seal_read(
                ChangeKind::Cut,
                Some(cut),
                Pruning::Nothing,
                &Carry::default(),
                open,
                now_ms,
            )
            .await
        })
        .await
    }

    /// The folded state an import's end may be sealed from: a finished seeded run, and no work
    /// waiting to run or be placed. Returns the run's id.
    fn check_import_end_state(&self) -> Result<String, SessionError> {
        let operations = &self.operations;
        let Some(run) = operations.run.as_ref().filter(|run| run.seeded) else {
            return Err(refused("the session's latest run isn't a seeded import"));
        };
        if run.finished.is_none() || operations.run_going {
            return Err(refused("the seeded run hasn't finished"));
        }
        if self.work_waits() {
            return Err(refused("work is still waiting to run or be placed"));
        }
        if self.conversation.open_tool_turn().is_some() {
            return Err(refused("a tool turn is open"));
        }
        Ok(run.run_id.clone())
    }

    /// Whether the session still owes work after its last run: something to run, to answer or to
    /// place.
    pub(in crate::session) fn work_waits(&self) -> bool {
        let operations = &self.operations;
        let of_run = operations.run.as_ref().is_some_and(|run| {
            run.paused.is_some()
                || run.open_batch.is_some()
                || !run.pending_steers.is_empty()
                || !run.unknown.is_empty()
        });
        of_run || !operations.queue.is_empty() || operations.ordered_next.is_some()
    }
}

/// A refusal: nothing was written.
fn refused(reason: impl std::fmt::Display) -> SessionError {
    SessionError::Fold(format!("an import's end can't be sealed: {reason}"))
}

/// What the open log's closed imported groups place.
#[derive(Debug)]
struct ClosedImports {
    /// The last group's run.
    run_id: String,
    /// The ordinal of the last message placed.
    placed: u64,
}

/// Checks that `records`, an open log whose checkpoint had placed `placed` messages, holds only
/// whole imported groups, at least one, and no other transcript record (see the module doc).
fn closed_imports(records: &[(u64, Record)], placed: u64) -> Result<ClosedImports, SessionError> {
    let mut placed = placed;
    let mut group: Option<Group<'_>> = None;
    let mut last = None;
    for (seq, record) in records {
        match record {
            Record::RunStart(start) => {
                if group.is_some() {
                    return Err(refused(format!(
                        "run start {seq} is inside an imported group"
                    )));
                }
                if start.seeded != Some(true) || start.imported_ids.is_none() {
                    return Err(refused(format!(
                        "run start {seq} doesn't start an imported group"
                    )));
                }
                group = Some(Group::new(&start.run_id));
            }
            Record::RunEnd(end) => {
                let Some(mut ended) = group.take() else {
                    return Err(refused(format!("run end {seq} ends no imported group")));
                };
                if end.run_id != ended.run_id {
                    return Err(refused(format!("run end {seq} ends another run")));
                }
                if end.reason != RunFinishReason::Completed || end.error.is_some() {
                    return Err(refused(format!("run end {seq} didn't complete its import")));
                }
                ended.close_row()?;
                ended.close_turn()?;
                if !ended.placed_any {
                    return Err(refused(format!("the group ending at {seq} placed nothing")));
                }
                last = Some(ended.run_id.to_owned());
            }
            Record::Input(input) => {
                let Some(open) = group.as_mut() else {
                    return Err(refused(format!("input {seq} is outside an imported group")));
                };
                if input.placement != Placement::Imported || input.run_id != open.run_id {
                    return Err(refused(format!(
                        "input {seq} isn't the group's imported row"
                    )));
                }
                placed += 1;
                open.row(placed, &input.message)?;
            }
            Record::EntryFacts(facts) => {
                let Some(open) = group.as_mut() else {
                    return Err(refused(format!(
                        "facts {seq} are outside an imported group"
                    )));
                };
                open.entry_facts(facts)?;
            }
            Record::TurnFacts(turn) => {
                let Some(open) = group.as_mut() else {
                    return Err(refused(format!(
                        "turn facts {seq} are outside an imported group"
                    )));
                };
                open.turn_facts(turn)?;
            }
            other if other.stream() == Stream::Transcript => {
                return Err(refused(format!(
                    "{} {seq} isn't imported history",
                    other.name()
                )));
            }
            // Writer and change records, and other session records, between groups; the work a
            // run does never comes without a run start, and its state is checked from the fold.
            other => {
                if group.is_some() {
                    return Err(refused(format!(
                        "{} {seq} is inside an imported group",
                        other.name()
                    )));
                }
            }
        }
    }
    if group.is_some() {
        return Err(refused("the last imported group has no end"));
    }
    let Some(run_id) = last else {
        return Err(refused("the open log holds no imported group"));
    };
    Ok(ClosedImports { run_id, placed })
}

/// An imported group being checked.
struct Group<'a> {
    run_id: &'a str,
    placed_any: bool,
    /// The last row, until its facts are checked.
    row: Option<Row<'a>>,
    /// The latest assistant row's calls, until its results are checked.
    turn: Option<Turn<'a>>,
}

/// An imported row whose facts are due.
struct Row<'a> {
    ordinal: u64,
    /// The calls an assistant row makes.
    calls: Vec<&'a ToolCallId>,
    entry_facts: bool,
    turn_facts: bool,
}

/// An assistant row's calls and which of them the tool rows after it answered.
struct Turn<'a> {
    ordinal: u64,
    calls: Vec<&'a ToolCallId>,
    answered: Vec<bool>,
}

impl<'a> Group<'a> {
    fn new(run_id: &'a str) -> Self {
        Self {
            run_id,
            placed_any: false,
            row: None,
            turn: None,
        }
    }

    /// Checks the row placed at `ordinal` against the tool turn before it, and opens its own.
    fn row(&mut self, ordinal: u64, message: &'a Message) -> Result<(), SessionError> {
        self.close_row()?;
        self.placed_any = true;
        let mut calls = Vec::new();
        if message.role == Role::Tool {
            let Some(turn) = self.turn.as_mut() else {
                return Err(refused(format!(
                    "tool row {ordinal} follows no call it could answer"
                )));
            };
            if message.content.is_empty() {
                return Err(refused(format!("tool row {ordinal} holds no result")));
            }
            for block in &message.content {
                let ContentBlock::ToolResult(result) = block else {
                    return Err(refused(format!(
                        "tool row {ordinal} holds something besides tool results"
                    )));
                };
                turn.answer(&result.tool_call_id, ordinal)?;
            }
        } else {
            self.close_turn()?;
            for block in &message.content {
                match block {
                    ContentBlock::ToolResult(_) => {
                        return Err(refused(format!("row {ordinal} isn't a tool row")));
                    }
                    ContentBlock::ToolCall(call) if call.tool_call_id.0.is_empty() => {
                        return Err(refused(format!("row {ordinal} makes a call without an id")));
                    }
                    ContentBlock::ToolCall(call) => calls.push(&call.tool_call_id),
                    _ => {}
                }
            }
            if !calls.is_empty() {
                if message.role != Role::Assistant {
                    return Err(refused(format!("row {ordinal} makes calls")));
                }
                if calls
                    .iter()
                    .enumerate()
                    .any(|(at, id)| calls[..at].contains(id))
                {
                    return Err(refused(format!("row {ordinal} repeats a call id")));
                }
                self.turn = Some(Turn {
                    ordinal,
                    calls: calls.clone(),
                    answered: vec![false; calls.len()],
                });
            }
        }
        self.row = Some(Row {
            ordinal,
            calls,
            entry_facts: false,
            turn_facts: false,
        });
        Ok(())
    }

    fn entry_facts(&mut self, facts: &EntryFacts) -> Result<(), SessionError> {
        let ordinal = facts.ordinal;
        let row = self.facts_row(ordinal)?;
        if row.entry_facts {
            return Err(refused(format!("message {ordinal} has its facts twice")));
        }
        // An imported row was never written by a run broca executed.
        if facts.native || facts.run_id.is_some() {
            return Err(refused(format!(
                "message {ordinal}'s facts are an executed run's"
            )));
        }
        row.entry_facts = true;
        Ok(())
    }

    fn turn_facts(&mut self, turn: &TurnFacts) -> Result<(), SessionError> {
        let ordinal = turn.ordinal;
        let row = self.facts_row(ordinal)?;
        if row.turn_facts {
            return Err(refused(format!(
                "message {ordinal} has its turn facts twice"
            )));
        }
        row.turn_facts = true;
        for (at, call) in turn.calls.iter().enumerate() {
            let named = &call.tool_call_id;
            let made = row.calls.contains(&named);
            if !made || turn.calls[..at].iter().any(|c| &c.tool_call_id == named) {
                return Err(refused(format!(
                    "message {ordinal}'s turn facts name a call it doesn't make"
                )));
            }
            // Every call of a closed group has its result, so none may read as unanswered.
            if call.unanswered.is_some() {
                return Err(refused(format!(
                    "message {ordinal}'s turn facts mark a call unanswered"
                )));
            }
        }
        Ok(())
    }

    /// The row facts for `ordinal` belong to: the last row placed.
    fn facts_row(&mut self, ordinal: u64) -> Result<&mut Row<'a>, SessionError> {
        match self.row.as_mut() {
            Some(row) if row.ordinal == ordinal => Ok(row),
            _ => Err(refused(format!(
                "facts for message {ordinal} don't follow its row"
            ))),
        }
    }

    /// Every row needs its entry facts before the next row or the group's end.
    fn close_row(&mut self) -> Result<(), SessionError> {
        match self.row.take() {
            Some(row) if !row.entry_facts => Err(refused(format!(
                "message {} has no entry facts",
                row.ordinal
            ))),
            _ => Ok(()),
        }
    }

    /// Every call needs its results before the next non-tool row or the group's end.
    fn close_turn(&mut self) -> Result<(), SessionError> {
        match self.turn.take() {
            Some(turn) if turn.answered.contains(&false) => Err(refused(format!(
                "a call message {} makes has no result",
                turn.ordinal
            ))),
            _ => Ok(()),
        }
    }
}

impl Turn<'_> {
    /// The result block for `id` in the tool row placed at `ordinal`: each call the turn makes
    /// takes exactly one.
    fn answer(&mut self, id: &ToolCallId, ordinal: u64) -> Result<(), SessionError> {
        if id.0.is_empty() {
            return Err(refused(format!(
                "tool row {ordinal} holds a result without a call id"
            )));
        }
        let Some(at) = self.calls.iter().position(|call| *call == id) else {
            return Err(refused(format!(
                "tool row {ordinal} answers a call message {} doesn't make",
                self.ordinal
            )));
        };
        if self.answered[at] {
            return Err(refused(format!(
                "tool row {ordinal} answers a call that already has its result"
            )));
        }
        self.answered[at] = true;
        Ok(())
    }
}

#[cfg(test)]
mod tests;

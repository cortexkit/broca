//! What an import into an archive session must satisfy.
//!
//! The id map an import stores replaces the one before it as the session's only map, and
//! neither a stored map nor a stored row is ever rewritten. A map that lost an earlier id, a row
//! that no id resolves to, a call without an outcome, or a part number that names an earlier part
//! too would stay that way. So the whole import is checked before any of it is stored, and the
//! seal of the archive checks what the open log holds again, by the same rules.
//!
//! An import's run start also has to name a compaction plan version, as one of broca's own
//! imports does. A session whose first run names none can only take a compaction provider while
//! its window holds every message from message 1 on, and numbers its parts anew then. An archive
//! that starts later could never take one, and any other would lose the numbers it was given.
//!
//! A session from the other constructors isn't checked here: what it accepted before archives
//! existed, it still accepts.
//!
//! A chat that moves here and goes on is imported by the same rules into a session that isn't an
//! archive, though it starts and is numbered like one ([`Kind::GoesOn`]). It takes three things
//! that would be damage in a sealed part:
//!
//! - A text that went out with a tool result, as the record that puts it into the next request.
//!   No model is sent a sealed message, so there the text stands only in the facts for readers.
//! - Ids of the form this store mints. The messages keep the ids they had, and a chat that ran
//!   here before got them from another session. Its rows are found through the id map, which
//!   such a session asks about these ids too. A row the import adds may also have the id this
//!   session mints for it.
//! - No row at all, when every message of the chat is sealed.

use std::collections::HashMap;

use broca_protocol::caller::RunFinishReason;
use broca_protocol::content::{ContentBlock, Message};
use broca_protocol::ids::ToolCallId;
use broca_protocol::json::Json;
use broca_protocol::tags::compaction::numbered_parts;

use super::super::read::minted_seq;
use super::calls::{CallCheck, ImportedRow};
use super::is_broca_id_form;
use super::numbers::{part_numbers, HighMarks, NumberedRow};
use crate::head::SessionStart;
use crate::imported_display;
use crate::record::{
    EntryFacts, ImportedId, ImportedIdMap, ImportedIds, Input, Placement, Record, Stream, TurnFacts,
};

/// What an import is written into.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::session) enum Kind {
    /// A sealed part of a chat, which nothing but further imports is ever added to.
    Archive,
    /// The session in which the chat goes on.
    GoesOn,
}

/// A whole imported group: a seeded run's start naming the import's id map, its rows with their
/// facts, and the run's completed end.
#[derive(Debug)]
pub(in crate::session) struct Group<'a> {
    pub(in crate::session) run_id: &'a str,
    pub(in crate::session) ids: &'a ImportedIds,
    /// The rows. Only a session that goes on takes a group without any.
    rows: Vec<GroupRow<'a>>,
    /// For each row with display facts, the position of its entry facts among the records, and
    /// the value to store in them.
    pub(in crate::session) displays: Vec<(usize, Json)>,
}

#[derive(Debug)]
struct GroupRow<'a> {
    ordinal: u64,
    mid: &'a str,
    /// The seq of the row's entry facts, which an id minted here names.
    facts_seq: u64,
}

impl Group<'_> {
    /// The ordinal of the group's last row, or `None` when it placed none.
    pub(in crate::session) fn last(&self) -> Option<u64> {
        self.rows.last().map(|row| row.ordinal)
    }
}

/// Reads `records`, each with its seq, as imported groups whose first row takes the ordinal
/// after `placed` and the part numbers after `marks`, and checks each group. Between groups only
/// ledger records may come. An error says what is wrong.
pub(in crate::session) fn groups<'a>(
    kind: Kind,
    placed: u64,
    marks: HighMarks,
    records: impl Iterator<Item = (u64, &'a Record)>,
) -> Result<Vec<Group<'a>>, String> {
    let mut placed = placed;
    let mut marks = marks;
    let mut groups = Vec::new();
    let mut open: Option<OpenGroup<'a>> = None;
    for (position, (seq, record)) in records.enumerate() {
        match (record, open.as_mut()) {
            (Record::RunStart(_), Some(_)) => {
                return Err(format!("run start {seq} is inside an imported group"));
            }
            (Record::RunStart(start), None) => {
                let Some(ids) = start
                    .imported_ids
                    .as_ref()
                    .filter(|_| start.seeded == Some(true))
                else {
                    return Err(format!("run start {seq} doesn't start an imported group"));
                };
                if start.compaction_plan_version.is_none() {
                    return Err(format!("run start {seq} names no compaction plan version"));
                }
                open = Some(OpenGroup {
                    group: Group {
                        run_id: &start.run_id,
                        ids,
                        rows: Vec::new(),
                        displays: Vec::new(),
                    },
                    row: None,
                    calls: CallCheck::default(),
                });
            }
            (Record::RunEnd(end), Some(group)) => {
                if end.run_id != group.group.run_id {
                    return Err(format!("run end {seq} ends another run"));
                }
                if end.reason != RunFinishReason::Completed || end.error.is_some() {
                    return Err(format!("run end {seq} didn't complete its import"));
                }
                let group = open.take().expect("matched above");
                groups.push(group.close(kind, seq, &mut marks)?);
            }
            (Record::Input(input), Some(group)) => {
                if input.placement != Placement::Imported || input.run_id != group.group.run_id {
                    return Err(format!("input {seq} isn't the group's imported row"));
                }
                group.close_row(&mut marks)?;
                if placed >= SessionStart::MAX_ORDINAL {
                    return Err(format!(
                        "it places a message past {}, the highest ordinal",
                        SessionStart::MAX_ORDINAL
                    ));
                }
                placed += 1;
                group.row = Some(Row {
                    ordinal: placed,
                    input,
                    facts: None,
                    turn: None,
                });
            }
            (Record::EntryFacts(facts), Some(group)) => {
                let row = group.row_of(facts.ordinal)?;
                if row.facts.replace((position, seq, facts)).is_some() {
                    return Err(format!("message {} has its facts twice", facts.ordinal));
                }
            }
            (Record::TurnFacts(turn), Some(group)) => {
                let row = group.row_of(turn.ordinal)?;
                if row.turn.replace(turn).is_some() {
                    return Err(format!("message {} has its turn facts twice", turn.ordinal));
                }
            }
            (Record::ResultAppend(append), Some(group)) if kind == Kind::GoesOn => {
                let row = group
                    .row
                    .as_ref()
                    .filter(|_| append.run_id == group.group.run_id);
                if !row.is_some_and(|row| holds_result(&row.input.message, &append.tool_call_id)) {
                    return Err(format!(
                        "the text at {seq} doesn't follow the row with its call's result"
                    ));
                }
            }
            // Work a run does never comes without a run start, so what is left between groups
            // are writer, change and session records.
            (other, None)
                if other.stream() == Stream::Ledger && !matches!(other, Record::RunEnd(_)) => {}
            (other, None) => {
                return Err(format!(
                    "{} {seq} is outside an imported group",
                    other.name()
                ));
            }
            (other, Some(_)) => {
                return Err(format!("{} {seq} isn't imported history", other.name()));
            }
        }
    }
    match open {
        Some(_) => Err("the last imported group has no end".into()),
        None => Ok(groups),
    }
}

struct OpenGroup<'a> {
    group: Group<'a>,
    /// The last row, until its facts are complete.
    row: Option<Row<'a>>,
    calls: CallCheck<'a>,
}

/// An imported row and the facts read for it so far.
struct Row<'a> {
    ordinal: u64,
    input: &'a Input,
    /// With their position among the records, and their seq.
    facts: Option<(usize, u64, &'a EntryFacts)>,
    turn: Option<&'a TurnFacts>,
}

impl<'a> OpenGroup<'a> {
    /// The row facts for `ordinal` belong to: the last one placed.
    fn row_of(&mut self, ordinal: u64) -> Result<&mut Row<'a>, String> {
        self.row
            .as_mut()
            .filter(|row| row.ordinal == ordinal)
            .ok_or_else(|| format!("facts for message {ordinal} don't follow its row"))
    }

    /// Checks the last row, which no more facts can follow, and moves `marks` past it.
    fn close_row(&mut self, marks: &mut HighMarks) -> Result<(), String> {
        let Some(row) = self.row.take() else {
            return Ok(());
        };
        let Some((position, facts_seq, facts)) = row.facts else {
            return Err(format!("message {} has no entry facts", row.ordinal));
        };
        self.calls
            .push(ImportedRow {
                ordinal: row.ordinal,
                message: &row.input.message,
                entry_facts: facts,
                turn_facts: row.turn,
            })
            .map_err(|error| error.to_string())?;
        if let Some(display) = &facts.imported_display {
            let checked = imported_display::check(
                display.text(),
                &row.input.message,
                row.turn,
                &facts.notices,
            )
            .and_then(|checked| imported_display::check_own_send(facts).map(|()| checked))
            .map_err(|error| format!("message {}: {error}", row.ordinal))?;
            self.group.displays.push((position, checked));
        }
        let numbers = part_numbers(facts);
        let numbered = NumberedRow::new(facts, &numbers, || numbered_parts(&row.input.message));
        marks.place(&numbered).map_err(|error| error.to_string())?;
        self.group.rows.push(GroupRow {
            ordinal: row.ordinal,
            mid: &facts.mid,
            facts_seq,
        });
        Ok(())
    }

    /// Ends the group at the run end at `seq`.
    fn close(mut self, kind: Kind, seq: u64, marks: &mut HighMarks) -> Result<Group<'a>, String> {
        self.close_row(marks)?;
        self.calls.finish().map_err(|error| error.to_string())?;
        if self.group.rows.is_empty() && kind == Kind::Archive {
            return Err(format!("the group ending at {seq} placed nothing"));
        }
        Ok(self.group)
    }
}

fn holds_result(message: &Message, call: &ToolCallId) -> bool {
    message.content.iter().any(
        |block| matches!(block, ContentBlock::ToolResult(result) if result.tool_call_id == *call),
    )
}

/// Checks the id map `ids` that came with `group`, in a session starting at `first_ordinal`
/// whose map before it was `previous`. `minting` is what the ids start with that a session which
/// goes on mints now (`Session::message_id_prefix`), and `None` for an archive.
pub(in crate::session) fn check_ids(
    first_ordinal: u64,
    previous: Option<&ImportedIdMap>,
    group: &Group<'_>,
    ids: &[ImportedId],
    minting: Option<&str>,
) -> Result<(), String> {
    let named = ids.iter().map(|id| id.mid.as_str());
    match minting {
        // Lookups in an archive resolve an id of a reserved form by the position or seq it names,
        // never through the map.
        None => {
            if let Some(mid) = named
                .chain(group.rows.iter().map(|row| row.mid))
                .find(|mid| is_broca_id_form(mid))
            {
                return Err(format!("the id {mid} has a form reserved for native ids"));
            }
        }
        // A message this session writes later could get the same one.
        Some(prefix) => {
            let mut named = named;
            if let Some(mid) = named.find(|mid| is_minted_with(mid, prefix)) {
                return Err(format!("the id {mid} is one this session mints itself"));
            }
        }
    }

    let through = group.last().unwrap_or(first_ordinal - 1);
    let mut map = HashMap::with_capacity(ids.len());
    for ImportedId { mid, ordinal } in ids {
        if map.insert(mid.as_str(), *ordinal).is_some() {
            return Err(format!("the id map names {mid} twice"));
        }
        if !(first_ordinal..=through).contains(ordinal) {
            return Err(format!(
                "the id map gives {mid} message {ordinal}, which no row holds"
            ));
        }
    }
    // After a cut (see `Session::cut_import`) the map before it still names the messages dropped.
    // This group takes their numbers, so it may give their ids to other messages, or to none.
    let first = group.rows.first().map_or(first_ordinal, |row| row.ordinal);
    let kept = previous.iter().flat_map(|map| &map.ids);
    for earlier in kept.filter(|earlier| earlier.ordinal < first) {
        match map.get(earlier.mid.as_str()) {
            Some(ordinal) if *ordinal == earlier.ordinal => {}
            Some(ordinal) => {
                return Err(format!(
                    "the id map moves {} from message {} to {ordinal}",
                    earlier.mid, earlier.ordinal
                ))
            }
            None => return Err(format!("the id map drops {}", earlier.mid)),
        }
    }
    for row in &group.rows {
        let own = minting.is_some_and(|prefix| {
            is_minted_with(row.mid, prefix) && minted_seq(row.mid) == Some(row.facts_seq)
        });
        if !own && map.get(row.mid) != Some(&row.ordinal) {
            return Err(format!(
                "the id map doesn't give {} its message {}",
                row.mid, row.ordinal
            ));
        }
    }
    Ok(())
}

fn is_minted_with(mid: &str, prefix: &str) -> bool {
    mid.strip_prefix(prefix)
        .is_some_and(|rest| rest.starts_with('.'))
}

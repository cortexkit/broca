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

use std::collections::HashMap;

use broca_protocol::caller::RunFinishReason;
use broca_protocol::json::Json;
use broca_protocol::tags::compaction::numbered_parts;

use super::calls::{CallCheck, ImportedRow};
use super::is_broca_id_form;
use super::numbers::{part_numbers, HighMarks, NumberedRow};
use crate::head::SessionStart;
use crate::imported_display;
use crate::record::{
    EntryFacts, ImportedId, ImportedIdMap, ImportedIds, Input, Placement, Record, Stream, TurnFacts,
};

/// A whole imported group: a seeded run's start naming the import's id map, its rows with their
/// facts, and the run's completed end.
#[derive(Debug)]
pub(in crate::session) struct Group<'a> {
    pub(in crate::session) run_id: &'a str,
    pub(in crate::session) ids: &'a ImportedIds,
    /// The ordinal and id of each row; never empty.
    rows: Vec<(u64, &'a str)>,
    /// For each row with display facts, the position of its entry facts among the records, and
    /// the value to store in them.
    pub(in crate::session) displays: Vec<(usize, Json)>,
}

impl Group<'_> {
    /// The ordinal of the group's last row.
    pub(in crate::session) fn last(&self) -> u64 {
        self.rows.last().expect("a group holds a row").0
    }
}

/// Reads `records`, each with its seq, as imported groups whose first row takes the ordinal
/// after `placed` and the part numbers after `marks`, and checks each group. Between groups only
/// ledger records may come. An error says what is wrong.
pub(in crate::session) fn groups<'a>(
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
                groups.push(group.close(seq, &mut marks)?);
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
                if row.facts.replace((position, facts)).is_some() {
                    return Err(format!("message {} has its facts twice", facts.ordinal));
                }
            }
            (Record::TurnFacts(turn), Some(group)) => {
                let row = group.row_of(turn.ordinal)?;
                if row.turn.replace(turn).is_some() {
                    return Err(format!("message {} has its turn facts twice", turn.ordinal));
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
    /// With their position among the records.
    facts: Option<(usize, &'a EntryFacts)>,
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
        let Some((position, facts)) = row.facts else {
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
            .map_err(|error| format!("message {}: {error}", row.ordinal))?;
            self.group.displays.push((position, checked));
        }
        let numbers = part_numbers(facts);
        let numbered = NumberedRow::new(facts, &numbers, || numbered_parts(&row.input.message));
        marks.place(&numbered).map_err(|error| error.to_string())?;
        self.group.rows.push((row.ordinal, &facts.mid));
        Ok(())
    }

    /// Ends the group at the run end at `seq`.
    fn close(mut self, seq: u64, marks: &mut HighMarks) -> Result<Group<'a>, String> {
        self.close_row(marks)?;
        self.calls.finish().map_err(|error| error.to_string())?;
        if self.group.rows.is_empty() {
            return Err(format!("the group ending at {seq} placed nothing"));
        }
        Ok(self.group)
    }
}

/// Checks the id map `ids` that came with `group`, in a session starting at `first_ordinal`
/// whose map before it was `previous`.
pub(in crate::session) fn check_ids(
    first_ordinal: u64,
    previous: Option<&ImportedIdMap>,
    group: &Group<'_>,
    ids: &[ImportedId],
) -> Result<(), String> {
    // Lookups resolve an id of a reserved form by the position or seq it names, never through
    // the map.
    let named = ids.iter().map(|id| id.mid.as_str());
    if let Some(mid) = named
        .chain(group.rows.iter().map(|(_, mid)| *mid))
        .find(|mid| is_broca_id_form(mid))
    {
        return Err(format!("the id {mid} has a form reserved for native ids"));
    }

    let mut map = HashMap::with_capacity(ids.len());
    for ImportedId { mid, ordinal } in ids {
        if map.insert(mid.as_str(), *ordinal).is_some() {
            return Err(format!("the id map names {mid} twice"));
        }
        if !(first_ordinal..=group.last()).contains(ordinal) {
            return Err(format!(
                "the id map gives {mid} message {ordinal}, which no row holds"
            ));
        }
    }
    // After a cut (see `Session::cut_import`) the map before it still names the messages dropped.
    // This group takes their numbers, so it may give their ids to other messages, or to none.
    let first = group.rows.first().expect("a group holds a row").0;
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
    for (ordinal, mid) in &group.rows {
        if map.get(mid) != Some(ordinal) {
            return Err(format!(
                "the id map doesn't give {mid} its message {ordinal}"
            ));
        }
    }
    Ok(())
}

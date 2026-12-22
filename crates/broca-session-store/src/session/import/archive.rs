//! What an import into an archive session must satisfy before any of it is stored.
//!
//! The id map an import stores replaces the one before it as the session's only map, and
//! neither a stored map nor a stored row is ever rewritten. A map that lost an earlier id, or
//! a row that no id resolves to, would stay that way. So the whole import is checked against
//! the session's rows and its current map first, and refused with nothing written.
//!
//! A session from the other constructors isn't checked here: what it accepted before archives
//! existed, it still accepts.

use std::collections::HashMap;

use super::is_broca_id_form;
use crate::head::SessionStart;
use crate::record::{ImportedIdMap, Record, Stream};

/// The session an import would be written to.
pub(super) struct Target<'a> {
    pub(super) start: SessionStart,
    /// The ordinal of the last message placed, or the one before the first message.
    pub(super) placed: u64,
    /// The session's id map, when an earlier import stored one.
    pub(super) previous: Option<&'a ImportedIdMap>,
}

/// Checks an import of `records` whose id map would hold `ids`. An error says what is wrong
/// with it.
pub(super) fn check(
    target: &Target<'_>,
    records: &[Record],
    ids: &[(String, u64)],
) -> Result<(), String> {
    let rows = rows(target.placed, records)?;
    let last = rows.last().map_or(target.placed, |(ordinal, _)| *ordinal);

    // Lookups resolve an id of a reserved form by the position or seq it names, never through
    // the map.
    let named = ids.iter().map(|(mid, _)| mid.as_str());
    if let Some(mid) = named
        .chain(rows.iter().map(|(_, mid)| *mid))
        .find(|mid| is_broca_id_form(mid))
    {
        return Err(format!("the id {mid} has a form reserved for native ids"));
    }

    let mut map = HashMap::with_capacity(ids.len());
    for (mid, ordinal) in ids {
        if map.insert(mid.as_str(), *ordinal).is_some() {
            return Err(format!("the id map names {mid} twice"));
        }
        if !(target.start.first_ordinal..=last).contains(ordinal) {
            return Err(format!(
                "the id map gives {mid} message {ordinal}, which no row holds"
            ));
        }
    }
    for earlier in target.previous.iter().flat_map(|map| &map.ids) {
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
    for (ordinal, mid) in rows {
        if map.get(mid) != Some(&ordinal) {
            return Err(format!(
                "the id map doesn't give {mid} its message {ordinal}"
            ));
        }
    }
    Ok(())
}

/// The ordinal and id of each row `records` would place after message `placed`. The count is
/// only right when every row is an imported input, and an id is only known from the row's own
/// facts, so anything else is refused.
fn rows(placed: u64, records: &[Record]) -> Result<Vec<(u64, &str)>, String> {
    if !matches!(records.first(), Some(Record::RunStart(_))) {
        return Err("it doesn't start with its seeded run start".into());
    }
    let mut rows: Vec<(u64, &str)> = Vec::new();
    // The row whose facts are due.
    let mut due: Option<u64> = None;
    let mut last = placed;
    for record in records {
        match record {
            Record::Input(_) => {
                if let Some(ordinal) = due {
                    return Err(format!("message {ordinal} has no entry facts"));
                }
                if last >= SessionStart::MAX_ORDINAL {
                    return Err(format!(
                        "it places a message past {}, the highest ordinal",
                        SessionStart::MAX_ORDINAL
                    ));
                }
                last += 1;
                due = Some(last);
            }
            Record::EntryFacts(facts) => {
                if due.take() != Some(facts.ordinal) {
                    return Err(format!(
                        "facts for message {} don't follow its row",
                        facts.ordinal
                    ));
                }
                rows.push((facts.ordinal, &facts.mid));
            }
            Record::TurnFacts(_) => {}
            other if other.stream() == Stream::Transcript => {
                return Err(format!("{} isn't imported history", other.name()));
            }
            _ => {}
        }
    }
    match due {
        Some(ordinal) => Err(format!("message {ordinal} has no entry facts")),
        None => Ok(rows),
    }
}

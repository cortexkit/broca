//! The part numbers of an archive session's rows: which rows an import may add, and which part of
//! a row a number names.
//!
//! Each part of a chat that a person or a model can name carries a number. A row stores the last
//! number given before it (`EntryFacts::tag_base`), and its parts normally take the numbers after
//! that one, in order, without the row listing them. A chat whose numbers have gaps can't be
//! told that way, so an imported row may list its numbers one by one: the member `part_numbers`
//! of its `EntryFacts::imported_display`, with one item per stored block, null for a block
//! without a number. A row whose numbers were lost says so with `numbers_unknown`, so nobody
//! counts them out again and gets numbers the chat never used.
//!
//! The runner has a numbering of its own (`EntryFacts::runner_tag_base`), which a row may leave
//! out. Both numberings are searched for the last row that starts below a number, so both must
//! only ever grow with the message ordinals. [`HighMarks`] holds a new row to that. Everything
//! here is pure: the callers read the rows.
//!
//! What one row's list may look like is checked where the display's raw JSON is read, before any
//! of this: the list has an item for every stored block, its numbers are positive and strictly
//! ascending, a block that takes no number has null, and no number stands beside
//! `numbers_unknown`. This module relies on that and repeats none of it.

use std::fmt;

use serde::Deserialize;

use crate::record::EntryFacts;

/// The numbers a row stores.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::session) enum PartNumbers {
    /// None are listed: the row's numbered parts take the numbers after its `tag_base`.
    Implicit,
    /// One item per stored block, `None` for a block without a number.
    Explicit(Vec<Option<u64>>),
    /// The row's numbers were lost.
    Unknown,
}

/// The numbers `facts` stores. This is the only reader of the display's two number members.
///
/// The members were checked when the display was admitted. If one still has the wrong type, or
/// `numbers_unknown` is false, the row reads as [`Unknown`], so a lookup finds nothing in it
/// instead of a number nobody checked.
///
/// [`Unknown`]: PartNumbers::Unknown
pub(in crate::session) fn part_numbers(facts: &EntryFacts) -> PartNumbers {
    #[derive(Deserialize)]
    struct Members {
        part_numbers: Option<Vec<Option<u64>>>,
        numbers_unknown: Option<bool>,
    }
    let Some(display) = &facts.imported_display else {
        return PartNumbers::Implicit;
    };
    match serde_json::from_str(display.text()) {
        Ok(Members {
            part_numbers: None,
            numbers_unknown: None,
        }) => PartNumbers::Implicit,
        Ok(Members {
            part_numbers: Some(numbers),
            numbers_unknown: None,
        }) => PartNumbers::Explicit(numbers),
        _ => PartNumbers::Unknown,
    }
}

/// Where a lookup of a part number starts in the row, under the runner's numbering, or `None`
/// for a row that numbering doesn't place. A row that lists a number but names no base of the
/// runner's starts at its `tag_base`: both lookups must find a listed number.
pub(in crate::session) fn runner_checkpoint(facts: &EntryFacts) -> Option<u64> {
    facts.runner_tag_base.or_else(|| {
        let PartNumbers::Explicit(numbers) = part_numbers(facts) else {
            return None;
        };
        checkpoint(facts.tag_base, None, highest(&numbers))
    })
}

fn checkpoint(
    tag_base: u64,
    runner_tag_base: Option<u64>,
    highest_listed: Option<u64>,
) -> Option<u64> {
    runner_tag_base.or(highest_listed.map(|_| tag_base))
}

/// The highest number of a list, which is its last one, since a list ascends.
fn highest(numbers: &[Option<u64>]) -> Option<u64> {
    numbers.iter().rev().find_map(|number| *number)
}

/// What a part number names in the row a lookup selected (see [`numbered_part`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NumberedPart {
    /// The row lists no numbers, so its parts count on from its base. Whether they reach the
    /// number depends on the rules the row was numbered under, which the caller checks.
    Row,
    /// The row lists the number for the content block at this position.
    Block(usize),
    /// No part has the number.
    Nothing,
}

/// What part number `number` names in the row with `facts`, which the lookup
/// ([`Session::tagged_entry`] or [`Session::compaction_tagged_entry`]) selected: the last row
/// that starts below the number. An earlier row never holds it either, because every number
/// given before a row is at or below where the row starts.
///
/// [`Session::tagged_entry`]: crate::session::Session::tagged_entry
/// [`Session::compaction_tagged_entry`]: crate::session::Session::compaction_tagged_entry
pub fn numbered_part(facts: &EntryFacts, number: u64) -> NumberedPart {
    match part_numbers(facts) {
        PartNumbers::Implicit => NumberedPart::Row,
        PartNumbers::Explicit(numbers) => numbers
            .iter()
            .position(|listed| *listed == Some(number))
            .map_or(NumberedPart::Nothing, NumberedPart::Block),
        PartNumbers::Unknown => NumberedPart::Nothing,
    }
}

/// The highest part number given by the end of the row with `facts`: the highest it lists, or
/// its base plus the numbered parts `counted` counts when it lists none, or its base alone when
/// it has no number.
pub(crate) fn highest_after(facts: &EntryFacts, counted: impl FnOnce() -> u64) -> u64 {
    match part_numbers(facts) {
        PartNumbers::Implicit => facts.tag_base.saturating_add(counted()),
        PartNumbers::Explicit(numbers) => highest(&numbers).unwrap_or(facts.tag_base),
        PartNumbers::Unknown => facts.tag_base,
    }
}

/// The numbers of a row as the order check takes them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::session) enum RowNumbers<'a> {
    /// The row lists none and has this many numbered parts
    /// (`broca_protocol::tags::compaction::numbered_parts`), those of omitted blocks included.
    Implicit(u64),
    /// The row's list, one item per stored block.
    Explicit(&'a [Option<u64>]),
    Unknown,
}

/// One row as the order check takes it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::session) struct NumberedRow<'a> {
    pub ordinal: u64,
    pub tag_base: u64,
    pub runner_tag_base: Option<u64>,
    pub numbers: RowNumbers<'a>,
}

impl<'a> NumberedRow<'a> {
    /// The row with `facts`, whose numbers [`part_numbers`] read as `numbers`. `counted` counts
    /// its message's numbered parts, and is asked only when the row lists no numbers.
    pub fn new(
        facts: &EntryFacts,
        numbers: &'a PartNumbers,
        counted: impl FnOnce() -> u64,
    ) -> Self {
        Self {
            ordinal: facts.ordinal,
            tag_base: facts.tag_base,
            runner_tag_base: facts.runner_tag_base,
            numbers: match numbers {
                PartNumbers::Implicit => RowNumbers::Implicit(counted()),
                PartNumbers::Explicit(numbers) => RowNumbers::Explicit(numbers),
                PartNumbers::Unknown => RowNumbers::Unknown,
            },
        }
    }

    fn highest_listed(&self) -> Option<u64> {
        match self.numbers {
            RowNumbers::Explicit(numbers) => highest(numbers),
            RowNumbers::Implicit(_) | RowNumbers::Unknown => None,
        }
    }

    /// The highest number given by the end of the row.
    fn high(&self) -> Result<u64, NumberError> {
        match self.numbers {
            RowNumbers::Implicit(count) => {
                self.tag_base
                    .checked_add(count)
                    .ok_or(NumberError::Overflow {
                        ordinal: self.ordinal,
                        tag_base: self.tag_base,
                        count,
                    })
            }
            RowNumbers::Explicit(_) | RowNumbers::Unknown => {
                Ok(self.highest_listed().unwrap_or(self.tag_base))
            }
        }
    }

    /// The lowest runner checkpoint a row after this one may have, or `None` when this row
    /// doesn't raise it.
    fn runner_high(&self) -> Option<u64> {
        let listed = self.highest_listed();
        let checkpoint = checkpoint(self.tag_base, self.runner_tag_base, listed)?;
        Some(listed.map_or(checkpoint, |listed| checkpoint.max(listed)))
    }
}

/// Why a row can't follow the rows before it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::session) enum NumberError {
    /// The row starts below a number given before it, so a lookup of that number would select
    /// this row instead of the one that has it.
    BaseBelowEarlierNumber {
        ordinal: u64,
        tag_base: u64,
        highest: u64,
    },
    /// The row lists, for the block at `block`, a number that isn't above one of its own bases.
    NumberNotAboveBase {
        ordinal: u64,
        block: usize,
        number: u64,
        base: u64,
    },
    /// The row starts, under the runner's numbering, below an earlier row's start or an earlier
    /// listed number.
    RunnerCheckpointBelowEarlier {
        ordinal: u64,
        checkpoint: u64,
        highest: u64,
    },
    /// The row's parts count past the highest number there is.
    Overflow {
        ordinal: u64,
        tag_base: u64,
        count: u64,
    },
}

impl fmt::Display for NumberError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::BaseBelowEarlierNumber {
                ordinal,
                tag_base,
                highest,
            } => write!(
                f,
                "message {ordinal}: tag_base {tag_base} is below {highest}, a part number given before it"
            ),
            Self::NumberNotAboveBase {
                ordinal,
                block,
                number,
                base,
            } => write!(
                f,
                "message {ordinal}, block {block}: part number {number} is not above the message's base {base}"
            ),
            Self::RunnerCheckpointBelowEarlier {
                ordinal,
                checkpoint,
                highest,
            } => write!(
                f,
                "message {ordinal}: its runner checkpoint {checkpoint} is below {highest}, reached before it"
            ),
            Self::Overflow {
                ordinal,
                tag_base,
                count,
            } => write!(
                f,
                "message {ordinal}: {count} part numbers after tag_base {tag_base} overflow"
            ),
        }
    }
}

impl std::error::Error for NumberError {}

/// How far both numberings have come: what the next row is held to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::session) struct HighMarks {
    /// The highest number given so far, in the numbering `tag_base` checkpoints.
    number: u64,
    /// The lowest runner checkpoint the next row may have: the last row's that has one, or the
    /// highest number that row or an earlier one lists.
    runner: u64,
}

impl HighMarks {
    /// The marks before the first row of an archive whose earlier messages took numbers up to
    /// `tag_before`. That number is not one of the runner's, so the runner's numbering starts
    /// anywhere.
    pub fn before_the_first_row(tag_before: u64) -> Self {
        Self {
            number: tag_before,
            runner: 0,
        }
    }

    /// The marks after the rows already placed, for a later import to continue from: `last` is
    /// the last row, and `last_checkpointed` the last one with a runner checkpoint, if any has
    /// one. No other row needs reading, because each row passed [`Self::place`]: the last one's
    /// numbers are at or above all before them, and the last checkpoint is at or above every
    /// number listed before it. A placed row's count can't overflow; if one did, no number
    /// would be left for a later row.
    pub fn after(
        tag_before: u64,
        last: &NumberedRow<'_>,
        last_checkpointed: Option<&NumberedRow<'_>>,
    ) -> Self {
        Self {
            number: last.high().unwrap_or(u64::MAX).max(tag_before),
            runner: last_checkpointed
                .and_then(NumberedRow::runner_high)
                .unwrap_or(0),
        }
    }

    /// Checks that `row` may follow the rows so far, and moves the marks past it. A refused row
    /// leaves them as they were.
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "no import path calls the order check yet")
    )]
    pub fn place(&mut self, row: &NumberedRow<'_>) -> Result<(), NumberError> {
        let ordinal = row.ordinal;
        if row.tag_base < self.number {
            return Err(NumberError::BaseBelowEarlierNumber {
                ordinal,
                tag_base: row.tag_base,
                highest: self.number,
            });
        }
        if let RowNumbers::Explicit(numbers) = row.numbers {
            // A listed number answers in both numberings, so it is above both of the row's bases.
            let base = row.runner_tag_base.unwrap_or(0).max(row.tag_base);
            for (block, number) in numbers.iter().enumerate() {
                if let Some(number) = number.filter(|number| *number <= base) {
                    return Err(NumberError::NumberNotAboveBase {
                        ordinal,
                        block,
                        number,
                        base,
                    });
                }
            }
        }
        if let Some(checkpoint) =
            checkpoint(row.tag_base, row.runner_tag_base, row.highest_listed())
                .filter(|checkpoint| *checkpoint < self.runner)
        {
            return Err(NumberError::RunnerCheckpointBelowEarlier {
                ordinal,
                checkpoint,
                highest: self.runner,
            });
        }
        *self = Self {
            number: row.high()?,
            runner: row.runner_high().unwrap_or(self.runner),
        };
        Ok(())
    }
}

#[cfg(test)]
mod tests;

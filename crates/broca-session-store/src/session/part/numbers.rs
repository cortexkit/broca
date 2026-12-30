//! Which part numbers a message takes, for a part's checkpoint and for the lookup by number.
//!
//! All of it is in the numbering `session.entries` serves, the one a model is shown and
//! `EntryFacts::tag_base` counts from. A part's `tag_before` is in that numbering too, and the
//! part after this one starts from this one's checkpoint. The runner's own numbering
//! (`EntryFacts::runner_tag_base`) plays no part here. The rule itself is the one an import's
//! numbers are checked by (`session::import::numbers`).

use broca_protocol::tags::compaction::{numbered_parts, numbered_parts_of, NumberingKind};

use crate::session::import::numbers::{listed_part, part_numbers, PartNumbers};
use crate::session::{highest_after, NumberLookup, NumberedPart, StoredEntry};

/// The highest part number given by the end of `entry`: its own highest one, or the one it
/// counts from when none of its blocks has a number or its numbers were lost. `None` for an
/// entry stored without facts, whose numbers nothing records.
pub(super) fn highest_number(entry: &StoredEntry) -> Option<u64> {
    let facts = entry.state.facts.as_ref()?;
    Some(highest_after(facts, || numbered_parts(&entry.message)))
}

/// The position of the block of `entry` that has part number `number`, where `entry` is the last
/// one that counts from a lower number.
pub(super) fn block_with_number(entry: &StoredEntry, number: u64) -> NumberLookup<usize> {
    let Some(facts) = entry.state.facts.as_ref() else {
        return NumberLookup::Absent;
    };
    let numbers = part_numbers(facts);
    if numbers == PartNumbers::Unknown {
        return NumberLookup::NumbersUnknown;
    }
    let block = match listed_part(numbers, number) {
        NumberedPart::Block(block) => Some(block),
        NumberedPart::Nothing => None,
        NumberedPart::Row => {
            let Some(nth) = number
                .checked_sub(facts.tag_base)
                .and_then(|n| n.checked_sub(1))
                .and_then(|n| usize::try_from(n).ok())
            else {
                return NumberLookup::Absent;
            };
            let role = entry.message.role;
            let blocks = entry.message.content.iter().enumerate();
            blocks
                .filter(|(_, block)| numbered_parts_of(role, [NumberingKind::of(block)]) == 1)
                .nth(nth)
                .map(|(position, _)| position)
        }
    };
    block.map_or(NumberLookup::Absent, NumberLookup::Found)
}

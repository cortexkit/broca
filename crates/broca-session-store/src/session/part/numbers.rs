//! Which part numbers a message takes, for a part's checkpoint and for the lookup by number.

use broca_protocol::tags::compaction::{numbered_parts_of, NumberingKind};

use crate::session::StoredEntry;

/// The number before the entry's first numbered block, and the positions of its numbered blocks:
/// the block at index `n` of them has number `base + 1 + n`. `None` for an entry stored without
/// facts, whose numbers nothing records.
///
/// Everything a sealed part knows about numbers comes through this one function. It stands in
/// for the rule an archive's import checks its numbers with: once this crate has that rule,
/// this function calls it, so that a number can't be found under one rule and checked under
/// another.
pub(super) fn numbered_blocks(entry: &StoredEntry) -> Option<(u64, Vec<usize>)> {
    let base = entry.state.facts.as_ref()?.tag_base;
    let role = entry.message.role;
    let blocks = entry
        .message
        .content
        .iter()
        .enumerate()
        .filter(|(_, block)| numbered_parts_of(role, [NumberingKind::of(block)]) == 1)
        .map(|(position, _)| position)
        .collect();
    Some((base, blocks))
}

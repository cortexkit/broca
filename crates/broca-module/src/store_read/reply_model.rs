//! Which model wrote each reply of a page.

use std::collections::{BTreeMap, BTreeSet};

use cortexkit_role_llm_runner::read::ReplyModel;

/// Puts `models`, by the messages' numbers, beside the messages of `response`. `withheld` are the
/// positions, one less than the number, of messages that are served without display facts. Rows
/// that another module wrote keep what is put here, so every kind of row says it in one way. A
/// package that a chat moves in takes it from a read, too.
pub(super) fn attach(
    response: &mut broca_wire::SessionReadResponse,
    mut models: BTreeMap<u64, ReplyModel>,
    withheld: &BTreeSet<u64>,
) {
    for entry in &mut response.messages {
        if !withheld.contains(&(entry.ordinal - 1)) {
            entry.reply_model = models.remove(&entry.ordinal);
        }
    }
}

use std::collections::HashMap;
use std::sync::Arc;

use broca_protocol::content::{ContentBlock, Message, Role};
use broca_session_store::backend::SessionBackend;
use broca_session_store::session::{Session, SessionError, StoredEntry};

/// A head import can store each result of a tool turn in its own row. Give the entry projector
/// one tool message for that turn, without changing any of the rows read in their own right.
/// This is only for explicit entry reads, not for rendering requests or checking views.
pub(super) async fn join<B: SessionBackend>(
    session: &Session<B>,
    mut entries: Vec<StoredEntry>,
) -> Result<Vec<StoredEntry>, SessionError> {
    let last = super::transcript_len(session);
    for index in 0..entries.len() {
        let (entry, following) = entries[index..].split_first_mut().expect("entry at index");
        if entry.open
            || entry.message.role != Role::Assistant
            || !entry
                .state
                .facts
                .as_ref()
                .is_some_and(|facts| !facts.native && facts.run_id.is_none())
            || entry.ordinal.saturating_add(2) > last
        {
            continue;
        }
        let Some(first) = &mut entry.next else {
            continue;
        };
        let calls = entry
            .message
            .content
            .iter()
            .filter_map(|block| match block {
                ContentBlock::ToolCall(call) => Some(call.tool_call_id.0.as_str()),
                _ => None,
            });
        // A single row already holding every result takes no extra read or allocation.
        if first.content.is_empty() || first.content.len() >= calls.clone().count() {
            continue;
        }
        let mut pending = HashMap::new();
        for id in calls {
            *pending.entry(id).or_insert(0) += 1;
        }
        if !consume(first, &mut pending) {
            continue;
        }

        let mut ordinal = entry.ordinal + 1;
        while !pending.is_empty() && ordinal < last {
            ordinal += 1;
            let row = match following.binary_search_by_key(&ordinal, |row| row.ordinal) {
                Ok(index) => Arc::clone(&following[index].message),
                Err(_) => match session.message(ordinal).await? {
                    Some(row) => row,
                    None => break,
                },
            };
            // A foreign, empty or non-tool row ends the turn. Do not look beyond it.
            if !consume(&row, &mut pending) {
                break;
            }
            Arc::make_mut(first)
                .content
                .extend(row.content.iter().cloned());
        }
    }
    Ok(entries)
}

/// A row is wholly part of this turn only when each result answers a remaining call. A
/// successful row consumes at least one call, which bounds look-ahead by the call count.
fn consume(row: &Message, pending: &mut HashMap<&str, usize>) -> bool {
    row.role == Role::Tool
        && !row.content.is_empty()
        && row.content.iter().all(|block| {
            let ContentBlock::ToolResult(result) = block else {
                return false;
            };
            let id = result.tool_call_id.0.as_str();
            let Some(left) = pending.get_mut(id) else {
                return false;
            };
            *left -= 1;
            if *left == 0 {
                pending.remove(id);
            }
            true
        })
}

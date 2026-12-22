//! Tool turns whose results an import stored one per row.
//!
//! A run stores every result of a tool turn in the one tool message after its call, and an
//! entry's projection reads that message as the turn's results. A head import can store each
//! result in a tool message of its own. For an imported assistant message, the projection is
//! given the turn's rows as `broca_protocol::tool_turn::TurnRows` resolves them, with the later
//! rows' results appended to its copy of the first row: the physical rows themselves, their
//! ordinals and their own entries stay as stored. Messages a run wrote keep their first row
//! alone, as before.

use std::sync::Arc;

use broca_protocol::content::{Message, Role};
use broca_protocol::tool_turn::TurnRows;
use broca_session_store::backend::SessionBackend;
use broca_session_store::fold::conversation::{Conversation, NotHeld};
use broca_session_store::session::{Session, SessionError, StoredEntry};

/// The turn of `stored`'s calls past its first row, when `stored` is an imported assistant
/// message whose first row answers only some of its calls and nothing else; `None` otherwise.
fn split_turn(stored: &StoredEntry) -> Option<TurnRows> {
    let imported = stored
        .state
        .facts
        .as_ref()
        .is_some_and(|facts| !facts.native && facts.run_id.is_none());
    if stored.open || !imported || stored.message.role != Role::Assistant {
        return None;
    }
    let first = stored.next.as_ref()?;
    let mut turn = TurnRows::new(&stored.message);
    (turn.accept(first) && turn.wants_more()).then_some(turn)
}

/// Appends the results of `rows`, the turn's rows after its first, to `stored`'s copy of the
/// first.
fn append(stored: &mut StoredEntry, rows: Vec<Arc<Message>>) {
    if rows.is_empty() {
        return;
    }
    let first = stored
        .next
        .as_mut()
        .expect("a split turn has its first row");
    let content = &mut Arc::make_mut(first).content;
    for row in rows {
        content.extend(row.content.iter().cloned());
    }
}

/// Joins each split imported turn of `entries`, read from `conversation`'s window, with its
/// later rows: from `entries` themselves, from the window, or, for a window message whose
/// content was released, from `whole` (see `window_entries_with`).
pub fn join_window_turns(
    conversation: &Conversation,
    entries: &mut [StoredEntry],
    whole: impl Fn(u64) -> Option<Arc<Message>>,
) -> Result<(), NotHeld> {
    for index in 0..entries.len() {
        let Some(mut turn) = split_turn(&entries[index]) else {
            continue;
        };
        let mut rows = Vec::new();
        let mut ordinal = entries[index].ordinal + 1;
        while turn.wants_more() && ordinal < conversation.placed {
            ordinal += 1;
            let following = &entries[index + 1..];
            let row = match following.binary_search_by_key(&ordinal, |row| row.ordinal) {
                Ok(at) => Arc::clone(&following[at].message),
                Err(_) => match conversation.window_message(ordinal) {
                    Some(message) => message
                        .held()
                        .cloned()
                        .or_else(|| whole(ordinal))
                        .ok_or(NotHeld { ordinal })?,
                    None => break,
                },
            };
            if !turn.accept(&row) {
                break;
            }
            rows.push(row);
        }
        append(&mut entries[index], rows);
    }
    Ok(())
}

/// Joins each split imported turn of `entries`, read from `session`, with its later rows: from
/// `entries` themselves, or read from the session when `entries` stop before them.
pub async fn join_split_turns<B: SessionBackend>(
    session: &Session<B>,
    entries: Vec<StoredEntry>,
) -> Result<Vec<StoredEntry>, SessionError> {
    join_read_turns(session.conversation.placed, entries, move |ordinal| {
        session.message(ordinal)
    })
    .await
}

/// [`join_split_turns`] for a session's entries read some other way: `read` gives the message
/// at an ordinal up to `placed`, the session's newest placed message.
pub async fn join_read_turns<F>(
    placed: u64,
    mut entries: Vec<StoredEntry>,
    mut read: impl FnMut(u64) -> F,
) -> Result<Vec<StoredEntry>, SessionError>
where
    F: std::future::Future<Output = Result<Option<Arc<Message>>, SessionError>>,
{
    for index in 0..entries.len() {
        let Some(mut turn) = split_turn(&entries[index]) else {
            continue;
        };
        let mut rows = Vec::new();
        let mut ordinal = entries[index].ordinal + 1;
        while turn.wants_more() && ordinal < placed {
            ordinal += 1;
            let following = &entries[index + 1..];
            let row = match following.binary_search_by_key(&ordinal, |row| row.ordinal) {
                Ok(at) => Arc::clone(&following[at].message),
                Err(_) => match read(ordinal).await? {
                    Some(row) => row,
                    None => break,
                },
            };
            if !turn.accept(&row) {
                break;
            }
            rows.push(row);
        }
        append(&mut entries[index], rows);
    }
    Ok(entries)
}

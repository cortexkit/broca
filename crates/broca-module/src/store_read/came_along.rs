//! What a page says beside the messages that came along when their chat moved into the session.
//!
//! No run of the session wrote them, so the page's own lookups, which start from a run, find
//! nothing. What readers were told about such a message before the move is stored with its row
//! (`EntryFacts::imported_display`), and `broca_neutral` alone knows all of it: an export and a
//! page of rows that another runner closed take it from there too. So a fact that a move learns to
//! carry reaches every reader.

use std::sync::Arc;

use broca_protocol::content::{Message, Role};
use broca_session_store::backend::SessionBackend;
use broca_session_store::record::{EntryFacts, TurnFacts};
use broca_session_store::session::{SessionError, StoredEntry};
use serde_json::Value;

use super::parked_page::PageSource;
use crate::chat_parts::closed_rows;
use crate::store_calls::TurnOf;
use crate::store_reads::PageRequest;

/// The rows of a page that came along. A page without one costs nothing more.
#[derive(Default)]
pub(crate) struct CameAlong {
    rows: Vec<Row>,
    /// The calls made before the page, if one of its first rows names one of them.
    before: Vec<Arc<TurnFacts>>,
}

struct Row {
    /// Its place among the page's messages.
    index: usize,
    message: Arc<Message>,
    facts: Arc<EntryFacts>,
}

/// The rows among `entries`, a page that `source` served, that came along. With `page_from` the
/// page is one step of a longer one that starts there.
pub(super) async fn rows<B: SessionBackend>(
    source: &PageSource<'_, B>,
    entries: &[StoredEntry],
    page_from: Option<u64>,
) -> Result<CameAlong, SessionError> {
    let mut came = CameAlong::default();
    // The rows of a part that another module closed are read whole by their own reader.
    if matches!(source, PageSource::Part { rows, .. } if rows.closed) {
        return Ok(came);
    }
    let mut calls_seen = false;
    for (index, entry) in entries.iter().enumerate() {
        let facts = entry.state.facts.as_ref();
        if let Some(facts) = facts.filter(|facts| facts.imported_display.is_some()) {
            if names_call(entry) && !calls_seen {
                came.before = calls_before(source, &entries[0]).await?;
                calls_seen = true;
            }
            if facts.no_display_facts != Some(true) {
                came.rows.push(Row {
                    index,
                    message: Arc::clone(&entry.message),
                    facts: Arc::clone(facts),
                });
            }
        }
        calls_seen |= entry.state.turn.is_some();
    }
    let first = entries.first().map_or(0, |first| first.ordinal);
    if let Some(from) = page_from.filter(|from| *from < first) {
        if names_unknown_call(&came.before, entries) {
            came.before = calls_of_page(source, from, entries).await?;
        }
    }
    Ok(came)
}

/// Whether `entry` came along and says that something went out with a call's result.
fn names_call(entry: &StoredEntry) -> bool {
    entry.state.facts.as_ref().is_some_and(|facts| {
        facts.imported_display.is_some()
            && (facts.delivery_tool_call_id.is_some() || !facts.notices.is_empty())
    })
}

/// Whether one of `entries` names a call that neither `before` nor an entry up to it made.
fn names_unknown_call(before: &[Arc<TurnFacts>], entries: &[StoredEntry]) -> bool {
    let mut calls: Vec<_> = before.iter().flat_map(|turn| &turn.calls).collect();
    entries.iter().any(|entry| {
        calls.extend(entry.state.turn.iter().flat_map(|turn| &turn.calls));
        let Some(facts) = entry.state.facts.as_ref().filter(|_| names_call(entry)) else {
            return false;
        };
        let carrier = facts.delivery_tool_call_id.as_deref();
        let known = |id: &str| calls.iter().any(|call| call.tool_call_id.0 == id);
        let told = |key: &str| calls.iter().any(|call| call.call_key == key);
        carrier.is_some_and(|id| !known(id)) || facts.notices.iter().any(|n| !told(&n.call_key))
    })
}

/// The calls that a page from message `from` through `entries` knows of before it comes to
/// `entries`. A send can have gone out with a result much earlier than the message that says so.
async fn calls_of_page<B: SessionBackend>(
    source: &PageSource<'_, B>,
    from: u64,
    entries: &[StoredEntry],
) -> Result<Vec<Arc<TurnFacts>>, SessionError> {
    let count = entries[0].ordinal.saturating_sub(from) as usize;
    let earlier = source.entries(from, count).await?;
    let mut page = earlier.iter().chain(entries);
    let mut calls = match page.find(|entry| names_call(entry) || entry.state.turn.is_some()) {
        Some(entry) if names_call(entry) => {
            calls_before(source, earlier.first().unwrap_or(&entries[0])).await?
        }
        _ => Vec::new(),
    };
    calls.extend(earlier.iter().filter_map(|entry| entry.state.turn.clone()));
    Ok(calls)
}

/// The calls of the turn that `first`, the first message of a page, goes on with.
async fn calls_before<B: SessionBackend>(
    source: &PageSource<'_, B>,
    first: &StoredEntry,
) -> Result<Vec<Arc<TurnFacts>>, SessionError> {
    let mut at = first.ordinal;
    while at > source.served().first {
        at -= 1;
        let Some(entry) = source.entries(at, 1).await?.into_iter().next() else {
            break;
        };
        // The words that waited for the same results can stand between the two.
        if entry.state.turn.is_some() || entry.message.role == Role::Assistant {
            return Ok(entry.state.turn.into_iter().collect());
        }
    }
    Ok(Vec::new())
}

/// Adds to `response` what the rows of `came` say beside their messages, as far as `request` asks
/// for it. `turns` has the calls of every message of the page, in order.
pub(super) fn attach(
    came: CameAlong,
    turns: &[TurnOf],
    response: &mut broca_wire::SessionReadResponse,
    request: &PageRequest,
) -> Result<(), SessionError> {
    let mut calls = came.before;
    let mut turns = turns.iter().map(|turn| match turn {
        TurnOf::Placed(turn) | TurnOf::Open(turn) => turn,
    });
    let mut from = 0;
    for row in came.rows {
        calls.extend(turns.by_ref().take(row.index - from).flatten().cloned());
        let turn = turns.next().and_then(Option::as_ref);
        from = row.index + 1;
        let refused = |error: String| {
            SessionError::Fold(format!(
                "what came along with message {} can't be read: {error}",
                row.facts.ordinal
            ))
        };
        let closed = broca_neutral::ClosedRow {
            message: &row.message,
            facts: &row.facts,
            turn: turn.map(|turn| &**turn),
        };
        let message = &mut response.messages[row.index];
        // Its content can be long, and no fact is in it.
        let content = std::mem::take(&mut message.message.content);
        let served = serde_json::to_value(&*message);
        message.message.content = content;
        let Ok(Value::Object(mut served)) = served else {
            return Err(refused("the message is no object".into()));
        };
        broca_neutral::add_served_facts(&closed, &calls, &mut served)
            .map_err(|error| refused(error.to_string()))?;
        closed_rows::set_open(message, served, request).map_err(refused)?;
        calls.extend(turn.cloned());
    }
    Ok(())
}

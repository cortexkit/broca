//! Where a session's messages begin in its chat, and what a read below that is answered.
//!
//! A session can continue a chat that another session began: its first message then has a number
//! above 1, and the messages before it stay in sealed parts of other stores, which its head names
//! (`Session::earlier`). Message numbers count the chat's messages. So a message's **number** is
//! never how many messages the session holds, nor where the message stands in a page: the first
//! follows from [`Served`], the second from the number of the page's first message.
//!
//! Reads don't open the earlier parts yet. A page asked for below the border starts at the
//! session's first message, as a page asked for before message 1 always did, and a lookup of
//! something an earlier part holds finds nothing. A page, and a lookup of a message, a part or a
//! tool call, goes through one function here, one for each kind of read, so answering it from an
//! earlier part means changing that function. A picture's one lookup by its digest is
//! `store_reads::stored_media`.

use broca_session_store::backend::SessionBackend;
use broca_session_store::idindex::IdKind;
use broca_session_store::record::{Record, ToolIntent};
use broca_session_store::session::{Session, SessionError, StoredEntry};

/// Which numbers of the chat a session's reads serve.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Served {
    /// The number of the session's first message, whether or not it has been written yet.
    pub first: u64,
    /// The number of the newest message served, or `first - 1` while there is none.
    pub newest: u64,
}

impl Served {
    /// What reads of `session` serve: the placed messages, and the assistant message whose tool
    /// calls are still running, at its reserved number, but not the results of a batch that
    /// hasn't closed (see `store_read::results_await_close`).
    pub fn of<B: SessionBackend>(session: &Session<B>) -> Self {
        let open_turn = u64::from(session.conversation.open_tool_turn().is_some());
        let held_back = u64::from(crate::store_read::results_await_close(session));
        Self {
            first: session.first_ordinal(),
            newest: session.conversation.placed + open_turn - held_back,
        }
    }

    /// How many messages that is.
    pub fn count(self) -> u64 {
        self.newest + 1 - self.first
    }

    /// The number of the newest message, or `None` when the session serves none.
    pub fn last_ordinal(self) -> Option<u64> {
        (self.newest >= self.first).then_some(self.newest)
    }
}

/// A page by message number: the number the page starts at when `asked` for, in a session whose
/// first message is `first`. For `session.read`, `session.history`, `session.entries` and
/// `session.tag_map`. A page that starts at an earlier message is not answered from the part that
/// holds it.
pub(crate) fn page_start(asked: u64, first: u64) -> u64 {
    asked.max(first)
}

/// A lookup by message id: the message's number. `None` for an id of an earlier part's message.
pub(crate) async fn message_by_id<B: SessionBackend>(
    session: &Session<B>,
    mid: &str,
) -> Result<Option<u64>, SessionError> {
    session.find_message(mid).await
}

/// Entries by their message ids, in the order of their numbers. An id of an earlier part's
/// message is left out, like an id nobody has.
pub(crate) async fn entries_by_id<B: SessionBackend>(
    session: &Session<B>,
    mids: &[String],
) -> Result<Vec<StoredEntry>, SessionError> {
    session.compaction_entries_by_mid(mids).await
}

/// A lookup by part number, as `session.entries` numbers parts: the message whose numbering
/// `tag` falls into. `None` for a number at or below `Session::tag_before`, which a message of
/// an earlier part has.
pub(crate) async fn entry_by_part_number<B: SessionBackend>(
    session: &Session<B>,
    tag: u64,
) -> Result<Option<StoredEntry>, SessionError> {
    session.compaction_tagged_entry(tag).await
}

/// [`entry_by_part_number`] for a number as the model was shown it, which an output reference
/// names. The runner's own numbering has no mark in the head, so the session's first message is
/// what ends the search: a smaller number is on no message here.
pub(crate) async fn entry_by_shown_number<B: SessionBackend>(
    session: &Session<B>,
    tag: u64,
) -> Result<Option<StoredEntry>, SessionError> {
    session.tagged_entry(tag).await
}

/// A lookup by tool call key: the call's dispatch, with its record's seq. `None` for a call that
/// an earlier part's message made.
pub(crate) async fn call_by_key<B: SessionBackend>(
    session: &Session<B>,
    call_key: &str,
) -> Result<Option<(u64, ToolIntent)>, SessionError> {
    let named = session.find_id(IdKind::CallKey, call_key).await?;
    Ok(named.into_iter().find_map(|(seq, record)| match record {
        Record::ToolIntent(intent) => Some((seq, intent)),
        _ => None,
    }))
}

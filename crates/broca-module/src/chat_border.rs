//! Where a session's messages begin in its chat, and what a read below that is answered.
//!
//! A session can continue a chat that another session began: its first message then has a number
//! above 1, and the messages before it stay in sealed parts of other stores, which its head names
//! (`Session::earlier`). Message numbers count the chat's messages. So a message's **number** is
//! never how many messages the session holds, nor where the message stands in a page: the first
//! follows from [`Served`], the second from the number of the page's first message.
//!
//! The lookups here answer from the session's own messages: a page asked for below the border
//! starts at the session's first message, and something an earlier part holds isn't found. A read
//! that serves the earlier parts too asks those beside it, through `chat_parts`.
//!
//! Two changes to a session ask the earlier parts about an id: whether a view's cut, or the
//! message an undo names, lies before the border. They ask an [`EarlierMessages`], and only once
//! neither the session nor its head knows the id. A freeze asks it which formats the parts are
//! stored in.

use async_trait::async_trait;
use broca_core::compaction_v2::{protocol::read::Entry, views::MovedThrough};
use broca_protocol::BindIdentity;
use broca_session_loop::{compaction, run::LoopError};
use broca_session_store::backend::SessionBackend;
use broca_session_store::head::EarlierPart;
use broca_session_store::idindex::IdKind;
use broca_session_store::record::{Record, ToolIntent};
use broca_session_store::session::{
    PartError, PartThrough, RevertRefusal, Reverted, Session, SessionError, StoredEntry,
};
use cortexkit_role_llm_runner::errors::SealedHistoryRefusal;
use cortexkit_role_llm_runner::sealed::{Formats, SealedThrough};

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

    /// The number of the chat's newest message, which an earlier part holds while the session has
    /// none. `None` for a chat without messages.
    pub fn newest_in_chat(self) -> Option<u64> {
        (self.newest > 0).then_some(self.newest)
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

/// Answers about the parts that hold a chat's older messages.
#[async_trait]
pub trait EarlierMessages: Send + Sync {
    /// The number of the message with id `mid`, or `None` when none of `parts` holds it. `parts`
    /// are the chat's earlier parts, oldest first, as `Session::earlier` gives them. Refuses
    /// `sealed_part_unreadable` when a part that may hold the message can't be read: such a
    /// message is never called unknown. Looks the id up in each part's own index, and never reads
    /// a part through.
    async fn message_by_id(
        &self,
        parts: &[EarlierPart],
        mid: &str,
    ) -> Result<Option<u64>, SealedHistoryRefusal>;

    /// The names of the formats that a reader of `parts` has to know, for each of their stores.
    /// Fails when the head of one part can't be read, and reads nothing but heads.
    async fn formats(&self, parts: &[EarlierPart]) -> Result<Formats, PartError>;
}

/// [`EarlierMessages::message_by_id`] of `earlier`. Without anyone to ask, `parts` can't be read
/// now.
pub(crate) async fn message_before(
    earlier: Option<&dyn EarlierMessages>,
    parts: &[EarlierPart],
    mid: &str,
) -> Result<Option<u64>, SealedHistoryRefusal> {
    match (earlier, parts.last()) {
        (_, None) => Ok(None),
        (Some(earlier), _) => earlier.message_by_id(parts, mid).await,
        (None, Some(newest)) => Err(unreadable(&newest.part.through, PartError::Io)),
    }
}

/// The refusal of a question that the part ending with `through` can't answer because of `error`.
pub fn unreadable(through: &PartThrough, error: PartError) -> SealedHistoryRefusal {
    SealedHistoryRefusal::sealed_part_unreadable(&sealed_through(through), error.reason())
}

fn sealed_through(through: &PartThrough) -> SealedThrough {
    SealedThrough::new(through.ordinal, &through.mid, through.tag_checkpoint)
}

/// Puts the entry that stands in for the chat's last message before `session` in front of
/// `entries`, the session's own, so that a view cutting through that message can be checked and
/// planned against them. Nothing for a session that starts its chat.
pub(crate) fn with_border<B: SessionBackend>(
    session: &Session<B>,
    mut entries: Vec<Entry>,
) -> Vec<Entry> {
    let border = session.border().and_then(|border| {
        let border = MovedThrough {
            mid: border.mid.clone(),
            ordinal: border.ordinal,
            tag_checkpoint: Some(border.tag_checkpoint),
        };
        border.stand_in()
    });
    if let Some(border) = border {
        entries.insert(0, border);
    }
    entries
}

/// Why an undo was refused. Nothing was written.
#[derive(Debug)]
pub enum UndoRefusal {
    /// The message lies at or before the border (`undo_past_sealed`), or an earlier part that may
    /// hold it can't be read (`sealed_part_unreadable`).
    Sealed(SealedHistoryRefusal),
    Session(SessionError),
    /// The compaction views that the session goes on with can't be read.
    Views(LoopError),
}

/// [`Session::revert`] for a chat that may have earlier parts: an undo to a message in one of them
/// is refused as one that goes behind the border, not as one to a message nobody knows. The session
/// goes on with the compaction views that still fit it. Every operation that undoes messages goes
/// through here, and whoever holds the session's compaction state restores it afterwards. An undo
/// within the session asks `earlier` nothing, nor does one to the border's own message.
pub async fn revert<B: SessionBackend>(
    session: &mut Session<B>,
    bind: &BindIdentity,
    target: &str,
    resend: Vec<Record>,
    tag_high: Option<u64>,
    now_ms: u64,
    earlier: Option<&dyn EarlierMessages>,
) -> Result<Reverted, UndoRefusal> {
    let past = |border: &PartThrough| {
        UndoRefusal::Sealed(SealedHistoryRefusal::undo_past_sealed(&sealed_through(
            border,
        )))
    };
    let found = session.find_message(target).await;
    let views = match found.map_err(UndoRefusal::Session)? {
        Some(ordinal) => {
            let views = compaction::views_kept_by_undo(&*session, bind, ordinal);
            views.await.map_err(UndoRefusal::Views)?
        }
        // The session refuses it below, or answers a repeated undo.
        None => Vec::new(),
    };
    let reverted = session.revert_carrying(target, resend, &views, tag_high, now_ms);
    let refusal = match reverted.await {
        Err(SessionError::RevertRefused(refusal)) => refusal,
        reverted => return reverted.map_err(UndoRefusal::Session),
    };
    let refusal = match refusal {
        RevertRefusal::PastBorder(border) => return Err(past(&border)),
        RevertRefusal::NotInSession(border) => {
            let older = message_before(earlier, session.earlier(), target).await;
            if older.map_err(UndoRefusal::Sealed)?.is_some() {
                return Err(past(&border));
            }
            RevertRefusal::UnknownMessage
        }
        refusal => refusal,
    };
    Err(UndoRefusal::Session(SessionError::RevertRefused(refusal)))
}

/// Answers for tests whose session names earlier parts that no store holds. It finds no message in
/// them, but tells their formats, which every freeze asks for.
#[cfg(test)]
pub(crate) struct OnlyFormats;

#[cfg(test)]
#[async_trait]
impl EarlierMessages for OnlyFormats {
    async fn message_by_id(
        &self,
        parts: &[EarlierPart],
        mid: &str,
    ) -> Result<Option<u64>, SealedHistoryRefusal> {
        message_before(None, parts, mid).await
    }

    async fn formats(&self, parts: &[EarlierPart]) -> Result<Formats, PartError> {
        let names = || vec![broca_records::floor::SEALED_IMPORT_FEATURE.to_owned()];
        let stores = parts.iter().map(|part| part.store.clone());
        Ok(stores.map(|store| (store, names())).collect())
    }
}

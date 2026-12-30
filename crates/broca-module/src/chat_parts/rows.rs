//! Stored messages, whichever files hold them.
//!
//! Reads ask the session that runs now and an earlier part of its chat the same questions, and
//! work on the same stored rows after that. [`Rows`] is those questions. The session answers from
//! its own messages, a part from the messages its reference names.

use std::sync::{Arc, Mutex};

use broca_session_store::backend::SessionBackend;
use broca_session_store::idindex::IdKind;
use broca_session_store::record::{Record, RunStart};
use broca_session_store::session::{
    NumberLookup, PageDirection, PartError, Session, SessionError, StoredEntry,
};
use cortexkit_role_llm_runner::sealed::SealedThrough;

use super::opened::{Medium, OpenPart};
use crate::serve::ServeError;

/// What a read asks of stored messages. Message numbers are the chat's.
pub(crate) trait Rows {
    /// Up to `limit` entries from message `from` in `direction`, oldest first either way, as
    /// `session.read` serves them.
    async fn entries(
        &self,
        from: u64,
        direction: PageDirection,
        limit: usize,
    ) -> Result<Vec<StoredEntry>, SessionError>;

    /// [`Rows::entries`] as `session.entries` serves them.
    async fn compaction_entries(
        &self,
        from: u64,
        direction: PageDirection,
        limit: usize,
    ) -> Result<Vec<StoredEntry>, SessionError>;

    /// The entry with message id `mid`, as `session.entries` serves it.
    async fn by_mid(&self, mid: &str) -> Result<Option<StoredEntry>, SessionError>;

    /// The number of the message, and the position of its block, that has part number `number` as
    /// `session.entries` numbers parts.
    async fn by_number(&self, number: u64) -> Result<Option<(u64, usize)>, SessionError>;

    /// The records `id` names, with their seqs: the start of a run, or the dispatch of a call.
    async fn records_by_id(
        &self,
        kind: IdKind,
        id: &str,
    ) -> Result<Vec<(u64, Record)>, SessionError>;

    /// The ledger record at `seq`.
    async fn record(&self, seq: u64) -> Result<Option<Record>, SessionError>;

    /// The records from seq `first` through seq `last`, in order.
    async fn records_between(
        &self,
        first: u64,
        last: u64,
    ) -> Result<Vec<(u64, Record)>, SessionError>;
}

impl<B: SessionBackend> Rows for Session<B> {
    async fn entries(
        &self,
        from: u64,
        direction: PageDirection,
        limit: usize,
    ) -> Result<Vec<StoredEntry>, SessionError> {
        let Some((from, limit)) = forward(self.first_ordinal(), from, direction, limit) else {
            return Ok(Vec::new());
        };
        crate::store_read::served_entries(self, from, limit).await
    }

    async fn compaction_entries(
        &self,
        from: u64,
        direction: PageDirection,
        limit: usize,
    ) -> Result<Vec<StoredEntry>, SessionError> {
        let Some((from, limit)) = forward(self.first_ordinal(), from, direction, limit) else {
            return Ok(Vec::new());
        };
        crate::store_read::served_compaction_entries(self, from, limit).await
    }

    async fn by_mid(&self, mid: &str) -> Result<Option<StoredEntry>, SessionError> {
        let mids = [mid.to_owned()];
        let found = crate::chat_border::entries_by_id(self, &mids).await?;
        Ok(found.into_iter().next())
    }

    async fn by_number(&self, number: u64) -> Result<Option<(u64, usize)>, SessionError> {
        let entries = crate::store_read::served_compaction_entries_by_tag(self, &[number]).await?;
        for stored in &entries {
            let entry = broca_session_loop::entries::project(stored).map_err(SessionError::Fold)?;
            let Some(part) = entry.parts.iter().find(|part| part.tag == Some(number)) else {
                continue;
            };
            let block = part.id.parse().map_err(|_| {
                SessionError::Fold(format!(
                    "message {} has a part whose id {:?} is no block index",
                    stored.ordinal, part.id
                ))
            })?;
            return Ok(Some((stored.ordinal, block)));
        }
        Ok(None)
    }

    async fn records_by_id(
        &self,
        kind: IdKind,
        id: &str,
    ) -> Result<Vec<(u64, Record)>, SessionError> {
        self.find_id(kind, id).await
    }

    async fn record(&self, seq: u64) -> Result<Option<Record>, SessionError> {
        self.ledger_record(seq).await
    }

    async fn records_between(
        &self,
        first: u64,
        last: u64,
    ) -> Result<Vec<(u64, Record)>, SessionError> {
        Session::records_between(self, first, last).await
    }
}

/// A page of a session whose first message is `first`, as a page that goes forward: where it
/// starts and how many entries it has. `None` for one that ends before `first`.
fn forward(first: u64, from: u64, direction: PageDirection, limit: usize) -> Option<(u64, usize)> {
    match direction {
        PageDirection::Forward => Some((from.max(first), limit)),
        PageDirection::Backward => {
            let held = (from + 1).checked_sub(first)?;
            let read = u64::try_from(limit).unwrap_or(u64::MAX).min(held);
            Some((from + 1 - read, read as usize)).filter(|(_, read)| *read > 0)
        }
    }
}

/// An open part, as one read uses it.
///
/// Code that reads stored rows reports a [`SessionError`], and some of it only a text. So this
/// keeps why the part couldn't be read, and the read's answer names that reason
/// ([`PartRows::refused`]), whatever became of the error on its way.
pub(crate) struct PartRows {
    pub(super) open: Arc<OpenPart>,
    pub(super) through: SealedThrough,
    /// Another module wrote the part (see [`super::closed_rows`]).
    pub(crate) closed: bool,
    failed: Mutex<Option<PartError>>,
}

impl PartRows {
    /// Keep a lost numbering distinct from a skipped number on both read routes.
    pub(crate) async fn lookup_number(
        &self,
        number: u64,
    ) -> Result<NumberLookup<(u64, usize)>, SessionError> {
        let found = self.told(self.open.part.lookup_number(number).await)?;
        Ok(found.map(|numbered| (numbered.entry.ordinal, numbered.block)))
    }

    pub(super) fn new(open: Arc<OpenPart>, through: SealedThrough, closed: bool) -> Self {
        Self {
            open,
            through,
            closed,
            failed: Mutex::default(),
        }
    }

    /// The part's messages: its first and its last.
    pub(crate) fn served(&self) -> crate::chat_border::Served {
        crate::chat_border::Served {
            first: self.open.part.reference().first,
            newest: self.through.ordinal,
        }
    }

    /// Notes that the part can't be served because of `error`.
    pub(super) fn fail(&self, error: PartError) -> SessionError {
        self.failed
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get_or_insert(error);
        SessionError::Fold(format!(
            "an earlier part of the chat can't be read: {error}"
        ))
    }

    fn told<T>(&self, read: Result<T, PartError>) -> Result<T, SessionError> {
        read.map_err(|error| self.fail(error))
    }

    /// Why a read failed on the part, or `None` when the part isn't why.
    fn failed(&self) -> Option<PartError> {
        *self
            .failed
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Why a read of only this part failed. When reading the files noted no failure, they hold rows
    /// that no build of this module writes, so the part counts as damaged.
    pub(crate) fn error(&self) -> PartError {
        self.failed().unwrap_or(PartError::Damaged)
    }

    /// The refusal of a read that failed on the part, or `None` when the part isn't why.
    pub(crate) fn refusal(&self) -> Option<ServeError> {
        let failed = self.failed()?;
        Some(super::unreadable(&self.through, failed))
    }

    /// The refusal of a read of only this part that failed (see [`PartRows::error`]).
    pub(crate) fn refused(&self) -> ServeError {
        super::unreadable(&self.through, self.error())
    }

    /// The medium with digest `sha256` that a message of the part holds.
    pub(crate) async fn medium(&self, sha256: &str) -> Result<Option<Medium>, SessionError> {
        self.told(self.open.medium(sha256).await)
    }

    /// The numbers of the messages that made a call with key `call_key`, whichever runner made
    /// it. Reads the whole part the first time (see [`OpenPart::contents`]).
    pub(crate) async fn callers(&self, call_key: &str) -> Result<Vec<u64>, SessionError> {
        let contents = self.told(self.open.contents().await)?;
        Ok(contents.callers(call_key).to_vec())
    }

    /// Whether an import wrote messages into the part's session.
    pub(crate) fn imported(&self) -> bool {
        self.open.part.imported()
    }

    /// The id under which facts of the part's runs are kept.
    pub(crate) fn session_id(&self) -> broca_session_store::codec::Id128 {
        self.open.part.session_id()
    }

    pub(crate) async fn run_start(&self, run_id: &str) -> Result<Option<RunStart>, SessionError> {
        if self.closed {
            return Ok(None);
        }
        let found = self.records_by_id(IdKind::RunId, run_id).await?;
        Ok(found.into_iter().find_map(|(_, record)| match record {
            Record::RunStart(start) => Some(*start),
            _ => None,
        }))
    }

    /// The message that numbered `number` for the model, as `store_output_refs` asks a session.
    pub(crate) async fn by_shown_number(
        &self,
        number: u64,
    ) -> Result<Option<StoredEntry>, SessionError> {
        self.told(self.open.part.entry_by_shown_number(number).await)
    }

    /// `entries`, unless one was stored before messages had facts: reads serve a message from
    /// them.
    fn with_facts(&self, entries: Vec<StoredEntry>) -> Result<Vec<StoredEntry>, SessionError> {
        if entries.iter().any(|entry| entry.state.facts.is_none()) {
            return Err(self.fail(PartError::Unsupported));
        }
        self.open.saw(&entries);
        Ok(entries)
    }
}

impl Rows for PartRows {
    async fn entries(
        &self,
        from: u64,
        direction: PageDirection,
        limit: usize,
    ) -> Result<Vec<StoredEntry>, SessionError> {
        let entries = self.open.part.entries(from, direction, limit).await;
        self.with_facts(self.told(entries)?)
    }

    async fn compaction_entries(
        &self,
        from: u64,
        direction: PageDirection,
        limit: usize,
    ) -> Result<Vec<StoredEntry>, SessionError> {
        let entries = self.open.part.compaction_entries(from, direction, limit);
        self.with_facts(self.told(entries.await)?)
    }

    async fn by_mid(&self, mid: &str) -> Result<Option<StoredEntry>, SessionError> {
        // The lookup serves the entry as `session.read` does; an enrollment can have decided
        // otherwise for compaction.
        let Some(found) = self.told(self.open.part.entry_by_mid(mid).await)? else {
            return Ok(None);
        };
        let entries = self.compaction_entries(found.ordinal, PageDirection::Forward, 1);
        Ok(entries.await?.pop())
    }

    async fn by_number(&self, number: u64) -> Result<Option<(u64, usize)>, SessionError> {
        let found = self.told(self.open.part.block_by_number(number).await)?;
        Ok(found.map(|numbered| (numbered.entry.ordinal, numbered.block)))
    }

    async fn records_by_id(
        &self,
        kind: IdKind,
        id: &str,
    ) -> Result<Vec<(u64, Record)>, SessionError> {
        self.told(self.open.part.records_by_id(kind, id).await)
    }

    async fn record(&self, seq: u64) -> Result<Option<Record>, SessionError> {
        let records = self.told(self.open.part.records_between(seq, seq).await)?;
        let mut ledger = records
            .into_iter()
            .filter(|(_, record)| record.stream() == broca_session_store::record::Stream::Ledger);
        Ok(ledger.next().map(|(_, record)| record))
    }

    async fn records_between(
        &self,
        first: u64,
        last: u64,
    ) -> Result<Vec<(u64, Record)>, SessionError> {
        self.told(self.open.part.records_between(first, last).await)
    }
}

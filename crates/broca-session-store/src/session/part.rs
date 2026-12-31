//! A sealed part of a chat: naming it, and reading it from another process.
//!
//! A chat can move from one runner to another without its closed messages being copied. They stay
//! in the store of the runner that wrote them, and the next runner gets a small reference
//! ([`PartRef`]) and reads them itself, with this library.
//!
//! **The reference** names a session, its incarnation, and one exact state of its sealed history:
//! everything up to its last message ([`PartThrough`]). It comes only from committed sealed
//! segments, never from the open log. It holds no path and no part of the session's name,
//! because it is stored and sent outside the store. It stays valid while the session's files
//! change without its messages changing: when sealed history grows, when old files are
//! collected, when the key is wrapped again.
//!
//! **The reader** ([`SealedPart`]) checks every member of the reference and then serves only
//! the messages the reference names, though the same files can hold later ones. It writes
//! nothing, takes no lock and never opens a log, so it works from a process that may only read,
//! while the owner writes. Where it can't be sure, it refuses with a [`PartError`]: a wrong
//! message in a chat is worse than a missing one.
//!
//! The owner can replace directory and index pages while a part is open, and deletes the old ones
//! after a grace period. So a read that misses an object reads the head once more, checks the
//! reference against it and tries again.

use std::collections::BTreeSet;
use std::fmt;
use std::sync::{Arc, Mutex};

use broca_protocol::content::{MediaRef, ToolResult};

use super::stored::Place;
use super::{Session, SessionError, StoredEntry, StoredLedger};
use crate::backend::SessionBackend;
use crate::codec::Id128;
use crate::directory::PageMemo;
use crate::fold::operations::Enrollment;
use crate::head;
use crate::idindex::IdKind;
use crate::keys::{Cipher, DeploymentKey};
use crate::record::{EntryFacts, Record};

mod backend;
mod last;
mod names;
mod numbers;
mod reader;
mod records;
mod shown;

use backend::ReadOnly;
use last::{LastMessage, SealedState};
use names::Names;
pub use names::PartSession;
use reader::{Attempt, CallMap, Pinned};

crate::message! {
    /// Names a sealed part of a session, at one exact state. The strings are opaque to everyone
    /// but this library. A session that continues the chat stores it in its head.
    #[derive(Debug, Clone, PartialEq, Eq, Hash)]
    pub struct PartRef {
        /// The session, by its address in the store and a digest of its whole identity.
        1 req locator: String,
        /// The session's incarnation, which changes when its history is replaced.
        2 req incarnation: String,
        /// The part's exact state: that its last message, and so every message before it, is the
        /// one that was named.
        3 req position: String,
        /// The part's first message, counted in the whole chat.
        4 req first: u64,
        /// The highest part number before the first message, or 0.
        5 req tag_before: u64,
        6 req through: PartThrough,
    }
}

crate::message! {
    /// A part's last message.
    #[derive(Debug, Clone, PartialEq, Eq, Hash)]
    pub struct PartThrough {
        1 req ordinal: u64,
        2 req mid: String,
        /// The highest part number up to and including this message.
        3 req tag_checkpoint: u64,
    }
}

/// Why a part can't be opened or read. It says nothing about where the part is or what it holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PartError {
    /// The key that locks the part isn't loaded, or isn't granted to this process.
    KeyUnavailable,
    /// A file can't be read now, or the owner has to finish creating or repairing the session.
    Io,
    /// The session isn't here (any more), or its sealed history ends before the part does.
    Missing,
    /// The head, a page, a segment or a medium fails its check or is lost.
    Damaged,
    /// The part, or its reference, needs a newer reader, or it ends at a message no reader can
    /// continue from: one with a tool call that only a later message answers.
    Unsupported,
    /// There is a session, but not with the history the reference names.
    Mismatch,
}

type PartResult<T> = Result<T, PartError>;

impl PartError {
    /// The reason's name, as callers pass it on.
    pub fn reason(self) -> &'static str {
        match self {
            Self::KeyUnavailable => "key_unavailable",
            Self::Io => "io",
            Self::Missing => "missing",
            Self::Damaged => "damaged",
            Self::Unsupported => "unsupported",
            Self::Mismatch => "mismatch",
        }
    }

    /// Whether the same read can succeed later without anyone changing the part.
    pub fn retryable(self) -> bool {
        matches!(self, Self::KeyUnavailable | Self::Io)
    }
}

impl fmt::Display for PartError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.reason())
    }
}

impl std::error::Error for PartError {}

/// The format names that a part's session may need of this build's reader. It refuses a part with
/// any other name as [`PartError::Unsupported`], whichever store holds the part.
pub fn readable_features() -> &'static [&'static str] {
    broca_records::floor::KNOWN_FEATURES
}

/// The number of the newest storage format among `names`, such as those of [`SealedPart::features`].
/// A program whose `broca_records::floor::SESSIONS_FORMAT` is this or higher reads such a part, so a
/// sender can name this number instead of its own, which counts formats that the part doesn't use.
/// 0 without a name, and `None` when this build doesn't know one of them.
pub fn format_number(names: &[String]) -> Option<u64> {
    let known = broca_records::floor::FORMAT_FEATURES;
    names.iter().try_fold(0, |newest: u64, name| {
        let at = known.iter().position(|known| known == name)?;
        Some(newest.max(at as u64 + 1))
    })
}

/// Why a session with sealed messages gives no reference to them.
#[derive(Debug)]
pub enum NoPartRef {
    /// The last sealed message was stored before messages had facts, so it has no id and no part
    /// number to name it by.
    NoFacts { ordinal: u64 },
    /// The last sealed message leaves a tool call open that only a message after it answers. A
    /// runner that continued after it would have a call without a result. The next seal moves
    /// the border past the answer.
    CallsUnanswered { ordinal: u64 },
    /// The session enrolled in the current compaction contract after its last seal. That counted
    /// its part numbers again, which its sealed history doesn't say yet. The next seal does.
    EnrollmentNotSealed,
    /// Sealed history can't be read.
    Session(SessionError),
}

impl From<SessionError> for NoPartRef {
    fn from(error: SessionError) -> Self {
        Self::Session(error)
    }
}

/// Which way a page of entries goes from the number it starts at.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PageDirection {
    /// The entry with that number and the ones after it.
    Forward,
    /// The entry with that number and the ones before it.
    Backward,
}

/// What a lookup by tool call key found.
#[derive(Debug, Clone, PartialEq)]
pub enum CallLookup {
    /// The message that made the call.
    Found(Box<StoredEntry>),
    /// No message of the part made the call.
    NotInPart,
    /// The session's index doesn't cover every call, and it doesn't hold this one. The part may
    /// have it: [`SealedPart::entry_by_call_key_reading_every_message`] tells.
    NotIndexed,
}

/// The block that has a part number.
#[derive(Debug, Clone, PartialEq)]
pub struct NumberedBlock {
    /// The message, as [`SealedPart::compaction_entries`] serves it.
    pub entry: StoredEntry,
    /// The block's position in the message.
    pub block: usize,
}

/// A hole in an explicit list (for example after Undo) is different from a
/// number between checkpoints whose original block can no longer be identified.
#[derive(Debug, Clone, PartialEq)]
pub enum NumberLookup<T> {
    Found(T),
    Absent,
    NumbersUnknown,
}

impl<T> NumberLookup<T> {
    pub fn map<U>(self, f: impl FnOnce(T) -> U) -> NumberLookup<U> {
        match self {
            Self::Found(value) => NumberLookup::Found(f(value)),
            Self::Absent => NumberLookup::Absent,
            Self::NumbersUnknown => NumberLookup::NumbersUnknown,
        }
    }
}

/// A medium of a message.
#[derive(Debug, Clone, PartialEq)]
pub struct PartMedia {
    pub reference: MediaRef,
    /// The medium's bytes, checked against the reference. `None` when the message was stored
    /// without them.
    pub bytes: Option<Vec<u8>>,
}

/// A sealed part, open for reading (see the module docs).
pub struct SealedPart<B> {
    backend: B,
    part: PartRef,
    names: Names,
    pinned: Mutex<Arc<Pinned>>,
    /// Every call of the part, once a lookup read them all.
    calls: Mutex<Option<Arc<CallMap>>>,
}

/// Runs a read of a part, and runs it once more if it missed an object that the owner replaced.
macro_rules! read {
    ($part:expr, $reader:ident => $read:expr) => {{
        let mut attempt = Attempt::first($part);
        loop {
            let $reader = attempt.reader();
            // A read holds a folded block and its page of entries; boxed, so the caller's future
            // carries one pointer for it.
            let result = Box::pin($read).await;
            match result {
                Ok(value) => break Ok(value),
                Err(error) => match attempt.after(error).await {
                    Ok(again) => attempt = again,
                    Err(error) => break Err(error),
                },
            }
        }
    }};
}

impl<B: SessionBackend> SealedPart<B> {
    /// Opens the part `part` names, checking every member of the reference.
    ///
    /// It reads the head, one block of messages, and the indexes that lead to it: a number of
    /// reads that doesn't grow with the chat. When the part's last message was placed before its
    /// session enrolled in the current compaction contract, it also reads the enrollment's
    /// decisions, one object with an entry for each message before the enrollment.
    pub async fn open(
        backend: B,
        deployment: &DeploymentKey,
        part: &PartRef,
    ) -> Result<Self, PartError> {
        let names = Names::of(part)?;
        let pinned = Box::pin(async {
            let reads = ReadOnly::new(&backend);
            let (stored, _) = reads
                .read_head(&names.addr)
                .await
                .map_err(reader::storage)?
                .ok_or(PartError::Missing)?;
            let (head, key) = head::open(&stored, deployment).map_err(reader::no_head)?;
            let (kept_head, kept_key) = (stored.clone(), key.clone());
            match Pinned::check(&reads, &names, part, (stored, head, key)).await {
                Err(_) if reads.missed() => {
                    Pinned::again(&backend, &names, part, &kept_head, &kept_key).await
                }
                checked => checked,
            }
        })
        .await?;
        Ok(Self {
            backend,
            part: part.clone(),
            names,
            pinned: Mutex::new(Arc::new(pinned)),
            calls: Mutex::default(),
        })
    }

    /// The format names that a reader of the part `part` needs, as the head of its session has
    /// them. They can hold a name that this build doesn't know, with which [`SealedPart::open`]
    /// refuses the part. Reads the head and nothing else, so it checks the reference only as far as
    /// the head can.
    pub async fn features_of(
        backend: &B,
        deployment: &DeploymentKey,
        part: &PartRef,
    ) -> Result<Vec<String>, PartError> {
        let names = Names::of(part)?;
        let stored = backend.read_head(&names.addr).await;
        let (stored, _) = stored.map_err(reader::storage)?.ok_or(PartError::Missing)?;
        let (head, _) = head::open(&stored, deployment).map_err(reader::no_head)?;
        reader::check_head(&head, &names, part)?;
        Ok(head.features)
    }

    /// [`SealedPart::features_of`] of this part, from the head that is read already.
    pub fn features(&self) -> Vec<String> {
        Attempt::first(self).reader().pinned.features().to_vec()
    }

    /// The reference the part was opened with.
    pub fn reference(&self) -> &PartRef {
        &self.part
    }

    /// Up to `limit` entries from message `from` in `direction`, oldest first either way, with
    /// what [`Session::entries`] serves beside each. Every read of a part gives a message with its
    /// tags set, which say how it is shown: pass it to `broca_protocol::caller_message::served` or
    /// `broca_protocol::tags::exposed_message` as it is. A `from` outside the part starts at the
    /// nearest message of the part that lies in `direction`, if there is one. Reads only the
    /// blocks holding those entries, and the indexes that lead to them.
    pub async fn entries(
        &self,
        from: u64,
        direction: PageDirection,
        limit: usize,
    ) -> Result<Vec<StoredEntry>, PartError> {
        read!(self, reader => reader.entries(from, direction, limit))
    }

    /// [`SealedPart::entries`] as [`Session::compaction_entries`] serves them: with what the
    /// session's enrollment in the current compaction contract decided about the messages before
    /// it. The first page that reaches such a message also reads those decisions, one object;
    /// the part keeps them.
    pub async fn compaction_entries(
        &self,
        from: u64,
        direction: PageDirection,
        limit: usize,
    ) -> Result<Vec<StoredEntry>, PartError> {
        read!(self, reader => reader.compaction_entries(from, direction, limit))
    }

    /// The entry of message `ordinal`, or `None` when it isn't in the part. Reads one block.
    pub async fn entry(&self, ordinal: u64) -> Result<Option<StoredEntry>, PartError> {
        read!(self, reader => reader.entry(ordinal))
    }

    /// The entry with message id `mid`, or `None` when it isn't in the part. An id broca minted
    /// says where its message is, so this reads a few blocks. An id from an import is looked up
    /// in the import's map of ids: one object holding every imported id, read once.
    pub async fn entry_by_mid(&self, mid: &str) -> Result<Option<StoredEntry>, PartError> {
        read!(self, reader => reader.entry_by_mid(mid))
    }

    /// The facts of up to `limit` messages that end with message `from`, oldest first, without the
    /// messages: what they say isn't even decoded. Reads the blocks that hold them.
    pub async fn facts_back(
        &self,
        from: u64,
        limit: usize,
    ) -> Result<Vec<Arc<EntryFacts>>, PartError> {
        read!(self, reader => reader.facts_back(from, limit))
    }

    /// The block with part number `number`, in the numbering `session.entries` serves, or `None`
    /// when it isn't in the part. A binary search: it reads one block for each halving of the
    /// part's blocks.
    pub async fn block_by_number(&self, number: u64) -> Result<Option<NumberedBlock>, PartError> {
        Ok(match self.lookup_number(number).await? {
            NumberLookup::Found(found) => Some(found),
            NumberLookup::Absent | NumberLookup::NumbersUnknown => None,
        })
    }

    /// Like [`Self::block_by_number`], retaining why a number has no block for
    /// callers that must refuse a read rather than leave out an unknown number.
    pub async fn lookup_number(
        &self,
        number: u64,
    ) -> Result<NumberLookup<NumberedBlock>, PartError> {
        read!(self, reader => reader.block_by_number(number))
    }

    /// The message that made the call with key `call_key`. A key is unique only within the runner
    /// that minted it: `carrier` is that runner's module id, or `None` for a key broca minted.
    /// Reads a few index pages and blocks, whatever the part's length.
    ///
    /// An archive (a session [`Session::create_at_ordinal`] made) files every call when it is
    /// sealed, so there the answer is never [`CallLookup::NotIndexed`]. Any other session files
    /// only the calls it dispatched itself.
    pub async fn entry_by_call_key(
        &self,
        call_key: &str,
        carrier: Option<&str>,
    ) -> Result<CallLookup, PartError> {
        read!(self, reader => reader.entry_by_call_key(call_key, carrier))
    }

    /// [`SealedPart::entry_by_call_key`] without the index, so it always knows the answer: **the
    /// first call reads every message of the part**. It keeps each call's key and message number
    /// while the part is open, so a later call reads one block.
    pub async fn entry_by_call_key_reading_every_message(
        &self,
        call_key: &str,
        carrier: Option<&str>,
    ) -> Result<Option<StoredEntry>, PartError> {
        let kept = self.calls.lock().expect("a part's calls").clone();
        let calls = match kept {
            Some(calls) => calls,
            None => {
                let calls = Arc::new(read!(self, reader => reader.all_calls())?);
                *self.calls.lock().expect("a part's calls") = Some(Arc::clone(&calls));
                calls
            }
        };
        let named = (carrier.map(str::to_owned), call_key.to_owned());
        let found: BTreeSet<u64> = calls.get(&named).cloned().unwrap_or_default();
        match reader::one(found, call_key).map_err(reader::refused)? {
            Some(ordinal) => self.entry(ordinal).await,
            None => Ok(None),
        }
    }

    /// The medium at content block `block` of message `ordinal`, or, with `part`, at that
    /// position in the parts of the tool result the block is. `None` when the message isn't in
    /// the part or holds no medium there. Reads one block and the medium.
    pub async fn media(
        &self,
        ordinal: u64,
        block: usize,
        part: Option<usize>,
    ) -> Result<Option<PartMedia>, PartError> {
        read!(self, reader => reader.media(ordinal, block, part))
    }

    /// The id of the session that holds the part.
    pub fn session_id(&self) -> Id128 {
        Attempt::first(self).reader().session_id()
    }

    /// How the part's session is stored, which is also how its runs' setup parts are.
    pub fn cipher(&self) -> Cipher {
        Attempt::first(self).reader().cipher()
    }

    /// Whether an import wrote messages into the part's session.
    pub fn imported(&self) -> bool {
        Attempt::first(self).reader().imported()
    }

    /// The records of the part's session that `id` names, with their seqs, as
    /// [`Session::find_id`] finds them in a session. Only sealed ones. The messages they belong to
    /// can lie after the part, or an undo dropped them, which leaves these records: ask for the
    /// message to tell. Reads a few index pages and
    /// one block for each record.
    pub async fn records_by_id(
        &self,
        kind: IdKind,
        id: &str,
    ) -> Result<Vec<(u64, Record)>, PartError> {
        read!(self, reader => reader.records_by_id(kind, id))
    }

    /// The sealed records of the part's session from seq `first` through seq `last`, in order.
    /// Reads only the blocks that overlap the range.
    pub async fn records_between(
        &self,
        first: u64,
        last: u64,
    ) -> Result<Vec<(u64, Record)>, PartError> {
        read!(self, reader => reader.records_between(first, last))
    }

    /// The message whose numbering `number` falls into, as the runs of the part's session counted
    /// for the model: [`Session::tagged_entry`] over the part. A binary search, as
    /// [`SealedPart::block_by_number`] is.
    pub async fn entry_by_shown_number(
        &self,
        number: u64,
    ) -> Result<Option<StoredEntry>, PartError> {
        read!(self, reader => reader.entry_by_shown_number(number))
    }

    /// The stored tool result at content block `block` of message `ordinal`, or `None` when the
    /// message isn't in the part or that block isn't one. Reads one block.
    pub async fn tool_output(
        &self,
        ordinal: u64,
        block: usize,
    ) -> Result<Option<ToolResult>, PartError> {
        read!(self, reader => reader.tool_output(ordinal, block))
    }
}

/// The reference to all sealed messages of the session at `place`, or `None` when it has none.
///
/// `enrolled` is the enrollment the session itself knows of, when the caller has read its log.
async fn name_part<B: SessionBackend>(
    place: Place<'_, B>,
    enrolled: Option<&Option<Enrollment>>,
) -> Result<Option<PartRef>, NoPartRef> {
    let head = place.head;
    // A directory names a last message only when a segment of it places one.
    let last = head
        .transcript_dir
        .as_ref()
        .and_then(|root| root.last_ordinal);
    let Some(last) = last else {
        return Ok(None);
    };
    let state = SealedState::read(place).await?;
    if enrolled.is_some_and(|enrolled| *enrolled != state.enrolled) {
        return Err(NoPartRef::EnrollmentNotSealed);
    }
    let last = LastMessage::read(place, &state, last, &mut PageMemo::default()).await?;
    Ok(Some(PartRef {
        locator: names::locator(place.addr, head),
        incarnation: names::incarnation(&head.incarnation),
        position: names::position(last.seq),
        first: head.first_ordinal(),
        tag_before: head.tag_before(),
        through: last.through,
    }))
}

impl<B: SessionBackend> Session<B> {
    /// The reference to this session's sealed messages, through the last one, or `None` when
    /// nothing is sealed. Messages in the open log are never named: seal them first. Reads what
    /// [`SealedPart::open`] reads after the head.
    pub async fn sealed_part(&self) -> Result<Option<PartRef>, NoPartRef> {
        Box::pin(name_part(self.place(), Some(&self.operations.enrolled))).await
    }
}

impl<B: SessionBackend> StoredLedger<B> {
    /// [`Session::sealed_part`] at the pinned head. It never reads the open log, so it can't
    /// refuse with [`NoPartRef::EnrollmentNotSealed`]: the reference then has the part numbers
    /// from before the enrollment, and reads as another part after the next seal.
    pub async fn sealed_part(&self) -> Result<Option<PartRef>, NoPartRef> {
        Box::pin(name_part(self.place(), None)).await
    }
}

#[cfg(test)]
mod tests;

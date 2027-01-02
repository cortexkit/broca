//! A session's writer: creating a session, loading it, and appending to its open log.
//!
//! **Creating** writes the head first, naming the log it is about to create, then creates that
//! log and syncs its checkpoint and `WriterOpened` together before committing the new generation
//! in the head that makes the session local. While the head is `Creating`, the log is only a
//! draft: a retry recreates the same log, and no writer can mint identities before the commit.
//!
//! **Loading** reads the head, then the whole open log, and decides how the log ends before
//! writing anything. A clean log or a torn tail (an append that never finished) opens. A torn
//! tail that starts below the durable bound, or any damage, refuses by name: deciding between
//! debris of unsynced writes and corruption, and repairing the former, is crash recovery's job,
//! which isn't built yet. Opening the writer then commits a new generation in the head, cuts the
//! torn tail, and appends `WriterOpened` as a barrier before anything else. Both folds start from
//! the log's checkpoint and apply the log's records.
//!
//! A change's intent at the end of the log means that change never committed, so opening the
//! writer undoes it first (see `seal`).
//!
//! **Appending** folds a batch into the in-memory state, writes it in one call, and syncs it when
//! it's a barrier. A writer whose fold or write fails is poisoned: it accepts nothing more, and
//! its caller loads the session again, so it never appends on top of an end it isn't sure of.

use broca_records::floor::{MODEL_CHOICE_FEATURE, REPLACED_HISTORY_FEATURE, SEALED_IMPORT_FEATURE};

use crate::backend::{BackendError, SessionAddr, SessionBackend, Version};
use crate::checkpoint::Checkpoint;
use crate::codec::{ByteBuf, DecodeError, Id128, Message as _};
use crate::fold::conversation::Conversation;
use crate::fold::operations::Operations;
use crate::head::{
    self, EarlierPart, Head, HeadError, OpenLog, Residence, SessionStart, SessionTriple, WrappedKey,
};
use crate::idindex::{self, OpenIds};
use crate::keys::{self, random_id, Cipher, DataKey, DeploymentKey};
use crate::log::{ChainBase, FramePlace, LogEncoder, LogEnd, LogError, ReadLog};
use crate::metrics::{step, Step};
use crate::record::{ChangeAborted, OpeningAgentId, Record, Stream, WriterOpened};

/// The id of every session's first data key. The data key never rotates.
const DATA_KEY_ID: u16 = 1;

#[derive(Debug)]
pub enum SessionError {
    Backend(BackendError),
    Head(HeadError),
    Log(LogError),
    /// The session has no head.
    Missing,
    /// The head was created for another (project root, harness, session).
    TripleMismatch,
    /// An authenticated checkpoint or the folded state for a new checkpoint is invalid.
    Checkpoint(DecodeError),
    /// Invalid tool removal facts supplied for a write. Nothing was published.
    InvalidToolRemovalFacts(DecodeError),
    /// The saved choice of model or service level conflicts with the run or refresh. Nothing was written.
    InvalidModelChoice(DecodeError),
    /// Saved admission evidence was attached to the wrong pause. Nothing was published.
    InvalidRoutingAdmission(crate::record::InvalidRoutingAdmission),
    /// An unsettled spending pause contradicts its saved wait. Nothing was published.
    InvalidUnsettledWait(DecodeError),
    /// Invalid prepaid refusal evidence supplied for a write. Nothing was published.
    InvalidPrepaidRefusal(DecodeError),
    /// An answer-check append was refused before any record or feature was written.
    InvalidAnswerCheckAppend(&'static str),
    /// The records carry imported display metadata, which only the prepared import of an archive
    /// may write.
    UnsupportedImportedDisplay,
    /// A `RestoreBoundary` arrived while the latest run was unfinished or sends were queued,
    /// checked before any floor was raised. Nothing was appended and the writer is usable.
    RestoreBoundaryRefused(&'static str),
    /// The hold's shape, revision or session lifetime forbids the append. Nothing was written.
    SessionHoldRefused(SessionHoldRefusal),
    /// An account wait or opt-in could not be written. Nothing was appended.
    AccountWaitRefused(AccountWaitRefusal),
    /// The spending-check wait did not identify one eligible pending send. Nothing was published.
    SpendCheckWaitRefused {
        submission_id: String,
    },
    /// The proposed question could not be installed. No feature or record was written.
    QueuedAdmissionRefused(&'static str),
    /// The proposed retry or conflicting record was refused before any publication.
    QueuedSpendRetryRefused(&'static str),
    /// An invalid billing binding was refused before any publication. The writer is still usable.
    BillingBindingRefused(&'static str),
    /// The spending-resume mark contradicts the saved pause or append. Nothing was published.
    SpendResumeRefused(&'static str),
    /// Evidence in a committed batch contradicts a queued spending retry.
    QueuedSpendRetryFold(&'static str),
    /// Step spending evidence or a conflicting transition was refused before any publication.
    StepSpendQuestionRefused(&'static str),
    /// A stored record contradicts a step spending question or the run it names.
    StepSpendQuestionFold(&'static str),
    /// The open log is damaged, or acknowledged bytes are missing from it. Nothing was changed.
    Damaged(LogEnd),
    /// The records don't fold. The writer is poisoned.
    Fold(String),
    /// An earlier fold or write failed; load the session again.
    Poisoned,
    /// A change's intent closed the log; only its abort may be appended.
    ChangeOpen,
    /// A cut that doesn't name the first record of an entry in the open log.
    BadCut(u64),
    /// A seal would move the records of a compaction view the session still names out of the
    /// open log without carrying a copy of it: see [`Carry::records`].
    ViewNotCarried,
    /// A change's new log would start from a state that no longer names the session's
    /// enrollment in the current compaction contract. Nothing was committed.
    EnrollmentNotCarried,
    Directory(crate::directory::DirectoryError),
    Segment(crate::segment::SegmentError),
    Index(crate::idindex::IndexError),
    /// A revert was refused; nothing was written.
    RevertRefused(revert::RevertRefusal),
    /// A cut of an archive's last imports was refused; nothing was written.
    CutRefused(archive_cut::CutRefusal),
    /// A medium's bytes couldn't be stored or read back.
    Media(media::MediaError),
    /// The open log holds debris, or a recovery a crash interrupted: run
    /// [`Session::recover`], then load again.
    NeedsRecovery,
    /// Bytes a barrier acknowledged are damaged, from `at`. Nothing was changed; an operator has
    /// to look.
    Corrupt {
        at: u64,
        durable_bound: u64,
    },
    /// The open log's checkpoint is damaged, and rebuilding it isn't built yet.
    CheckpointLost,
    /// The session belongs to an actor that has stopped, so a run writing through it can't
    /// append or read anything more. Nothing of the request was appended.
    OwnerGone,
    /// The records start the run of a queued send that may no longer start: its sender was told
    /// that it ends by then. Nothing was appended.
    StartedTooLate,
    /// The session names an import's id map that is missing or doesn't read: damage, never an
    /// id the session doesn't hold.
    ImportedIdsDamaged(String),
    /// The session enrolled in the current compaction contract, and the object holding what its
    /// enrollment decided about the earlier messages is missing, doesn't read, or doesn't cover
    /// them (see `enrollment`): damage, never an empty overlay.
    EnrollmentDamaged(String),
    /// A read made while reads come from memory only (see [`Session::in_memory`]) needs history
    /// kept in storage. Nothing was read.
    NotInMemory,
    /// A read needs the original of a window message whose content was released from memory,
    /// and this read path doesn't read it back.
    NotHeld(u64),
    /// The session's head moved past the version a read was pinned at (see [`Session::view_at`]),
    /// or its open log is no longer the one pinned. Nothing was read; read it again.
    Moved,
    /// A move owns the session's writer until its cut aborts or releases.
    SessionMoving {
        cut_id: String,
    },
    /// The retained copy is fenced because another computer holds the session. `holder` is
    /// that computer's box id, when the release named one: the only name a caller is told.
    SessionMoved {
        holder: Option<String>,
    },
    /// The retained copy is fenced because the agent is in an archive file.
    SessionArchived {
        archive: String,
    },
}

#[derive(Debug, PartialEq, Eq)]
pub enum SessionHoldRefusal {
    Invalid(DecodeError),
    StaleRevision { current: u64 },
    Released,
}

#[derive(Debug, PartialEq, Eq)]
pub enum AccountWaitRefusal {
    Invalid(DecodeError),
    IneligibleSubmission,
}

impl From<BackendError> for SessionError {
    fn from(error: BackendError) -> Self {
        if error.restore_key_absent() {
            Self::Head(HeadError::NoKey)
        } else {
            Self::Backend(error)
        }
    }
}

impl From<LogError> for SessionError {
    fn from(error: LogError) -> Self {
        Self::Log(error)
    }
}

/// The chain base a log's checkpoint names: each stream's last record before the log.
fn chain_base(body: &[u8]) -> Result<ChainBase, String> {
    let checkpoint = Checkpoint::decode(body).map_err(|e| e.to_string())?;
    Ok(ChainBase {
        transcript: checkpoint.transcript_base,
        ledger: checkpoint.ledger_base,
    })
}

/// What frames authenticate together with their header: the session id and the log's name.
fn log_bind(session: &Id128, log: &Id128) -> Vec<u8> {
    let mut bind = session.0.to_vec();
    bind.extend_from_slice(&log.0);
    bind
}

/// The folds a load starts from its open log's checkpoint, and what it keeps of the log's
/// records, as it takes them in one by one (see [`Session::read`]).
struct Folds {
    /// The last ledger record the checkpoint already folds in.
    covers_through: u64,
    /// The checkpoint's next seq.
    next_seq: u64,
    conversation: Conversation,
    operations: Operations,
    open_ids: OpenIds,
    window: OpenLogIndex,
    kept: kept::KeptRecords,
    /// What the log's facts repeat, held once (see `crate::interned`).
    interner: crate::interned::Interner,
    /// The media fold, which hands over the images' events of the records after the saved
    /// index's through-seq as the load reads them, so an open reads no record twice.
    media: media_index::Loading,
    reply_fallbacks: model_fallback::ReplyFallbacks,
    request_history: request_history::RequestHistoryIndex,
}

impl Folds {
    /// Folds starting from `checkpoint`, filing ids under `hash_key`, keeping records as a writer
    /// (`per_run`) or as a view does.
    fn start(checkpoint: Checkpoint, hash_key: [u8; 32], per_run: bool) -> Box<Self> {
        Box::new(Self {
            reply_fallbacks: model_fallback::ReplyFallbacks::from_operations(
                &checkpoint.operational,
            ),
            media: media_index::Loading::new(&checkpoint),
            covers_through: checkpoint.covers_through,
            next_seq: checkpoint.next_seq,
            window: OpenLogIndex::from_checkpoint(checkpoint.activity_ms, checkpoint.next_seq),
            conversation: checkpoint.conversation,
            operations: checkpoint.operational,
            open_ids: OpenIds::new(hash_key),
            kept: kept::KeptRecords::loading(per_run),
            interner: Default::default(),
            request_history: Default::default(),
        })
    }

    /// Folds the log's next record, at `seq` with its frame at `place`, and keeps it if the
    /// session keeps it. A ledger record the checkpoint already covers is only kept.
    fn fold(
        &mut self,
        seq: u64,
        mut record: Record,
        place: FramePlace,
    ) -> Result<(), SessionError> {
        // Interned before the fold and the kept records share it.
        self.interner.record(&mut record);
        self.window.note(seq, &record);
        if seq > self.covers_through {
            self.reply_fallbacks
                .note_in_fold(seq, &record, &self.operations);
        } else {
            self.reply_fallbacks.note(seq, &record);
        }
        // The media fold reads each record against the folds as they stand before it.
        self.media
            .note(seq, &record, &self.conversation, &self.operations);
        let ledger = record.stream() == Stream::Ledger;
        self.open_ids.place_transcript(seq, &record, place);
        let mut from_memory = false;
        if !(ledger && seq <= self.covers_through) {
            if ledger {
                from_memory = self.open_ids.file(seq, &record, place);
            }
            apply_checked(&mut self.conversation, &mut self.operations, seq, &record)?;
        }
        if seq > self.covers_through || matches!(record, Record::View(_) | Record::ViewApplied(_)) {
            self.request_history
                .note(seq, &record, &self.conversation, &self.operations);
        }
        // A run start drops the kept records of the run before it; the id index takes over those
        // it reads from memory.
        let open_ids = &mut self.open_ids;
        let returned = self
            .kept
            .load(seq, record, |seq, record| open_ids.adopt(seq, record));
        if from_memory {
            match returned {
                Some(record) => self.open_ids.hold(seq, record),
                None => self.open_ids.kept_holds(seq),
            }
        }
        Ok(())
    }
}

/// Reads the open log of `head`'s session from its `bytes` batch by batch and folds each batch as it is read, so a load
/// never holds the whole decoded log: each batch is folded and then dropped, but for what the
/// session keeps. Returns the log as read, and the folds. A clean log, or one ending in a torn
/// tail (a write cut short, or zero-filled blocks), opens; debris needs a recovery first, and
/// damage to acknowledged bytes refuses. Errors come in the order a read of the whole log
/// followed by its fold gives them: the log's, then its verdict, then the first record that
/// doesn't fold. It runs outside the async read that calls it, so the folds it builds take no
/// room in that read's future or its stack frame.
#[inline(never)]
fn fold_log(
    head: &Head,
    bytes: Vec<u8>,
    frame_key: &crate::frame::FrameKey,
    bind: &[u8],
    synced_len: u64,
    hash_key: [u8; 32],
    per_run: bool,
) -> Result<(ReadLog, Box<Folds>), SessionError> {
    let mut replay = LogReplay::new(head, &bytes, frame_key, bind, synced_len, hash_key, per_run);
    while let Some(batch) = replay.next_batch()? {
        let started = replay
            .folds
            .as_mut()
            .expect("the folds start at the first batch");
        for ((seq, record), place) in batch.records.into_iter().zip(batch.places) {
            if let Err(error) = started.fold(seq, record, place) {
                replay.failed = Some(error);
                break;
            }
        }
    }
    replay.finish()
}

/// Shared streaming decode for ordinary opens and opens that can consult sealed queue evidence.
struct LogReplay<'a> {
    head: &'a Head,
    bytes: &'a [u8],
    frame_key: &'a crate::frame::FrameKey,
    bind: &'a [u8],
    synced_len: u64,
    hash_key: [u8; 32],
    per_run: bool,
    reader: crate::log::LogReader<'a, CheckpointChain>,
    folds: Option<Box<Folds>>,
    failed: Option<SessionError>,
}

type CheckpointChain = fn(&[u8]) -> Result<ChainBase, String>;

impl<'a> LogReplay<'a> {
    fn new(
        head: &'a Head,
        bytes: &'a [u8],
        frame_key: &'a crate::frame::FrameKey,
        bind: &'a [u8],
        synced_len: u64,
        hash_key: [u8; 32],
        per_run: bool,
    ) -> Self {
        Self {
            head,
            bytes,
            frame_key,
            bind,
            synced_len,
            hash_key,
            per_run,
            reader: crate::log::LogReader::new(bytes, frame_key, bind, synced_len, chain_base),
            folds: None,
            failed: None,
        }
    }

    fn next_batch(&mut self) -> Result<Option<crate::log::ReadBatch>, SessionError> {
        while let Some(batch) = self.reader.next_batch()? {
            // Even after the first fold failure, finish decoding for the log's damage verdict.
            if self.failed.is_some() {
                continue;
            }
            if self.folds.is_none() {
                match stored::decode_checkpoint(self.head, self.reader.checkpoint()) {
                    Ok(checkpoint) => {
                        self.folds = Some(Folds::start(checkpoint, self.hash_key, self.per_run))
                    }
                    Err(error) => {
                        self.failed = Some(SessionError::Checkpoint(error));
                        continue;
                    }
                }
            }
            return Ok(Some(batch));
        }
        Ok(None)
    }

    fn finish(self) -> Result<(ReadLog, Box<Folds>), SessionError> {
        let read = match crate::damage::verdict(
            self.reader.finish(),
            self.bytes,
            self.frame_key,
            self.bind,
            self.synced_len,
            chain_base,
            None,
        )? {
            crate::damage::Verdict::Opens(read) => read,
            crate::damage::Verdict::Debris(_) => return Err(SessionError::NeedsRecovery),
            crate::damage::Verdict::Corrupt { at, durable_bound } => {
                return Err(SessionError::Corrupt { at, durable_bound })
            }
        };
        if let Some(error) = self.failed {
            return Err(error);
        }
        // A log with no record batches folds from just the checkpoint.
        let mut folds = match self.folds {
            Some(folds) => folds,
            None => Folds::start(
                stored::decode_checkpoint(self.head, &read.checkpoint)
                    .map_err(SessionError::Checkpoint)?,
                self.hash_key,
                self.per_run,
            ),
        };
        folds.conversation.replay_model_boundaries(u64::MAX);
        drop_finished_repetition(&mut folds.conversation, &folds.operations);
        if let Some(len) =
            crate::log::first_frame_len(self.bytes).and_then(std::num::NonZeroU32::new)
        {
            // A view reads that frame back to serve its open log whole.
            folds.kept.view_checkpoint(len, folds.covers_through);
        }
        Ok((read, folds))
    }
}

/// Folds one record, at `seq`, into whichever fold its stream belongs to. Appending uses it, and
/// so does a copy of the folds that must stay equal to a session's own. The conversation is told
/// of the session's enrollment in the current compaction contract, which the operational fold
/// keeps, before every transcript record it folds: where stored results stop carrying the text
/// delivered with them (`Conversation::enrolled`) depends on it, and a window folded again from
/// an older checkpoint must fold alike.
pub fn apply(
    conversation: &mut Conversation,
    operations: &mut Operations,
    seq: u64,
    record: &Record,
) -> Result<(), String> {
    apply_checked(conversation, operations, seq, record).map_err(fold_reason)
}

fn fold_reason(error: SessionError) -> String {
    match error {
        SessionError::Fold(why) => why,
        other => format!("operations: {other:?}"),
    }
}

fn operations_fold_error(error: crate::fold::operations::FoldError) -> SessionError {
    match error {
        crate::fold::operations::FoldError::QueuedSpendRetry(why) => {
            SessionError::QueuedSpendRetryFold(why)
        }
        crate::fold::operations::FoldError::StepSpendQuestion(why) => {
            SessionError::StepSpendQuestionFold(why)
        }
        other => SessionError::Fold(format!("operations: {other:?}")),
    }
}

fn apply_checked(
    conversation: &mut Conversation,
    operations: &mut Operations,
    seq: u64,
    record: &Record,
) -> Result<(), SessionError> {
    match record.stream() {
        Stream::Transcript => {
            conversation.enrolled(operations.enrolled_through());
            conversation
                .apply_at(Some(seq), record)
                .map_err(|e| SessionError::Fold(format!("conversation: {e:?}")))?;
            operations.observe_model_answer(record);
            crate::placement::raise_tag_high(conversation, operations, record);
            Ok(())
        }
        Stream::Ledger => {
            operations
                .apply_at(Some(seq), record)
                .map_err(operations_fold_error)?;
            conversation.apply_model_boundary_at(seq, record);
            conversation.enrolled(operations.enrolled_through());
            if matches!(record, Record::RunEnd(_)) {
                drop_finished_repetition(conversation, operations);
            }
            crate::placement::raise_tag_high(conversation, operations, record);
            Ok(())
        }
    }
}

fn drop_finished_repetition(conversation: &mut Conversation, operations: &Operations) {
    if operations
        .run
        .as_ref()
        .is_some_and(|run| run.finished.is_some())
    {
        conversation.drop_tool_repetition();
    }
}

/// Refuses entry facts that give a message another id than the one its step or batch announced
/// (`StepStart::mid`, `BatchStart::mid`): a live subscriber already saw the message under the
/// announced id, so two ids for one message mean the session's records disagree. The facts
/// checked are a model-written message's, for the newest message: the step's assistant
/// message, placed or held for its tool results, or the tool-results message the batch's last
/// reply placed. Facts written before announcements were recorded have nothing to match.
///
/// A writer checks facts as it appends them, against the folds just before them. A log read
/// back isn't checked again: a seal or a revert copies earlier messages' facts into the new log
/// with their first ids, while the folds they're replayed against already moved on to later
/// steps.
pub fn check_announced_mid(
    conversation: &Conversation,
    operations: &Operations,
    record: &Record,
) -> Result<(), String> {
    use broca_protocol::content::Role;
    let Record::EntryFacts(facts) = record else {
        return Ok(());
    };
    let Some(run) = operations.run.as_ref() else {
        return Ok(());
    };
    if !facts.native {
        return Ok(());
    }
    let held = conversation
        .open_entry()
        .filter(|(ordinal, ..)| *ordinal == facts.ordinal)
        .map(|(_, message, _)| message.role);
    let newest = (facts.ordinal == conversation.placed)
        .then(|| conversation.window_message(facts.ordinal))
        .flatten()
        .map(|message| message.role());
    let announced = match held.or(newest) {
        Some(Role::Assistant) => run.step_mid.as_ref(),
        Some(Role::Tool) => run
            .open_batch
            .as_ref()
            .and_then(|batch| batch.results_mid.as_ref()),
        _ => None,
    };
    match announced {
        Some(announced) if *announced != facts.mid => Err(format!(
            "message_id_mismatch: message {} has id {} but its start announced {announced}",
            facts.ordinal, facts.mid
        )),
        _ => Ok(()),
    }
}

/// What [`Session::read`] found: a creation that never committed, or a log read and folded.
enum Loaded<B: SessionBackend> {
    Creating {
        backend: B,
        addr: SessionAddr,
        // Boxed, as the open session is: a head is large, and the two variants should cost alike.
        head: Box<Head>,
        version: Version,
        key: DataKey,
        log: Id128,
    },
    Open {
        session: Box<Session<B>>,
        read: ReadLog,
        end: u64,
    },
}

/// A session loaded for reading only ([`Session::view`]). It gives the session's read methods,
/// which take `&self`, and none of its writes, which take `&mut self`.
pub struct SessionView<B: SessionBackend>(Session<B>);

impl<B: SessionBackend> std::ops::Deref for SessionView<B> {
    type Target = Session<B>;

    fn deref(&self) -> &Session<B> {
        &self.0
    }
}

/// A session open for writing. It holds the head version it last committed, which fences every
/// write it makes.
pub struct Session<B: SessionBackend> {
    // Drop the validity owner before any of the writer's other resources.
    payer_generation: Option<payer_validity::PayerGeneration>,
    backend: B,
    addr: SessionAddr,
    head: Head,
    version: Version,
    key: DataKey,
    /// Keys available when this writer opened. A queued start uses them to read its
    /// saved model settings for the spending check, without keeping the settings here.
    setup_read_keys: crate::setup::ReadKeys,
    encoder: LogEncoder,
    log: Id128,
    poisoned: bool,
    payer_head_uncertain: bool,
    /// Full file length at a read-only open, including any incomplete append.
    viewed_log_len: Option<u64>,
    pub conversation: Conversation,
    /// Boxed: this state (what the session's ledger records add up to: its runs, tool calls and
    /// queued sends) is most of a session's size, and a session is moved by value through every
    /// open and load, so holding it inline made each of those moves copy it.
    pub operations: Box<Operations>,
    /// The ids the open log's ledger records name, so `find_id` finds ids not sealed yet (see
    /// [`OpenIds`]).
    open_ids: OpenIds,
    /// What the open log's records name: each new message's ordinal, so `find_message` finds
    /// its id before it's sealed, and where each media digest's bytes are stored.
    window: OpenLogIndex,
    /// The import's id map, once read (see `import`).
    imported: import::IdMapCache,
    /// The import an archive session prepared last (see `import`).
    checked_import: Option<import::Checked>,
    /// Whether this is the staged replacement of a session in which a chat goes on, whose import
    /// is held to other rules than a sealed part's (see `import::archive`).
    goes_on: bool,
    /// The enrollment's decisions, once read or written (see `enrollment`).
    enrollment: enrollment::OverlayCache,
    /// What the session keeps of its sealed history while it's open (see `entry_by_mid` and
    /// `keep_sealed_derived`).
    sealed_entries: read::SealedEntries,
    /// Told of every batch this writer appends (see [`Session::observe_appends`]).
    observer: Option<FoldedAppendObserver>,
    /// Made for the first observer that asks for it, so a session that is only read holds none.
    append_waits: std::sync::OnceLock<AppendWaits>,
    /// The open log's records kept in memory (see `kept`).
    kept: kept::KeptRecords,
    request_history: request_history::RequestHistoryIndex,
    /// The media fold, and the media index the open log's checkpoint names (see `media_index`).
    media: media_index::MediaState,
    /// Set while reads come from memory only (see [`Session::in_memory`]).
    memory_only: std::sync::atomic::AtomicBool,
    /// Where a read refused for needing storage while reads came from memory only.
    memory_refused: kept::RefusedAt,
    retired_tag_floor: u64,
    /// What the session's facts repeat, held once (see `crate::interned`).
    interner: crate::interned::Interner,
    /// Bounded reply facts derived while folding records, never encoded or fetched for a read.
    reply_fallbacks: model_fallback::ReplyFallbacks,
}

mod queued_pause;
mod queued_start;
pub use queued_start::{compare_queued_pause, compare_queued_start};
mod payer_validity;
mod selected_turn;
pub use payer_validity::PayerValidityToken;
mod answer_check;
mod store_features;

/// Where a session stood when it was read: the head version, the open log, and how many of the
/// log's bytes were read. A view loaded at a position never changes, so it can be kept and served
/// again for as long as the session stays there.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Position {
    pub version: Version,
    pub log: Id128,
    pub len: u64,
}

/// What a session's writer tells the observer of its appends (see [`Session::observe_appends`]).
#[derive(Clone, Copy)]
pub enum Appended<'a> {
    /// Records the writer appended, the first at seq `first`, told once their append returned.
    /// `durable` says the append ended with a barrier; records appended without one become
    /// durable at the next barrier, told as `Synced` or by the next durable `Records`.
    Records {
        first: u64,
        records: &'a [Record],
        durable: bool,
    },
    /// Every record appended so far is durable.
    Synced,
    /// A revert replaced the session's history after a cut: records told before may be gone
    /// from the branch the session now holds.
    Replaced,
}

/// Where an append's records come from.
#[derive(Clone, Copy, PartialEq, Eq)]
enum AppendSource {
    /// A caller, or the session's own bookkeeping.
    Caller,
    /// The prepared import of an archive, whose records were checked together.
    Import,
}

/// The observer of a session's appends: it runs on the writer's task, right after each append
/// returns, so it sees the records in seq order and only once they're written.
pub type AppendObserver = Box<dyn FnMut(Appended<'_>) + Send + Sync>;

/// What an append observer has handed to another task and the append is to wait for.
pub type AppendWait = std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>;

/// The waits a session's observers left (see [`Session::append_waits`]).
#[derive(Clone, Default)]
pub struct AppendWaits(std::sync::Arc<std::sync::Mutex<Vec<AppendWait>>>);

impl AppendWaits {
    pub fn push(&self, wait: AppendWait) {
        self.lock().push(wait);
    }

    fn take(&self) -> Vec<AppendWait> {
        std::mem::take(&mut *self.lock())
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Vec<AppendWait>> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// Writer-owned byte boundaries sampled when an append observer is called. `written_through`
/// bounds every record told by that callback; only `synced_through` is crash-durable.
#[derive(Clone, Copy)]
pub struct AppendPosition {
    pub log: Id128,
    pub written_through: u64,
    pub synced_through: u64,
    pub attempt_position: AttemptPosition,
}

/// A read-free observation of the writer's cut. Older sealed attempts need not be present.
#[derive(Clone, Copy, Default)]
pub struct AttemptPosition {
    pub tail_start: u64,
    pub next_seq: u64,
    pub history_version: u64,
    pub last_cut: Option<(u64, [u8; 32])>,
    pub synced: bool,
}

/// A batch's original records used at closure, distinguishing outcomes in sealed storage
/// from outcomes in the open log. Only the latter inform the run's ordinary resume path.
pub struct OpenCallRecords {
    pub records: Vec<(u64, Record)>,
    pub sealed_before: u64,
}

impl OpenCallRecords {
    pub fn open(records: Vec<(u64, Record)>) -> Self {
        Self {
            records,
            sealed_before: 0,
        }
    }
}

fn replay_next_seq(head: &Head, checkpoint_next_seq: u64, last_seq: Option<u64>) -> u64 {
    head.next_seq
        .max(checkpoint_next_seq)
        .max(last_seq.map_or(0, |seq| seq + 1))
}

pub type PositionedAppendObserver = Box<dyn FnMut(Appended<'_>, AppendPosition) + Send + Sync>;

/// An observer that sees the session's state after the entire batch has been applied.
pub type FoldedAppendObserver =
    Box<dyn FnMut(Appended<'_>, AppendPosition, &Operations) + Send + Sync>;

#[derive(Default)]
struct Creation {
    history_version: u64,
    beginning: Beginning,
    opening_agent_id: Option<OpeningAgentId>,
}

#[derive(Default)]
enum Beginning {
    #[default]
    Ordinary,
    Archive(SessionStart),
    AfterReplacement(Id128),
}

impl<B: SessionBackend> Session<B> {
    /// Creates a session at `addr`, in the cipher mode `deployment` creates sessions in (see
    /// [`DeploymentKey::creating`]): the mode is recorded in the head and never changes.
    /// `appends_in_conversation` is the conversation fold's setting: `false` for sessions on the
    /// current compaction contract, which keep text delivered with a tool result apart from the
    /// result.
    pub async fn create(
        backend: B,
        addr: SessionAddr,
        triple: SessionTriple,
        deployment: &DeploymentKey,
        appends_in_conversation: bool,
    ) -> Result<Self, SessionError> {
        Self::create_with_history_version(
            backend,
            addr,
            triple,
            deployment,
            appends_in_conversation,
            0,
        )
        .await
    }

    /// Creates a converted session whose served-history counter continues from the source.
    /// The initial checkpoint and head carry the same version, including after creation recovery.
    pub async fn create_with_history_version(
        backend: B,
        addr: SessionAddr,
        triple: SessionTriple,
        deployment: &DeploymentKey,
        appends_in_conversation: bool,
        history_version: u64,
    ) -> Result<Self, SessionError> {
        Self::create_starting(
            backend,
            addr,
            triple,
            deployment,
            appends_in_conversation,
            Creation {
                history_version,
                ..Creation::default()
            },
        )
        .await
    }

    /// Creates a synthetic session with an optional verified name in its first writer opening.
    #[cfg(any(test, feature = "fs-override"))]
    #[doc(hidden)]
    pub async fn create_with_opening_agent_id(
        backend: B,
        addr: SessionAddr,
        triple: SessionTriple,
        deployment: &DeploymentKey,
        appends_in_conversation: bool,
        opening_agent_id: Option<OpeningAgentId>,
    ) -> Result<Self, SessionError> {
        Self::create_starting(
            backend,
            addr,
            triple,
            deployment,
            appends_in_conversation,
            Creation {
                opening_agent_id,
                ..Creation::default()
            },
        )
        .await
    }

    /// Creates the first chat at an address whose previous chat left in an exchange.
    /// The caller supplies the same identity on every attempt to create this chat, even
    /// when a refused first send has discarded an earlier, untouched head.
    pub async fn create_after_replacement(
        backend: B,
        addr: SessionAddr,
        triple: SessionTriple,
        deployment: &DeploymentKey,
        history_version: u64,
        history: Id128,
    ) -> Result<Self, SessionError> {
        Self::create_starting(
            backend,
            addr,
            triple,
            deployment,
            false,
            Creation {
                history_version,
                beginning: Beginning::AfterReplacement(history),
                opening_agent_id: None,
            },
        )
        .await
    }

    /// Creates a session for an imported archive whose first message has ordinal
    /// `first_ordinal` in the original conversation, as [`Session::create`] creates one that
    /// starts at 1. `tag_before` is the highest part number of any message before that one, in
    /// the numbering `EntryFacts::tag_base` checkpoints, or 0 when there is none; it is stored
    /// as given. Both are kept in the head, also for a first ordinal of 1, so a build that can't
    /// read an archive refuses to open it.
    ///
    /// Only a session created here follows the rules for archives. Refuses, with nothing
    /// written, a first ordinal of 0 or above [`SessionStart::MAX_ORDINAL`], a `tag_before` no
    /// part number can follow, and one other than 0 for a session that starts at 1.
    pub async fn create_at_ordinal(
        backend: B,
        addr: SessionAddr,
        triple: SessionTriple,
        deployment: &DeploymentKey,
        appends_in_conversation: bool,
        first_ordinal: u64,
        tag_before: u64,
    ) -> Result<Self, SessionError> {
        let start = SessionStart {
            first_ordinal,
            tag_before,
        };
        start
            .check()
            .map_err(|error| SessionError::Head(HeadError::Decode(error)))?;
        Self::create_starting(
            backend,
            addr,
            triple,
            deployment,
            appends_in_conversation,
            Creation {
                beginning: Beginning::Archive(start),
                ..Creation::default()
            },
        )
        .await
    }

    async fn create_starting(
        backend: B,
        addr: SessionAddr,
        triple: SessionTriple,
        deployment: &DeploymentKey,
        appends_in_conversation: bool,
        Creation {
            history_version,
            beginning,
            opening_agent_id,
        }: Creation,
    ) -> Result<Self, SessionError> {
        let (start, history_identity, features) = match beginning {
            Beginning::Ordinary => (None, None, Vec::new()),
            Beginning::Archive(start) => {
                (Some(start), None, vec![SEALED_IMPORT_FEATURE.to_owned()])
            }
            Beginning::AfterReplacement(history) => (
                None,
                Some(history),
                vec![REPLACED_HISTORY_FEATURE.to_owned()],
            ),
        };
        let key_timing = crate::metrics::OpenProbe::new(&addr.0, None).start("session_key");
        let session_id = random_id();
        let (key, wrapped, cipher) = match deployment.new_sessions() {
            Cipher::XChaCha20Poly1305 => {
                let key = DataKey::generate(DATA_KEY_ID);
                let (deployment_id, wrapped) = keys::wrap_with_id(deployment, &session_id, &key)
                    .ok_or(SessionError::Head(HeadError::NotLoaded))?;
                let wrapped = vec![WrappedKey {
                    id: key.id,
                    deployment: deployment_id,
                    wrapped: ByteBuf(wrapped),
                }];
                // An encrypted head leaves the field out, as every head did before plain mode.
                (key, wrapped, None)
            }
            Cipher::None => (DataKey::plain(), Vec::new(), Some(Cipher::None)),
        };
        drop(key_timing);
        let log = random_id();
        let head = Head {
            format: head::HEAD_FORMAT,
            session_id,
            triple,
            incarnation: random_id(),
            history_version,
            residence: Residence::Creating(log),
            features,
            keys: wrapped,
            generation: random_id(),
            next_seq: 1,
            open_log: None,
            last_change: None,
            transcript_dir: None,
            ledger_dir: None,
            pending: Vec::new(),
            id_index: None,
            cold_since_ms: None,
            appends_in_conversation: appends_in_conversation.then_some(true),
            cipher,
            start,
            earlier: None,
            billing_uncertain: None,
            history_identity,
        };
        let mut session =
            Self::create_from_head_with_opening(backend, addr, head, &key, log, opening_agent_id)
                .await?;
        session.setup_read_keys = deployment.setup_keys(key.cipher());
        Ok(session)
    }

    /// Creates a session from `head`, whose residence names `log` as the log being created and
    /// whose keys wrap `key`: writes the head, creates the log and opens the writer.
    async fn create_from_head(
        backend: B,
        addr: SessionAddr,
        head: Head,
        key: &DataKey,
        log: Id128,
    ) -> Result<Self, SessionError> {
        Self::create_from_head_with_opening(backend, addr, head, key, log, None).await
    }

    async fn create_from_head_with_opening(
        backend: B,
        addr: SessionAddr,
        head: Head,
        key: &DataKey,
        log: Id128,
        opening_agent_id: Option<OpeningAgentId>,
    ) -> Result<Self, SessionError> {
        head.check_beginning()
            .map_err(|error| SessionError::Head(HeadError::Decode(error)))?;
        // The state root names the feature before any head that needs it exists, so a rollback
        // can't place a build that would refuse the session.
        if head.start.is_some() {
            backend.require_features(&[SEALED_IMPORT_FEATURE])?;
        }
        if head.names(broca_records::floor::SELECTED_TURN_FEATURE) {
            backend.require_features(&[broca_records::floor::SELECTED_TURN_FEATURE])?;
        }
        if head.replacement_history().is_some() {
            backend.require_features(&[REPLACED_HISTORY_FEATURE])?;
        }
        let version = backend
            .write_head(&addr, &head::seal(&head, key), None, 1)
            .await?;
        Self::finish_creation(backend, addr, head, version, key, log, opening_agent_id).await
    }

    /// Syncs the checkpoint and writer announcement before publishing the local head.
    /// A retry from `Creating` names the same draft log, but has never had a writer to resume.
    async fn finish_creation(
        backend: B,
        addr: SessionAddr,
        mut head: Head,
        version: Version,
        key: &DataKey,
        log: Id128,
        opening_agent_id: Option<OpeningAgentId>,
    ) -> Result<Self, SessionError> {
        backend.create_log(&addr, &log, version).await?;
        let mut encoder = LogEncoder::new(
            key.frame_key(),
            log_bind(&head.session_id, &log),
            head.next_seq,
            ChainBase::default(),
        );
        let conversation = stored::starting_conversation(&head);
        let operations = Operations {
            history_version: head.history_version,
            ..stored::starting_operations(&head)
        };
        let checkpoint = Checkpoint {
            covers_through: 0,
            next_seq: head.next_seq,
            conversation: conversation.clone(),
            operational: operations.clone(),
            transcript_base: None,
            ledger_base: None,
            activity_ms: None,
            media: None,
        };
        let encoded = encoder.checkpoint(&checkpoint.encode())?;
        backend
            .append_log(&addr, &log, &encoded.bytes, 0, version, false)
            .await?;
        encoder.written(&encoded);
        head.generation = random_id();
        let next_seq = encoder.next_seq();
        let opened = Record::WriterOpened(WriterOpened {
            generation: head.generation,
            opening_agent_id,
        });
        let mut session = Self {
            backend,
            addr,
            head,
            version,
            key: key.clone(),
            setup_read_keys: Default::default(),
            encoder,
            log,
            poisoned: false,
            payer_head_uncertain: false,
            payer_generation: None,
            viewed_log_len: None,
            conversation,
            operations: Box::new(operations),
            open_ids: OpenIds::new(idindex::hash_key(key)),
            window: OpenLogIndex::from_checkpoint(None, next_seq),
            imported: Default::default(),
            checked_import: None,
            goes_on: false,
            enrollment: Default::default(),
            sealed_entries: Default::default(),
            observer: None,
            append_waits: Default::default(),
            kept: kept::KeptRecords::from_next(next_seq, true),
            request_history: Default::default(),
            media: Default::default(),
            memory_only: Default::default(),
            memory_refused: Default::default(),
            retired_tag_floor: 1,
            interner: Default::default(),
            reply_fallbacks: Default::default(),
        };
        // The draft has no readers or writer yet. One barrier covers both writes before a
        // Local head can name them, and a retry from Creating discards even a complete draft.
        session.append(&[opened], true).await?;
        session.head.next_seq = session.encoder.next_seq();
        session.head.cold_since_ms = None;
        session.head.residence = Residence::Local(());
        session.head.open_log = Some(OpenLog {
            change: log,
            synced_len: session.encoder.synced_through(),
        });
        session.version = session
            .backend
            .write_head(
                &session.addr,
                &head::seal(&session.head, key),
                Some(session.version),
                session.version + 1,
            )
            .await?;
        Ok(session)
    }

    /// Loads the session at `addr` and opens it for writing. `triple` must be the one it was
    /// created under.
    pub async fn load(
        backend: B,
        addr: SessionAddr,
        triple: &SessionTriple,
        deployment: &DeploymentKey,
    ) -> Result<Self, SessionError> {
        let mut session = match Self::read(backend, addr, triple, deployment, None, true).await? {
            Loaded::Creating {
                backend,
                addr,
                mut head,
                version,
                key,
                log,
            } => {
                // Creation crashed before its commit, so no opening was recorded. The draft's
                // floor may remain in the root, but this retry publishes an unnamed session.
                head.features
                    .retain(|name| name != store_features::OPENING_AGENT_ID_FEATURE);
                Self::finish_creation(backend, addr, *head, version, &key, log, None).await?
            }
            Loaded::Open {
                mut session,
                read,
                end,
            } => {
                if let Residence::Moving(cut_id) = &session.head.residence {
                    return Err(SessionError::SessionMoving {
                        cut_id: cut_id.clone(),
                    });
                }
                let key = session.key.clone();
                session.open_writer_over(&key, &read, end).await?;
                *session
            }
        };
        session.setup_read_keys = deployment.setup_keys(session.key.cipher());
        Ok(session)
    }

    /// Loads the session at `addr` for reading only, writing nothing. A torn tail reads as not
    /// yet written. A log that needs a recovery refuses `NeedsRecovery`, since only a writer
    /// may repair. A session whose creation never committed reads as `Missing`: it holds no
    /// record yet. A session a writer holds reads as of the writer's last write that reached
    /// the backend.
    pub async fn view(
        backend: B,
        addr: SessionAddr,
        triple: &SessionTriple,
        deployment: &DeploymentKey,
    ) -> Result<SessionView<B>, SessionError> {
        Self::loaded_view(Self::read(backend, addr, triple, deployment, None, false).await?)
    }

    /// Read the private outgoing send evidence of a finished move or archive during restore.
    /// This does not open the chat for serving and cannot append or repair a record.
    pub async fn view_closed_for_restore(
        backend: B,
        addr: SessionAddr,
        triple: &SessionTriple,
        deployment: &DeploymentKey,
    ) -> Result<SessionView<B>, SessionError> {
        let (stored, version) = backend
            .read_head(&addr)
            .await?
            .ok_or(SessionError::Missing)?;
        let (head, key) = head::open(&stored, deployment).map_err(SessionError::Head)?;
        if &head.triple != triple {
            return Err(SessionError::TripleMismatch);
        }
        if !matches!(head.residence, Residence::Moved(_) | Residence::Archived(_)) {
            return Err(SessionError::Moved);
        }
        Self::loaded_view(
            Box::pin(Self::read_under(
                backend,
                addr,
                (head, key, version),
                None,
                false,
            ))
            .await?,
        )
    }

    /// Where the session at `addr` stands now (see [`Position`]), read from its head and its open
    /// log's length, without reading the log: what [`Session::view_at`] would load. `None` for a
    /// session that has no head or whose creation never committed.
    pub async fn stored_position(
        backend: &B,
        addr: &SessionAddr,
        deployment: &DeploymentKey,
    ) -> Result<Option<Position>, SessionError> {
        let Some((stored, version)) = backend.read_head(addr).await? else {
            return Ok(None);
        };
        let (head, _) = head::open(&stored, deployment).map_err(SessionError::Head)?;
        let Some(open) = head
            .open_log
            .as_ref()
            .filter(|_| matches!(head.residence, Residence::Local(()) | Residence::Moving(_)))
        else {
            return match head.residence {
                Residence::Recovering(_) => Err(SessionError::NeedsRecovery),
                Residence::Moved(moved) => Err(SessionError::SessionMoved {
                    holder: moved.holder_box,
                }),
                Residence::Archived(archived) => Err(SessionError::SessionArchived {
                    archive: archived.archive,
                }),
                _ => Ok(None),
            };
        };
        let len = backend.log_end(addr, &open.change).await?;
        Ok(Some(Position {
            version,
            log: open.change,
            len,
        }))
    }

    /// Loads the session at `addr` for reading only, as [`Session::view`] does, exactly at
    /// `position`: the head must still be at its version, and only the open log's first
    /// `position.len` bytes are read, so what a writer appended since isn't seen. A head that
    /// moved refuses [`SessionError::Moved`].
    pub async fn view_at(
        backend: B,
        addr: SessionAddr,
        triple: &SessionTriple,
        deployment: &DeploymentKey,
        position: &Position,
    ) -> Result<SessionView<B>, SessionError> {
        Self::loaded_view(
            Self::read(backend, addr, triple, deployment, Some(position), false).await?,
        )
    }

    fn loaded_view(loaded: Loaded<B>) -> Result<SessionView<B>, SessionError> {
        match loaded {
            Loaded::Creating { .. } => Err(SessionError::Missing),
            Loaded::Open {
                mut session, end, ..
            } => {
                // No writer was opened, so nothing may be appended: every write checks this.
                session.poisoned = true;
                session.viewed_log_len = Some(end);
                Ok(SessionView(*session))
            }
        }
    }

    /// Reads the session's head, checkpoint and open log and folds them, writing nothing. With
    /// `at`, the head must be at that version and its open log the one named, and only the log's
    /// first `at.len` bytes are read. The records are folded as they are read, and only what the
    /// session keeps is held: a writer's (`per_run`) records from its latest run start on, a
    /// view's every record.
    async fn read(
        backend: B,
        addr: SessionAddr,
        triple: &SessionTriple,
        deployment: &DeploymentKey,
        at: Option<&Position>,
        per_run: bool,
    ) -> Result<Loaded<B>, SessionError> {
        let (stored, version) = backend
            .read_head(&addr)
            .await?
            .ok_or(SessionError::Missing)?;
        if at.is_some_and(|at| at.version != version) {
            return Err(SessionError::Moved);
        }
        let (head, key) = head::open(&stored, deployment).map_err(SessionError::Head)?;
        if &head.triple != triple {
            return Err(SessionError::TripleMismatch);
        }
        if let Residence::Recovering(_) = head.residence {
            return Err(SessionError::NeedsRecovery);
        }
        if let Residence::Moved(moved) = &head.residence {
            return Err(SessionError::SessionMoved {
                holder: moved.holder_box.clone(),
            });
        }
        if let Residence::Archived(archived) = &head.residence {
            return Err(SessionError::SessionArchived {
                archive: archived.archive.clone(),
            });
        }
        if let Residence::Creating(log) = head.residence {
            return Ok(Loaded::Creating {
                backend,
                addr,
                head: Box::new(head),
                version,
                key,
                log,
            });
        }
        // On the heap: this future is over 20 KB, and every future that reads a session would
        // grow by it, up to callers that are polled on a thread with a small stack.
        Box::pin(Self::read_under(
            backend,
            addr,
            (head, key, version),
            at,
            per_run,
        ))
        .await
    }

    /// [`Session::read`] once the session's head is read and may be served.
    async fn read_under(
        backend: B,
        addr: SessionAddr,
        (head, key, version): (Head, DataKey, Version),
        at: Option<&Position>,
        per_run: bool,
    ) -> Result<Loaded<B>, SessionError> {
        let open = head
            .open_log
            .clone()
            .ok_or(SessionError::Backend(BackendError::Corrupt(
                "local head without a log",
            )))?;
        let end = match at {
            Some(at) if at.log != open.change => return Err(SessionError::Moved),
            Some(at) => at.len,
            None => backend.log_end(&addr, &open.change).await?,
        };
        let bytes = backend.read_log(&addr, &open.change, 0..end).await?;
        let bind = log_bind(&head.session_id, &open.change);
        let frame_key = key.frame_key();
        let (read, folds) = if head.names(broca_records::floor::SELECTED_TURN_FEATURE) {
            let place = stored::Place {
                backend: &backend,
                addr: &addr,
                head: &head,
                key: &key,
                log: &open.change,
                end: None,
                kept: None,
            };
            Box::pin(selected_turn::fold_log(
                place,
                bytes,
                &frame_key,
                &bind,
                open.synced_len,
                per_run,
            ))
            .await?
        } else {
            step(Step::Decode, || {
                fold_log(
                    &head,
                    bytes,
                    &frame_key,
                    &bind,
                    open.synced_len,
                    idindex::hash_key(&key),
                    per_run,
                )
            })?
        };
        let Folds {
            next_seq: checkpoint_next_seq,
            conversation,
            mut operations,
            open_ids,
            window,
            mut kept,
            request_history,
            interner,
            media,
            reply_fallbacks,
            ..
        } = *folds;
        stored::apply_head_floors(&head, &mut operations);
        let next_seq = replay_next_seq(&head, checkpoint_next_seq, read.last_seq);
        kept.loaded(next_seq);
        let session = Self {
            backend,
            addr,
            head,
            version,
            key: key.clone(),
            setup_read_keys: Default::default(),
            encoder: LogEncoder::resume(frame_key, bind, &read, next_seq),
            log: open.change,
            poisoned: false,
            payer_head_uncertain: false,
            payer_generation: None,
            viewed_log_len: None,
            conversation,
            operations: Box::new(operations),
            open_ids,
            window,
            imported: Default::default(),
            checked_import: None,
            goes_on: false,
            enrollment: Default::default(),
            sealed_entries: Default::default(),
            observer: None,
            append_waits: Default::default(),
            kept,
            request_history,
            media: media.finish(),
            memory_only: Default::default(),
            memory_refused: Default::default(),
            retired_tag_floor: 1,
            interner,
            reply_fallbacks,
        };
        Ok(Loaded::Open {
            session: Box::new(session),
            read,
            end,
        })
    }

    /// Every record of the open log after its checkpoint, with its seq, read again from the
    /// backend: one read of the open log. For a reader that needs whole records the folds keep only
    /// a summary of, such as the compaction views (the fold keeps their version and checksum, the
    /// records their edits). The writer appended every one of them, so a log that no longer reads
    /// clean means something else wrote it, and the read refuses. A view, and a read from memory
    /// only, are answered from the records kept when those are the whole log.
    pub async fn open_log_records(&self) -> Result<Vec<(u64, Record)>, SessionError> {
        if self.reads_kept() {
            if let Some(records) = self.kept.whole() {
                return Ok(records.to_vec());
            }
        }
        self.storage_read()?;
        Ok(self.place().open_log().await?.records)
    }

    /// Where this session's records are stored now.
    fn place(&self) -> stored::Place<'_, B> {
        stored::Place {
            backend: &self.backend,
            addr: &self.addr,
            head: &self.head,
            key: &self.key,
            log: &self.log,
            end: self.viewed_log_len,
            kept: None,
        }
    }

    /// Commits a new generation and next seq in the head, cuts a torn tail, and appends
    /// `WriterOpened` as a barrier. Only then may the writer mint identities from (generation,
    /// seq).
    async fn open_writer_over(
        &mut self,
        key: &DataKey,
        read: &ReadLog,
        end: u64,
    ) -> Result<(), SessionError> {
        if self.head.names(broca_records::floor::SELECTED_TURN_FEATURE) {
            self.backend
                .require_features(&[broca_records::floor::SELECTED_TURN_FEATURE])?;
        }
        self.head.generation = random_id();
        self.head.next_seq = self.encoder.next_seq();
        // A writer opening the session wakes it, if it was cold.
        self.head.cold_since_ms = None;
        self.version = self
            .backend
            .write_head(
                &self.addr,
                &head::seal(&self.head, key),
                Some(self.version),
                self.version + 1,
            )
            .await?;
        if read.complete_through < end {
            self.backend
                .truncate_log(
                    &self.addr,
                    &self.log,
                    read.complete_through,
                    end,
                    self.version,
                )
                .await?;
        }
        let opened = Record::WriterOpened(WriterOpened {
            generation: self.head.generation,
            opening_agent_id: None,
        });
        // A change whose intent ends the log never committed: a committed change's new log
        // would be the head's open log. Undo it: delete what it created, then reopen the log.
        let mut batch = Vec::new();
        if let Some(change) = self.operations.open_change {
            self.backend
                .delete_change(&self.addr, &change, self.version)
                .await?;
            if change != self.log {
                self.backend
                    .delete_log(&self.addr, &change, self.version)
                    .await?;
            }
            batch.push(Record::ChangeAborted(ChangeAborted { change }));
        }
        batch.push(opened);
        self.append(&batch, true).await?;
        Ok(())
    }

    /// Folds `records` into the state, then appends them as one batch, synced if `barrier` or the
    /// batch contains a billing binding.
    /// Returns the seq of the first record.
    pub async fn append(&mut self, records: &[Record], barrier: bool) -> Result<u64, SessionError> {
        self.append_from(AppendSource::Caller, records, barrier)
            .await
    }

    /// [`Session::append`], for records from `source`.
    async fn append_from(
        &mut self,
        source: AppendSource,
        records: &[Record],
        barrier: bool,
    ) -> Result<u64, SessionError> {
        let (first, media) = self.append_folding(source, records, barrier).await?;
        self.media.handed(media);
        Ok(first)
    }

    /// Whether an append failed after folding its records: the state in memory may then hold
    /// records the log never got, and the writer refuses every later write.
    pub fn poisoned(&self) -> bool {
        self.poisoned
    }

    /// [`Session::append`], returning what the batch's records handed over to the image engine.
    async fn append_folding(
        &mut self,
        source: AppendSource,
        records: &[Record],
        barrier: bool,
    ) -> Result<(u64, MediaFeed), SessionError> {
        let generation = self.take_payer_generation_for(records);
        if self.poisoned {
            return Err(SessionError::Poisoned);
        }
        let model_change = self
            .operations
            .check_model_changes(records)
            .map_err(|why| SessionError::Fold(why.to_owned()))?;
        let barrier = barrier || model_change;
        let step_spend = self.check_step_spend_append(source, records, barrier)?;
        let answer_check = self
            .preflight_answer_check(records)
            .map_err(SessionError::InvalidAnswerCheckAppend)?;
        // A closed log accepts only a batch that opens with its change's abort.
        if self.operations.open_change.is_some()
            && !matches!(records.first(), Some(Record::ChangeAborted(_)))
        {
            return Err(SessionError::ChangeOpen);
        }
        // Check the whole batch before any floor or head feature is raised.
        let spend_resume = self.check_spend_resume(records, barrier)?;
        let billing_binding = self.check_billing_bindings(records)?;
        let barrier = barrier || billing_binding;
        let queue_features = self.check_queue_records(records, 0).await?;
        let marked_close = self.check_queued_start_batch(records).await?;
        let routing_evidence = self
            .check_routing_admission_records(records, self.next_seq(), marked_close)
            .await?;
        let names_opening = self.check_opening_agent_ids(records)?;
        let restores = self.check_restore_boundaries(records)?;
        let holds = self.check_session_holds(records)?;
        let account_waits = self.check_account_waits(records)?;
        let spend_check_waits = self.check_spend_check_waits(records)?;
        let model_choice = store_features::check_model_choice_records(records)?;
        if source == AppendSource::Caller {
            store_features::reject_imported_displays(records)?;
            self.check_archive_append(records)?;
        } else {
            self.require_import_features(false).await?;
        }
        if spend_resume {
            self.require_record_feature(broca_records::floor::SPEND_RESUME_FEATURE)
                .await?;
        }
        self.fence_routing_admission_records(routing_evidence)
            .await?;
        self.fence_step_spend_questions(step_spend).await?;
        if model_choice {
            self.require_record_feature(MODEL_CHOICE_FEATURE).await?;
        }
        if records
            .iter()
            .any(|record| matches!(record, Record::SessionAdopted(_)))
        {
            self.require_record_feature(broca_records::floor::SESSION_ADOPTED_FEATURE)
                .await?;
            if records.iter().any(|record| matches!(record, Record::SessionAdopted(receipt)
                if receipt.opening.as_ref().is_some_and(|opening| opening.import_generation.is_some()))) {
                self.require_record_feature(broca_records::floor::ADOPT_IMPORT_FEATURE).await?;
            }
        }
        self.fence_tool_removal_records(records).await?;
        if records.iter().any(store_features::record_has_routes) {
            self.require_record_feature(broca_records::floor::TOOL_ROUTES_FEATURE)
                .await?;
        }
        if records.iter().any(store_features::record_has_mid_run_apply) {
            self.require_record_feature(broca_records::floor::RECORD_FIELDS_FEATURE_V5)
                .await?;
        }
        if records.iter().any(store_features::record_has_spend_limit) {
            self.require_record_feature(broca_records::floor::RECORD_FIELDS_FEATURE_V6)
                .await?;
        }
        if records
            .iter()
            .any(store_features::record_has_refrozen_window)
        {
            self.require_record_feature(broca_records::floor::ROUTED_CONTEXT_WINDOW_FEATURE)
                .await?;
        }
        if records
            .iter()
            .any(store_features::record_has_stopped_step_usage)
        {
            self.require_record_feature(broca_records::floor::STOPPED_STEP_USAGE_FEATURE)
                .await?;
        }
        if records
            .iter()
            .any(store_features::record_has_persistent_reasoning)
        {
            self.require_record_feature(broca_records::floor::PERSISTENT_REASONING_FEATURE)
                .await?;
        }
        if records.iter().any(store_features::record_has_catalog_trust) {
            self.require_record_feature(broca_records::floor::CATALOG_TRUST_FEATURE)
                .await?;
        }
        // The freeze and the saved answer both need a reader that understands held results.
        if records.iter().any(|record| {
            matches!(
                record,
                Record::HarnessFrozen(_) | Record::HarnessHeldResult(_)
            )
        }) {
            self.require_record_feature(broca_records::floor::HARNESS_FREEZE_FEATURE)
                .await?;
        }
        if records.iter().any(store_features::record_names_a_package) {
            self.require_record_feature(broca_records::floor::HARNESS_EXPORT_FEATURE)
                .await?;
        }
        // A build that can't read the member would ask the hooks again.
        if records
            .iter()
            .any(store_features::record_has_hooked_held_result)
        {
            self.require_record_feature(broca_records::floor::HOOKED_HELD_RESULT_FEATURE)
                .await?;
        }
        // A build that can't read it would ask again about a request already answered, and hold
        // back a send that the running turn owes.
        if records.iter().any(store_features::record_promotes) {
            self.require_record_feature(broca_records::floor::SEND_PROMOTED_FEATURE)
                .await?;
        }
        // An older build must not lose the send's wait or restart its clock.
        if spend_check_waits || records.iter().any(store_features::record_has_send_wait) {
            self.require_record_feature(broca_records::floor::SEND_WAITING_FEATURE)
                .await?;
        }
        if spend_check_waits || records.iter().any(store_features::record_is_spend_check) {
            self.require_record_feature(broca_records::floor::SPEND_CHECK_WAIT_FEATURE)
                .await?;
        }
        if records
            .iter()
            .any(store_features::record_is_spending_unsettled)
        {
            self.require_record_feature(broca_records::floor::SPENDING_UNSETTLED_FEATURE)
                .await?;
        }
        // A build that can't read a restore boundary refuses the session once its head names it.
        if restores {
            self.require_record_feature(broca_records::floor::RESTORE_BOUNDARY_FEATURE)
                .await?;
        }
        if records.iter().any(
            |record| matches!(record, Record::EntryFacts(facts) if facts.reply_cleaning.is_some()),
        ) {
            self.require_record_feature(broca_records::floor::REPLY_CLEANING_FEATURE)
                .await?;
        }
        self.fence_session_hold_records(holds, records).await?;
        if model_change {
            self.require_record_feature(broca_records::floor::MODEL_CHANGE_FEATURE)
                .await?;
        }
        self.fence_account_wait_records(account_waits).await?;
        self.fence_queue_records(queue_features).await?;
        self.fence_billing_binding(billing_binding).await?;
        if answer_check {
            self.require_record_feature(broca_records::floor::ANSWER_CHECK_FEATURE)
                .await?;
        }
        if names_opening {
            self.require_record_feature(store_features::OPENING_AGENT_ID_FEATURE)
                .await?;
        }
        let timing = crate::metrics::Phase::Append
            .start()
            .with_session(|| Some(self.addr.0.clone()));
        let encoded = self.encoder.batch(records)?;
        let first = encoded.first_seq.expect("a batch holds records");
        // The fold and the kept records hold the batch's facts with what they repeat interned:
        // a copy of each facts record, as the caller's are borrowed.
        let interned: Vec<Option<Record>> = records
            .iter()
            .map(|record| self.interner.interned(record))
            .collect();
        let records_held = || {
            records
                .iter()
                .zip(&interned)
                .map(|(record, interned)| interned.as_ref().unwrap_or(record))
        };
        self.poisoned = true;
        let mut media = MediaFeed::default();
        for (position, record) in records_held().enumerate() {
            check_announced_mid(&self.conversation, &self.operations, record)
                .map_err(SessionError::Fold)?;
            self.reply_fallbacks
                .note_in_fold(first + position as u64, record, &self.operations);
            self.media.fold.apply(
                first + position as u64,
                record,
                &self.conversation,
                &self.operations,
                &mut media,
            );
            apply(
                &mut self.conversation,
                &mut self.operations,
                first + position as u64,
                record,
            )
            .map_err(SessionError::Fold)?;
            self.request_history.note(
                first + position as u64,
                record,
                &self.conversation,
                &self.operations,
            );
        }
        self.media.fold.flush(&mut media);
        self.backend
            .append_log(
                &self.addr,
                &self.log,
                &encoded.bytes,
                self.encoder.offset(),
                self.version,
                barrier,
            )
            .await?;
        // Where the batch landed: the log's end before it. Read here, after the write, rather than
        // held across it, which would grow every future that awaits an append.
        let batch_at = self.encoder.offset();
        self.encoder.written(&encoded);
        if barrier {
            self.encoder.synced();
        }
        for ((position, record), place) in records_held().enumerate().zip(encoded.places(batch_at))
        {
            let seq = first + position as u64;
            // A run start drops the kept records of the run before it; the id index takes over
            // those it reads from memory.
            let dropped = self.kept.note(seq, record);
            for (seq, record) in dropped {
                self.open_ids.adopt(seq, record);
            }
            self.open_ids.place_transcript(seq, record, place);
            if record.stream() == Stream::Ledger && self.open_ids.file(seq, record, place) {
                self.open_ids.kept_holds(seq);
            }
            self.window.note(seq, record);
        }
        self.poisoned = false;
        drop(timing);
        self.observed(Appended::Records {
            first,
            records,
            durable: barrier,
        });
        self.await_observers().await;
        self.payer_generation = generation;
        Ok((first, media))
    }

    /// Tells `observer` of every batch this writer appends from now on, right after its append
    /// returns: the session's own appends, a seal's change records and the records it carries
    /// into the new log, and a revert's replacing the history. One observer at a time; a new one
    /// replaces the last.
    pub fn observe_appends(&mut self, mut observer: AppendObserver) {
        self.observer = Some(Box::new(move |appended, _, _| observer(appended)));
    }

    /// Observe appends alongside the existing observer, without changing its records or order.
    pub fn add_append_observer(&mut self, mut observer: AppendObserver) {
        self.add_positioned_append_observer(Box::new(move |appended, _| observer(appended)));
    }

    /// Observe appends with the writer's actual written and synced byte boundaries. The
    /// snapshot is taken on the writer task, before any observer can hand off a live hint.
    pub fn add_positioned_append_observer(&mut self, mut observer: PositionedAppendObserver) {
        self.add_folded_append_observer(Box::new(move |appended, position, _| {
            observer(appended, position)
        }));
    }

    /// Observe appends with the session's state after each, for what a record alone doesn't say.
    pub fn add_folded_append_observer(&mut self, mut observer: FoldedAppendObserver) {
        let prior = self.observer.take();
        self.observer = Some(match prior {
            Some(mut prior) => Box::new(move |appended, position, operations| {
                prior(appended, position, operations);
                observer(appended, position, operations);
            }),
            None => observer,
        });
    }

    /// Where an observer leaves what an append is to wait for before it returns. The observers run
    /// on a thread that other sessions share, so one that has to write something hands the write
    /// to another task and leaves the wait here.
    pub fn append_waits(&self) -> AppendWaits {
        self.append_waits.get_or_init(AppendWaits::default).clone()
    }

    /// Waits for what the observers of the last append left in [`Session::append_waits`].
    async fn await_observers(&mut self) {
        let waits = self.append_waits.get().map(AppendWaits::take);
        let Some(waits) = waits.filter(|waits| !waits.is_empty()) else {
            return;
        };
        // A caller that gives up here never gets what the append returns, as one that gives up
        // while the log is written, so this writer refuses to go on after both.
        self.poisoned = true;
        for wait in waits {
            wait.await;
        }
        self.poisoned = false;
    }

    fn observed(&mut self, appended: Appended<'_>) {
        let attempt_position = self.attempt_position();
        if let Some(observer) = self.observer.as_mut() {
            observer(
                appended,
                AppendPosition {
                    log: self.log,
                    written_through: self.encoder.offset(),
                    synced_through: self.encoder.synced_through(),
                    attempt_position,
                },
                &self.operations,
            );
        }
    }

    pub fn attempt_position(&self) -> AttemptPosition {
        self.window.attempts.position(
            &self.head,
            self.next_seq(),
            !self.poisoned && self.encoder.synced_through() == self.encoder.offset(),
        )
    }

    /// The log holding `seq`, from its start through `last` (see
    /// [`StoredRecords::from_log_holding`]), read over this session's own backend. It reads
    /// storage, so a read from memory only refuses it. A view whose open log holds `seq` kept
    /// every record of that log, so it reads only the log's checkpoint frame back, never the
    /// whole log again.
    pub async fn from_log_holding(&self, seq: u64, last: u64) -> Result<LogFrom, SessionError> {
        self.storage_read()?;
        if let Some(len) = self.kept.view_checkpoint_for(seq) {
            let checkpoint = self.open_checkpoint(len).await?;
            return Ok(LogFrom {
                checkpoint,
                records: self.kept.through(last),
            });
        }
        stored::from_log_holding(&self.place(), seq, last).await
    }

    /// The open log's checkpoint, read back from the log's first frame, `len` bytes long: one
    /// ranged read. A log's first frame never changes once written, so a frame that doesn't read
    /// back as the checkpoint is damage.
    async fn open_checkpoint(&self, len: u32) -> Result<Checkpoint, SessionError> {
        let bytes = self
            .backend
            .read_log(&self.addr, &self.log, 0..u64::from(len))
            .await?;
        let key = self.key.frame_key();
        let bind = log_bind(&self.head.session_id, &self.log);
        match crate::frame::open(&bytes, |id| (id == key.id()).then_some(&key), &bind) {
            Ok(crate::frame::FrameRead::Frame { header, body, .. })
                if header.frame_index == 0 && header.stream == crate::frame::FrameStream::None =>
            {
                stored::decode_checkpoint(&self.head, &body).map_err(SessionError::Checkpoint)
            }
            Ok(_) => Err(SessionError::Fold(
                "the open log's first frame no longer reads back as its checkpoint".into(),
            )),
            Err(error) => Err(SessionError::Damaged(crate::log::LogEnd::Damaged {
                at: 0,
                damage: crate::log::Damage::Frame(error),
            })),
        }
    }

    /// Appends a claim-only frame, so the log's last barrier counts toward its durable bound.
    /// A writer does this when it goes idle or closes.
    pub async fn close(mut self) -> Result<(), SessionError> {
        drop(self.payer_generation.take());
        if self.poisoned {
            return Err(SessionError::Poisoned);
        }
        let encoded = self.encoder.claim()?;
        self.backend
            .append_log(
                &self.addr,
                &self.log,
                &encoded.bytes,
                self.encoder.offset(),
                self.version,
                false,
            )
            .await?;
        self.encoder.written(&encoded);
        Ok(())
    }

    /// Deletes the session: its head, so the address reads as having no session, then its logs
    /// and objects (see [`SessionBackend::delete_session`]). Its writer does this, under the
    /// session's lease, when the session it created holds nothing anyone sent, so a refused
    /// creating send leaves no session behind.
    ///
    /// That goes for a writer whose append failed, too. It can't tell what the append left in the
    /// log, but whoever sent it was told that it wasn't taken, and only the head is asked: if
    /// a head was written that this writer doesn't know of, nothing is deleted.
    pub async fn discard(mut self) -> Result<(), SessionError> {
        drop(self.payer_generation.take());
        self.backend
            .delete_session(&self.addr, self.version)
            .await?;
        Ok(())
    }

    /// Deletes the stored session at `addr` whole, as [`Session::discard`] does: its head first,
    /// so the address reads as having no session, then its kept head versions, logs and objects,
    /// which hold its media and its id index. This is for a caller that holds the session's lease
    /// without having opened a writer: retention deleting a session whose policy has expired.
    /// `at` is the head version the caller read when it decided, so a head that has moved since
    /// refuses `Fenced` and nothing is deleted.
    pub async fn delete(backend: B, addr: &SessionAddr, at: Version) -> Result<(), SessionError> {
        backend.delete_session(addr, at).await?;
        Ok(())
    }

    /// The backend the session reads and writes through.
    pub fn backend(&self) -> &B {
        &self.backend
    }

    pub fn head(&self) -> &Head {
        &self.head
    }

    /// Where an archive starts in the original conversation, as [`Session::create_at_ordinal`]
    /// stored it: its first message's ordinal and the highest part number before it. `None` for
    /// a session from any other constructor, which starts at message 1 with no earlier part.
    pub fn session_start(&self) -> Option<SessionStart> {
        self.head.start
    }

    /// The number of the session's first message in the chat: 1 unless the session begins later.
    /// Message numbers count the chat's messages, so the session holds
    /// `newest - first_ordinal() + 1` of them, not `newest`.
    pub fn first_ordinal(&self) -> u64 {
        self.head.first_ordinal()
    }

    /// The highest part number any message before the session's first took, or 0.
    pub fn tag_before(&self) -> u64 {
        self.head.tag_before()
    }

    /// The sealed parts holding the chat's messages before the session's first, oldest first.
    /// Empty for a session that starts its chat, and for an archive whose maker didn't say.
    pub fn earlier(&self) -> &[EarlierPart] {
        self.head.earlier()
    }

    /// The border between the chat's earlier parts and this session: the last message before the
    /// session's first, with its number, its id and the highest part number up to it. `None` when
    /// the head names no earlier part. The head holds it, so asking opens no part.
    pub fn border(&self) -> Option<&PartThrough> {
        self.earlier().last().map(|earlier| &earlier.part.through)
    }

    /// The hashed storage address, suitable for diagnostics without exposing the project root,
    /// harness name or session name it was computed from.
    pub fn address(&self) -> &SessionAddr {
        &self.addr
    }

    /// Carries the legacy ledger floor across deletion, without changing the projection's
    /// high-water mark. The address's expiry markers supply it again on every load.
    pub fn raise_retired_tag_floor(&mut self, next_tag: u64) {
        self.retired_tag_floor = self.retired_tag_floor.max(next_tag);
    }

    pub fn retired_tag_floor(&self) -> u64 {
        self.retired_tag_floor
    }

    /// The key this session's subscribe cursors are digested under.
    pub fn cursor_key(&self) -> crate::keys::CursorKey {
        self.key.cursor_key()
    }

    /// The seq the next appended record will take.
    pub fn next_seq(&self) -> u64 {
        self.encoder.next_seq()
    }

    /// The open log's change id and its current length.
    pub fn open_log(&self) -> (Id128, u64) {
        (self.log, self.encoder.offset())
    }

    /// Known session activity: the checkpoint's baseline advanced by fresh open-log records
    /// (`Record::activity_ms`), or `None` when neither carries a time. Sealing preserves it.
    pub fn open_log_activity_ms(&self) -> Option<u64> {
        self.window.newest_activity_ms
    }

    /// Whether nothing happened in the session since a repair of its damaged log wrote its notice,
    /// as far as the open log tells: [`Session::open_log_activity_ms`] is then the repair's time.
    pub fn repair_is_newest_activity(&self) -> bool {
        self.window.repaired_at_ms.is_some()
            && self.window.newest_activity_ms <= self.window.repaired_at_ms
    }

    /// The id for a new message whose `EntryFacts` record will be the `offset`th record (from 0)
    /// of the next batch: `g<generation>.<seq of that record>`. A seq can repeat after a crash,
    /// since a record that never became durable gives its number back, but never under the same
    /// writer generation, so the pair never repeats. Converted ids start with `m`, so the two
    /// forms never meet.
    pub fn message_id(&self, offset: u64) -> String {
        format!(
            "{}.{}",
            self.message_id_prefix(),
            self.encoder.next_seq() + offset
        )
    }

    /// What every new message id starts with under this writer: `g<generation>`, so the id of
    /// a message whose `EntryFacts` record takes seq `s` is `<prefix>.<s>`.
    pub fn message_id_prefix(&self) -> String {
        let generation = crate::codec::hex(&self.head.generation.0);
        format!("g{}", &generation[..16])
    }
}

/// What an open session holds in memory, by holder, estimated by walking it when asked (see
/// `crate::held`). The memory report asks for it; nothing on an append's path keeps it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SessionHeld {
    /// The window's messages, and the assistant message held for its tool results.
    pub messages: usize,
    /// Each window message's entry state: its facts, its turn's call facts and the texts
    /// delivered with its calls.
    pub entry_facts: usize,
    /// The open log's records kept in memory, each slot they fill included.
    pub kept_records: usize,
    /// The kept records' buffer beyond the slots they fill.
    pub kept_capacity: usize,
    /// The open log's id-naming ledger records, by id.
    pub id_index: usize,
    /// Sealed entries read by message id and kept.
    pub sealed_entries: usize,
    /// Everything else the session holds: the folds' other state, the open log's index, the head,
    /// the import's id map and the enrollment's decisions once read, the bounded transient
    /// reply-fallback facts, and the writer.
    pub rest: usize,
}

impl SessionHeld {
    pub fn total(&self) -> usize {
        self.messages
            + self.entry_facts
            + self.kept_records
            + self.kept_capacity
            + self.id_index
            + self.sealed_entries
            + self.rest
    }
}

impl<B: SessionBackend> Session<B> {
    /// What the latest model request used. Loading a session only remembers attempts read from
    /// the writable tail, not older attempts already sealed into immutable segments. Sends that
    /// only keep the provider cache warm resend the same bytes and do not replace these facts.
    pub fn last_request_history(&self) -> Option<RequestHistory> {
        self.request_history.previous
    }

    /// Ledger record of the currently applied view, not necessarily the one last sent.
    pub fn applied_request_view(&self) -> Option<RequestView> {
        self.request_history.applied
    }

    /// What this session holds in memory, by holder (see [`SessionHeld`]). The backend handle
    /// counts by its inline size only.
    pub fn held_bytes(&self) -> SessionHeld {
        use crate::held::HeldBytes;
        let conversation = &self.conversation;
        let messages = conversation.messages.heap_bytes() + conversation.open_heap_bytes();
        let entry_facts = conversation.entries.heap_bytes() + conversation.open_entry.heap_bytes();
        let (kept_records, kept_capacity) = self.kept.held_bytes(&conversation.shared_addresses());
        let sealed_entries = self
            .sealed_entries
            .lock()
            .map_or(0, |caches| caches.held_bytes());
        let imported = self
            .imported
            .lock()
            .map_or(0, |imported| imported.heap_bytes());
        let enrollment = self
            .enrollment
            .lock()
            .map_or(0, |enrollment| enrollment.heap_bytes());
        let rest = std::mem::size_of::<Self>()
            + self.setup_read_keys.heap_bytes()
            + (conversation.heap_bytes() - messages - entry_facts)
            + self.operations.heap_bytes()
            + self.window.heap_bytes()
            + self.head.heap_bytes()
            + self.encoder.heap_bytes()
            + imported
            + enrollment
            + self.interner.heap_bytes()
            + self.reply_fallbacks.heap_bytes();
        SessionHeld {
            messages,
            entry_facts,
            kept_records,
            kept_capacity,
            id_index: self.open_ids.heap_bytes(),
            sealed_entries,
            rest,
        }
    }
}

mod cut_tail;
pub use cut_tail::{is_cut_boundary, is_floor_anchor};
mod input_reports;
pub use input_reports::InputReport;
mod kept;
mod model_fallback;
mod request_history;
pub use request_history::{RequestHistory, RequestView};
mod release;
pub use model_fallback::ReplyModelFallback;
pub mod moves;
pub use kept::InMemory;
mod media;
mod media_copies;
use media::OpenLogIndex;
pub use media::{
    message_media, record_objects, sent_messages, stored_media, MediaError, MediaObjects,
    NamedMediaIndex, NamedMedium, NewMedia,
};
pub use media_copies::{stored_media_copies_in, MediaRecordSnapshot, StoredMediaCopy};
mod import;
pub(crate) use import::numbers::highest_after;
pub use import::numbers::{numbered_part, NumberedPart};
pub use import::{
    is_broca_id_form, ImportMedia, MovedThrough, NewInputMedia, PreparedImport, MAX_BATCH_RECORDS,
};
mod media_index;
pub use crate::fold::media::{
    limits_in, LimitsSource, MediaFeed, MediaFold, MediaIndexRef, MediaItem, MediaStart,
    RunStartNeedingLimits,
};
pub use media_index::{
    AcceptedMessage, HeldSkeleton, LoadedMedia, MediaIndexSave, MediaIndexSource, PlacedSkeleton,
    SavedIndex, ShownOccurrence, StoredAging, StoredBinding, StoredCapture, StoredMediaId,
    StoredMediaIndex, StoredObject, StoredOccurrence, StoredReplacement, StoredSelection,
    StoredSkeleton, StoredSlot, MEDIA_INDEX_VERSION,
};
mod enrollment;
pub use enrollment::EnrollmentOverlay;

mod read;
mod reading_copy;
pub use crate::upload_link::{UploadLink, UploadLinkLookup};
pub use read::SealedConversation;
mod tail;
pub use read::{
    served_window, window_entries, window_entries_with, StoredEntry,
    COMPACTION_PAGE_ENTRIES_IN_MEMORY, SEALED_ENTRIES_IN_MEMORY, SEALED_ENTRIES_MAX_BYTES,
};
mod stored;
pub use stored::{replay_start, LogFrom, StoredRecords};
pub use tail::{LedgerTail, ProjectedLedger, ReplayedLedger, StoredLedger, WholeLedger};
mod part;
pub use part::{
    format_number, readable_features, CallLookup, NoPartRef, NumberLookup, NumberedBlock,
    PageDirection, PartError, PartMedia, PartRef, PartSession, PartThrough, SealedPart,
};
mod cold;
pub use cold::Cold;
mod display_activity;
mod recover;
pub use recover::{Recovered, Recovery, REMOVED_KEEP_MS};
mod revert;
pub use revert::{RevertRefusal, Reverted};
mod archive_cut;
pub use archive_cut::CutRefusal;
mod seal;
pub use seal::{Carry, Sealed, GRACE_MS};
pub use store_features::{is_dispatch_or_refusal, is_resume_step, SPEND_RETRY_FEATURE};
mod collect;
pub use collect::{collect_stored, stored_due};
pub mod restore;

#[cfg(test)]
mod answer_check_tests;
#[cfg(test)]
mod archive_tests;
#[cfg(test)]
mod budget_tests;
#[cfg(test)]
mod part_number_tests;
#[cfg(test)]
mod tests;
#[cfg(test)]
pub(crate) use tests::creation_cuts::{
    after_creation_file_sync, after_creation_io, after_creation_path_io, cut_creation_log_write,
    with_creation_sync_kind,
};

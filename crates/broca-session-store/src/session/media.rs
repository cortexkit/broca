//! Media bytes, stored as append objects: a tool result's media parts, and the media an input
//! message carries, or a message a queued send or a steer carries before it is placed.
//!
//! Each medium's bytes live in one object, written under the open log by the append whose record
//! first names them, and made durable before that record, so no record ever names bytes a crash
//! could lose. The record keeps, for each medium, where its object is ([`MediaObject`],
//! [`crate::record::InputMedia`], [`crate::record::SendMedia`]), so a reader names the object
//! without a lookup. Bytes the open log already names are pointed at again, not written again;
//! bytes it doesn't name are written again, so a branch after a revert never names an object
//! created on the abandoned one. The copy that places a queued send's or a steer's message points
//! at the object its accepting record stored.

use std::collections::{BTreeMap, HashMap};

use broca_protocol::content::{MediaRef, ToolOutput, ToolOutputPart, ToolResult};
use sha2::{Digest as _, Sha256};

use super::cut_tail::CutTail;
use super::input_reports::OpenReports;
use super::{AttemptPosition, SavedIndex, Session, SessionError};
use crate::backend::SessionBackend;
use crate::codec::hex;
use crate::head::Head;
use crate::record::{ChangeKind, InputMedia, MediaObject, Placement, Record, SendMedia};

/// Attempt evidence from records at or after the open log's checkpoint.
#[derive(Debug, Default, Clone)]
pub(super) struct AttemptTail {
    /// Next seq at the checkpoint, excluding older transcript records carried into this log.
    tail_start: u64,
    /// Newest cut attempt observed by this writer. Ordinary seals preserve this in memory.
    pub(super) last_cut: Option<(u64, crate::codec::Digest)>,
}

impl AttemptTail {
    pub(super) fn new(tail_start: u64) -> Self {
        Self {
            tail_start,
            last_cut: None,
        }
    }

    pub(super) fn note(&mut self, seq: u64, record: &Record) {
        if seq >= self.tail_start {
            if let Record::Attempt(attempt) = record {
                if attempt.is_cut() {
                    self.last_cut = Some((seq, attempt.request_body_sha256));
                }
            }
        }
    }

    pub(super) fn position(&self, head: &Head, next_seq: u64, synced: bool) -> AttemptPosition {
        AttemptPosition {
            tail_start: self.tail_start,
            next_seq,
            history_version: head.history_version,
            last_cut: self.last_cut.map(|(seq, digest)| (seq, digest.0)),
            synced,
        }
    }
}

/// What the session keeps about the open log's records, rebuilt whenever the open log is
/// replaced and kept current on every append.
#[derive(Debug, Default, Clone)]
pub(crate) struct OpenLogIndex {
    pub(super) attempts: AttemptTail,
    /// The log supplies `EntryFacts` in sequence order. Keep the sequence and ordinal pairs
    /// together rather than allocating tree nodes for every message in every open chat.
    facts: Vec<(u64, u64)>,
    /// A step or batch can announce an id before its facts arrive. Those earlier sequences
    /// need not arrive in order, and the first message to claim one keeps it.
    announced: BTreeMap<u64, u64>,
    /// The object each media digest the open log names is stored as.
    pub media: BTreeMap<String, MediaObject>,
    /// The attempts whose provider reported changing the request's input (see `input_reports`).
    pub(super) reports: OpenReports,
    /// What a starting run reads its signed floor from (see `cut_tail`).
    pub(super) cuts: CutTail,
    /// The checkpoint's activity advanced by the open log's fresh records
    /// ([`Record::activity_ms`]), which `session.head` serves as the session's last update.
    pub newest_activity_ms: Option<u64>,
    /// When the newest repair of a damaged log that the open log tells of wrote its notice.
    pub(super) repaired_at_ms: Option<u64>,
    /// Records below this seq already contributed to the checkpoint's activity. They may be
    /// copied into the new log for conversation reads, but are not new session activity.
    activity_from_seq: u64,
}

impl OpenLogIndex {
    pub fn from_checkpoint(activity_ms: Option<u64>, next_seq: u64) -> Self {
        Self {
            attempts: AttemptTail::new(next_seq),
            newest_activity_ms: activity_ms,
            activity_from_seq: if activity_ms.is_some() { next_seq } else { 0 },
            ..Self::default()
        }
    }

    /// An actual facts record takes precedence over an announcement at the same sequence.
    pub(super) fn facts_ordinal(&self, seq: u64) -> Option<u64> {
        match self.facts.binary_search_by_key(&seq, |&(at, _)| at) {
            Ok(index) => Some(self.facts[index].1),
            Err(_) => self.announced.get(&seq).copied(),
        }
    }

    /// Takes in one record of the open log, in sequence order.
    pub fn note(&mut self, seq: u64, record: &Record) {
        self.attempts.note(seq, record);
        self.cuts.note(seq, record);
        if seq >= self.activity_from_seq {
            self.newest_activity_ms = real_activity_after(self.newest_activity_ms, record);
        }
        match record {
            Record::Input(input) if input.placement == Placement::DamageNotice => {
                self.repaired_at_ms = input.written_at_ms;
            }
            Record::EntryFacts(facts) => {
                debug_assert!(self.facts.last().is_none_or(|&(at, _)| at < seq));
                self.facts.push((seq, facts.ordinal));
                // An imported message can have an id that another session minted, whose number
                // is that session's.
                if facts.native || facts.run_id.is_some() {
                    if let Some(announced) =
                        super::read::minted_seq(&facts.mid).filter(|at| *at != seq)
                    {
                        self.announced.entry(announced).or_insert(facts.ordinal);
                    }
                }
            }
            Record::Attempt(attempt) => self.reports.note(seq, attempt),
            _ => {
                for (sha256, object) in record_objects(record) {
                    self.media.entry(sha256).or_insert(object);
                }
            }
        }
    }
}

pub(super) fn real_activity_after(previous: Option<u64>, record: &Record) -> Option<u64> {
    if let Record::Moved(moved) = record {
        // A move freezes activity. Records converted from the source log must not outrank it.
        Some(moved.source_activity_ms)
    } else {
        previous.max(record.activity_ms())
    }
}

/// Objects that `record` names for the media index: media in tool replies, inputs, queued sends
/// or [`Record::Steer`]. A saved held answer is not a reply. In record order; a digest the record
/// names twice is listed twice.
pub fn record_objects(record: &Record) -> Vec<(String, MediaObject)> {
    match record {
        Record::ToolReply(reply) => result_objects(&reply.result, &reply.media).collect(),
        _ => stored_media(record),
    }
}

pub(super) fn result_objects<'a>(
    result: &'a ToolResult,
    pointers: &'a [MediaObject],
) -> impl Iterator<Item = (String, MediaObject)> + 'a {
    pointers.iter().filter_map(|object| {
        media_part(result, object.part).map(|media| (media.sha256.clone(), object.clone()))
    })
}

/// The media whose bytes a record of messages stores: an input message's, or a queued send's or
/// a steer's messages', each by digest with the object its bytes are (`part` is 0). In record
/// order; a digest the record names twice is listed twice.
pub fn stored_media(record: &Record) -> Vec<(String, MediaObject)> {
    let object = |log, generation, seq| MediaObject {
        part: 0,
        log,
        generation,
        seq,
    };
    match record {
        Record::Input(input) => input
            .media
            .iter()
            .filter_map(|stored| {
                input_medium(&input.message, stored.block, stored.part).map(|medium| {
                    (
                        medium.sha256.clone(),
                        object(stored.log, stored.generation, stored.seq),
                    )
                })
            })
            .collect(),
        _ => {
            let Some((messages, media)) = sent_messages(record) else {
                return Vec::new();
            };
            media
                .iter()
                .filter_map(|stored| {
                    messages
                        .get(stored.message as usize)
                        .and_then(|message| input_medium(message, stored.block, stored.part))
                        .map(|medium| {
                            (
                                medium.sha256.clone(),
                                object(stored.log, stored.generation, stored.seq),
                            )
                        })
                })
                .collect()
        }
    }
}

/// Every medium `message` holds, with where: its content block and, for a medium inside a tool
/// result there, its position in the result's parts.
pub fn message_media(
    message: &broca_protocol::content::Message,
) -> Vec<(u32, Option<u32>, &MediaRef)> {
    use broca_protocol::content::ContentBlock;
    let mut found = Vec::new();
    for (block, content) in message.content.iter().enumerate() {
        let block = block as u32;
        match content {
            ContentBlock::Media(media) => found.push((block, None, media)),
            ContentBlock::ToolResult(result) => {
                found.extend(media_parts(result).map(|(part, media)| (block, Some(part), media)))
            }
            _ => {}
        }
    }
    found
}

/// The messages a queued send or a steer carries before they are placed, with where their media
/// are stored. `None` for any other record.
pub fn sent_messages(
    record: &Record,
) -> Option<(&[broca_protocol::content::Message], &[SendMedia])> {
    match record {
        Record::QueuedSend(send) => Some((&send.input, &send.media)),
        Record::Steer(steer) => Some((&steer.input, &steer.media)),
        _ => None,
    }
}

/// The bytes of one media part of a tool result in a batch about to be appended.
#[derive(Debug, Clone)]
pub struct NewMedia {
    /// The `ToolReply` record's position in the batch.
    pub record: usize,
    /// The media part's position in the result's parts.
    pub part: usize,
    pub bytes: Vec<u8>,
}

/// Why a media append or read was refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MediaError {
    /// The named record isn't a tool result, an input message, a queued send or a steer, or the
    /// named part or block isn't a medium.
    NotMedia { record: usize, part: usize },
    /// The bytes don't match the part's reference: another digest or size.
    Mismatch { record: usize, part: usize },
    /// A record says the part is stored, but the session has no such object.
    Missing(String),
    /// The object didn't decrypt under the session key and its name, or its bytes don't match
    /// the reference.
    Corrupt(String),
    /// The writer asked to store media bytes keeps no media objects. Nothing was appended.
    NoStore,
}

fn check_tool_media<'a>(
    records: &'a [Record],
    new: &NewMedia,
) -> Result<&'a MediaRef, SessionError> {
    let (record, part) = (new.record, new.part);
    let reference = records
        .get(record)
        .and_then(|record| match record {
            Record::ToolReply(reply) => media_part(&reply.result, part as u32),
            Record::HarnessHeldResult(saved) => media_part(&saved.result, part as u32),
            _ => None,
        })
        .ok_or(SessionError::Media(MediaError::NotMedia { record, part }))?;
    if !matches(reference, &new.bytes) {
        return Err(SessionError::Media(MediaError::Mismatch { record, part }));
    }
    Ok(reference)
}

fn media_part(result: &ToolResult, part: u32) -> Option<&MediaRef> {
    match &result.output {
        ToolOutput::Parts { parts } => match parts.get(part as usize) {
            Some(ToolOutputPart::Media { media }) => Some(media),
            _ => None,
        },
        _ => None,
    }
}

/// The medium an input message holds at content block `block`: the block itself, or with
/// `part`, that media part of the tool result the block is.
pub(super) fn input_medium(
    message: &broca_protocol::content::Message,
    block: u32,
    part: Option<u32>,
) -> Option<&MediaRef> {
    use broca_protocol::content::ContentBlock;
    match (message.content.get(block as usize)?, part) {
        (ContentBlock::Media(media), None) => Some(media),
        (ContentBlock::ToolResult(result), Some(part)) => media_part(result, part),
        _ => None,
    }
}

/// A medium a record of the session names, found by its digest ([`Session::named_media`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NamedMedium {
    pub reference: MediaRef,
    /// Where a record stored the medium's bytes: the open log, the writer generation and the
    /// seq of the record that wrote its object. `None` when the record naming it stored none.
    stored: Option<(crate::codec::Id128, crate::codec::Id128, u64)>,
}

impl NamedMedium {
    /// Whether a record stored the medium's bytes.
    pub fn stored(&self) -> bool {
        self.stored.is_some()
    }

    /// The physical object, which can have been written before this reference named it.
    pub fn stored_object(&self) -> Option<MediaObject> {
        let (log, generation, seq) = self.stored?;
        Some(MediaObject {
            part: 0,
            log,
            generation,
            seq,
        })
    }
}

/// The preferred naming record for each digest, with no media bytes.
#[derive(Clone, Default)]
pub struct NamedMediaIndex(HashMap<String, (u64, NamedMedium)>);

impl NamedMediaIndex {
    pub fn get(&self, sha256: &str) -> Option<&NamedMedium> {
        self.0.get(sha256).map(|(_, medium)| medium)
    }

    /// An estimate of the table's heap size, including spare buckets and strings.
    pub fn estimated_bytes(&self) -> usize {
        self.0.capacity() * (std::mem::size_of::<(String, (u64, NamedMedium))>() + 1)
            + self
                .0
                .iter()
                .map(|(digest, (_, medium))| {
                    digest.capacity()
                        + medium.reference.sha256.capacity()
                        + medium.reference.mime.capacity()
                })
                .sum::<usize>()
    }

    fn note(&mut self, seq: u64, record: &Record) {
        visit_named_in(record, None, |reference, stored| {
            let picked = || {
                (
                    seq,
                    NamedMedium {
                        reference: reference.clone(),
                        stored,
                    },
                )
            };
            match self.0.get_mut(&reference.sha256) {
                Some(old) if prefer(seq, stored, old) => *old = picked(),
                Some(_) => {}
                None => {
                    self.0.insert(reference.sha256.clone(), picked());
                }
            }
        });
    }
}

/// Prefer a stored medium to an unstored one. Within each group choose the earliest naming
/// record by seq, not visitation order: ledger and transcript records can interleave. Keep the
/// first reference within a record when several have the same digest and storage status.
fn prefer(seq: u64, stored: Option<StoredAt>, old: &(u64, NamedMedium)) -> bool {
    (stored.is_none(), seq) < (old.1.stored.is_none(), old.0)
}

/// Whether `record` can take earlier records out of the session's history. A recovery can remove
/// ledger media without advancing the history version, so the version alone doesn't tell.
fn cuts_history(record: &Record) -> bool {
    matches!(
        record,
        Record::RecoveryCut(_) | Record::TranscriptReverted(_)
    )
}

/// The media parts of a tool result, with their positions in its parts.
fn media_parts(result: &ToolResult) -> impl Iterator<Item = (u32, &MediaRef)> {
    let parts: &[ToolOutputPart] = match &result.output {
        ToolOutput::Parts { parts } => parts,
        _ => &[],
    };
    parts
        .iter()
        .enumerate()
        .filter_map(|(part, block)| match block {
            ToolOutputPart::Media { media } => Some((part as u32, media)),
            _ => None,
        })
}

/// Where a record stored a medium's bytes: the open log, writer generation and seq its object is
/// named by.
pub(super) type StoredAt = (crate::codec::Id128, crate::codec::Id128, u64);

/// Every selected medium of `message`, with where `stored` says the bytes at that content block
/// (and tool result part) are.
fn named_in_message(
    message: &broca_protocol::content::Message,
    sha256: Option<&str>,
    stored: impl Fn(u32, Option<u32>) -> Option<StoredAt>,
    visit: &mut impl FnMut(&MediaRef, Option<StoredAt>),
) {
    for (block, part, media) in message_media(message) {
        if sha256.is_none_or(|digest| media.sha256 == digest) {
            visit(media, stored(block, part));
        }
    }
}

/// Every medium `record` names (optionally filtered by digest), each with where the record
/// stored its bytes, if it did: an input message, a queued send's or a steer's messages, or a tool
/// result.
pub(super) fn visit_named_in(
    record: &Record,
    sha256: Option<&str>,
    mut visit: impl FnMut(&MediaRef, Option<StoredAt>),
) {
    match record {
        Record::Input(input) => {
            let stored = |block, part| {
                input
                    .media
                    .iter()
                    .find(|object| object.block == block && object.part == part)
                    .map(|object| (object.log, object.generation, object.seq))
            };
            named_in_message(&input.message, sha256, stored, &mut visit);
        }
        Record::ToolReply(reply) => {
            for (part, media) in media_parts(&reply.result)
                .filter(|(_, m)| sha256.is_none_or(|digest| m.sha256 == digest))
            {
                let stored = reply
                    .media
                    .iter()
                    .find(|object| object.part == part)
                    .map(|object| (object.log, object.generation, object.seq));
                visit(media, stored);
            }
        }
        _ => {
            if let Some((messages, media)) = sent_messages(record) {
                for (index, message) in messages.iter().enumerate() {
                    let stored = |block, part| {
                        media
                            .iter()
                            .find(|object| {
                                object.message as usize == index
                                    && object.block == block
                                    && object.part == part
                            })
                            .map(|object| (object.log, object.generation, object.seq))
                    };
                    named_in_message(message, sha256, stored, &mut visit);
                }
            }
        }
    }
}

pub(super) fn may_name_media(kind: u32) -> bool {
    use crate::record::{Assistant, Input, QueuedSend, Steer, ToolReply};
    matches!(
        kind,
        Input::KIND | Assistant::KIND | ToolReply::KIND | QueuedSend::KIND | Steer::KIND
    )
}

pub(crate) fn matches(media: &MediaRef, bytes: &[u8]) -> bool {
    media.byte_size == bytes.len() as u64 && media.sha256 == hex(&Sha256::digest(bytes))
}

/// The name of the media object written under `log` by writer `generation`, named by the record
/// at `seq`, for bytes whose digest is `sha256`. The digest is hashed with a key derived from the
/// session key, so a name says nothing about the content outside the session, and the same bytes
/// always get the same name.
pub(crate) fn object_name(
    key: &crate::keys::DataKey,
    log: &crate::codec::Id128,
    generation: &crate::codec::Id128,
    seq: u64,
    sha256: &str,
) -> String {
    let key = key.derive(b"media-object-name");
    let h = crate::prune::keyed_digest(&key, sha256.as_bytes()).0;
    format!(
        "{}/a/{}.{}-media-{}",
        hex(&log.0),
        &hex(&generation.0)[..16],
        seq,
        &hex(&h)[..32],
    )
}

/// The bytes of the object named `name`, opened under the session key and checked against
/// `reference`.
pub(super) async fn read_object<B: SessionBackend>(
    backend: &B,
    addr: &crate::backend::SessionAddr,
    key: &crate::keys::DataKey,
    name: String,
    reference: &MediaRef,
    timing: Option<(&mut std::time::Duration, &mut std::time::Duration)>,
) -> Result<Vec<u8>, SessionError> {
    let started = timing.as_ref().map(|_| std::time::Instant::now());
    let sealed = backend.get_object(addr, &name).await;
    let measure_verify = timing.zip(started).map(|((io, verify), started)| {
        *io = started.elapsed();
        (verify, std::time::Instant::now())
    });
    let result = verify_object(key, name, reference, sealed?);
    if let Some((verify, started)) = measure_verify {
        *verify = started.elapsed();
    }
    result
}

fn verify_object(
    key: &crate::keys::DataKey,
    name: String,
    reference: &MediaRef,
    sealed: Option<Vec<u8>>,
) -> Result<Vec<u8>, SessionError> {
    let sealed = sealed.ok_or_else(|| SessionError::Media(MediaError::Missing(name.clone())))?;
    let bytes = key
        .frame_key()
        .open_unit(name.as_bytes(), &sealed)
        .ok_or_else(|| SessionError::Media(MediaError::Corrupt(name.clone())))?;
    if !matches(reference, &bytes) {
        return Err(SessionError::Media(MediaError::Corrupt(name)));
    }
    Ok(bytes)
}

/// A session's media objects, read apart from its writer over a handle on the same storage that
/// only reads, as [`crate::session::StoredRecords`] reads its records. A render reads a medium's
/// bytes through it while the session's actor keeps writing.
pub struct MediaObjects<R> {
    backend: R,
    addr: crate::backend::SessionAddr,
    key: crate::keys::DataKey,
}

impl<R: SessionBackend> MediaObjects<R> {
    /// The bytes of the object `object` points at, which must be `reference`'s bytes.
    pub async fn read(
        &self,
        object: &MediaObject,
        reference: &MediaRef,
    ) -> Result<Vec<u8>, SessionError> {
        let name = object_name(
            &self.key,
            &object.log,
            &object.generation,
            object.seq,
            &reference.sha256,
        );
        read_object(&self.backend, &self.addr, &self.key, name, reference, None).await
    }
}

/// The reference `new` gives the bytes of, checked against those bytes.
fn new_input_medium<'a>(
    records: &'a [Record],
    new: &super::NewInputMedia,
) -> Result<&'a MediaRef, SessionError> {
    let (record, message, block) = (new.record, new.message, new.block);
    let reference = match records.get(record) {
        Some(Record::Input(input)) if message == 0 => input_medium(&input.message, block, new.part),
        Some(other) => sent_messages(other)
            .and_then(|(messages, _)| messages.get(message as usize))
            .and_then(|message| input_medium(message, block, new.part)),
        None => None,
    }
    .ok_or(SessionError::Media(MediaError::NotMedia {
        record,
        part: block as usize,
    }))?;
    if !matches(reference, &new.bytes) {
        return Err(SessionError::Media(MediaError::Mismatch {
            record,
            part: block as usize,
        }));
    }
    Ok(reference)
}

/// Checks each medium of `media` as storing it with `records` would, and stores nothing.
pub(super) fn check_input_media(
    records: &[Record],
    media: &[super::NewInputMedia],
) -> Result<(), SessionError> {
    media
        .iter()
        .try_for_each(|new| new_input_medium(records, new).map(drop))
}

impl<B: SessionBackend> Session<B> {
    /// The first medium of `records`, an import's, whose bytes neither `media` brings, for any
    /// of its messages, nor the open log names, and that `lost` doesn't list: the position of its
    /// record, and its digest.
    /// Sealed messages aren't asked: only they themselves say which media they hold.
    pub(super) fn medium_without_bytes(
        &self,
        records: &[Record],
        media: &[super::NewInputMedia],
        lost: &std::collections::BTreeSet<String>,
    ) -> Result<Option<(usize, String)>, SessionError> {
        let mut brought = std::collections::HashSet::new();
        for new in media {
            brought.insert(new_input_medium(records, new)?.sha256.as_str());
        }
        for (at, record) in records.iter().enumerate() {
            let Record::Input(input) = record else {
                continue;
            };
            for (_, _, medium) in message_media(&input.message) {
                let digest = medium.sha256.as_str();
                if !brought.contains(digest)
                    && !self.window.media.contains_key(digest)
                    && !lost.contains(digest)
                {
                    return Ok(Some((at, digest.to_owned())));
                }
            }
        }
        Ok(None)
    }

    /// Points each medium of `records` that came without its bytes at the object that holds them,
    /// stored for another message of the import or for one in the open log. A read of a message
    /// finds its media only through what the message's own record says.
    pub(super) fn point_at_stored_media(&self, records: &mut [Record]) {
        let mut held: HashMap<String, MediaObject> = HashMap::new();
        for (digest, object) in records.iter().flat_map(stored_media) {
            held.entry(digest).or_insert(object);
        }
        for record in records {
            let Record::Input(input) = record else {
                continue;
            };
            let named = message_media(&input.message);
            let missing: Vec<InputMedia> = named
                .into_iter()
                .filter(|(block, part, _)| {
                    let stored = |at: &InputMedia| (at.block, at.part) == (*block, *part);
                    !input.media.iter().any(stored)
                })
                .filter_map(|(block, part, medium)| {
                    let digest = &medium.sha256;
                    let object = self.window.media.get(digest).or_else(|| held.get(digest))?;
                    Some(InputMedia {
                        block,
                        part,
                        log: object.log,
                        generation: object.generation,
                        seq: object.seq,
                    })
                })
                .collect();
            input.media.extend(missing);
        }
    }

    /// This session's media objects, read over `backend`, a handle on the same storage that only
    /// reads.
    pub fn media_objects<R: SessionBackend>(&self, backend: R) -> MediaObjects<R> {
        MediaObjects {
            backend,
            addr: self.addr.clone(),
            key: self.key.clone(),
        }
    }

    /// The name of the object `object` points at, for bytes whose digest is `sha256`.
    fn media_name(&self, object: &MediaObject, sha256: &str) -> String {
        self.media_name_at(&object.log, &object.generation, object.seq, sha256)
    }

    /// The name of the media object written under `log` by writer `generation`, named by the
    /// record at `seq`, for bytes whose digest is `sha256` (see [`object_name`]).
    pub(super) fn media_name_at(
        &self,
        log: &crate::codec::Id128,
        generation: &crate::codec::Id128,
        seq: u64,
        sha256: &str,
    ) -> String {
        object_name(&self.key, log, generation, seq, sha256)
    }

    /// Appends `records` as [`append`](Self::append) does, after storing the bytes of each media
    /// part `media` names. Each part's bytes must match its reference. Bytes already available to
    /// the open log are pointed at; others are written as new objects, all durable before the
    /// batch is appended. Tool replies and saved held results record where each part's bytes
    /// are, but a saved answer does not publish its objects. Returns the seq of the first record
    /// and the records as appended.
    pub async fn append_media(
        &mut self,
        records: &[Record],
        media: Vec<NewMedia>,
        barrier: bool,
    ) -> Result<(u64, Vec<Record>), SessionError> {
        if media.is_empty() {
            let first = self.append(records, barrier).await?;
            return Ok((first, records.to_vec()));
        }
        let generation = self.take_payer_generation_for(records);
        if self.poisoned {
            return Err(SessionError::Poisoned);
        }
        self.check_step_spend_append(super::AppendSource::Caller, records, barrier)?;
        super::store_features::reject_imported_displays(records)?;
        self.check_archive_append(records)?;
        self.check_billing_bindings(records)?;
        let (private, prepaid_refusal) = self.check_private_preparation(records, true, 0).await?;
        if private {
            for new in &media {
                check_tool_media(records, new)?;
            }
        }
        self.fence_prepaid_refusal_records(prepaid_refusal).await?;
        let first = self.next_seq();
        let mut records = records.to_vec();
        let mut written = false;
        for new in media {
            let (record, part) = (new.record, new.part);
            let reference = check_tool_media(&records, &new)?.clone();
            let pointers = match &mut records[record] {
                Record::ToolReply(reply) => &mut reply.media,
                Record::HarnessHeldResult(saved) => &mut std::sync::Arc::make_mut(saved).media,
                _ => return Err(SessionError::Media(MediaError::NotMedia { record, part })),
            };
            let object = match self.window.media.get(&reference.sha256) {
                Some(stored) => MediaObject {
                    part: part as u32,
                    ..stored.clone()
                },
                None => {
                    let object = MediaObject {
                        part: part as u32,
                        log: self.log,
                        generation: self.head.generation,
                        seq: first + record as u64,
                    };
                    let name = self.media_name(&object, &reference.sha256);
                    let sealed = self.key.frame_key().seal_unit(name.as_bytes(), &new.bytes);
                    self.backend
                        .put_object(&self.addr, &name, &sealed, self.version)
                        .await?;
                    written = true;
                    object
                }
            };
            pointers.push(object);
        }
        if written {
            self.backend
                .sync_objects(&self.addr, &self.log, self.version)
                .await?;
        }
        let first = self.append(&records, barrier).await?;
        self.payer_generation = generation;
        Ok((first, records))
    }

    /// Appends `records` as [`append`](Self::append) does, after storing the bytes of each medium
    /// `media` lists: a medium of an input message, or of a message a queued send or a steer
    /// carries. Each medium's bytes must match the reference its message holds. Bytes the open
    /// log already names are pointed at; others are written as new objects, all durable before
    /// the batch is appended. The batch's records record where each medium's bytes are. Returns
    /// the seq of the first record and the records as appended.
    pub async fn append_input_media(
        &mut self,
        records: &[Record],
        media: Vec<super::NewInputMedia>,
        barrier: bool,
    ) -> Result<(u64, Vec<Record>), SessionError> {
        self.append_input_media_with_verified(records, media, &HashMap::new(), barrier)
            .await
    }

    /// Like [`Self::append_input_media`], but for each digest in `verified`, reuse the open-log
    /// object only if it is the one the caller verified. Otherwise store a new object for the
    /// batch, shared by every attachment of that digest.
    pub async fn append_input_media_with_verified(
        &mut self,
        records: &[Record],
        media: Vec<super::NewInputMedia>,
        verified: &HashMap<String, MediaObject>,
        barrier: bool,
    ) -> Result<(u64, Vec<Record>), SessionError> {
        let generation = self.take_payer_generation_for(records);
        if self.poisoned {
            return Err(SessionError::Poisoned);
        }
        self.check_step_spend_append(super::AppendSource::Caller, records, barrier)?;
        super::store_features::reject_imported_displays(records)?;
        self.check_archive_append(records)?;
        if !media.is_empty() {
            self.check_billing_bindings(records)?;
        }
        let (private, prepaid_refusal) = self.check_private_preparation(records, true, 0).await?;
        if private {
            check_input_media(records, &media)?;
        }
        self.fence_prepaid_refusal_records(prepaid_refusal).await?;
        let first = self.next_seq();
        let mut records = records.to_vec();
        if self
            .store_input_media(&mut records, first, media, verified)
            .await?
        {
            self.backend
                .sync_objects(&self.addr, &self.log, self.version)
                .await?;
        }
        let at = self.append(&records, barrier).await?;
        self.payer_generation = generation;
        Ok((at, records))
    }

    /// Writes each object that the open log does not name at a reusable location, under the
    /// record naming it (seq `first` plus its position). Records where each medium's bytes are.
    /// The caller syncs new objects before appending `records`. Returns whether any were written.
    pub(super) async fn store_input_media(
        &mut self,
        records: &mut [Record],
        first: u64,
        media: Vec<super::NewInputMedia>,
        verified: &HashMap<String, MediaObject>,
    ) -> Result<bool, SessionError> {
        // Objects written here, by digest: later media of the batch with the same bytes point at
        // the same object. The open log's index learns them only once the batch is appended, so
        // a failed append leaves it naming nothing the log doesn't.
        let mut stored: std::collections::HashMap<String, StoredAt> =
            std::collections::HashMap::new();
        let mut written = false;
        for new in media {
            let reference = new_input_medium(records, &new)?.clone();
            let (record, message, block, part) = (new.record, new.message, new.block, new.part);
            let known = self
                .window
                .media
                .get(&reference.sha256)
                .map(|object| (object.log, object.generation, object.seq))
                .filter(|location| {
                    verified
                        .get(&reference.sha256)
                        .is_none_or(|at| (at.log, at.generation, at.seq) == *location)
                })
                .or_else(|| stored.get(&reference.sha256).copied());
            let (log, generation, seq) = match known {
                Some(at) => at,
                None => {
                    let at = (self.log, self.head.generation, first + record as u64);
                    let name = self.media_name_at(&at.0, &at.1, at.2, &reference.sha256);
                    let sealed = self.key.frame_key().seal_unit(name.as_bytes(), &new.bytes);
                    self.backend
                        .put_object(&self.addr, &name, &sealed, self.version)
                        .await?;
                    stored.insert(reference.sha256.clone(), at);
                    written = true;
                    at
                }
            };
            match &mut records[record] {
                Record::Input(input) => input.media.push(InputMedia {
                    block,
                    part,
                    log,
                    generation,
                    seq,
                }),
                Record::QueuedSend(send) => send.media.push(SendMedia {
                    message,
                    block,
                    part,
                    log,
                    generation,
                    seq,
                }),
                Record::Steer(steer) => steer.media.push(SendMedia {
                    message,
                    block,
                    part,
                    log,
                    generation,
                    seq,
                }),
                _ => unreachable!("checked above"),
            }
        }
        Ok(written)
    }

    /// The bytes of a media part in the window, checked against its reference. Every message
    /// in the window is in the open log, so its media is found by digest; bytes the open log
    /// doesn't name read as `Missing`.
    pub async fn window_media(&self, reference: &MediaRef) -> Result<Vec<u8>, SessionError> {
        match self.window.media.get(&reference.sha256) {
            Some(object) => self.read_media(object, reference).await,
            None => Err(SessionError::Media(MediaError::Missing(
                reference.sha256.clone(),
            ))),
        }
    }

    /// The bytes of a stored tool result's media part `part`, checked against its reference:
    /// for a record read from sealed history, whose media the open log may no longer name.
    pub async fn record_media(
        &self,
        reply: &crate::record::ToolReply,
        part: u32,
    ) -> Result<Vec<u8>, SessionError> {
        let not_media = || {
            SessionError::Media(MediaError::NotMedia {
                record: 0,
                part: part as usize,
            })
        };
        let reference = media_part(&reply.result, part).ok_or_else(not_media)?;
        let object = reply
            .media
            .iter()
            .find(|object| object.part == part)
            .ok_or_else(not_media)?;
        self.read_media(object, reference).await
    }

    async fn read_media(
        &self,
        object: &MediaObject,
        reference: &MediaRef,
    ) -> Result<Vec<u8>, SessionError> {
        let name = self.media_name(object, &reference.sha256);
        self.read_named_media(name, reference).await
    }

    /// Reads and verifies this copy's bytes directly from storage, bypassing cached contents.
    pub async fn read_stored_media_copy(
        &self,
        copy: &super::StoredMediaCopy,
    ) -> Result<Vec<u8>, SessionError> {
        self.read_media(&copy.object, &copy.reference).await
    }

    /// The bytes of a stored input message's medium at content block `block` (and, inside a
    /// tool result there, part `part`), checked against its reference.
    pub async fn input_media(
        &self,
        input: &crate::record::Input,
        block: u32,
        part: Option<u32>,
    ) -> Result<Vec<u8>, SessionError> {
        let not_media = || {
            SessionError::Media(MediaError::NotMedia {
                record: 0,
                part: block as usize,
            })
        };
        let reference = input_medium(&input.message, block, part).ok_or_else(not_media)?;
        let object = input
            .media
            .iter()
            .find(|object| object.block == block && object.part == part)
            .ok_or_else(not_media)?;
        let name = self.media_name_at(
            &object.log,
            &object.generation,
            object.seq,
            &reference.sha256,
        );
        self.read_named_media(name, reference).await
    }

    /// The medium with digest `sha256` that a record of the session names: a media block of an
    /// input message, a media part of a tool result inside one, or a media part of a tool
    /// result. Every record is looked at, sealed or in the open log. A record that stored the
    /// medium's bytes is preferred; when none did, the first record naming the digest is
    /// returned, with no bytes to read. `None` when no record names the digest.
    pub async fn named_media(&self, sha256: &str) -> Result<Option<NamedMedium>, SessionError> {
        let mut found = None;
        self.visit_records(|seq, record| {
            visit_named_in(record, Some(sha256), |reference, stored| {
                if found.as_ref().is_none_or(|old| prefer(seq, stored, old)) {
                    found = Some((
                        seq,
                        NamedMedium {
                            reference: reference.clone(),
                            stored,
                        },
                    ));
                }
            });
        })
        .await?;
        Ok(found.map(|(_, medium)| medium))
    }

    /// Finds every medium named by this session, selecting each one as [`Self::named_media`]
    /// would. Reads no media objects.
    pub async fn named_media_index(&self) -> Result<NamedMediaIndex, SessionError> {
        let mut index = NamedMediaIndex::default();
        self.visit_selected_records(Some(may_name_media), |seq, record| index.note(seq, record))
            .await?;
        Ok(index)
    }

    /// The open log's records, when they are all kept in memory and none of them cuts the
    /// history. After a cut, what an earlier record or an index saved before it names may no
    /// longer be part of the session, and only a scan of every record decides.
    fn kept_without_cut(&self) -> Option<&[(u64, Record)]> {
        self.kept
            .whole()
            .filter(|records| !records.iter().any(|(_, record)| cuts_history(record)))
    }

    /// The medium with digest `sha256` as the first record of the open log that stored its bytes
    /// names it, from the records kept in memory: never touches storage, so a session answering
    /// from memory only may ask it too. `None` says only that this can't answer, never that the
    /// session has no such medium: sealed history may name the digest, the log may cut the
    /// history, or its records may not all be kept (a view keeps all of them, a writer only its
    /// latest run's). A sealed record can name the same bytes with another reference, which
    /// [`Self::named_media`] then prefers; both name the same bytes.
    pub fn open_log_medium(&self, sha256: &str) -> Option<NamedMedium> {
        let mut found = None;
        for (_, record) in self.kept_without_cut()? {
            visit_named_in(record, Some(sha256), |reference, stored| {
                if found.is_none() && stored.is_some() {
                    found = Some(NamedMedium {
                        reference: reference.clone(),
                        stored,
                    });
                }
            });
            if found.is_some() {
                break;
            }
        }
        found
    }

    /// Whether [`Self::saved_named_media`] has an index to read: the open log's checkpoint names
    /// one, and nothing in the open log cuts the history the index describes. Touches no storage.
    /// A caller that keeps the index must ask this again before each use of it.
    pub fn has_saved_named_media(&self) -> bool {
        self.media.named_object().is_some() && self.kept_without_cut().is_some()
    }

    /// The media the saved media index says are stored, by digest, without reading any record.
    /// The index covers the records through the open log's checkpoint. `None` when there is no
    /// whole index of a version this build reads, or when the open log cuts the history it
    /// describes. A digest the index holds no capture of, or no object for, is left out, so a
    /// digest missing here may still be named by a record.
    pub async fn saved_named_media(&self) -> Result<Option<NamedMediaIndex>, SessionError> {
        if !self.has_saved_named_media() {
            return Ok(None);
        }
        let SavedIndex::Saved(saved) = self.read_media_index().await? else {
            return Ok(None);
        };
        let mut objects = HashMap::with_capacity(saved.objects.len());
        for stored in saved.objects {
            objects.entry(stored.sha256).or_insert(stored.object);
        }
        let mut index = NamedMediaIndex::default();
        // Captures are in record order, so the first of a digest is its earliest.
        for capture in saved.captures {
            let reference = capture.reference;
            if let Some(object) = objects.get(&reference.sha256) {
                index.0.entry(reference.sha256.clone()).or_insert_with(|| {
                    let stored = Some((object.log, object.generation, object.seq));
                    (capture.id.record, NamedMedium { reference, stored })
                });
            }
        }
        Ok(Some(index))
    }

    /// The bytes of `medium`, checked against its reference: `Missing` when no record stored
    /// them. Reading them touches storage, so a session answering from memory only refuses.
    pub async fn named_media_bytes(&self, medium: &NamedMedium) -> Result<Vec<u8>, SessionError> {
        self.named_media_bytes_timed(medium, None).await
    }

    /// Reads the same verified bytes, optionally timing the object fetch and verification.
    pub async fn named_media_bytes_timed(
        &self,
        medium: &NamedMedium,
        timing: Option<(&mut std::time::Duration, &mut std::time::Duration)>,
    ) -> Result<Vec<u8>, SessionError> {
        let Some((log, generation, seq)) = &medium.stored else {
            return Err(SessionError::Media(MediaError::Missing(
                medium.reference.sha256.clone(),
            )));
        };
        self.storage_read()?;
        let name = self.media_name_at(log, generation, *seq, &medium.reference.sha256);
        read_object(
            &self.backend,
            &self.addr,
            &self.key,
            name,
            &medium.reference,
            timing,
        )
        .await
    }

    async fn read_named_media(
        &self,
        name: String,
        reference: &MediaRef,
    ) -> Result<Vec<u8>, SessionError> {
        read_object(&self.backend, &self.addr, &self.key, name, reference, None).await
    }

    /// The name of the object the open log stores `reference`'s bytes under. Tests only.
    #[cfg(test)]
    pub(crate) fn media_object_name(&self, reference: &MediaRef) -> Option<String> {
        self.window
            .media
            .get(&reference.sha256)
            .map(|object| self.media_name(object, &reference.sha256))
    }
}

impl<B: SessionBackend> Session<B> {
    /// Advances a cached index from its next seq. The caller must rule out a different session,
    /// a replacement of its history or a backwards position. Returns `None` unless every seq in
    /// the suffix is present and no record there cuts the history.
    pub async fn extend_named_media_index(
        &self,
        mut index: NamedMediaIndex,
        first: u64,
        same_log: bool,
    ) -> Result<Option<NamedMediaIndex>, SessionError> {
        let next = self.next_seq();
        if first > next {
            return Ok(None);
        }
        let Some(records) = self.reads_kept().then(|| self.kept.whole()).flatten() else {
            return Ok(None);
        };
        let start = records.partition_point(|(seq, _)| *seq < first);
        let open = &records[start..];
        if open.iter().any(|(_, record)| cuts_history(record)) {
            return Ok(None);
        }
        if same_log {
            // Writer reopen can trim an incomplete batch, but a stored view's position ends
            // at a complete batch. Check that the open suffix neither skips nor reuses seqs.
            if !open.iter().map(|(seq, _)| *seq).eq(first..next) {
                return Ok(None);
            }
            for (seq, record) in open {
                index.note(*seq, record);
            }
            return Ok(Some(index));
        }

        let Some(change) = self.head.last_change.as_ref().filter(|change| {
            change.change == self.log
                && (first.saturating_sub(1)..next).contains(&change.intent_seq)
        }) else {
            return Ok(None);
        };
        // A read can see the seal's intent before the new head commits. Include it even when
        // it was already the last record in the old view.
        let scan_from = first.min(change.intent_seq);
        self.storage_read()?;
        let mut seqs = Vec::new();
        let mut sealed = false;
        let mut cut = false;
        self.scan_sealed(scan_from, next - 1, None, |seq, record| {
            match &record {
                Record::ChangeIntent(intent)
                    if seq == change.intent_seq && intent.change == change.change =>
                {
                    sealed = matches!(
                        intent.kind,
                        ChangeKind::Cut | ChangeKind::LedgerSeal | ChangeKind::Cold
                    );
                }
                _ => {}
            }
            cut |= cuts_history(&record);
            if seq >= first {
                seqs.push(seq);
                index.note(seq, &record);
            }
        })
        .await?;
        if !sealed || cut {
            return Ok(None);
        }
        // Ledger, transcript and open records are each in seq order, but can interleave.
        seqs.extend(open.iter().map(|(seq, _)| *seq));
        seqs.sort_unstable();
        if !seqs.into_iter().eq(first..next) {
            return Ok(None);
        }
        for (seq, record) in open {
            index.note(*seq, record);
        }
        Ok(Some(index))
    }
}

impl crate::held::HeldBytes for OpenLogIndex {
    fn heap_bytes(&self) -> usize {
        self.facts.heap_bytes()
            + self.announced.heap_bytes()
            + self.media.heap_bytes()
            + self.reports.heap_bytes()
            + self.cuts.heap_bytes()
    }
}

#[cfg(test)]
mod tests;

//! A tool's media, held from the moment the tool plane captures it until the record that names
//! it is appended.
//!
//! The tool plane captures each media part as its result arrives ([`MediaCapture`]). The bytes
//! stay here, validated, until the call's reply or saved answer is appended. That append stores
//! them as the session's own objects, durable before the record. Only media parts that survive
//! provenance checks, hooks and the output cut are stored.

use std::collections::HashMap;
use std::sync::Mutex;

use broca_core::tool_media::{CaptureFailure, MediaCapture};
use broca_protocol::content::{ToolOutput, ToolOutputPart};
use broca_protocol::request::StagedUpload;
use broca_protocol::{BatchId, MediaRef, ToolCallId};
use broca_session_store::backend::SessionBackend;
use broca_session_store::record::{InputMedia, MediaObject, Record, SendMedia};
use broca_session_store::session::{NewInputMedia, NewMedia, Session, SessionError};

use crate::writer::Writer;

mod receipt;

/// Each captured part's reference and bytes, in capture order.
type Held = Vec<(MediaRef, Vec<u8>)>;

/// Captured media not yet stored, by batch and call.
#[derive(Debug, Default)]
pub struct PendingMedia {
    held: Mutex<HashMap<(BatchId, ToolCallId), Held>>,
}

#[async_trait::async_trait]
impl MediaCapture for PendingMedia {
    async fn capture(
        &self,
        batch_id: &BatchId,
        call_id: &ToolCallId,
        bytes: Vec<u8>,
        declared_mime: String,
    ) -> Result<MediaRef, CaptureFailure> {
        let reference = broca_core::media_validation::validate_media(&bytes, &declared_mime)
            .map_err(|reason| CaptureFailure {
                reason,
                media: None,
            })?;
        self.held
            .lock()
            .expect("pending media lock")
            .entry((batch_id.clone(), call_id.clone()))
            .or_default()
            .push((reference.clone(), bytes));
        Ok(reference)
    }

    fn captured_for(&self, batch_id: &BatchId, call_id: &ToolCallId) -> Vec<MediaRef> {
        self.held
            .lock()
            .expect("pending media lock")
            .get(&(batch_id.clone(), call_id.clone()))
            .map(|held| {
                held.iter()
                    .map(|(reference, _)| reference.clone())
                    .collect()
            })
            .unwrap_or_default()
    }
}

impl PendingMedia {
    /// The held bytes of every media part `records`' tool results name, and the calls they
    /// were held for.
    fn named(&self, records: &[Record]) -> (Vec<NewMedia>, Vec<(BatchId, ToolCallId)>) {
        let held = self.held.lock().expect("pending media lock");
        let (mut media, mut calls) = (Vec::new(), Vec::new());
        for (index, record) in records.iter().enumerate() {
            let (batch, result, stored) = match record {
                Record::ToolReply(reply) => {
                    let Some(batch) = &reply.batch_id else {
                        continue;
                    };
                    (batch, &reply.result, &reply.media)
                }
                Record::HarnessHeldResult(saved) => (&saved.batch_id, &saved.result, &saved.media),
                _ => continue,
            };
            let key = (BatchId(batch.clone()), result.tool_call_id.clone());
            let Some(captured) = held.get(&key) else {
                continue;
            };
            calls.push(key.clone());
            let ToolOutput::Parts { parts } = &result.output else {
                continue;
            };
            for (part, block) in parts.iter().enumerate() {
                let ToolOutputPart::Media { media: reference } = block else {
                    continue;
                };
                // A reply replayed from a saved answer already names its objects.
                if stored.iter().any(|object| object.part as usize == part) {
                    continue;
                }
                if let Some((_, bytes)) = captured.iter().find(|(held, _)| held == reference) {
                    media.push(NewMedia {
                        record: index,
                        part,
                        bytes: bytes.clone(),
                    });
                }
            }
        }
        (media, calls)
    }

    /// Appends `records` to `session`, storing the bytes of each media part they name that was
    /// captured for its call. Each call has one result, so once it's appended nothing more is
    /// held for that call. Returns the seq of the first record.
    pub async fn append<B: SessionBackend>(
        &self,
        session: &mut Session<B>,
        records: &[Record],
        barrier: bool,
    ) -> Result<u64, SessionError> {
        Ok(self.append_records(session, records, barrier).await?.0)
    }

    /// [`PendingMedia::append`], returning the records as appended too: each one naming a stored
    /// medium records where its bytes are.
    pub async fn append_records<B: SessionBackend>(
        &self,
        session: &mut Session<B>,
        records: &[Record],
        barrier: bool,
    ) -> Result<(u64, Vec<Record>), SessionError> {
        let (media, calls) = self.named(records);
        let appended = session.append_media(records, media, barrier).await?;
        let mut held = self.held.lock().expect("pending media lock");
        for call in calls {
            held.remove(&call);
        }
        Ok(appended)
    }
}

/// A send's media, held by the session's actor from the moment it stages them until a record
/// naming them is appended: the send's queued record or steer, or the start of the run that
/// places its messages. That append stores the bytes as the session's own objects, durable
/// before the records. A send whose media an earlier record already stored, as a queued send's
/// record stores them, is held by where those objects are instead, and the messages that place
/// it point at them.
#[derive(Default)]
pub struct HeldInputMedia {
    /// Bytes no record stores yet, by digest.
    bytes: HashMap<String, std::sync::Arc<Vec<u8>>>,
    /// Only this open-log object may be reused for a digest restored through a link.
    verified: HashMap<String, MediaObject>,
    /// Objects a record already stored, by digest.
    stored: HashMap<String, MediaObject>,
    /// Proof belongs to an attachment position, not to the object shared by its digest.
    uploads: Vec<receipt::PendingUpload>,
}

impl std::fmt::Debug for HeldInputMedia {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HeldInputMedia").finish_non_exhaustive()
    }
}

impl HeldInputMedia {
    /// Holds `bytes`, the bytes `reference` names.
    pub fn hold(&mut self, reference: &MediaRef, bytes: std::sync::Arc<Vec<u8>>) {
        self.bytes.insert(reference.sha256.clone(), bytes);
    }

    /// Holds linked bytes together with the object just verified. That location restricts the
    /// whole digest, even if a staged attachment of the same bytes is held later.
    pub fn hold_verified(
        &mut self,
        reference: &MediaRef,
        bytes: std::sync::Arc<Vec<u8>>,
        object: MediaObject,
    ) {
        self.hold(reference, bytes);
        self.verified.insert(reference.sha256.clone(), object);
    }

    /// Holds a fresh attachment in send order, independently of by-digest object reuse.
    pub fn hold_upload(&mut self, upload: &StagedUpload, verified: Option<&MediaObject>) {
        let bytes = std::sync::Arc::clone(upload.bytes());
        if let Some(object) = verified {
            self.hold_verified(upload.reference(), bytes, object.clone());
        } else {
            self.hold(upload.reference(), bytes);
        }
        self.uploads.push(receipt::PendingUpload {
            upload: upload.clone(),
            verified: verified.cloned(),
        });
    }

    /// Holds the media `record` stored, by where their objects are.
    pub fn hold_stored(&mut self, record: &Record) {
        for (sha256, object) in broca_session_store::session::stored_media(record) {
            self.stored.entry(sha256).or_insert(object);
        }
    }

    pub fn is_empty(&self) -> bool {
        self.bytes.is_empty() && self.stored.is_empty() && self.uploads.is_empty()
    }

    /// Lets go of everything held.
    pub fn clear(&mut self) {
        self.bytes.clear();
        self.verified.clear();
        self.stored.clear();
        self.uploads.clear();
    }

    /// For each medium `records`' messages hold that no record of theirs stores yet and that is
    /// held: the pointer filled in for one held by its object, and the bytes to store for one
    /// held by its bytes, with the digests of the held media named. `None` when no held medium
    /// is named.
    fn prepare(&self, records: &[Record]) -> Option<Prepared> {
        if self.is_empty() {
            return None;
        }
        let mut out = records.to_vec();
        let mut media = Vec::new();
        let mut named = Vec::new();
        for (index, record) in out.iter_mut().enumerate() {
            let messages: Vec<(u32, &broca_protocol::content::Message)> = match &*record {
                Record::Input(input) => vec![(0, &input.message)],
                other => match broca_session_store::session::sent_messages(other) {
                    Some((messages, _)) => (0u32..).zip(messages.iter()).collect(),
                    None => continue,
                },
            };
            let mut pointers = Vec::new();
            for (message, content) in messages {
                for (block, part, reference) in broca_session_store::session::message_media(content)
                {
                    if stores(record, message, block, part) {
                        continue;
                    }
                    if let Some(object) = self.stored.get(&reference.sha256) {
                        pointers.push(SendMedia {
                            message,
                            block,
                            part,
                            log: object.log,
                            generation: object.generation,
                            seq: object.seq,
                        });
                        named.push(reference.sha256.clone());
                    } else if let Some(bytes) = self.bytes.get(&reference.sha256) {
                        media.push(NewInputMedia {
                            record: index,
                            message,
                            block,
                            part,
                            bytes: bytes.as_ref().clone(),
                        });
                        named.push(reference.sha256.clone());
                    }
                }
            }
            match record {
                Record::Input(input) => {
                    input
                        .media
                        .extend(pointers.into_iter().map(|pointer| InputMedia {
                            block: pointer.block,
                            part: pointer.part,
                            log: pointer.log,
                            generation: pointer.generation,
                            seq: pointer.seq,
                        }))
                }
                Record::QueuedSend(send) => send.media.extend(pointers),
                Record::Steer(steer) => steer.media.extend(pointers),
                _ => {}
            }
        }
        (!named.is_empty()).then_some(Prepared {
            records: out,
            media,
            named,
        })
    }

    /// Appends `records` through `writer`, storing or pointing at every held medium their
    /// messages name (see [`Writer::append_input_media`]). Once they are appended, those media
    /// are no longer held: the session names them. Returns the seq of the first record and the
    /// records as appended.
    pub async fn append<W: Writer>(
        &mut self,
        writer: &mut W,
        records: &[Record],
        barrier: bool,
    ) -> Result<(u64, Vec<Record>), SessionError> {
        if !self.uploads.is_empty() {
            let prepared = match receipt::prepare(records, &self.uploads, &self.verified) {
                Ok(Some(prepared)) => prepared,
                Ok(None) => {
                    // This batch does not accept the send. Even media it names by the
                    // same digest must not borrow the pending send's bytes or proof.
                    let first = writer.append(records, barrier).await?;
                    return Ok((first, records.to_vec()));
                }
                Err(error) => {
                    self.clear();
                    return Err(error);
                }
            };
            let appended = self.write_prepared(writer, prepared, barrier).await;
            self.uploads.clear();
            if appended.is_err() {
                self.clear();
            }
            return appended;
        }
        let Some(prepared) = self.prepare(records) else {
            let first = writer.append(records, barrier).await?;
            return Ok((first, records.to_vec()));
        };
        self.write_prepared(writer, prepared, barrier).await
    }

    async fn write_prepared<W: Writer>(
        &mut self,
        writer: &mut W,
        prepared: Prepared,
        barrier: bool,
    ) -> Result<(u64, Vec<Record>), SessionError> {
        let appended = if self.verified.is_empty() {
            writer
                .append_input_media(&prepared.records, prepared.media, barrier)
                .await?
        } else {
            writer
                .append_input_media_with_verified(
                    &prepared.records,
                    prepared.media,
                    &self.verified,
                    barrier,
                )
                .await?
        };
        for sha256 in prepared.named {
            self.bytes.remove(&sha256);
            self.verified.remove(&sha256);
            self.stored.remove(&sha256);
        }
        Ok(appended)
    }
}

/// A batch with the held media it names filled in (see [`HeldInputMedia::prepare`]).
struct Prepared {
    records: Vec<Record>,
    /// The bytes to store, of the media held by their bytes.
    media: Vec<NewInputMedia>,
    /// The digest of each held medium the batch names.
    named: Vec<String>,
}

/// Whether `record` already says where the medium at (`message`, `block`, `part`) is stored.
fn stores(record: &Record, message: u32, block: u32, part: Option<u32>) -> bool {
    match record {
        Record::Input(input) => input
            .media
            .iter()
            .any(|stored| stored.block == block && stored.part == part),
        other => broca_session_store::session::sent_messages(other).is_some_and(|(_, media)| {
            media.iter().any(|stored| {
                stored.message == message && stored.block == block && stored.part == part
            })
        }),
    }
}

//! Restoring a session after its store came back from a backup.
//!
//! A backup of the store that walks live files, without a snapshot, lists every file first, then
//! reads them, small ones first, and may read a file again later. So a restored session can
//! hold a head newer than the logs and objects beside it: a change that committed after the
//! listing named files the backup never listed. And a session's open log, read after the
//! listing, can hold records naming files written after it: a medium, a setup part, an import's
//! id map, an enrollment's overlay. Each was durable before the record naming it was appended,
//! so the backup holds the log only further along than the files it names.
//!
//! Normal loading never falls back to anything: a head naming a missing file is damage, refused
//! by name. Restore is the operator's repair, run on one session while nothing else holds it:
//! - **Kept.** When the session's head and everything it names are present and pass their
//!   checks, nothing is written.
//! - **Format protection.** The state root must list the formats in the recovered head
//!   and its version number must cover them. Repairing just those files leaves the chat intact.
//! - **A version.** Otherwise it checks the head, then every kept head version (see
//!   `backend::HEAD_VERSION_KEEP_MS`) newest first, for the files the version's changes wrote:
//!   its open log and checkpoint, its directory pages and sealed segments, its id index pages,
//!   and what the sealed records and the checkpoint name. The newest complete one is chosen, and
//!   written as a new version above every kept one. That undoes the changes (seals, reverts,
//!   recoveries) the backup didn't capture whole.
//! - **A prefix of the open log.** The chosen version's open log is shared with every version
//!   that names it, and the head doesn't bound its length. So if a record in it names a file the
//!   backup lacks, the log is cut back to where the batch holding the first such record starts.
//!   Everything the kept records name was written before them, so the prefix is complete. The
//!   bytes cut are kept in a file beside the log, `<log>.restore-cut-<ms>`, never deleted.
//!   A setup part that only a queued send names is no reason to cut, since that would take
//!   everything after the send too: the send ends as undeliverable when its turn comes.
//! - **A new read identity.** A rollback or a log cut publishes a new incarnation and history
//!   version, and keeps the writer's sequence floor above the records the backup still holds.
//!
//! Restore deletes nothing. Loading the session afterwards treats it as after a crash: a seal
//! whose intent ends the log is undone, a torn tail is cut, and the module ends an unfinished run
//! as interrupted. A file the backup lacks that no version and no cut can do without leaves the
//! session unrecoverable, reported with what is lacking, and nothing changes.

use std::path::PathBuf;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Mutex,
};

use broca_records::floor::{
    BILLING_BINDING_FEATURE, KEY_SEARCH_FEATURE, KNOWN_FEATURES, MODEL_CHANGE_FEATURE,
    PREPAID_REFUSAL_FEATURE, ROUTING_ADMISSION_FEATURE, SPENDING_UNSETTLED_FEATURE,
    SPEND_RESUME_FEATURE, STEP_SPEND_QUESTION_FEATURE,
};
use sha2::{Digest as _, Sha256};

use super::{
    chain_base, log_bind, media,
    store_features::{
        record_has_key_search, record_has_routing_admission, record_has_step_spend_question,
        record_is_spending_unsettled, record_needs_prepaid_refusal, state_has_key_search,
        state_has_model_change, state_has_spending_unsettled, state_has_step_spend_question,
        state_needs_prepaid_refusal,
    },
    Position, Session, SessionError,
};
use crate::backend::{BackendError, LocalBackend, SessionAddr, SessionBackend, Version};
use crate::checkpoint::Checkpoint;
use crate::codec::{hex, Id128, Message as _};
use crate::damage::{self, Verdict};
use crate::directory::{DirectoryError, Pages, FANOUT};
use crate::fold::operations::Operations;
use crate::frame::{self, FrameRead};
use crate::head::{self, Head, HeadError, Residence};
use crate::idindex::{DataPage, IndexError, IndexPages, IndexRoot, RefPage};
use crate::keys::{random_id, DataKey, DeploymentKey};
use crate::log::ReadLog;
use crate::record::{
    EnrolledEntries, ImportReceipt, ImportedIdMap, ImportedIds, MediaObject, PartRef, Record,
    SetupParts,
};
use crate::segment::Segment;
use crate::setup::{LookupError, SetupError, SetupReader};

/// What restore did for one session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Restored {
    /// Everything the session's head names is there and passes its checks. Nothing was written.
    Kept { version: Version },
    /// The session was made whole from what the backup holds.
    Repaired {
        /// The version of the head the session had.
        from: Version,
        /// The version restored: `from` itself when its history was kept or only cut.
        to: Version,
        /// The version `to` was written as, above every kept version; `None` when the head
        /// stayed as it was.
        written: Option<Version>,
        /// How the open log was cut, if it was.
        cut: Option<LogCut>,
    },
    /// No version is complete next to the files the backup holds. What each version checked
    /// lacks, newest first. Nothing was written.
    Unrecoverable { lacking: Vec<(Version, String)> },
    /// The session doesn't load for a reason restore doesn't repair: a head or open log that
    /// fails its checks, or a recovery in progress. Nothing was written.
    Refused { reason: String },
}

/// How restore cut a session's open log.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogCut {
    pub log: Id128,
    /// The seq of the record naming a file the backup lacks.
    pub record: u64,
    /// That file.
    pub lacking: String,
    /// The seq of the first record cut away: the first of that record's batch.
    pub first_cut: u64,
    /// The length the log was cut back to, and the length it had.
    pub at: u64,
    pub was: u64,
    /// The file holding the bytes cut away.
    pub sidecar: PathBuf,
}

#[derive(Debug)]
pub enum RestoreError {
    Backend(BackendError),
    /// The session is encrypted and the deployment key hasn't loaded.
    KeyUnavailable,
    /// A kept head version was written by a newer program. It may be complete, and an older one
    /// would lose the messages after it.
    UnsupportedFormat,
    /// Restore wrote, and the session's head still isn't complete: what it lacks.
    StillLacking(String),
}

impl From<BackendError> for RestoreError {
    fn from(error: BackendError) -> Self {
        Self::Backend(error)
    }
}

/// What a check of one head version found wrong with it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Finding {
    /// A file the version needs is absent, or holds bytes that don't pass their check, as an
    /// object copied while it was being written does: the backup lacks it whole.
    Lacks(String),
    /// Something restore doesn't repair: the head or the open log fails its checks, or a
    /// recovery is in progress.
    Refused(String),
}

/// Why a check stopped.
enum Stop {
    Found(Finding),
    Error(RestoreError),
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum RestoreMode {
    Ordinary,
    Replacement,
}

impl From<BackendError> for Stop {
    fn from(error: BackendError) -> Self {
        Self::Error(RestoreError::Backend(error))
    }
}

fn lacks(what: impl Into<String>) -> Stop {
    Stop::Found(Finding::Lacks(what.into()))
}

fn refused(what: impl Into<String>) -> Stop {
    Stop::Found(Finding::Refused(what.into()))
}

/// The session as one kept head version names it, for a check: the head it reads is that
/// version's, every other read goes to the store, and nothing can be written.
struct Pinned<'a, B: SessionBackend> {
    store: &'a B,
    head: &'a [u8],
    version: Version,
    capture: Option<Capture<'a>>,
}

#[derive(Clone, Copy)]
struct Capture<'a> {
    files: &'a Mutex<BTreeMap<String, Vec<u8>>>,
    setup_from: Option<&'a BTreeMap<String, Vec<u8>>>,
}

impl<B: SessionBackend> Pinned<'_, B> {
    fn capture(&self, name: String, bytes: &[u8]) {
        if let Some(files) = self.capture {
            files.files.lock().unwrap().insert(name, bytes.to_vec());
        }
    }
}

fn read_only() -> BackendError {
    BackendError::Corrupt("a restore check only reads")
}

impl<B: SessionBackend> SessionBackend for Pinned<'_, B> {
    async fn read_head(
        &self,
        _s: &SessionAddr,
    ) -> Result<Option<(Vec<u8>, Version)>, BackendError> {
        Ok(Some((self.head.to_vec(), self.version)))
    }
    async fn write_head(
        &self,
        _s: &SessionAddr,
        _head: &[u8],
        _expected: Option<Version>,
        _next: Version,
    ) -> Result<Version, BackendError> {
        Err(read_only())
    }
    async fn create_log(
        &self,
        _s: &SessionAddr,
        _log: &Id128,
        _at: Version,
    ) -> Result<(), BackendError> {
        Err(read_only())
    }
    async fn read_log(
        &self,
        s: &SessionAddr,
        log: &Id128,
        range: std::ops::Range<u64>,
    ) -> Result<Vec<u8>, BackendError> {
        let whole = range.start == 0 && range.end == self.store.log_end(s, log).await?;
        let bytes = self.store.read_log(s, log, range).await?;
        if whole {
            self.capture(format!("logs/{}/{}", s.0, hex(&log.0)), &bytes);
        }
        Ok(bytes)
    }
    async fn log_end(&self, s: &SessionAddr, log: &Id128) -> Result<u64, BackendError> {
        self.store.log_end(s, log).await
    }
    async fn append_log(
        &self,
        _s: &SessionAddr,
        _log: &Id128,
        _bytes: &[u8],
        _expected_end: u64,
        _at: Version,
        _barrier: bool,
    ) -> Result<u64, BackendError> {
        Err(read_only())
    }
    async fn truncate_log(
        &self,
        _s: &SessionAddr,
        _log: &Id128,
        _to: u64,
        _expected_end: u64,
        _at: Version,
    ) -> Result<(), BackendError> {
        Err(read_only())
    }
    async fn delete_log(
        &self,
        _s: &SessionAddr,
        _log: &Id128,
        _at: Version,
    ) -> Result<(), BackendError> {
        Err(read_only())
    }
    async fn put_object(
        &self,
        _s: &SessionAddr,
        _name: &str,
        _bytes: &[u8],
        _at: Version,
    ) -> Result<(), BackendError> {
        Err(read_only())
    }
    async fn sync_objects(
        &self,
        _s: &SessionAddr,
        _change: &Id128,
        _at: Version,
    ) -> Result<(), BackendError> {
        Err(read_only())
    }
    async fn get_object(
        &self,
        s: &SessionAddr,
        name: &str,
    ) -> Result<Option<Vec<u8>>, BackendError> {
        let bytes = self.store.get_object(s, name).await?;
        if let Some(bytes) = &bytes {
            self.capture(format!("objects/{}/{name}", s.0), bytes);
        }
        Ok(bytes)
    }
    async fn delete_object(
        &self,
        _s: &SessionAddr,
        _name: &str,
        _at: Version,
    ) -> Result<(), BackendError> {
        Err(read_only())
    }
    async fn delete_change(
        &self,
        _s: &SessionAddr,
        _change: &Id128,
        _at: Version,
    ) -> Result<(), BackendError> {
        Err(read_only())
    }
    async fn delete_session(&self, _s: &SessionAddr, _at: Version) -> Result<(), BackendError> {
        Err(read_only())
    }
    async fn put_setup(&self, _name: &str, _bytes: &[u8]) -> Result<(), BackendError> {
        Err(read_only())
    }
    async fn get_setup(&self, name: &str) -> Result<Option<Vec<u8>>, BackendError> {
        let bytes = self.store.get_setup(name).await?;
        if let Some(bytes) = &bytes {
            self.capture(setup_path(name), bytes);
        }
        Ok(bytes)
    }
    async fn list_setup(&self) -> Result<Vec<String>, BackendError> {
        self.store.list_setup().await
    }
}

fn setup_path(name: &str) -> String {
    match name.strip_prefix(crate::setup::PLAIN_PREFIX) {
        Some(hex) => format!("setup-plain/{hex}"),
        None => format!("setup/{name}"),
    }
}

/// A file a record, or the operational state, names.
enum Named {
    /// A medium's bytes, stored as `object` says, whose SHA-256 is `sha256`.
    Medium {
        sha256: String,
        object: MediaObject,
    },
    Setup(PartRef),
    /// An import's receipt, and its id map if `map` is set.
    Import {
        ids: ImportedIds,
        map: bool,
    },
    /// An enrollment's decisions.
    Enrollment(crate::record::EnrollmentOverlayRef),
    /// The saved media index a checkpoint names.
    MediaIndex(String),
}

/// Every file the session needs because it has `record`, each written before the record was
/// appended. What only a queued send names isn't among them.
fn named_by(record: &Record) -> Vec<Named> {
    let mut named: Vec<Named> = media::record_objects(record)
        .into_iter()
        .map(|(sha256, object)| Named::Medium { sha256, object })
        .collect();
    if let SetupParts::Kept(parts) = record.setup_parts() {
        named.extend(parts.iter().cloned().map(Named::Setup));
    }
    match record {
        Record::RunStart(start) => named.extend(
            start
                .imported_ids
                .clone()
                .map(|ids| Named::Import { ids, map: true }),
        ),
        Record::CompactionEnrolled(enrolled) => {
            named.push(Named::Enrollment(enrolled.overlay.clone()))
        }
        Record::HarnessHeldResult(saved) => named.extend(named_by_saved_result(saved)),
        _ => {}
    }
    named
}

/// [`named_by`] for a sealed record. An archive's seal lets go of the id maps later imports
/// replaced, so a sealed import of one doesn't need its map: the state names the current one.
fn named_by_sealed(record: &Record, archive: bool) -> Vec<Named> {
    let mut named = named_by(record);
    for file in &mut named {
        if let Named::Import { map, .. } = file {
            *map = !archive;
        }
    }
    named
}

// Restoring or moving the session requires these bytes even before a tool reply makes them
// readable by digest.
fn named_by_saved_result(
    saved: &crate::record::HarnessHeldResult,
) -> impl Iterator<Item = Named> + '_ {
    media::result_objects(&saved.result, &saved.media)
        .map(|(sha256, object)| Named::Medium { sha256, object })
}

/// The files named by the operational state, including answers still waiting to be placed.
fn named_by_state(operations: &Operations) -> Vec<Named> {
    let mut named: Vec<Named> = operations
        .imported_ids
        .clone()
        .map(|ids| Named::Import { ids, map: true })
        .into_iter()
        .collect();
    named.extend(
        operations
            .enrolled
            .as_ref()
            .map(|enrolled| Named::Enrollment(enrolled.overlay.clone())),
    );
    if let Some(opened) = &operations.owner.opened_plan {
        named.extend(opened.parts.iter().cloned().map(Named::Setup));
    }
    if let Some(run) = &operations.run {
        named.extend(run.replaced_setup().iter().cloned().map(Named::Setup));
    }
    named.extend(
        super::store_features::saved_held_results(operations).flat_map(named_by_saved_result),
    );
    named
}

/// The files a log's checkpoint names: what its operational state names, and its saved media
/// index. The media index is derived, but a version naming one is complete only with it, as with
/// an import's id map.
fn named_by_checkpoint(checkpoint: &Checkpoint) -> Vec<Named> {
    let mut named = named_by_state(&checkpoint.operational);
    named.extend(
        checkpoint
            .conversation
            .copied_model_boundaries
            .iter()
            .filter_map(|boundary| boundary.render_config.clone().map(Named::Setup)),
    );
    named.extend(
        checkpoint
            .media
            .as_ref()
            .and_then(|media| media.object.clone())
            .map(Named::MediaIndex),
    );
    named
}

/// Checks the files records name, for one session.
struct Objects<'a, B: SessionBackend> {
    store: &'a B,
    addr: &'a SessionAddr,
    key: &'a DataKey,
    setup: SetupReader<'a, B>,
    setup_from: Option<&'a BTreeMap<String, Vec<u8>>>,
    mode: RestoreMode,
}

fn setup_lacking(
    part: &PartRef,
    error: LookupError,
    mode: RestoreMode,
) -> Result<Option<String>, Stop> {
    match error {
        LookupError::Store(
            SetupError::Missing(_) | SetupError::Corrupt(_) | SetupError::CorruptStored(_),
        ) => {
            // A replacement may repair other missing objects, but must never choose a shorter
            // history because the backup did not supply the setup it needs.
            if mode == RestoreMode::Replacement {
                return Err(BackendError::Corrupt("a required setup part is unavailable").into());
            }
            Ok(Some(format!("setup part {}", hex(&part.digest.0))))
        }
        LookupError::Store(SetupError::Backend(error)) => Err(error.into()),
        LookupError::KeyUnavailable => Err(Stop::Error(RestoreError::KeyUnavailable)),
    }
}

impl<B: SessionBackend> Objects<'_, B> {
    /// What the first file `named` lists that the backup lacks is, if any.
    async fn first_lacking(&self, named: Vec<Named>) -> Result<Option<String>, Stop> {
        for file in named {
            if let Some(what) = self.lacking(&file).await? {
                return Ok(Some(what));
            }
        }
        Ok(None)
    }

    /// What `file` is, when the backup lacks it.
    async fn lacking(&self, file: &Named) -> Result<Option<String>, Stop> {
        match file {
            Named::Medium { sha256, object } => {
                let name = media::object_name(
                    self.key,
                    &object.log,
                    &object.generation,
                    object.seq,
                    sha256,
                );
                let whole = self
                    .sealed_object(&name)
                    .await?
                    .is_some_and(|bytes| hex(&Sha256::digest(bytes)) == *sha256);
                Ok((!whole).then(|| format!("medium {name}")))
            }
            Named::Setup(part) => {
                let result = match self.setup_from {
                    Some(files) => {
                        let pinned = |name: &str| files.contains_key(&setup_path(name));
                        self.setup.get_preferring(part, Some(&pinned)).await
                    }
                    None => self.setup.get(part).await,
                };
                match result {
                    Ok(_) => Ok(None),
                    Err(error) => setup_lacking(part, error, self.mode),
                }
            }
            Named::Import { ids, map } => {
                if *map {
                    let name = super::import::id_map_name(ids);
                    let whole = self
                        .sealed_object(&name)
                        .await?
                        .is_some_and(|bytes| ImportedIdMap::decode(&bytes).is_ok());
                    if !whole {
                        return Ok(Some(format!("import id map {name}")));
                    }
                }
                let receipt = super::import::receipt_name(ids);
                let Some(decoded) = self
                    .sealed_object(&receipt)
                    .await?
                    .and_then(|bytes| ImportReceipt::decode(&bytes).ok())
                else {
                    return Ok(Some(format!("import receipt {receipt}")));
                };
                if let Some(list) = decoded.sealed_move {
                    use super::import::{move_list_name, MOVE_LIST_CHUNK_BYTES};
                    let mut remaining = list.bytes;
                    let mut hash = Sha256::new();
                    for index in 0..remaining.div_ceil(MOVE_LIST_CHUNK_BYTES as u64) {
                        let name = move_list_name(ids, index);
                        let expected = remaining.min(MOVE_LIST_CHUNK_BYTES as u64);
                        let Some(bytes) = self
                            .sealed_object(&name)
                            .await?
                            .filter(|bytes| bytes.len() as u64 == expected)
                        else {
                            return Ok(Some(format!("sealed move list chunk {name}")));
                        };
                        hash.update(bytes);
                        remaining -= expected;
                    }
                    if list.bytes == 0 || hex(&hash.finalize()) != list.sha256 {
                        return Ok(Some(format!(
                            "sealed move list of import receipt {receipt}"
                        )));
                    }
                }
                Ok(None)
            }
            Named::Enrollment(overlay) => {
                let name = super::enrollment::enrollment_name(overlay);
                let whole = self
                    .sealed_object(&name)
                    .await?
                    .is_some_and(|bytes| EnrolledEntries::decode(&bytes).is_ok());
                Ok((!whole).then(|| format!("enrollment overlay {name}")))
            }
            Named::MediaIndex(name) => {
                let whole = self
                    .sealed_object(name)
                    .await?
                    .is_some_and(|bytes| super::media_index::is_whole(&bytes));
                Ok((!whole).then(|| format!("media index {name}")))
            }
        }
    }

    /// The bytes of the session object `name`, sealed under the session key with its name, or
    /// `None` when it is absent or doesn't open.
    async fn sealed_object(&self, name: &str) -> Result<Option<Vec<u8>>, Stop> {
        let Some(sealed) = self.store.get_object(self.addr, name).await? else {
            return Ok(None);
        };
        Ok(self.key.frame_key().open_unit(name.as_bytes(), &sealed))
    }
}

/// A head version whose change files are all there, as its check read it.
struct Complete {
    head: Head,
    key: DataKey,
    /// Formats that the kept records need and the head doesn't name.
    missing_formats: BTreeSet<&'static str>,
    /// Its open log, as read: `None` for a head still creating its session, which names no log
    /// that must exist.
    log: Option<OpenLogRead>,
}

struct OpenLogRead {
    id: Id128,
    end: u64,
    read: ReadLog,
    /// The first record naming a file the backup lacks: its index in `read.records`, and that
    /// file.
    lacking: Option<(usize, String)>,
}

impl Complete {
    fn lacking(&self) -> Option<&str> {
        self.log
            .as_ref()
            .and_then(|log| log.lacking.as_ref())
            .map(|(_, what)| what.as_str())
    }

    /// The formats that the state root must list before this version is the chat's head. A
    /// replacement protects the formats of all its chats together when it exchanges the stores, so
    /// there only those of the spending records are checked for each chat.
    fn required_formats(&self, mode: RestoreMode) -> Vec<&str> {
        self.head
            .features
            .iter()
            .map(String::as_str)
            .chain(self.missing_formats.iter().copied())
            .filter(|name| mode == RestoreMode::Ordinary || RECORDED_FORMATS.contains(name))
            .collect()
    }

    fn name_missing_formats(&mut self) {
        let missing = self.missing_formats.iter().copied().map(str::to_owned);
        self.head.features.extend(missing);
        self.head.features.sort_unstable();
    }

    fn needs_format_repair(
        &self,
        store: &LocalBackend,
        mode: RestoreMode,
    ) -> Result<bool, BackendError> {
        Ok(
            !self.missing_formats.is_empty()
                || !store.floor_covers(&self.required_formats(mode))?,
        )
    }
}

/// The formats that a backup can lack in a head although the log beside it has their records: it
/// may have copied the head first.
pub const RECORDED_FORMATS: [&str; 6] = [
    KEY_SEARCH_FEATURE,
    MODEL_CHANGE_FEATURE,
    ROUTING_ADMISSION_FEATURE,
    SPEND_RESUME_FEATURE,
    SPENDING_UNSETTLED_FEATURE,
    STEP_SPEND_QUESTION_FEATURE,
];

fn recorded_format(record: &Record) -> Option<&'static str> {
    if record_has_routing_admission(record) {
        Some(ROUTING_ADMISSION_FEATURE)
    } else if record_has_step_spend_question(record) {
        Some(STEP_SPEND_QUESTION_FEATURE)
    } else if matches!(record, Record::Resumed(resume) if resume.terminal_batch.is_some()) {
        Some(SPEND_RESUME_FEATURE)
    } else if matches!(record, Record::ModelChange(_)) {
        Some(MODEL_CHANGE_FEATURE)
    } else if record_has_key_search(record) {
        Some(KEY_SEARCH_FEATURE)
    } else {
        None
    }
}

/// Checks head version `version`, stored as `bytes`, the way restore needs: everything its
/// changes wrote must be there and pass its checks, or the version isn't complete; and the
/// first record of its open log naming a file the backup lacks is found. `current` says it is
/// the session's head, not a kept older version.
async fn check_version<B: SessionBackend>(
    store: &B,
    addr: &SessionAddr,
    deployment: &DeploymentKey,
    bytes: &[u8],
    position: (Version, bool),
    capture: Option<Capture<'_>>,
    mode: RestoreMode,
) -> Result<Complete, Stop> {
    let (version, current) = position;
    let (head, key) = match head::open(bytes, deployment) {
        Ok(opened) => opened,
        Err(HeadError::NotLoaded | HeadError::NoKey) => {
            return Err(Stop::Error(RestoreError::KeyUnavailable));
        }
        Err(error) => return Err(refused(format!("its head doesn't open: {error:?}"))),
    };
    if head
        .features
        .iter()
        .any(|name| !KNOWN_FEATURES.contains(&name.as_str()))
    {
        if !current {
            return Err(Stop::Error(RestoreError::UnsupportedFormat));
        }
        return Err(refused("the backup needs an unsupported session format"));
    }
    match head.residence {
        Residence::Local(()) => {}
        // A head still creating its session names a log its load creates, so nothing it names
        // must exist. An older one is never chosen: it would restart the session empty.
        Residence::Creating(_) if current => {
            return Ok(Complete {
                head,
                key,
                missing_formats: BTreeSet::new(),
                log: None,
            })
        }
        Residence::Creating(_) => {
            return Err(refused(
                "it is the session's creation, before its first record",
            ))
        }
        Residence::Recovering(_) => return Err(refused("a recovery is in progress")),
        Residence::Moving(_) => return Err(refused("a move is in progress")),
        Residence::Moved(_) => return Err(refused("the session moved to another computer")),
        Residence::Archived(archived) => {
            return Err(refused(format!(
                "this Fonso is archived in {}",
                archived.archive
            )))
        }
    }
    let Some(open) = head.open_log.clone() else {
        return Err(refused("its head names no open log"));
    };
    // First what a load checks: the open log reads, ends in at most a torn tail, and its records
    // replay onto its checkpoint's state.
    let pinned = Pinned {
        store,
        head: bytes,
        version,
        capture,
    };
    match Session::view(&pinned, addr.clone(), &head.triple, deployment).await {
        Ok(_) => {}
        Err(SessionError::Backend(BackendError::NoSuchLog)) => {
            return Err(lacks(format!("log {}", hex(&open.change.0))))
        }
        Err(SessionError::Backend(BackendError::Io(error))) => {
            return Err(BackendError::Io(error).into())
        }
        Err(error) => return Err(refused(format!("it doesn't load: {error:?}"))),
    }
    let store = &pinned;
    let end = store.log_end(addr, &open.change).await?;
    let log_bytes = store.read_log(addr, &open.change, 0..end).await?;
    let frame_key = key.frame_key();
    let bind = log_bind(&head.session_id, &open.change);
    let read = match damage::analyse(
        &log_bytes,
        &frame_key,
        &bind,
        open.synced_len,
        chain_base,
        None,
    ) {
        Ok(Verdict::Opens(read)) => read,
        _ => return Err(refused("its open log changed while it was checked")),
    };
    let checkpoint = Checkpoint::decode(&read.checkpoint)
        .map_err(|error| refused(format!("its checkpoint doesn't decode: {error:?}")))?;
    let prepaid_refusal_unfenced = !head.names(PREPAID_REFUSAL_FEATURE);
    let unfenced_prepaid_refusal = || {
        refused("the pinned head lacks format protection for a spending refusal mode or billing evidence")
    };
    if prepaid_refusal_unfenced && state_needs_prepaid_refusal(&checkpoint.operational) {
        return Err(unfenced_prepaid_refusal());
    }
    let objects = Objects {
        store,
        addr,
        key: &key,
        setup: SetupReader::new(store, deployment, head.cipher()),
        setup_from: capture.and_then(|capture| capture.setup_from),
        mode,
    };
    // What the checkpoint's state names was written before the change that wrote the
    // checkpoint.
    if let Some(what) = objects
        .first_lacking(named_by_checkpoint(&checkpoint))
        .await?
    {
        return Err(lacks(what));
    }
    // The sealed history: every directory page, every segment, and what their kept records
    // name.
    let pages = Pages {
        backend: store,
        addr,
        session: head.session_id,
        key: &frame_key,
        fanout: FANOUT,
    };
    // The backup may have copied the head before the log. Recover format names only
    // from records the selected head keeps, never from a batch about to be discarded.
    let mut missing_formats = BTreeSet::new();
    let mut check_format = |format: Option<&'static str>| {
        missing_formats.extend(format.filter(|name| !head.names(name)));
    };
    check_format(
        state_has_step_spend_question(&checkpoint.operational)
            .then_some(STEP_SPEND_QUESTION_FEATURE),
    );
    check_format(
        (state_has_model_change(&checkpoint.operational)
            || !checkpoint.conversation.copied_model_boundaries.is_empty())
        .then_some(MODEL_CHANGE_FEATURE),
    );
    check_format(state_has_key_search(&checkpoint.operational).then_some(KEY_SEARCH_FEATURE));
    check_format(
        state_has_spending_unsettled(&checkpoint.operational).then_some(SPENDING_UNSETTLED_FEATURE),
    );
    for root in [&head.transcript_dir, &head.ledger_dir] {
        let entries = pages
            .entries_from(root.as_ref(), 0)
            .await
            .map_err(directory_finding)?;
        for entry in entries {
            let segment = format!("sealed segment {}", entry.object);
            let bytes = store
                .get_object(addr, &entry.object)
                .await?
                .ok_or_else(|| lacks(segment.clone()))?;
            let opened = Segment::open(&bytes, &frame_key, entry.object.as_bytes())
                .map_err(|_| lacks(segment.clone()))?;
            for position in 0..opened.index.blocks.len() {
                let records = opened.block(position).map_err(|_| lacks(segment.clone()))?;
                for (_, record) in records.iter().filter(|(seq, _)| entry.keeps(*seq)) {
                    if prepaid_refusal_unfenced && record_needs_prepaid_refusal(record) {
                        return Err(unfenced_prepaid_refusal());
                    }
                    check_format(recorded_format(record));
                    check_format(
                        record_is_spending_unsettled(record).then_some(SPENDING_UNSETTLED_FEATURE),
                    );
                    let named = named_by_sealed(record, head.start.is_some());
                    if let Some(what) = objects.first_lacking(named).await? {
                        return Err(lacks(what));
                    }
                }
            }
        }
    }
    // The id index: its root, every run's ref pages, and their data pages.
    if let Some(root) = &head.id_index {
        let index = IndexPages {
            backend: store,
            addr,
            session: head.session_id,
            key: &frame_key,
        };
        let root: IndexRoot = index.read(root).await.map_err(index_finding)?;
        for level in &root.levels {
            let refs = level
                .runs
                .iter()
                .flat_map(|run| &run.refs)
                .chain(level.merge.iter().flat_map(|merge| &merge.done));
            for info in refs {
                let page: RefPage = index.read(&info.object).await.map_err(index_finding)?;
                for data in &page.pages {
                    let _: DataPage = index.read(&data.object).await.map_err(index_finding)?;
                }
            }
        }
    }
    // Then the open log's own records, in order: the first one naming a file the backup lacks
    // is where its log is cut.
    let mut lacking = None;
    for (index, (_, record)) in read.records.iter().enumerate() {
        if let Some(what) = objects.first_lacking(named_by(record)).await? {
            lacking = Some((index, what));
            break;
        }
    }
    let keep_through = lacking.as_ref().map_or(read.records.len(), |(index, _)| {
        read.batches
            .iter()
            .find(|batch| batch.contains(index))
            .expect("every record read is in a complete batch")
            .start
    });
    for (_, record) in &read.records[..keep_through] {
        if prepaid_refusal_unfenced && record_needs_prepaid_refusal(record) {
            return Err(unfenced_prepaid_refusal());
        }
        check_format(recorded_format(record));
        check_format(record_is_spending_unsettled(record).then_some(SPENDING_UNSETTLED_FEATURE));
    }
    Ok(Complete {
        head,
        key,
        missing_formats,
        log: Some(OpenLogRead {
            id: open.change,
            end,
            read,
            lacking,
        }),
    })
}

fn directory_finding(error: DirectoryError) -> Stop {
    match error {
        DirectoryError::Missing(name) | DirectoryError::Corrupt(name) => {
            lacks(format!("directory page {name}"))
        }
        DirectoryError::Backend(error) => error.into(),
        DirectoryError::OutOfOrder => refused("a directory's entries are out of order"),
    }
}

fn index_finding(error: IndexError) -> Stop {
    match error {
        IndexError::Missing(name) | IndexError::Corrupt(name) => {
            lacks(format!("id index page {name}"))
        }
        IndexError::Backend(error) => error.into(),
    }
}

/// What the session at `addr` lacks or refuses, judged as restore judges it, writing nothing:
/// `None` when its head and everything it names are complete, so restore would keep it.
pub async fn check(
    store: &LocalBackend,
    addr: &SessionAddr,
    deployment: &DeploymentKey,
) -> Result<Option<Finding>, RestoreError> {
    check_local(store, addr, deployment, false, RestoreMode::Ordinary).await
}

/// Staging is private. Activation records required reader features in the destination state root.
pub(super) async fn check_staged(
    store: &LocalBackend,
    addr: &SessionAddr,
    deployment: &DeploymentKey,
) -> Result<Option<Finding>, RestoreError> {
    check_local(store, addr, deployment, true, RestoreMode::Ordinary).await
}

async fn check_local(
    store: &LocalBackend,
    addr: &SessionAddr,
    deployment: &DeploymentKey,
    staged: bool,
    mode: RestoreMode,
) -> Result<Option<Finding>, RestoreError> {
    if store.restore_key_absent(addr).map_err(BackendError::from)? {
        return Err(RestoreError::KeyUnavailable);
    }
    let Some((bytes, version)) = store.read_stored_head(addr)? else {
        return Ok(Some(Finding::Refused("the session has no head".into())));
    };
    match check_version(store, addr, deployment, &bytes, (version, true), None, mode).await {
        Ok(complete) => {
            if staged && !complete.missing_formats.is_empty() {
                return Ok(Some(unfenced_export()));
            }
            if let Some(what) = complete.lacking() {
                return Ok(Some(Finding::Lacks(what.into())));
            }
            if !staged && complete.needs_format_repair(store, mode)? {
                return Ok(Some(Finding::Lacks(
                    "format protection for the restored chat".into(),
                )));
            }
            Ok(None)
        }
        Err(Stop::Found(finding)) => Ok(Some(finding)),
        Err(Stop::Error(error)) => Err(error),
    }
}

fn unfenced_export() -> Finding {
    Finding::Refused("the pinned head lacks format protection for a spending record".into())
}

/// Captures stored bytes while the restore checker walks a pinned head's complete graph.
/// Using the same walk keeps media, setup and auxiliary objects in sync with restore's checks.
pub(super) async fn reachable<B: SessionBackend>(
    store: &B,
    addr: &SessionAddr,
    deployment: &DeploymentKey,
    bytes: &[u8],
    version: Version,
    setup_from: Option<&BTreeMap<String, Vec<u8>>>,
) -> Result<(BTreeMap<String, Vec<u8>>, Option<Finding>), RestoreError> {
    let files = Mutex::new(BTreeMap::new());
    let finding = match check_version(
        store,
        addr,
        deployment,
        bytes,
        (version, false),
        Some(Capture {
            files: &files,
            setup_from,
        }),
        RestoreMode::Ordinary,
    )
    .await
    {
        Ok(complete) if !complete.missing_formats.is_empty() => Some(unfenced_export()),
        Ok(complete) => complete.lacking().map(|what| Finding::Lacks(what.into())),
        Err(Stop::Found(finding)) => Some(finding),
        Err(Stop::Error(error)) => return Err(error),
    };
    Ok((files.into_inner().unwrap(), finding))
}

/// Restores the session at `addr` from the files its store holds after a backup came back (see
/// the module's description). The caller holds the session, so nothing else reads or writes it
/// meanwhile. `now_ms` names the file the bytes of a cut are kept in.
pub async fn restore(
    store: &LocalBackend,
    addr: &SessionAddr,
    deployment: &DeploymentKey,
    now_ms: u64,
) -> Result<Restored, RestoreError> {
    restore_with(store, addr, deployment, now_ms, true, RestoreMode::Ordinary)
        .await
        .map(|(restored, _)| restored)
}

/// Internal evidence for checking a repaired private copy, not for a public restore report.
pub struct ReplacementEvidence {
    /// The authenticated head of the selected version before repair, including its wrapped keys.
    pub head: Head,
    /// The selected open log's file length before repair, including any torn tail.
    pub open_log_len: u64,
}

/// Repairs a detached replacement copy, considering only the current head and older versions.
/// The caller must exclusively own the copy, check that its current head is local, and supply
/// the complete deployment key grant set. Evidence is returned only for [`Restored::Repaired`].
pub async fn restore_for_replacement(
    store: &LocalBackend,
    addr: &SessionAddr,
    deployment: &DeploymentKey,
    now_ms: u64,
) -> Result<(Restored, Option<ReplacementEvidence>), RestoreError> {
    restore_with(
        store,
        addr,
        deployment,
        now_ms,
        true,
        RestoreMode::Replacement,
    )
    .await
}

mod trial;
pub use trial::{trial_for_replacement, MoveTrialEvidence, ReplacementTrial};

fn replacement_publishes(current: Version, max_version: Version, changes_head: bool) -> bool {
    changes_head || max_version > current
}

/// Authenticated frame headers show which sequences a discarded log used, even if a record
/// cannot be decoded or a file it names is missing.
fn highest_frame_seq(mut bytes: &[u8], head: &Head, key: &DataKey, log: &Id128) -> u64 {
    let bind = log_bind(&head.session_id, log);
    let key = key.frame_key();
    let mut highest = 0;
    while !bytes.is_empty() {
        match frame::open(bytes, |id| (id == key.id()).then_some(&key), &bind) {
            Ok(FrameRead::Frame { header, len, .. }) => {
                highest = highest.max(header.seq);
                bytes = &bytes[len..];
            }
            // Damage to an earlier frame doesn't make a later authenticated sequence reusable.
            _ => bytes = &bytes[1..],
        }
    }
    highest
}

/// The backup may hold a later head or a log newer than its head's recorded next sequence.
/// Bound the repaired writer by both, before cutting away any of that evidence.
async fn repair_floors(
    store: &LocalBackend,
    addr: &SessionAddr,
    deployment: &DeploymentKey,
    current: (Version, &[u8]),
    kept: &[Version],
    chosen: &Complete,
) -> Result<(u64, u64, bool), RestoreError> {
    let mut next_seq = chosen.head.next_seq;
    let mut history_version = chosen.head.history_version;
    let mut could_lose_binding = chosen.head.names(BILLING_BINDING_FEATURE);
    let mut seen_logs = BTreeSet::new();
    if let Some(seq) = chosen.log.as_ref().and_then(|log| log.read.last_seq) {
        next_seq = next_seq.max(seq.saturating_add(1));
    }
    for version in
        std::iter::once(current.0).chain(kept.iter().copied().filter(|v| *v != current.0))
    {
        let stored;
        let bytes = if version == current.0 {
            current.1
        } else {
            stored = match store.read_head_version(addr, version) {
                Ok(Some(bytes)) => bytes,
                Ok(None) | Err(BackendError::Corrupt(_)) => continue,
                Err(error) => return Err(error.into()),
            };
            &stored
        };
        let Ok((head, key)) = head::open(bytes, deployment) else {
            continue;
        };
        if head.triple != chosen.head.triple {
            continue;
        }
        // After-message reads only pass the history version, even across incarnations.
        history_version = history_version.max(head.history_version);
        if head.session_id != chosen.head.session_id {
            continue;
        }
        could_lose_binding |= head.names(BILLING_BINDING_FEATURE);
        next_seq = next_seq.max(head.next_seq);
        let Some(open) = &head.open_log else {
            continue;
        };
        if !seen_logs.insert(open.change) {
            continue;
        }
        // A log absent from the backup can only be bounded by its head's saved sequence floor.
        let end = match store.log_end(addr, &open.change).await {
            Ok(end) => end,
            Err(BackendError::NoSuchLog) => continue,
            Err(error) => return Err(error.into()),
        };
        // The chosen log's complete batches have already been checked; only scan its torn tail.
        let start = chosen
            .log
            .as_ref()
            .filter(|log| log.id == open.change)
            .map_or(0, |log| log.read.complete_through);
        if start == end {
            continue;
        }
        let bytes = store.read_log(addr, &open.change, start..end).await?;
        let seq = highest_frame_seq(&bytes, &head, &key, &open.change);
        next_seq = next_seq.max(seq.saturating_add(1));
    }
    if next_seq == u64::MAX {
        return Err(BackendError::Corrupt("the restore sequence floor is exhausted").into());
    }
    let history_version = history_version.checked_add(1).ok_or(BackendError::Corrupt(
        "the restore history version is exhausted",
    ))?;
    Ok((next_seq, history_version, could_lose_binding))
}

/// Makes the state root list `formats`. Updating the format floor can use a cached result from
/// before the restore, so both of its files are read back before the protection counts.
fn protect_formats(store: &LocalBackend, formats: &[&str]) -> Result<(), BackendError> {
    store.require_features(formats)?;
    if !store.floor_covers(formats)? {
        return Err(BackendError::Corrupt(
            "the restored chat's format protection was not installed",
        ));
    }
    Ok(())
}

/// [`restore`], cutting a version's open log only with `cut_logs`. Without it a version whose
/// open log names a file the backup lacks isn't complete: how restore would judge a backup if it
/// could only choose a version, which the tests compare against.
async fn restore_with(
    store: &LocalBackend,
    addr: &SessionAddr,
    deployment: &DeploymentKey,
    now_ms: u64,
    cut_logs: bool,
    mode: RestoreMode,
) -> Result<(Restored, Option<ReplacementEvidence>), RestoreError> {
    let replacement = mode == RestoreMode::Replacement;
    if store.restore_key_absent(addr).map_err(BackendError::from)? {
        return Err(RestoreError::KeyUnavailable);
    }
    let Some((current_bytes, current)) = store.read_stored_head(addr)? else {
        return Ok((
            Restored::Refused {
                reason: "the session has no head".into(),
            },
            None,
        ));
    };
    let lacking_in = |complete: &Complete| complete.lacking().unwrap_or_default().to_owned();
    let mut lacking = Vec::new();
    let mut chosen = None;
    let mut kept = None;
    match check_version(
        store,
        addr,
        deployment,
        &current_bytes,
        (current, true),
        None,
        mode,
    )
    .await
    {
        Ok(complete) if complete.lacking().is_none() => {
            let needs_fence = complete.needs_format_repair(store, mode)?;
            if replacement {
                // A backup can hold a version file newer than its published head. Look only at
                // the numbers here: a healthy current head does not need any kept head's data.
                kept = Some(store.head_versions(addr)?);
            }
            let newer = kept.as_ref().and_then(|versions| versions.last());
            if !needs_fence && newer.is_none_or(|&version| version <= current) {
                return Ok((Restored::Kept { version: current }, None));
            }
            chosen = Some((current, current_bytes.clone(), complete));
        }
        Ok(complete) if cut_logs => chosen = Some((current, current_bytes.clone(), complete)),
        Ok(complete) => lacking.push((current, lacking_in(&complete))),
        Err(Stop::Found(Finding::Lacks(what))) => lacking.push((current, what)),
        // Only a session that lacks a file is restore's to repair.
        Err(Stop::Found(Finding::Refused(reason))) => {
            return Ok((Restored::Refused { reason }, None))
        }
        Err(Stop::Error(error)) => return Err(error),
    }
    let kept = match kept {
        Some(kept) => kept,
        None => store.head_versions(addr)?,
    };
    if chosen.is_none() {
        for version in kept
            .iter()
            .rev()
            .copied()
            .filter(|&v| v < current || (!replacement && v > current))
        {
            let bytes = match store.read_head_version(addr, version) {
                Ok(Some(bytes)) => bytes,
                Ok(None) => continue,
                Err(BackendError::Corrupt(what)) => {
                    lacking.push((version, what.into()));
                    continue;
                }
                Err(error) => return Err(error.into()),
            };
            match check_version(
                store,
                addr,
                deployment,
                &bytes,
                (version, false),
                None,
                mode,
            )
            .await
            {
                Ok(complete) if cut_logs || complete.lacking().is_none() => {
                    chosen = Some((version, bytes, complete));
                    break;
                }
                Ok(complete) => lacking.push((version, lacking_in(&complete))),
                Err(Stop::Found(Finding::Lacks(what) | Finding::Refused(what))) => {
                    lacking.push((version, what))
                }
                Err(Stop::Error(error)) => return Err(error),
            }
        }
    }
    let Some(chosen) = chosen else {
        return Ok((Restored::Unrecoverable { lacking }, None));
    };
    let (version, bytes, mut complete) = chosen;
    let reseal = !complete.missing_formats.is_empty();
    let prefix = match &complete.log {
        Some(OpenLogRead {
            id,
            read,
            lacking: Some((index, what)),
            ..
        }) => {
            let batch = read
                .batches
                .iter()
                .position(|batch| batch.contains(index))
                .expect("every record read is in a complete batch");
            let at = read.batch_starts[batch];
            // The prefix must load as the chosen version, before anything is written.
            let pinned = Pinned {
                store,
                head: &bytes,
                version,
                capture: None,
            };
            let position = Position {
                version,
                log: *id,
                len: at,
            };
            if let Err(error) = Session::view_at(
                &pinned,
                addr.clone(),
                &complete.head.triple,
                deployment,
                &position,
            )
            .await
            {
                return Ok((
                    Restored::Refused {
                        reason: format!(
                            "its open log cut back to {at} bytes doesn't load: {error:?}"
                        ),
                    },
                    None,
                ));
            }
            Some((
                *id,
                read.records[*index].0,
                what.clone(),
                read.records[read.batches[batch].start].0,
                at,
                store.log_end(addr, id).await?,
            ))
        }
        _ => None,
    };
    let replaces_history = version != current || prefix.is_some();
    let max_version = kept.last().copied().unwrap_or(current).max(current);
    let changes_head = replaces_history || reseal;
    let publish = if replacement {
        replacement_publishes(current, max_version, changes_head)
    } else {
        changes_head
    };
    let replacement_version = if replacement && publish {
        Some(max_version.checked_add(1).ok_or(BackendError::Corrupt(
            "the restore head version is exhausted",
        ))?)
    } else {
        None
    };
    let evidence = if replacement {
        Some(ReplacementEvidence {
            head: complete.head.clone(),
            open_log_len: complete
                .log
                .as_ref()
                .ok_or(BackendError::Corrupt(
                    "the selected replacement head has no open log",
                ))?
                .end,
        })
    } else {
        None
    };
    if replaces_history {
        let (next_seq, history_version, could_lose_binding) = repair_floors(
            store,
            addr,
            deployment,
            (current, &current_bytes),
            &kept,
            &complete,
        )
        .await?;
        complete.head.next_seq = next_seq;
        complete.head.history_version = history_version;
        complete.head.incarnation = random_id();
        if could_lose_binding {
            // Even a pre-binding head can be the newest complete one. Publish
            // the restriction in the same head that makes the old prefix live.
            protect_formats(store, &[BILLING_BINDING_FEATURE])?;
            if !complete.head.names(BILLING_BINDING_FEATURE) {
                complete
                    .head
                    .features
                    .push(BILLING_BINDING_FEATURE.to_owned());
                complete.head.features.sort_unstable();
            }
            complete.head.billing_uncertain = Some(true);
        }
        complete.head.history_identity = None;
    }
    // Before the head is replaced or history is cut.
    protect_formats(store, &complete.required_formats(mode))?;
    if reseal {
        complete.name_missing_formats();
    }
    let written = if publish {
        // Commit the floor before truncating, so a failed restore cannot erase the only upper
        // bound on the sequences already issued. A retry can still inspect the uncut log.
        let next = replacement_version.unwrap_or_else(|| max_version + 1);
        let bytes = head::seal(&complete.head, &complete.key);
        store.write_head(addr, &bytes, Some(current), next).await?;
        Some(next)
    } else {
        None
    };
    let cut = if let Some((log, record, lacking, first_cut, at, was)) = prefix {
        let sidecar = store.cut_log(addr, &log, at, now_ms)?;
        Some(LogCut {
            log,
            record,
            lacking,
            first_cut,
            at,
            was,
            sidecar,
        })
    } else {
        None
    };
    // When replacement only installed a floor, the walk of the unchanged files stands.
    let finding = if !replacement || written.is_some() || cut.is_some() {
        check_local(store, addr, deployment, false, mode).await?
    } else {
        None
    };
    if let Some(finding) = finding {
        let what = match finding {
            Finding::Lacks(what) | Finding::Refused(what) => what,
        };
        return Err(RestoreError::StillLacking(what));
    }
    Ok((
        Restored::Repaired {
            from: current,
            to: version,
            written,
            cut,
        },
        evidence,
    ))
}

#[cfg(test)]
mod tests;

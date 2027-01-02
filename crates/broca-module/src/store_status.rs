//! Run and send facts of a session kept in the session store: `run.status` (for one run, and the
//! queued send a run id may still name), `run.result`, `send.status` and `session.send_status`.
//! The no-run `status` stays on the registry's own path (`route_status`), which asks the
//! session's store actor, opening it when the session needs recovering.
//!
//! Replies are built read-only from the session (see `store_reads`, which serves them from the
//! session's actor or from a kept view): the operational fold for the latest run, and each
//! run's own records, found through the id index and read from its start to its end.
//! `broca_core::reconcile_run_state` applies the rules for a step's normalized finish, the
//! structured-output result of an ended run, run usage arithmetic, and indeterminate-call
//! tracking.
//!
//! Read behavior:
//! - An active run's `step` (the in-flight model step) is served only when the session's store
//!   actor answers the read: it is a live hint the actor keeps in memory, and nothing durable
//!   holds it;
//! - `awaiting_approval` is always absent: the session store takes no approval questions;
//! - a final message's `mid` is the id the session stored when it placed the message;
//! - a final message's text is cleaned of tag notation whenever the message's entry facts say
//!   its run cleans replies, as `session.entries` serves it.
//!
//! A run that the fold shows unfinished on a session no store actor holds was cut off by a
//! crash, and the session's next open records its end (`store_actor::recovery_mode`). A read
//! serves that end only when the fold alone decides it, so a terminal state served here never
//! changes later; any other such run is refused by name, `run_end_unrecorded`, until the open
//! records it.
//!
//! Facts the session store can't serve yet are refused by name, permanently, never guessed: a
//! completed run whose final message a revert has since removed (`final_message_reverted`).
//! `run.tool_calls` isn't served here.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::{Arc, Mutex};

mod media_generation;
pub mod outgoing;
pub(crate) mod replacement;
mod source;
mod walks;
pub use media_generation::MediaReadGeneration;
pub(crate) use source::{project_record, StatusMemo, StatusSource};
pub(crate) use walks::KeptWalks;

use broca_core::{ReconciledRunState, RunIndexState};
use broca_protocol::{RunFinishReason, RunId, ToolCallId};
use broca_session_loop::parts::{read_checked, PartReadError, Parts};
use broca_session_store::backend::SessionBackend;
use broca_session_store::codec::Id128;
use broca_session_store::fold::operations::{CallState, Resolution, Run};
use broca_session_store::idindex::IdKind;
use broca_session_store::record::{CallOutcome, Placement, Record, RunStart};
use broca_session_store::session::{Position, Session, SessionError};
use cortexkit_role_llm_runner::delivery_order::PlanSender;
use serde_json::Value;

/// Why a run or send fact of a session kept in the session store wasn't served.
#[derive(Debug)]
pub enum StatusError {
    /// The session couldn't be read.
    Session(SessionError),
    /// The session's records contradict each other, or name a value no build writes.
    Damaged(String),
    /// The reply carries a fact the session store can't serve yet. Permanent: `code` names it.
    Unserved { code: &'static str, message: String },
    /// The run's end isn't recorded, and only the session's next open decides it. Transient.
    EndUnrecorded { run_id: String },
}

impl From<SessionError> for StatusError {
    fn from(error: SessionError) -> Self {
        StatusError::Session(error)
    }
}

/// Whether the same read can succeed later, for a send that is answered from an earlier one's
/// records.
impl From<StatusError> for PartReadError {
    fn from(error: StatusError) -> Self {
        match error {
            StatusError::Session(error) => PartReadError::session(&error),
            StatusError::EndUnrecorded { .. } => PartReadError::Transient(format!("{error:?}")),
            StatusError::Damaged(_) | StatusError::Unserved { .. } => {
                PartReadError::Damaged(format!("{error:?}"))
            }
        }
    }
}

impl StatusError {
    pub(crate) fn serve(
        self,
        session: &broca_session_store::head::SessionTriple,
        run_id: Option<&str>,
    ) -> crate::serve::ServeError {
        let error = self;
        use crate::serve::ServeError;
        use broca_protocol::ErrorClass;
        match error {
            StatusError::Session(error) => {
                // A status read the session's owner tries from memory first refuses
                // `NotInMemory`, and is then answered from storage: not a failure.
                if !matches!(error, SessionError::NotInMemory) {
                    tracing::warn!(
                        ?session,
                        ?run_id,
                        ?error,
                        "read the session for a status request"
                    );
                }
                let (class, message) = match error {
                    SessionError::Backend(_) => (
                        ErrorClass::Transient,
                        "broca could not read this session's history. Try again.",
                    ),
                    _ => (
                        ErrorClass::Permanent,
                        "broca could not read this session's saved history. Retrying won't help.",
                    ),
                };
                ServeError::Open(message.into(), Some(class))
            }
            StatusError::Damaged(error) => {
                tracing::warn!(
                    ?session,
                    ?run_id,
                    ?error,
                    "read the session's stored run facts"
                );
                ServeError::Open("broca could not read the saved status of this run or message. Retrying won't help.".into(), Some(ErrorClass::Permanent))
            }
            StatusError::Unserved { code, message } => {
                ServeError::Open(format!("{code}: {message}"), Some(ErrorClass::Permanent))
            }
            StatusError::EndUnrecorded { run_id } => ServeError::Open(
                format!(
                    "run_end_unrecorded: the run {run_id} was cut off before its end was \
                     recorded; the session's next open records it"
                ),
                Some(ErrorClass::Transient),
            ),
        }
    }
}

fn damaged(what: impl Into<String>) -> StatusError {
    StatusError::Damaged(what.into())
}

fn unserved(code: &'static str, message: impl Into<String>) -> StatusError {
    StatusError::Unserved {
        code,
        message: message.into(),
    }
}

/// Decodes a value a record keeps as JSON, owned by another component, into its typed form.
fn decode<T: serde::de::DeserializeOwned>(value: &Value, what: &str) -> Result<T, StatusError> {
    serde_json::from_value(value.clone()).map_err(|error| damaged(format!("{what}: {error}")))
}

fn end_reason(stored: &Value) -> Result<broca_records::record::SendEndReason, StatusError> {
    broca_records::record::SendEndReason::from_stored(stored)
        .map_err(|error| damaged(format!("why a queued send ended: {error}")))
}

/// What the store says about one run.
#[derive(Debug, Clone)]
pub struct RunFacts {
    pub wait: crate::store_awaits::RunWait,
    pub state: ReconciledRunState,
    model_started: bool,
    open_tools: bool,
    /// The routing detail of a refused queued send or typed media detail from a run end.
    admission_error_detail: Option<Box<Value>>,
    nothing_ran: bool,
    /// Why an interrupted run was interrupted, as its end recorded it.
    pub interrupt_reason: Option<String>,
    /// Whether the run's start asked for the trailing `wake` directive of its final message.
    pub wake_directive: bool,
    /// Whether the run took a plan change at one of its steps.
    pub(crate) applied_mid_run: bool,
    /// For a completed run: its final message, as `run.result` serves it, or why it can't be read.
    pub final_message: Option<Result<broca_wire::FinalMessage, FinalError>>,
}

impl RunFacts {
    /// Whether the run has ended, so its facts never change.
    fn settled(&self) -> bool {
        !matches!(
            self.state.state,
            RunIndexState::Active | RunIndexState::Paused
        )
    }
}

/// The facts of runs that have ended, kept so a polled `run.status` of a finished run doesn't
/// read its records again. A run that has ended never changes, so an entry never goes stale,
/// except through a revert, which can take a finished run's final message out of the transcript:
/// a revert moves the session's history version, which is part of the key, as is the session's
/// incarnation, which a session deleted and created again under the same id doesn't share.
/// Bounded by [`SettledRuns::CAPACITY`] runs and [`SettledRuns::MAX_BYTES`] of their walked size:
/// the oldest entry makes room for a new one.
///
/// It also keeps runs' admissions, which are settled when a run starts: `run.admission` answers
/// from a run's start record and setup parts, neither of which ever changes, under the same key
/// and at most [`SettledRuns::CAPACITY`] of them. Tool modules ask it about a run on every call,
/// and without the cache each answer read the run's start and setup parts again.
///
/// And it keeps where sends delivered into a run were placed, which their deliveries settle, under
/// the same key with the send's own run id and at most [`SettledRuns::CAPACITY`] of them. A sender
/// polls its send for as long as the session goes on, and without the cache each answer read the
/// delivering step again.
/// Why the in-memory picture index for a session was dropped.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum ForgetMediaReason {
    MoveRelease,
    MoveActivate,
    RestoreFence,
    Retention,
}

impl ForgetMediaReason {
    pub(crate) fn as_str(&self) -> &'static str {
        match self {
            Self::MoveRelease => "move_release",
            Self::MoveActivate => "move_activate",
            Self::RestoreFence => "restore_fence",
            Self::Retention => "retention",
        }
    }
}

pub struct SettledRuns {
    inner: Mutex<SettledInner>,
    admissions: Mutex<KeptAdmissions>,
    receipts: Mutex<KeptReceipts>,
    media: Mutex<KeptMedia>,
    media_generations: media_generation::MediaGenerations,
    pub(crate) media_indices: crate::store_reads::media_index::MediaIndices,
    /// Where the walks of unfinished runs' records got to (see [`KeptWalks`]).
    pub(crate) walks: KeptWalks,
    capacity: usize,
    max_bytes: usize,
}

/// Media `session.media_read` found, under the session's address, incarnation and history version
/// and the medium's digest: the medium as a record that stored it names it, and its
/// bytes once read and checked against it. A client reads a medium in chunks, and each chunk
/// used to find the medium among every record of the session and read, open and hash its whole
/// object to serve a slice of it; an object is sealed and checked whole, so no part of it can be
/// read alone. Reuse a hit only at or after the position that proved it, and only while that same
/// log and head version still hold the prefix. Oldest first in `order`.
#[derive(Default)]
struct KeptMedia {
    media: HashMap<SettledKey, (broca_session_store::session::Position, KeptMedium)>,
    order: VecDeque<SettledKey>,
    /// The bytes of every medium kept.
    bytes: usize,
}

/// A medium found by its digest, and its checked bytes when they fit [`MEDIA_MAX_BYTES`].
type KeptMedium = (
    broca_session_store::session::NamedMedium,
    Option<Arc<Vec<u8>>>,
);

/// How many media are kept: those a few clients are reading in chunks at once.
const MEDIA_KEPT: usize = 64;

/// What the kept media's bytes hold together: 64 MiB, a few large media read at once. A medium
/// larger than that alone keeps only where it is stored, and each of its chunks reads its object.
const MEDIA_MAX_BYTES: usize = 64 * 1024 * 1024;

/// Runs' `run.admission` answers, oldest first in `order`.
#[derive(Default)]
struct KeptAdmissions {
    answers: HashMap<SettledKey, Arc<broca_wire::RunAdmissionResponse>>,
    order: VecDeque<SettledKey>,
}

/// The receipts of sends delivered into a run, oldest first in `order`.
#[derive(Default)]
struct KeptReceipts {
    receipts: HashMap<SettledKey, cortexkit_role_llm_runner::send::Delivered>,
    order: VecDeque<SettledKey>,
}

#[derive(Default)]
struct SettledInner {
    facts: HashMap<SettledKey, Settled>,
    order: VecDeque<SettledKey>,
    /// The walked size of every entry kept.
    bytes: usize,
}

impl SettledInner {
    /// What the table's buckets beyond its entries (each a slot and a control byte) and the
    /// order's spare room hold.
    fn spare(&self) -> usize {
        let slot = std::mem::size_of::<(SettledKey, Settled)>();
        let buckets = match self.facts.capacity() {
            0 => 0,
            capacity => (capacity * 8 / 7).next_power_of_two(),
        };
        buckets.saturating_sub(self.facts.len()) * (slot + 1)
            + (self.order.capacity() - self.order.len()) * std::mem::size_of::<SettledKey>()
    }
}

/// One run's facts, with their walked size (see [`settled_bytes`]).
struct Settled {
    facts: RunFacts,
    status_at: Option<Position>,
    clean_imports: bool,
    bytes: usize,
}

/// What one kept entry holds, walked (see `broca_session_store::held`): its key and its slot in
/// the order, the heap its facts own, and its final message, its state's detail and its wait as
/// the serde walk sizes them. A run that ended in error keeps its error text in its state, and a
/// paused or waiting one its wait, so those count as a final message does.
fn settled_bytes(key: &SettledKey, facts: &RunFacts) -> usize {
    use broca_session_store::held::{serde_heap_bytes, HeldBytes};
    let (address, _, _, run_id) = key;
    let key_heap = address.heap_bytes() + run_id.heap_bytes();
    let message = match &facts.final_message {
        Some(Ok(message)) => broca_session_store::held::serde_heap_bytes(message),
        Some(Err(FinalError::Damaged(why))) => why.heap_bytes(),
        _ => 0,
    };
    std::mem::size_of::<(SettledKey, Settled)>()
        + std::mem::size_of::<SettledKey>()
        + 2 * key_heap
        + facts.interrupt_reason.heap_bytes()
        + message
        + state_heap_bytes(&facts.state)
        + facts
            .admission_error_detail
            .as_ref()
            .map_or(0, serde_heap_bytes)
        + facts.wait.heap_bytes()
}

/// What a run state's detail holds on the heap, walked as values its records carry.
fn state_heap_bytes(state: &ReconciledRunState) -> usize {
    use broca_session_store::held::{serde_heap_bytes, HeldBytes};
    fn walked<T: serde::Serialize>(value: &Option<T>) -> usize {
        value.as_ref().map_or(0, serde_heap_bytes)
    }
    walked(&state.finish)
        + walked(&state.account_limit_pause)
        + walked(&state.spend_limit)
        + walked(&state.budget_detail)
        + walked(&state.context_ceiling)
        + walked(&state.structured_output)
        + walked(&state.live_step)
        + serde_heap_bytes(&state.held_calls)
        + state.undelivered_steers.heap_bytes()
        + state.indeterminate_tool_calls.heap_bytes()
        + walked(&state.error)
        + walked(&state.auth_selection)
        + state.title.heap_bytes()
}

/// The session's address, its incarnation, its history version, and the run id.
pub(crate) type SettledKey = (String, [u8; 16], u64, String);

/// The key `run_id` of the session at `addr` is kept under, as `source` holds the session.
fn settled_key<B: SessionBackend>(
    source: &StatusSource<'_, B>,
    addr: &str,
    run_id: &str,
) -> SettledKey {
    (
        addr.to_owned(),
        source.head().incarnation.0,
        source.head().history_version,
        run_id.to_owned(),
    )
}

impl SettledRuns {
    /// How many runs' facts are kept.
    pub fn len(&self) -> usize {
        self.inner.lock().map_or(0, |inner| inner.facts.len())
    }

    /// Whether no run's facts are kept.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// How many finished runs a module keeps the facts of.
    pub const CAPACITY: usize = 4096;

    /// What the kept facts hold together, by their walked size: 64 MiB. Most of it is final
    /// messages. A finished run whose facts were dropped has its status read from its records
    /// again at its next poll.
    pub const MAX_BYTES: usize = 64 * 1024 * 1024;

    pub fn new(capacity: usize) -> Self {
        Self::with_bytes(capacity, Self::MAX_BYTES)
    }

    /// A cache of at most `capacity` runs' facts and `max_bytes` of their walked size.
    pub fn with_bytes(capacity: usize, max_bytes: usize) -> Self {
        Self {
            inner: Mutex::new(SettledInner::default()),
            admissions: Mutex::new(KeptAdmissions::default()),
            receipts: Mutex::new(KeptReceipts::default()),
            media: Mutex::new(KeptMedia::default()),
            media_generations: Default::default(),
            media_indices: Default::default(),
            walks: Default::default(),
            capacity: capacity.max(1),
            max_bytes,
        }
    }

    fn admission(&self, key: &SettledKey) -> Option<Arc<broca_wire::RunAdmissionResponse>> {
        self.admissions.lock().ok()?.answers.get(key).cloned()
    }

    /// The cached admission of a run, read from its RunStart (which never changes) at the
    /// session incarnation and history version the caller verified.
    pub(crate) fn parked_admission(
        &self,
        key: &SettledKey,
    ) -> Option<broca_wire::RunAdmissionResponse> {
        self.admission(key).map(|answer| (*answer).clone())
    }

    /// Only finished runs have facts in this cache. An uncached id may still name a queued send.
    pub(crate) fn parked_status(
        &self,
        key: &SettledKey,
        at: Position,
        labels: crate::store_awaits::Labels,
    ) -> Option<Result<broca_wire::RunStatusResponse, crate::serve::ServeError>> {
        let mut facts = self.get_for(key, Some(at), None)?;
        facts.wait.set_labels(labels);
        Some(status_response(Some(facts), &key.3, None))
    }

    fn keep_admission(&self, key: SettledKey, answer: broca_wire::RunAdmissionResponse) {
        let Ok(mut kept) = self.admissions.lock() else {
            return;
        };
        if kept.answers.insert(key.clone(), Arc::new(answer)).is_none() {
            kept.order.push_back(key);
        }
        while kept.order.len() > self.capacity {
            let Some(oldest) = kept.order.pop_front() else {
                break;
            };
            kept.answers.remove(&oldest);
        }
    }

    /// The state the run under `key` ended in, when its facts are kept, also by a reader that left
    /// out its final message: only that is missing from such facts.
    fn ended(&self, key: &SettledKey) -> Option<RunIndexState> {
        let inner = self.inner.lock().ok()?;
        Some(inner.facts.get(key)?.facts.state.state.clone())
    }

    fn receipt(&self, key: &SettledKey) -> Option<cortexkit_role_llm_runner::send::Delivered> {
        self.receipts.lock().ok()?.receipts.get(key).cloned()
    }

    fn keep_receipt(&self, key: SettledKey, receipt: cortexkit_role_llm_runner::send::Delivered) {
        let Ok(mut kept) = self.receipts.lock() else {
            return;
        };
        if kept.receipts.insert(key.clone(), receipt).is_none() {
            kept.order.push_back(key);
        }
        while kept.order.len() > self.capacity {
            let Some(oldest) = kept.order.pop_front() else {
                break;
            };
            kept.receipts.remove(&oldest);
        }
    }

    #[cfg(all(test, feature = "test-clock"))]
    pub(crate) fn kept_receipts(&self) -> usize {
        self.receipts.lock().unwrap().receipts.len()
    }

    /// The medium kept under `key` (see [`KeptMedia`]), now the most recently used.
    pub(crate) fn medium(
        &self,
        key: &SettledKey,
        position: broca_session_store::session::Position,
    ) -> Option<KeptMedium> {
        let mut kept = self.media.lock().ok()?;
        let (proved, medium) = kept.media.get(key)?;
        if proved.version != position.version
            || proved.log != position.log
            || proved.len > position.len
        {
            return None;
        }
        let medium = medium.clone();
        if let Some(at) = kept.order.iter().position(|kept| kept == key) {
            if let Some(used) = kept.order.remove(at) {
                kept.order.push_back(used);
            }
        }
        Some(medium)
    }

    pub(crate) fn media_generation(&self, addr: &str) -> MediaReadGeneration {
        self.media_generations.begin(addr)
    }

    /// Keeps `medium`, which a record stored, under `key`, with its checked `bytes` when they
    /// fit, unless the read's generation has been evicted.
    pub(crate) fn keep_medium(
        &self,
        key: SettledKey,
        position: broca_session_store::session::Position,
        medium: broca_session_store::session::NamedMedium,
        bytes: Option<Arc<Vec<u8>>>,
        generation: &MediaReadGeneration,
    ) {
        let _ = generation.current(|| {
            let Ok(mut kept) = self.media.lock() else {
                return;
            };
            let bytes = bytes.filter(|bytes| bytes.len() <= MEDIA_MAX_BYTES);
            kept.bytes += bytes.as_ref().map_or(0, |bytes| bytes.len());
            match kept.media.insert(key.clone(), (position, (medium, bytes))) {
                Some((_, (_, replaced))) => kept.bytes -= replaced.map_or(0, |bytes| bytes.len()),
                None => kept.order.push_back(key),
            }
            while kept.order.len() > MEDIA_KEPT || kept.bytes > MEDIA_MAX_BYTES {
                let Some(oldest) = kept.order.pop_front() else {
                    break;
                };
                if let Some((_, (_, dropped))) = kept.media.remove(&oldest) {
                    kept.bytes -= dropped.map_or(0, |bytes| bytes.len());
                }
            }
        });
    }

    /// Clears the cached index and verified media bytes for a session whose records may have
    /// been replaced.
    pub(crate) fn forget_media(&self, addr: &str, reason: ForgetMediaReason) {
        self.media_generations.forget(addr, || {
            let dropped_index = self.media_indices.forget(addr);
            let mut kept = self.media.lock().unwrap();
            let mut removed = 0;
            let mut dropped_medium = false;
            kept.media.retain(|(session, ..), (_, (_, bytes))| {
                if session != addr {
                    return true;
                }
                dropped_medium = true;
                removed += bytes.as_ref().map_or(0, |bytes| bytes.len());
                false
            });
            kept.order.retain(|(session, ..)| session != addr);
            kept.bytes -= removed;
            if dropped_index || dropped_medium {
                tracing::info!(
                    session = %addr,
                    reason = reason.as_str(),
                    "picture index dropped"
                );
            }
        });
    }

    #[cfg(test)]
    fn get(&self, key: &SettledKey) -> Option<RunFacts> {
        self.get_for(key, None, None)
    }

    fn get_for(
        &self,
        key: &SettledKey,
        status_at: Option<Position>,
        clean_imports: Option<bool>,
    ) -> Option<RunFacts> {
        let inner = self.inner.lock().ok()?;
        let entry = inner.facts.get(key)?;
        ((entry.status_at.is_none() || entry.status_at == status_at)
            && clean_imports.is_none_or(|clean| clean == entry.clean_imports))
        .then(|| entry.facts.clone())
    }

    #[cfg(test)]
    fn put(&self, key: SettledKey, facts: RunFacts) {
        self.put_for(key, facts, None, false);
    }

    fn put_for(
        &self,
        key: SettledKey,
        facts: RunFacts,
        status_at: Option<Position>,
        clean_imports: bool,
    ) {
        let Ok(mut inner) = self.inner.lock() else {
            return;
        };
        if status_at.is_some()
            && inner
                .facts
                .get(&key)
                .is_some_and(|entry| entry.status_at.is_none())
        {
            return;
        }
        let bytes = settled_bytes(&key, &facts);
        inner.bytes += bytes;
        match inner.facts.insert(
            key.clone(),
            Settled {
                facts,
                bytes,
                status_at,
                clean_imports,
            },
        ) {
            Some(replaced) => inner.bytes -= replaced.bytes,
            None => inner.order.push_back(key),
        }
        // The walked size leaves out the table's spare buckets and the order's spare room, which
        // the table's growth decides (a table can double after removals), so they are counted
        // against the cap too and the real size stays under it.
        while inner.order.len() > self.capacity || inner.bytes + inner.spare() > self.max_bytes {
            let Some(oldest) = inner.order.pop_front() else {
                break;
            };
            if let Some(dropped) = inner.facts.remove(&oldest) {
                inner.bytes -= dropped.bytes;
            }
        }
    }

    /// What the cache holds, estimated by walking it when asked (see
    /// `broca_session_store::held`), with its caps: the bytes it counts against its byte cap,
    /// and those with the table's spare buckets and the order's spare room.
    pub fn memory(&self) -> broca_wire::MemoryCache {
        let Ok(inner) = self.inner.lock() else {
            return broca_wire::MemoryCache::default();
        };
        let spare = inner.spare();
        // The kept admissions and receipts are small and capped by count, so they count toward
        // the estimate only, not against the byte cap the facts are kept under.
        let admissions = self.admissions.lock().map_or(0, |kept| {
            use broca_session_store::held::HeldBytes;
            kept.answers
                .iter()
                .map(|((address, _, _, run_id), answer)| {
                    2 * (address.heap_bytes() + run_id.heap_bytes())
                        + std::mem::size_of::<(SettledKey, Arc<broca_wire::RunAdmissionResponse>)>()
                        + std::mem::size_of::<broca_wire::RunAdmissionResponse>()
                        + broca_session_store::held::serde_heap_bytes(&**answer)
                })
                .sum::<usize>()
        });
        let receipts = self.receipts.lock().map_or(0, |kept| {
            use broca_session_store::held::{serde_heap_bytes, HeldBytes};
            use cortexkit_role_llm_runner::send::Delivered;
            kept.receipts
                .iter()
                .map(|((address, _, _, run_id), receipt)| {
                    2 * (address.heap_bytes() + run_id.heap_bytes())
                        + std::mem::size_of::<(SettledKey, Delivered)>()
                        + std::mem::size_of::<SettledKey>()
                        + serde_heap_bytes(receipt)
                })
                .sum::<usize>()
        });
        let media = self.media.lock().map_or(0, |kept| kept.bytes);
        let walks = self.walks.bytes();
        broca_wire::MemoryCache {
            entries: inner.facts.len() as u64,
            max_entries: self.capacity as u64,
            counted_bytes: Some(inner.bytes as u64),
            max_bytes: Some(self.max_bytes as u64),
            // The kept media and walks count toward the estimate only: they have their own caps.
            estimated_bytes: (inner.bytes + spare + admissions + receipts + media + walks) as u64,
            ..Default::default()
        }
    }
}

impl Default for SettledRuns {
    fn default() -> Self {
        Self::new(Self::CAPACITY)
    }
}

/// A run state with nothing known yet but `state`.
fn fresh_state(state: RunIndexState) -> ReconciledRunState {
    ReconciledRunState {
        finish: None,
        account_limit_pause: None,
        spend_limit: None,
        budget_detail: None,
        context_ceiling: None,
        ceiling_deadline_ms: None,
        ride_wait_deadline_ms: None,
        structured_output: None,
        live_step: None,
        held_calls: Vec::new(),
        state,
        undelivered_steers: None,
        final_step_finish_reason: None,
        indeterminate_tool_calls: None,
        usage: None,
        run_usage: Default::default(),
        retries_used: 0,
        error: None,
        pause_reason: None,
        auth_selection: None,
        title: None,
    }
}

/// The run-index state a run's end reason maps to.
fn ended_state(reason: RunFinishReason) -> RunIndexState {
    match reason {
        RunFinishReason::Completed => RunIndexState::Completed,
        RunFinishReason::MaxSteps => RunIndexState::MaxSteps,
        RunFinishReason::BudgetExhausted => RunIndexState::BudgetExhausted,
        RunFinishReason::ContextCeiling => RunIndexState::ContextCeiling,
        RunFinishReason::Cancelled => RunIndexState::Cancelled,
        RunFinishReason::Interrupted => RunIndexState::Interrupted,
        RunFinishReason::Error => RunIndexState::Error,
        RunFinishReason::TransformUnavailable => RunIndexState::TransformUnavailable,
    }
}

/// How a run ended, as its end record states it, or as the session's next open will.
struct End {
    reason: RunFinishReason,
    usage: broca_protocol::Usage,
    retries_used: u32,
    interrupt_reason: Option<String>,
    error: Option<broca_protocol::ProviderError>,
}

/// One run's own records walked in seq order. Records of other runs inside the range are walked
/// too, by the same rules, so a run id that names several starts is read using those rules.
#[derive(Clone)]
struct Walk {
    run_id: String,
    /// Usage over every start bearing the run's id, including stopped attempts.
    usage: broca_protocol::usage::RunUsage,
    usage_model: Option<(broca_protocol::ModelHandle, Option<String>)>,
    settings: Option<broca_session_store::fold::operations::RecordedSettings>,
    model_changed: bool,
    first_request_tier: Option<String>,
    mixed_request_tiers: bool,
    noted_attempt_tier: Option<u64>,
    steps: broca_core::step_usage::RunUsageSteps,
    /// Whether the records walked now belong to one of this run's starts.
    usage_active: bool,
    active_run: Option<String>,
    active_zero_step_seed: bool,
    has_completed_step: bool,
    total_usage: broca_protocol::Usage,
    total_retries_used: u32,
    last_step_finish_reason: Option<broca_protocol::content::FinishReason>,
    indeterminate: broca_core::projection::IndeterminateToolCalls,
    /// Send ids by the sequence of the steer receipt that the placed copies name.
    pending_steers: BTreeMap<u64, String>,
    /// Receipt seqs of steers whose copies were placed since the last step start.
    placed_steers: Vec<u64>,
    found: Option<ReconciledRunState>,
    admission_error_detail: Option<Box<Value>>,
    auth_selection: Option<broca_records::record::AuthSelection>,
    title: Option<String>,
    budget_detail: Option<broca_protocol::BudgetExhaustedDetail>,
    context_ceiling: Option<broca_protocol::ContextCeilingDetail>,
    frozen_structured_output: Option<broca_protocol::structured_output::FrozenStructuredOutput>,
    frozen_finish_config: Arc<Value>,
    structured_output_result: Option<broca_protocol::structured_output::StructuredOutputResult>,
    interrupt_reason: Option<String>,
    wake_directive: bool,
    /// Whether the run's frozen tag rules clean the model's text of tag notation on every
    /// exposure (`broca_core::tags::computed_rules`).
    cleans_text: bool,
    /// The call a tool reply just before a recovery event answered.
    last_reply: Option<ToolCallId>,
    /// The messages this run placed, by ordinal: each one's id.
    placed: std::collections::BTreeMap<u64, String>,
    /// The messages placed while this run was the active one that belong to no run, by ordinal:
    /// each one's id. An import's seeded run places its whole input this way.
    unattributed: std::collections::BTreeMap<u64, String>,
}

impl Walk {
    fn new(run_id: &str) -> Self {
        Self {
            run_id: run_id.to_owned(),
            usage: Default::default(),
            usage_model: None,
            settings: None,
            model_changed: false,
            first_request_tier: None,
            mixed_request_tiers: false,
            noted_attempt_tier: None,
            steps: Default::default(),
            usage_active: false,
            active_run: None,
            active_zero_step_seed: false,
            has_completed_step: false,
            total_usage: Default::default(),
            total_retries_used: 0,
            last_step_finish_reason: None,
            indeterminate: Default::default(),
            pending_steers: BTreeMap::new(),
            placed_steers: Vec::new(),
            found: None,
            admission_error_detail: None,
            auth_selection: None,
            title: None,
            budget_detail: None,
            context_ceiling: None,
            frozen_structured_output: None,
            frozen_finish_config: Arc::new(Value::Null),
            structured_output_result: None,
            interrupt_reason: None,
            wake_directive: false,
            cleans_text: false,
            last_reply: None,
            placed: Default::default(),
            unattributed: Default::default(),
        }
    }

    /// Whether the records walked now are this run's.
    fn ours(&self) -> bool {
        self.active_run.as_deref() == Some(self.run_id.as_str())
    }

    fn record(&mut self, seq: u64, record: &Record, parts: &dyn Parts) -> Result<(), StatusError> {
        let ours = self.ours();
        let changed = self
            .settings
            .as_mut()
            .is_some_and(|settings| settings.observe(seq, record));
        match record {
            Record::RunStart(start) => {
                self.settings = (start.run_id == self.run_id).then(|| {
                    broca_session_store::fold::operations::RecordedSettings::new(seq, start)
                });
                self.run_start(start, parts)?;
            }
            Record::ModelChange(_) if changed => {
                if let Some(entry) = self.settings.as_ref().and_then(|settings| settings.at(seq)) {
                    let config = broca_session_loop::run::run_config_at(entry, parts)
                        .map_err(|error| damaged(format!("the run's model settings: {error:?}")))?;
                    self.usage_model = Some((config.model, config.variant));
                    self.auth_selection = config.auth_selection;
                    self.frozen_structured_output = broca_protocol::structured_output::FrozenStructuredOutput::from_frozen_render_config(
                        Some(&config.frozen_render_config),
                    );
                    self.steps
                        .run_started(&mut self.usage, &config.frozen_render_config);
                    self.frozen_finish_config = Arc::new(config.frozen_render_config);
                    self.model_changed = true;
                }
            }
            Record::ConfigRefrozen(refrozen) if refrozen.run_id == self.run_id => {
                if self.model_changed {
                    self.steps
                        .run_started(&mut self.usage, &refrozen.render_config);
                    self.frozen_finish_config = Arc::new(refrozen.render_config.clone());
                }
            }
            Record::Event(event) => self.event(event)?,
            Record::CeilingDecided(decided) if ours => {
                let detail: Option<broca_protocol::ContextCeilingDetail> = decided
                    .detail
                    .as_ref()
                    .map(|detail| decode(detail, "a context-ceiling decision"))
                    .transpose()?;
                self.context_ceiling.clone_from(&detail);
                if let Some(state) = &mut self.found {
                    state.ceiling_deadline_ms = None;
                    state.context_ceiling = detail;
                }
            }
            Record::StructuredDowngraded(downgraded) if downgraded.run_id == self.run_id => {
                if let Some(frozen) = &mut self.frozen_structured_output {
                    frozen.downgrade_grammar();
                }
            }
            Record::StructuredResult(result) if result.run_id == self.run_id => {
                self.structured_output_result =
                    Some(decode(&result.result, "a structured-output result")?);
            }
            Record::StepEnd(end) if end.stopped != Some(true) => {
                self.active_zero_step_seed = false;
                self.has_completed_step = true;
                self.total_usage
                    .accumulate(&end.total_usage.or(end.usage).unwrap_or_default());
                self.total_retries_used = self.total_retries_used.saturating_add(end.retries_used);
                self.last_step_finish_reason = end.finish_reason;
                let fallback = end.fallback.as_ref().map(broca_protocol::json::Json::parse);
                let fallback = fallback.as_ref();
                if ours {
                    let refusal_fallback = fallback
                        .and_then(|fallback| fallback.get("refusal_fallback"))
                        .is_some_and(|value| !value.is_null());
                    let raw = fallback
                        .and_then(|fallback| fallback.get("raw_finish_reason"))
                        .and_then(Value::as_str);
                    if let Some(state) = &mut self.found {
                        state.finish = broca_core::step_usage::step_finish(
                            &self.frozen_finish_config,
                            refusal_fallback,
                            raw,
                            end.call_count > 0,
                        );
                        state.ride_wait_deadline_ms = None;
                    }
                }
                if self.usage_active {
                    if self.noted_attempt_tier.take() != Some(end.step_id) {
                        self.note_request_tier(None);
                    }
                    let mut shares = shares(&end.by_model);
                    if self.model_changed && shares.is_empty() {
                        if let (Some((model, variant)), Some(usage)) =
                            (&self.usage_model, end.usage)
                        {
                            shares.push((
                                &model.provider_module_id,
                                &model.model_id,
                                variant.as_deref(),
                                usage,
                            ));
                        }
                    }
                    self.steps.step_ended(
                        &mut self.usage,
                        Some(broca_core::step_usage::StepServed {
                            step_id: broca_protocol::StepId(end.step_id),
                            service_tier_used: end.service_tier_used.as_deref(),
                            speed_used: end.speed_used.as_deref(),
                            refusal_fallback: fallback
                                .is_some_and(|facts| facts["route"].is_object()),
                        }),
                        Some(&shares),
                    );
                }
            }
            Record::StepRefused(refused) => {
                let iterations: Option<Vec<broca_protocol::usage::UsageIteration>> = refused
                    .usage_iterations
                    .as_ref()
                    .map(|value| decode(value, "a refused step's usage iterations"))
                    .transpose()?;
                self.total_usage
                    .accumulate(&broca_protocol::usage::step_usage(
                        refused.usage,
                        iterations.as_deref(),
                    ));
                if self.usage_active {
                    if self.noted_attempt_tier.take() != Some(refused.step_id) {
                        self.note_request_tier(None);
                    }
                    let mut shares = shares(&refused.by_model);
                    if self.model_changed && shares.is_empty() {
                        if let Some((model, variant)) = &self.usage_model {
                            shares.push((
                                &model.provider_module_id,
                                &model.model_id,
                                variant.as_deref(),
                                broca_protocol::usage::step_usage(
                                    refused.usage,
                                    iterations.as_deref(),
                                ),
                            ));
                        }
                    }
                    self.steps.step_ended(&mut self.usage, None, Some(&shares));
                }
            }
            Record::Attempt(attempt) if self.usage_active => {
                let logical = broca_records::record::AttemptServiceTierEvidence::from_record(
                    attempt.telemetry.as_ref(),
                    attempt.billing.as_ref(),
                );
                if attempt.sent_at_ms.is_some()
                    || logical
                        .as_ref()
                        .is_some_and(|facts| facts.tiers.applied.is_some())
                {
                    self.noted_attempt_tier = Some(attempt.step_id);
                    self.note_request_tier(
                        logical
                            .as_ref()
                            .and_then(|facts| facts.tiers.applied.as_deref()),
                    );
                }
                if attempt.stopped_after_start == Some(true) {
                    if let Some((model, variant)) = &self.usage_model {
                        let routed = attempt
                            .telemetry
                            .as_ref()
                            .and_then(broca_session_loop::billing::routed_model);
                        let (model, variant) = routed
                            .as_ref()
                            .map_or((model, variant.as_deref()), |model| (model, None));
                        let counters = attempt.stopped_usage.unwrap_or_default();
                        broca_core::step_usage::record_stopped(
                            &mut self.usage,
                            (
                                &model.provider_module_id,
                                &model.model_id,
                                variant,
                                counters,
                            ),
                            &attempt.estimated,
                        );
                        self.total_usage.accumulate(&counters);
                    }
                }
                let billing = attempt
                    .billing
                    .as_ref()
                    .filter(|_| logical.is_none())
                    .map(broca_protocol::json::Json::parse);
                let envelope = billing.as_ref().and_then(|billing| billing.get("envelope"));
                let served = envelope.and_then(|envelope| {
                    envelope
                        .get("speed_used")
                        .and_then(Value::as_str)
                        .or_else(|| envelope.get("service_tier_used").and_then(Value::as_str))
                });
                self.steps.attempt(
                    broca_protocol::StepId(attempt.step_id),
                    attempt.sent_at_ms,
                    attempt.first_content_at_ms,
                    attempt.last_content_at_ms,
                    served,
                );
                if let Some(evidence) = logical {
                    let fallback = attempt
                        .telemetry
                        .as_ref()
                        .and_then(broca_session_loop::billing::routed_model)
                        .is_some();
                    self.steps.logical_attempt(
                        &mut self.usage,
                        evidence,
                        fallback,
                        matches!(
                            attempt.outcome.as_str(),
                            "complete" | "tool_args_trailing_garbage"
                        ),
                    );
                }
            }
            Record::StepStart(_) => {
                self.active_zero_step_seed = false;
                // Steers placed just ahead of this start reach the model with it. A step resent
                // after a timed account-limit pause starts with no placements, so steers that
                // arrived during its refused attempt stay undelivered until a later step.
                for seq in std::mem::take(&mut self.placed_steers) {
                    self.pending_steers.remove(&seq);
                }
                if self.usage_active {
                    self.steps.boundary();
                }
            }
            Record::BatchStart(_) => self.indeterminate.reset_batch(),
            Record::ToolIntent(intent) => self
                .indeterminate
                .record_dispatch_intent(&intent.tool_call_id),
            Record::ToolOutcome(outcome) => {
                self.indeterminate.record_dispatch_terminal(
                    &outcome.tool_call_id,
                    outcome.outcome == CallOutcome::Unknown,
                );
            }
            Record::ToolReply(reply) => self.last_reply = Some(reply.result.tool_call_id.clone()),
            Record::Steer(steer) if ours => {
                if let Some(send_id) = steer
                    .receipt
                    .as_ref()
                    .map(broca_protocol::json::Json::parse)
                    .as_ref()
                    .and_then(|receipt| receipt.get("send_id"))
                    .and_then(Value::as_str)
                {
                    self.pending_steers.insert(seq, send_id.to_owned());
                }
            }
            Record::Input(input)
                if input.run_id == self.run_id && input.placement == Placement::Steer =>
            {
                // A copy placed with a step start was delivered; one placed with the run's end
                // (a cancel or the last step) never reached the model and stays undelivered.
                match input.receipt_seq {
                    Some(receipt_seq) => self.placed_steers.push(receipt_seq),
                    // A copy without a receipt seq comes from a boundary that placed every
                    // waiting steer.
                    None => self
                        .placed_steers
                        .extend(self.pending_steers.keys().copied()),
                }
            }
            Record::EntryFacts(facts) if facts.run_id.as_deref() == Some(self.run_id.as_str()) => {
                self.placed.insert(facts.ordinal, facts.mid.clone());
            }
            Record::EntryFacts(facts) if facts.run_id.is_none() && ours => {
                self.unattributed.insert(facts.ordinal, facts.mid.clone());
            }
            Record::RunEnd(end) => {
                self.active_zero_step_seed = false;
                if ours {
                    let raw = end.error.as_ref().map(broca_protocol::json::Json::parse);
                    let error = raw
                        .as_ref()
                        .map(|error| decode(error, "a run end's error"))
                        .transpose()?;
                    self.admission_error_detail = raw.as_ref().and_then(|error| {
                        broca_protocol::media_limits::terminal_detail(error).or_else(|| {
                            broca_protocol::SpendDeclined::limit_from_error(error)
                                .cloned()
                                .map(Box::new)
                        })
                    });
                    self.end(End {
                        reason: end.reason,
                        usage: end.usage.unwrap_or_default(),
                        retries_used: end.retries_used,
                        interrupt_reason: end.interrupt_reason.clone(),
                        error,
                    });
                }
            }
            Record::Pause(pause) if pause.run_id == self.run_id => {
                let mut state = fresh_state(RunIndexState::Paused);
                state.spend_limit = pause
                    .spend_limit
                    .as_ref()
                    .map(|pause| Box::new(pause.limit_for_reply()));
                state.account_limit_pause = pause
                    .account_limit
                    .as_ref()
                    .map(|pause| decode(&(*pause).parse(), "an account-limit pause").map(Box::new))
                    .transpose()?;
                state.usage = Some(self.total_usage);
                state.retries_used = self.total_retries_used;
                state.error = pause
                    .error
                    .as_ref()
                    .map(|error| decode(&(*error).parse(), "a pause's error"))
                    .transpose()?;
                state.pause_reason = Some(pause.reason);
                state.auth_selection.clone_from(&self.auth_selection);
                self.found = Some(state);
            }
            // The run uses another account from here on: a resume or a move at a quota wall
            // refroze it, and its status names that one.
            Record::AuthRefrozen(refrozen) if refrozen.run_id == self.run_id => {
                self.auth_selection = Some(decode(
                    &refrozen.auth_selection,
                    "a run's refrozen auth selection",
                )?);
            }
            Record::QueuedSend(send)
                if send.submission_id == format!("sub-{}", self.run_id) && self.title.is_none() =>
            {
                self.title = receipt_title(
                    send.receipt
                        .as_ref()
                        .map(broca_protocol::json::Json::parse)
                        .as_ref(),
                );
            }
            Record::Retraction(retraction) => {
                if let Some(stored) = retraction.failure.as_ref() {
                    let failure: broca_records::record::QueuedAdmissionFailure =
                        decode(stored, "a queued send's admission failure")?;
                    if failure.run_id.0 == self.run_id {
                        self.found = Some(admission_failed(failure.error));
                        self.admission_error_detail =
                            stored["error"].get("detail").cloned().map(Box::new);
                    }
                }
            }
            _ => {}
        }
        if self.model_changed && self.mixed_request_tiers {
            self.usage.service_tier_applied = None;
            self.usage.service_tier_served = None;
        }
        Ok(())
    }

    fn note_request_tier(&mut self, applied: Option<&str>) {
        let tier = applied
            .unwrap_or_else(|| broca_protocol::frozen_service_tier(&self.frozen_finish_config));
        let tier = if tier == "default" { "standard" } else { tier };
        self.mixed_request_tiers |= self
            .first_request_tier
            .get_or_insert_with(|| tier.to_owned())
            != tier;
    }

    fn run_start(&mut self, start: &RunStart, parts: &dyn Parts) -> Result<(), StatusError> {
        let mine = start.run_id == self.run_id;
        self.usage_active = mine;
        if mine {
            self.usage_model = Some((
                start.model.clone(),
                start
                    .run_choices
                    .as_ref()
                    .and_then(|choices| choices.get("config")?.get("variant"))
                    .and_then(Value::as_str)
                    .filter(|variant| !variant.is_empty())
                    .map(str::to_owned),
            ));
            self.admission_error_detail = None;
            let config = broca_session_loop::run::run_frozen_facts(start, parts)
                .map_err(|error| damaged(format!("the run's start: {error:?}")))?;
            self.steps
                .run_started(&mut self.usage, &config.frozen_render_config);
            self.frozen_structured_output =
                broca_protocol::structured_output::FrozenStructuredOutput::from_frozen_render_config(
                    Some(&config.frozen_render_config),
                );
            self.wake_directive = config.turn_directives_v1.as_ref().is_some_and(|names| {
                names.contains(&cortexkit_role_llm_runner::directives::DirectiveName::Wake)
            });
            self.cleans_text = config.computed_rules().is_some_and(|rules| rules.clean);
            self.frozen_finish_config = Arc::new(config.frozen_render_config);
            self.auth_selection = config.auth_selection;
            self.title.clone_from(&start.title);
        }
        self.steps.boundary();
        self.active_run = Some(start.run_id.clone());
        self.budget_detail = None;
        self.context_ceiling = None;
        self.pending_steers.clear();
        self.placed_steers.clear();
        self.active_zero_step_seed = start.seeded == Some(true);
        self.has_completed_step = false;
        self.total_usage = Default::default();
        self.total_retries_used = 0;
        self.last_step_finish_reason = None;
        self.indeterminate.reset_episode();
        if mine {
            self.found = Some(fresh_state(RunIndexState::Active));
        }
        Ok(())
    }

    /// Records converted from the old log format that the session store keeps whole, under
    /// their old record names.
    fn event(&mut self, event: &broca_session_store::record::Event) -> Result<(), StatusError> {
        let ours = self.ours();
        let body = event.body.as_ref().unwrap_or(&Value::Null);
        let deadline = || body.get("deadline_ms").and_then(Value::as_u64);
        match event.name.as_str() {
            "context_ceiling_wait" if ours => {
                if let Some(state) = &mut self.found {
                    state.ceiling_deadline_ms = deadline();
                }
            }
            "compaction_ride_wait" if ours => {
                if let Some(state) = &mut self.found {
                    state.ride_wait_deadline_ms = deadline();
                }
            }
            "compaction_ride_wait_ended" if ours => {
                if let Some(state) = &mut self.found {
                    state.ride_wait_deadline_ms = None;
                }
            }
            "input_token_budget_exhausted" => {
                self.budget_detail = Some(decode(
                    body.get("detail").unwrap_or(&Value::Null),
                    "an input-token budget's detail",
                )?);
            }
            "recovery_cut" => {
                let recovery = body.get("recovery").unwrap_or(&Value::Null);
                let runs = recovery
                    .get("runs")
                    .and_then(Value::as_array)
                    .map(Vec::as_slice)
                    .unwrap_or_default();
                let named = |run: &Value| {
                    run.get("run_id").and_then(Value::as_str) == Some(self.run_id.as_str())
                };
                let calls: Vec<ToolCallId> = runs
                    .iter()
                    .filter(|run| named(run))
                    .flat_map(|run| {
                        run.get("calls")
                            .and_then(Value::as_array)
                            .map(Vec::as_slice)
                            .unwrap_or_default()
                    })
                    .filter_map(|call| call.get("tool_call_id").and_then(Value::as_str))
                    .map(|id| ToolCallId(id.to_owned()))
                    .collect();
                let active = recovery.get("active_run").and_then(Value::as_str)
                    == Some(self.run_id.as_str());
                if runs.iter().any(named) || active {
                    for call in &calls {
                        self.indeterminate.record_dispatch_terminal(call, true);
                    }
                    self.recovered(calls);
                }
            }
            "recovery_call_closed" if event.run_id.as_deref() == Some(self.run_id.as_str()) => {
                let call = self.last_reply.clone().ok_or_else(|| {
                    damaged("a closed recovery call without the reply that closed it")
                })?;
                self.indeterminate.record_dispatch_terminal(&call, true);
                self.recovered(vec![call]);
            }
            _ => {}
        }
        Ok(())
    }

    /// A recovery closed `calls` of this run, which may have run: the run reads as interrupted
    /// unless it already ended, and the calls are indeterminate.
    fn recovered(&mut self, calls: Vec<ToolCallId>) {
        let state = self
            .found
            .get_or_insert_with(|| fresh_state(RunIndexState::Interrupted));
        if matches!(state.state, RunIndexState::Active | RunIndexState::Paused) {
            state.state = RunIndexState::Interrupted;
        }
        let known = state.indeterminate_tool_calls.get_or_insert_with(Vec::new);
        for call in calls {
            if !known.contains(&call) {
                known.push(call);
            }
        }
    }

    /// The run ended, as its end states.
    fn end(&mut self, end: End) {
        let structured_output = broca_core::structured_output::ended_structured_output(
            self.structured_output_result.clone(),
            self.frozen_structured_output.as_ref(),
        );
        let mut state = fresh_state(ended_state(end.reason));
        state.budget_detail.clone_from(&self.budget_detail);
        state.finish = self.found.as_ref().and_then(|state| state.finish.clone());
        state.context_ceiling.clone_from(&self.context_ceiling);
        state.structured_output = structured_output;
        state.undelivered_steers = Some(self.pending_steers.values().cloned().collect());
        state.final_step_finish_reason = self.last_step_finish_reason;
        state.indeterminate_tool_calls =
            (end.reason == RunFinishReason::Interrupted).then(|| self.indeterminate.snapshot());
        state.usage =
            (self.has_completed_step || self.usage.stopped_steps.is_some()).then_some(end.usage);
        state.retries_used = end.retries_used;
        state.error = end.error;
        if end.reason == RunFinishReason::Interrupted {
            self.interrupt_reason = end.interrupt_reason;
        }
        self.found = Some(state);
    }

    /// The run's state once every record is walked.
    fn finish(self) -> Option<(ReconciledRunState, WalkRest)> {
        let rest = WalkRest {
            admission_error_detail: self.admission_error_detail,
            interrupt_reason: self.interrupt_reason,
            wake_directive: self.wake_directive,
            cleans_text: self.cleans_text,
            placed: self.placed,
            unattributed: self.unattributed,
        };
        if self.active_run.as_deref() == Some(self.run_id.as_str()) && self.active_zero_step_seed {
            let mut state = fresh_state(RunIndexState::Interrupted);
            state.undelivered_steers = Some(self.pending_steers.into_values().collect());
            state.indeterminate_tool_calls = Some(Vec::new());
            state.run_usage = self.usage;
            state.auth_selection = self.auth_selection;
            state.title = self.title;
            return Some((state, rest));
        }
        let mut state = self.found?;
        if matches!(state.state, RunIndexState::Active | RunIndexState::Paused)
            && !self.pending_steers.is_empty()
        {
            state.undelivered_steers = Some(self.pending_steers.into_values().collect());
        }
        Some((
            ReconciledRunState {
                auth_selection: self.auth_selection,
                title: self.title,
                run_usage: self.usage,
                ..state
            },
            rest,
        ))
    }
}

/// Everything a run's status is worked out from, folded from the run's records in order, so a
/// later read can go on from it with the records written since (see [`KeptWalks`]).
#[derive(Clone)]
struct RunWalk {
    walk: Walk,
    wait: crate::store_awaits::RunWait,
    held: held::Calls,
    dispatch: crate::store_head::terminal_error::Dispatch,
    /// Whether the run itself started. The records of an id that names only a queued send hold no
    /// start.
    started: bool,
    /// Whether a model step of the run started.
    model_started: bool,
    applied_mid_run: bool,
}

impl RunWalk {
    fn new(run_id: &str) -> Self {
        Self {
            walk: Walk::new(run_id),
            wait: Default::default(),
            held: Default::default(),
            dispatch: Default::default(),
            started: false,
            model_started: false,
            applied_mid_run: false,
        }
    }

    fn record(&mut self, seq: u64, record: &Record, parts: &dyn Parts) -> Result<(), StatusError> {
        self.walk.record(seq, record, parts)?;
        self.dispatch.record(&self.walk.run_id, record);
        // An undelivered send's record ends a run that never started, so in a started run's
        // records it speaks of another run and says nothing of this one's wait.
        let other_run = self.started
            && matches!(record, Record::Retraction(retraction) if retraction.ended.is_some());
        if !other_run {
            self.wait.record(record).map_err(damaged)?;
        }
        self.held.record(record);
        match record {
            Record::RunStart(start) => self.started |= start.run_id == self.walk.run_id,
            Record::StepStart(start) => self.model_started |= start.run_id == self.walk.run_id,
            _ => self.applied_mid_run |= applied_at_a_step(record),
        }
        Ok(())
    }

    /// Keeps the walk through the record at `through` for the run's next read. The ids of the
    /// messages the run placed are left out: they grow with the run, and only the read of a
    /// completed run's final message uses them, which walks the ended run whole, once.
    fn keep(&mut self, walks: &KeptWalks, key: &SettledKey, generation: Id128, through: u64) {
        let placed = std::mem::take(&mut self.walk.placed);
        let unattributed = std::mem::take(&mut self.walk.unattributed);
        walks.keep(key, generation, through, self);
        self.walk.placed = placed;
        self.walk.unattributed = unattributed;
    }

    /// What the walk holds on the heap, as far as it can grow: the run's frozen config, its state
    /// and usage, its undelivered steers, its wait, and its latest calls.
    fn heap_bytes(&self) -> usize {
        use broca_session_store::held::{serde_heap_bytes, HeldBytes};
        let walk = &self.walk;
        serde_heap_bytes(&*walk.frozen_finish_config)
            + serde_heap_bytes(&walk.usage)
            + walk.found.as_ref().map_or(0, state_heap_bytes)
            + walk.pending_steers.heap_bytes()
            + walk.placed_steers.capacity() * std::mem::size_of::<u64>()
            + self.wait.heap_bytes()
            + self.held.heap_bytes()
    }
}

/// Whether a plan change was applied at a step of the run that applied it, not at its start.
pub(crate) fn applied_at_a_step(record: &Record) -> bool {
    matches!(record, Record::RefreshApplied(applied) if applied.at_step.is_some())
}

/// What a walk found besides the run's state.
struct WalkRest {
    admission_error_detail: Option<Box<Value>>,
    interrupt_reason: Option<String>,
    wake_directive: bool,
    cleans_text: bool,
    placed: std::collections::BTreeMap<u64, String>,
    unattributed: std::collections::BTreeMap<u64, String>,
}

/// A step's usage by model as the shared usage arithmetic takes it.
fn shares(
    by_model: &[broca_session_store::record::ModelStepUsage],
) -> Vec<broca_core::step_usage::ModelShare<'_>> {
    by_model
        .iter()
        .map(|share| {
            (
                share.provider.as_str(),
                share.model.as_str(),
                share.variant.as_deref(),
                share.usage,
            )
        })
        .collect()
}

/// The title a queued send's receipt carries.
fn receipt_title(receipt: Option<&Value>) -> Option<String> {
    receipt?.get("title")?.as_str().map(str::to_owned)
}

/// The state of a run whose queued send failed admission: an error, with no steer left
/// undelivered.
fn admission_failed(error: broca_protocol::ProviderError) -> ReconciledRunState {
    let mut state = fresh_state(RunIndexState::Error);
    state.undelivered_steers = Some(Vec::new());
    state.error = Some(error);
    state
}

/// Why a completed run's final message couldn't be read.
#[derive(Debug, Clone)]
pub enum FinalError {
    /// A revert removed the run's messages from the transcript, so the message the run ended
    /// with is no longer the one at its place.
    Reverted,
    NoAssistantMessage,
    Damaged(String),
}

impl FinalError {
    fn serve(
        self,
        session: &broca_session_store::head::SessionTriple,
        run_id: &str,
    ) -> crate::serve::ServeError {
        let error = self;
        match error {
            FinalError::Reverted => unserved(
                "final_message_reverted",
                "the run's final message was reverted out of the transcript",
            )
            .serve(session, Some(run_id)),
            FinalError::NoAssistantMessage => {
                tracing::warn!(?session, %run_id, ?error, "this completed run has no assistant message");
                crate::serve::ServeError::Open(
                    "This run finished without a reply. Retrying won't help.".into(),
                    Some(broca_protocol::ErrorClass::Permanent),
                )
            }
            FinalError::Damaged(message) => damaged(message).serve(session, Some(run_id)),
        }
    }
}

/// The facts of the run `run_id`, or `None` when the session holds no run with that id and no
/// queued send minted from it that failed its admission. `live` says whether a store actor holds
/// the session open, so an unfinished latest run is running, or paused as the fold shows. With
/// none, an unfinished run that isn't paused was cut off by a crash: its end is the one the
/// session's next open records, when the fold alone decides it.
///
/// `settled` keeps the facts of runs that have ended, keyed by the session's address `addr`.
pub async fn run_facts<B: SessionBackend>(
    session: &Session<B>,
    parts: &dyn Parts,
    run_id: &str,
    live: bool,
    settled: Option<(&SettledRuns, &str)>,
) -> Result<Option<RunFacts>, StatusError> {
    run_facts_from(
        &StatusSource::session(session),
        parts,
        run_id,
        live,
        settled,
        settled.map(|(settled, addr)| (&settled.walks, addr)),
        false,
    )
    .await
}

/// [`run_facts`] of the session's unfinished latest run, for its head: read afresh each time, but
/// for where the walk of the run's records got to (`walks`, with the session's address).
pub(crate) async fn unfinished_run_facts<B: SessionBackend>(
    session: &Session<B>,
    parts: &dyn Parts,
    run_id: &str,
    live: bool,
    walks: Option<(&KeptWalks, &str)>,
) -> Result<Option<RunFacts>, StatusError> {
    let source = StatusSource::session(session);
    run_facts_from(&source, parts, run_id, live, None, walks, false).await
}

async fn run_facts_from<B: SessionBackend>(
    source: &StatusSource<'_, B>,
    parts: &dyn Parts,
    run_id: &str,
    live: bool,
    settled: Option<(&SettledRuns, &str)>,
    walks: Option<(&KeptWalks, &str)>,
    status_only: bool,
) -> Result<Option<RunFacts>, StatusError> {
    let status_at = status_only.then(|| source.position());
    // Keep cached results tied to the import display policy used to build their reply.
    let clean_imports = crate::store_exposure::clean_imports(source.operations());
    let key_at = |addr: &str| settled_key(source, addr, run_id);
    let key = settled.map(|(_, addr)| key_at(addr));
    if let (Some((cache, _)), Some(key)) = (settled, &key) {
        if let Some(facts) = cache.get_for(key, status_at, Some(clean_imports)) {
            return Ok(Some(facts));
        }
    }
    let latest = source
        .operations()
        .run
        .as_ref()
        .filter(|run| run.run_id == run_id);
    // Only a run that goes on or is paused is walked in stretches. An ended one is walked once and
    // its facts are kept. One cut off with no end recorded is walked whole each time: the end its
    // session's next open records is worked out below, and a completed one's final message needs
    // the ids of the messages the run placed, which a kept walk leaves out.
    let walks = walks
        .filter(|_| {
            latest.is_some_and(|run| run.finished.is_none() && (live || run.paused.is_some()))
                && source.unrecorded().is_some()
        })
        .map(|(walks, addr)| (walks, key_at(addr)));
    let generation = source.head().generation;
    let next_seq = source.next_seq();
    let kept = walks
        .as_ref()
        .and_then(|(walks, key)| walks.get(key, generation, next_seq));
    let (mut walked, records) = match &kept {
        Some((walked, through)) if through + 1 == next_seq => (RunWalk::clone(walked), Vec::new()),
        Some((walked, through)) => (
            RunWalk::clone(walked),
            source.records_between(through + 1, u64::MAX, true).await?,
        ),
        None => (
            RunWalk::new(run_id),
            run_records(source, run_id, latest).await?,
        ),
    };
    #[cfg(test)]
    walks::WALKED.set(walks::WALKED.get() + records.len());
    for (seq, record) in &records {
        walked.record(*seq, record, parts)?;
    }
    if let Some((walks, key)) = &walks {
        if kept.is_none() || !records.is_empty() {
            walked.keep(walks, key, generation, next_seq.saturating_sub(1));
        }
    }
    let RunWalk {
        mut walk,
        mut wait,
        held,
        dispatch,
        started: _,
        model_started,
        applied_mid_run,
    } = walked;
    // A resumed run goes on before its next step clears the pause, for as long as the tool calls
    // it still has to send take.
    let going = live
        && !latest.is_some_and(broca_session_loop::inert::held_run)
        && broca_session_loop::freeze::run_goes_on(source.operations());
    let unfinished = latest.filter(|run| run.finished.is_none() && (run.paused.is_none() || going));
    let mut predicted = false;
    if let Some(run) = latest.filter(|run| {
        !live
            && run.finished.is_none()
            && (unfinished.is_some() || broca_session_loop::inert::held_run(run))
    }) {
        if let Some(end) = match source.full() {
            Some(session) => predicted_end(session, run, &mut walk).await?,
            // The closed reader has already checked that recovery wouldn't change this read.
            None => None,
        } {
            walk.active_zero_step_seed = false;
            walk.end(end);
            predicted = true;
        }
    }
    let Some((mut state, rest)) = walk.finish() else {
        return Ok(None);
    };
    if unfinished.is_some() && !predicted {
        wait.resumed();
        // Running in the open actor, or waiting on calls a provider holds: the run is live, even
        // if it paused before and was resumed since.
        state.state = RunIndexState::Active;
        state.pause_reason = None;
        state.account_limit_pause = None;
        state.spend_limit = None;
        state.error = None;
    }
    if matches!(state.state, RunIndexState::Active | RunIndexState::Paused) {
        state.held_calls = held.waiting(latest);
    }
    let final_message =
        if state.state == RunIndexState::Completed && (!status_only || rest.wake_directive) {
            let Some(session) = source.full() else {
                return Err(source.unavailable().into());
            };
            Some(
                final_message(
                    session,
                    &rest.placed,
                    &rest.unattributed,
                    rest.cleans_text,
                    clean_imports,
                )
                .await,
            )
        } else {
            None
        };
    let nothing_ran = state.state == RunIndexState::Error
        && state.error.as_ref().is_some_and(|error| {
            dispatch.nothing_ran(
                error.provider_code.as_deref(),
                rest.admission_error_detail.as_deref(),
            )
        });
    let facts = RunFacts {
        wait,
        state,
        model_started,
        open_tools: latest.is_some_and(|run| run.open_batch.is_some()),
        admission_error_detail: rest.admission_error_detail,
        nothing_ran,
        interrupt_reason: rest.interrupt_reason,
        wake_directive: rest.wake_directive,
        applied_mid_run,
        final_message,
    };
    // A final message that couldn't be read is read again next time rather than kept refused.
    let complete = !matches!(facts.final_message, Some(Err(_)));
    if let (Some((cache, _)), Some(key)) = (settled, key) {
        if facts.settled() && !predicted && complete {
            if latest.is_some() {
                cache.walks.forget(&key.0);
            }
            cache.put_for(key, facts.clone(), status_at, clean_imports);
        }
    }
    Ok(Some(facts))
}

/// The records of the run `run_id`, from its start on: through its end, or through the session's
/// last record when it is the session's `latest` run. For an id no run started under, the records
/// of the queued send it may name, which may have failed its admission.
async fn run_records<B: SessionBackend>(
    source: &StatusSource<'_, B>,
    run_id: &str,
    latest: Option<&Run>,
) -> Result<Vec<(u64, Record)>, StatusError> {
    // The latest run's start, when the session keeps it in memory, is the one the id index would
    // find: a run id names one run start. Reading it from memory leaves the index unread.
    let kept_start = latest.and_then(|_| source.kept_run_start(run_id));
    let named = match kept_start {
        Some(_) => Vec::new(),
        None => source.find_id(IdKind::RunId, run_id).await?,
    };
    let first = kept_start.or_else(|| {
        named
            .iter()
            .find(|(_, record)| matches!(record, Record::RunStart(_)))
            .map(|(seq, _)| *seq)
    });
    Ok(match (first, latest) {
        // No run started under this id: it may name a queued send that failed its admission.
        (None, _) => {
            source
                .find_id(IdKind::SubmissionId, &format!("sub-{run_id}"))
                .await?
        }
        // The walk reads ids, kinds and counts, so content released from memory stays out.
        (Some(first), Some(_)) => source.records_between(first, u64::MAX, true).await?,
        (Some(first), None) => {
            let last = named
                .iter()
                .filter(|(_, record)| matches!(record, Record::RunEnd(_)))
                .map(|(seq, _)| *seq)
                .max()
                .ok_or_else(|| {
                    damaged(format!(
                        "the run {run_id} has no end, yet a later run started"
                    ))
                })?;
            source.records_between(first, last, true).await?
        }
    })
}

/// How the session's next open ends its unfinished latest run `run`, when the fold alone decides
/// it: the same decision the open makes (`store_actor::recovery_mode`), and the records the run
/// loop then writes (`broca_session_loop::run::seal` and `resume`), folded into `walk`. `None`
/// when the open leaves the run as it is. An end that depends on anything else (a resume that
/// would call the provider or dispatch a call first, or a crash orphan that the open pauses for
/// the restart and continues) is refused `run_end_unrecorded`.
async fn predicted_end<B: SessionBackend>(
    session: &Session<B>,
    run: &Run,
    walk: &mut Walk,
) -> Result<Option<End>, StatusError> {
    use crate::executor::StoreRunMode;
    use broca_core::seal::SealCause;
    let unrecorded = || StatusError::EndUnrecorded {
        run_id: run.run_id.clone(),
    };
    let end = |reason, interrupt_reason, error| End {
        reason,
        usage: run.usage,
        retries_used: run.retries_used,
        interrupt_reason,
        error,
    };
    if broca_session_loop::inert::held_run(run)
        && run.cancel.is_none()
        && broca_session_loop::inert::interruptible(&session.operations)
    {
        use broca_session_loop::inert::{guarded_or_missing, guarded_send};
        for pending in session
            .operations
            .queue
            .iter()
            .filter(|p| p.interrupt && !guarded_send(p))
        {
            let id = &pending.submission_id;
            if let Ok(records) = session.find_id(IdKind::SubmissionId, id).await {
                let current = Record::current_queued_records(&records, id);
                if !guarded_or_missing(current.iter().map(|(_, record)| record)) {
                    close_open_batch(session, run, walk);
                    return Ok(Some(end(RunFinishReason::Cancelled, None, None)));
                }
            }
        }
    }
    match crate::store_actor::recovery_mode(&session.operations) {
        None => Ok(None),
        // The writer must close out a recorded submit or decide whether to resume the cut run.
        // Don't expose the predicted interruption while it can still complete or continue.
        Some(StoreRunMode::Seal(SealCause::CrashOrphan))
            if broca_session_loop::run::continues_after_cut(run)
                || (run.resolution() == Resolution::Resume
                    && walk.structured_output_result.is_some()) =>
        {
            Err(unrecorded())
        }
        Some(StoreRunMode::Seal(SealCause::CrashOrphan)) => {
            if !close_open_batch(session, run, walk) {
                // With no open batch, a tool turn whose calls were never dispatched closes in a
                // batch of its own.
                let planned = session.conversation.open_tool_turn().is_some_and(|open| {
                    open.content.iter().any(|block| {
                        matches!(block, broca_protocol::content::ContentBlock::ToolCall(_))
                    })
                });
                if planned {
                    walk.indeterminate.reset_batch();
                }
            }
            Ok(Some(end(
                RunFinishReason::Interrupted,
                Some("runner_crash".into()),
                Some(broca_core::seal::crash_orphan_error()),
            )))
        }
        Some(StoreRunMode::Resume) if broca_session_loop::inert::held_run(run) => {
            close_open_batch(session, run, walk);
            Ok(Some(end(RunFinishReason::Cancelled, None, None)))
        }
        Some(StoreRunMode::Resume) => match run.resolution() {
            // The run's last step ended it; the resume writes only its end.
            Resolution::Idle(reason) => Ok(Some(end(reason, None, None))),
            // A cancel waits on a run whose calls may have run: the resume closes them and ends
            // the run interrupted, sending nothing.
            Resolution::Interrupted(_) => {
                close_open_batch(session, run, walk);
                Ok(Some(end(RunFinishReason::Interrupted, None, None)))
            }
            // The resume checks the provider's renderer and may send the step again before it
            // reaches the cancel.
            _ => Err(unrecorded()),
        },
        Some(_) => Err(unrecorded()),
    }
}

/// Folds into `walk` the outcomes a crash resume records for the run's open batch, sending
/// nothing: a call sent with no result recorded has an unknown outcome, and every other unanswered
/// call didn't run. `false` when the run has no open batch.
fn close_open_batch<B: SessionBackend>(session: &Session<B>, run: &Run, walk: &mut Walk) -> bool {
    let Some(batch) = run.open_batch.as_ref() else {
        return false;
    };
    let calls = session
        .conversation
        .open_tool_turn()
        .into_iter()
        .flat_map(|open| open.content.iter())
        .filter_map(|block| match block {
            broca_protocol::content::ContentBlock::ToolCall(call) => Some(&call.tool_call_id),
            _ => None,
        });
    for id in calls {
        let unknown = match batch.state_of(id) {
            Some(CallState::Dispatched) => true,
            Some(
                CallState::NotSent
                | CallState::HeldSuccessor
                | CallState::ProviderHeld
                | CallState::Sleeping,
            ) => false,
            Some(CallState::Terminated) | None => continue,
        };
        walk.indeterminate.record_dispatch_terminal(id, unknown);
    }
    true
}

/// The final message of a completed run that placed the messages `placed` (ordinal to id): the
/// last assistant message of the transcript as it stood when the run ended. `cleans_text` says
/// whether the run's tag rules clean the text of the messages it wrote.
///
/// A run that placed no message of its own, as an import's seeded run, ended with the
/// transcript as the run-less messages placed while it was active (`unattributed`) left it.
/// Its final message is the transcript's last assistant message among those messages, which
/// the run did not write. Only those messages are searched: a run that placed messages of its
/// own is answered from them alone, and the search never reaches a message placed before the
/// run started.
async fn final_message<B: SessionBackend>(
    session: &Session<B>,
    placed: &std::collections::BTreeMap<u64, String>,
    unattributed: &std::collections::BTreeMap<u64, String>,
    cleans_text: bool,
    clean_imports: bool,
) -> Result<broca_wire::FinalMessage, FinalError> {
    let read = |error: SessionError| FinalError::Damaged(format!("{error:?}"));
    // The lowest ordinal the search may read: the run's first run-less message when it placed
    // none of its own, else the transcript's start.
    let (placed, cleans_text, floor) = match unattributed.keys().next() {
        Some(&first) if placed.is_empty() => (unattributed, false, first),
        _ => (placed, cleans_text, session.first_ordinal()),
    };
    let Some((&last, _)) = placed.iter().next_back() else {
        return Err(FinalError::Damaged(
            "the completed run placed no message".into(),
        ));
    };
    let mut at = last;
    loop {
        let from = at.saturating_sub(31).max(floor);
        let entries = session
            .entries(from, usize::try_from(at - from + 1).unwrap_or(usize::MAX))
            .await
            .map_err(read)?;
        if at == last && entries.last().map(|entry| entry.ordinal) != Some(last) {
            return Err(FinalError::Reverted);
        }
        for entry in entries.iter().rev() {
            let mid = entry.state.facts.as_ref().map(|facts| facts.mid.as_str());
            if placed
                .get(&entry.ordinal)
                .is_some_and(|expected| Some(expected.as_str()) != mid)
            {
                return Err(FinalError::Reverted);
            }
            if entry.message.role == broca_protocol::content::Role::Assistant {
                let facts = entry.state.facts.as_ref().ok_or_else(|| {
                    FinalError::Damaged(format!("message {} has no entry facts", entry.ordinal))
                })?;
                // The message's tag rules aren't attached to it here. Its entry facts say
                // whether the run that wrote it cleans the model's text on a session on the
                // current compaction contract; on a session converted from an older one, the
                // writing run's frozen rules say it.
                let ours = placed.contains_key(&entry.ordinal);
                let served = crate::store_exposure::served_message(
                    &entry.message,
                    crate::store_exposure::clean_entry(facts, clean_imports).or_else(|| {
                        (ours && cleans_text).then(|| facts.reply_cleaning.unwrap_or_default())
                    }),
                );
                return Ok(broca_wire::FinalMessage {
                    ordinal: entry.ordinal,
                    mid: facts.mid.clone(),
                    // `served` is already cleaned where its reply is, so the join adds no cleaning.
                    text: crate::serve::joined_text(&served),
                });
            }
        }
        if from == floor {
            return Err(FinalError::NoAssistantMessage);
        }
        at = from - 1;
    }
}

/// The no-run `status` of a store session that no actor holds asks the actor anyway when its
/// latest run has open-time recovery, or when queued work can drain: the same decision as a
/// caller read. Pauses without recoverable work and already parked held waits need no actor.
pub async fn status_needs_actor(
    registry: &crate::LineageRegistry,
    store: &crate::store_open::StoreRuntime,
    key: &broca_protocol::BindIdentity,
) -> Result<bool, crate::registry::OpenError> {
    let Some(session) = registry.repaired_view(store, key, "run.status").await? else {
        return Ok(false);
    };
    Ok(crate::store_actor::recovery_changes_reads(
        &session.operations,
    ))
}

/// A read of a store session's run and send facts, served by its actor when one holds it open,
/// else from the session as stored (see `store_reads`).
pub struct StoreRead<'a> {
    pub store: &'a crate::store_open::StoreRuntime,
    pub key: &'a broca_protocol::BindIdentity,
    registry: &'a crate::LineageRegistry,
}

impl<'a> StoreRead<'a> {
    /// A read of the session `key` kept in `store`, under `registry`'s slots.
    pub fn new(
        store: &'a crate::store_open::StoreRuntime,
        key: &'a broca_protocol::BindIdentity,
        registry: &'a crate::LineageRegistry,
    ) -> Self {
        Self {
            store,
            key,
            registry,
        }
    }
}

impl StoreRead<'_> {
    /// `run.admission` reads the requested run, not the session's latest baseline.
    pub async fn run_admission(
        &self,
        run_id: &RunId,
    ) -> Result<Option<broca_wire::RunAdmissionResponse>, crate::serve::ServeError> {
        self.store
            .read(
                self.registry,
                self.key,
                crate::store_reads::query::RunAdmission(run_id.clone()),
            )
            .await?
            .unwrap_or(Ok(None))
    }

    /// `run.status` for the run `run_id`: its own status, `unknown` when no run carries the id.
    pub async fn run_status(
        &self,
        run_id: &RunId,
    ) -> Result<broca_wire::RunStatusResponse, crate::serve::ServeError> {
        self.store
            .read(
                self.registry,
                self.key,
                crate::store_reads::query::RunStatus(run_id.clone()),
            )
            .await?
            .unwrap_or(Ok(broca_wire::RunStatusResponse::Unknown))
    }

    /// `run.status` for the run id `run_id` as the wire answers it (see
    /// [`Reader::run_status_reply`]).
    pub async fn run_status_reply(
        &self,
        run_id: &RunId,
    ) -> Result<broca_wire::RunStatusReply, crate::serve::ServeError> {
        self.store
            .read(
                self.registry,
                self.key,
                crate::store_reads::query::RunStatusReply(run_id.clone()),
            )
            .await?
            .unwrap_or(Ok(broca_wire::RunStatusResponse::Unknown.into()))
    }

    /// `run.result` for the run `run_id` (see [`Reader::run_result`]).
    pub async fn run_result(
        &self,
        run_id: &RunId,
    ) -> Result<broca_wire::RunResultResponse, crate::serve::ServeError> {
        self.store
            .read(
                self.registry,
                self.key,
                crate::store_reads::query::RunResult(run_id.clone()),
            )
            .await?
            .unwrap_or_else(|| Err(crate::serve::ServeError::UnknownRun(run_id.0.clone())))
    }

    /// `run.tool_calls` (see `store_tool_calls::run_tool_calls`).
    pub async fn run_tool_calls(
        &self,
        request: cortexkit_role_llm_runner::tool_calls::ToolCallsRequest,
    ) -> Result<cortexkit_role_llm_runner::tool_calls::ToolCallsPage, crate::serve::ServeError>
    {
        let run_id = request.run_id.clone();
        self.store
            .read(
                self.registry,
                self.key,
                crate::store_reads::query::RunToolCalls(request),
            )
            .await?
            .unwrap_or(Err(crate::serve::ServeError::UnknownRun(run_id)))
    }

    /// `send.status` and `session.send_status` (see [`Reader::send_status`]).
    pub async fn send_status(
        &self,
        assigned: Option<RunId>,
        send_id: &str,
        principal: Option<&broca_protocol::BindPrincipal>,
    ) -> Result<broca_wire::SendReplyWire, crate::serve::ServeError> {
        self.store
            .read(
                self.registry,
                self.key,
                crate::store_reads::query::SendStatus {
                    assigned,
                    send_id: send_id.to_owned(),
                    principal: principal.cloned(),
                    include_replaced: false,
                    recheck_access: false,
                },
            )
            .await?
            .unwrap_or(Err(crate::serve::ServeError::UnknownSend))
    }

    pub(crate) async fn read_send_status(
        &self,
        assigned: Option<RunId>,
        send_id: &str,
        principal: Option<&broca_protocol::BindPrincipal>,
        opening_agent_id: Option<&broca_session_store::OpeningAgentId>,
        caller_status: bool,
        recheck_access: bool,
    ) -> Result<Option<broca_wire::SendReplyWire>, crate::serve::ServeError> {
        use crate::serve::ServeError;
        use crate::store_reads::{StoreReadReply, StoreReadRequest};
        let request = StoreReadRequest::SendStatus {
            assigned,
            send_id: send_id.to_owned(),
            principal: principal.cloned(),
            include_replaced: caller_status && self.store.has_outgoing_receipts(),
            recheck_access,
        };
        match self
            .store
            .read_raw(self.registry, self.key, request)
            .await?
        {
            None => Ok(None),
            Some(StoreReadReply::SendStatus(reply)) => reply.map(Some),
            Some(StoreReadReply::SendStatusMiss {
                chat,
                stored_name,
                senders,
            }) => {
                // Incomplete projections and actor reads that need storage are discarded
                // before a miss reaches this point.
                let matched = self.store.outgoing_receipts().is_some_and(|snapshot| {
                    snapshot
                        .select_names(&chat, stored_name.known(), opening_agent_id)
                        .matches_send(
                            &crate::session_cmd::SendKey::SendId(send_id.into()),
                            principal,
                            outgoing::SenderList::Accepted(&senders),
                        )
                        == Ok(true)
                });
                Err(if matched {
                    ServeError::ReplacedChatOutcomeUnknown
                } else if matches!(stored_name, outgoing::StoredName::MissingRequired) {
                    damaged("the session head requires an opening agent ID that could not be read")
                        .serve(&chat, None)
                } else {
                    ServeError::UnknownSend
                })
            }
            Some(_) => Err(crate::store_reads::mismatched()),
        }
    }

    /// `session.baseline`, answered only to the session's owner: `not_yet` before the session's
    /// first run, else what it froze and the plan changes it took since, with the first run's
    /// prompt-cache declaration.
    pub async fn baseline(
        &self,
        principal: Option<&broca_protocol::BindPrincipal>,
        scope: &broca_protocol::SendScope,
    ) -> Result<broca_wire::BaselineReply, crate::serve::ServeError> {
        use crate::serve::ServeError;
        let facts = match self
            .store
            .read(self.registry, self.key, crate::store_reads::query::Baseline)
            .await?
        {
            // The session's creation never committed, so nothing has been frozen yet.
            None => None,
            Some(facts) => facts.map_err(|error| {
                tracing::warn!(session = ?self.key, ?error, "read the session's baseline");
                ServeError::Open(
                    "broca could not read this session's original settings. Try again. If it keeps failing, broca's log has the cause.".into(),
                    None,
                )
            })?,
        };
        let Some(facts) = facts else {
            return Ok(broca_wire::BaselineReply::not_yet());
        };
        let (frozen, first) = &facts.first_run;
        if let Some(mismatch) =
            crate::serve::owner_mismatch(frozen.as_ref(), first.as_ref(), principal, scope)
        {
            return Err(ServeError::ScopeRefused(
                broca_core::ScopeRefusal::OwnerMismatch(Box::new(mismatch)),
            ));
        }
        let mut baseline = facts.baseline;
        baseline.cache = facts
            .first_config
            .as_ref()
            .and_then(|config| self.registry.cache_declaration(config))
            .map(|declaration| declaration.to_wire());
        Ok(broca_wire::BaselineReply::ready(baseline))
    }
}

/// Serves run and send facts from a loaded session kept in the session store: the module through
/// [`StoreRead`], and the converter's check over a converted session.
#[derive(Clone)]
pub struct Reader<'a> {
    pub labels: crate::store_awaits::Labels,
    /// The deployment's setup parts, which a run's start names.
    pub parts: &'a dyn Parts,
    /// Whether a store actor holds the session, so an unfinished run is running (see
    /// [`run_facts`]).
    pub live: bool,
    /// Where finished runs' facts are kept, and the session's address that keys them.
    pub settled: Option<(&'a SettledRuns, &'a str)>,
    /// The session's id, which a reply too large to send names.
    pub session_name: &'a str,
    /// The in-flight model step of the run the session's actor is running, served as `step` for
    /// an active run. `None` where no actor answers.
    pub live_step: Option<&'a crate::store_reads::LiveStep>,
}

impl Reader<'_> {
    /// Point-read the run's start through its run-id index; no transcript walk is needed.
    pub async fn run_admission<B: SessionBackend>(
        &self,
        session: &Session<B>,
        run_id: &RunId,
    ) -> Result<Option<broca_wire::RunAdmissionResponse>, crate::serve::ServeError> {
        let key = self.settled.map(|(cache, addr)| {
            let key = (
                addr.to_owned(),
                session.head().incarnation.0,
                session.head().history_version,
                run_id.0.clone(),
            );
            (cache, key)
        });
        if let Some((cache, key)) = &key {
            if let Some(answer) = cache.admission(key) {
                return Ok(Some((*answer).clone()));
            }
        }
        let Some(start) = session.find_run_start(&run_id.0).await.map_err(|error| {
            StatusError::from(error).serve(&session.head().triple, Some(&run_id.0))
        })?
        else {
            return Ok(None);
        };
        let admission =
            broca_session_loop::run::admission_of_start(&start, self.parts).map_err(|error| {
                damaged(format!("the run's admission: {error:?}"))
                    .serve(&session.head().triple, Some(&run_id.0))
            })?;
        let answer = crate::run_admission::response(
            &start.run_id,
            start.session_class.clone(),
            start.ts_ms.ok_or_else(|| {
                damaged("the run's start has no timestamp")
                    .serve(&session.head().triple, Some(&run_id.0))
            })?,
            broca_wire::RunAdmissionStorage::Store,
            admission.manifest.as_deref(),
            admission.send.principal.as_ref(),
            admission.send.scope.as_ref(),
        )?;
        if let Some((cache, key)) = key {
            cache.keep_admission(key, answer.clone());
        }
        Ok(Some(answer))
    }

    async fn facts<B: SessionBackend>(
        &self,
        session: &Session<B>,
        run_id: &str,
    ) -> Result<Option<RunFacts>, StatusError> {
        self.facts_from(&StatusSource::session(session), run_id, false)
            .await
    }

    async fn facts_from<B: SessionBackend>(
        &self,
        source: &StatusSource<'_, B>,
        run_id: &str,
        status_only: bool,
    ) -> Result<Option<RunFacts>, StatusError> {
        let mut facts = run_facts_from(
            source,
            self.parts,
            run_id,
            self.live,
            self.settled,
            self.settled.map(|(settled, addr)| (&settled.walks, addr)),
            status_only,
        )
        .await?;
        if let Some(facts) = &mut facts {
            facts.wait.set_labels(self.labels.clone());
        }
        Ok(facts)
    }

    /// The run's `run.status` from its facts, with the actor's in-flight step when the run is
    /// the one the actor is running and still active.
    fn status(
        &self,
        facts: Option<RunFacts>,
        run_id: &str,
        operations: &broca_session_store::fold::operations::Operations,
    ) -> Result<broca_wire::RunStatusResponse, crate::serve::ServeError> {
        let live_step = self
            .live_step
            .filter(|live| live.run_id == run_id)
            .and_then(|live| live.step.clone());
        let mut status = status_response(facts, run_id, live_step)?;
        if let Some(change) = operations
            .run
            .as_ref()
            .filter(|run| run.run_id == run_id)
            .and_then(|run| {
                crate::model_change::visible_wait(
                    run,
                    operations
                        .plan
                        .as_ref()
                        .map_or(0, |plan| plan.accepted_generation),
                )
            })
        {
            use broca_wire::RunStatusResponse;
            match &mut status {
                RunStatusResponse::Active { model_change, .. }
                | RunStatusResponse::Paused { model_change, .. } => {
                    *model_change = Some(Box::new(change))
                }
                _ => {}
            }
            return crate::serve::checked_run_status(status, run_id);
        }
        Ok(status)
    }

    /// `run.status` for the run `run_id`: its own status, `unknown` when no run carries the id.
    pub async fn run_status<B: SessionBackend>(
        &self,
        session: &Session<B>,
        run_id: &RunId,
    ) -> Result<broca_wire::RunStatusResponse, crate::serve::ServeError> {
        self.run_status_from(&StatusSource::session(session), run_id, false)
            .await
    }

    pub(crate) async fn run_status_from<B: SessionBackend>(
        &self,
        source: &StatusSource<'_, B>,
        run_id: &RunId,
        status_only: bool,
    ) -> Result<broca_wire::RunStatusResponse, crate::serve::ServeError> {
        let facts = self
            .facts_from(source, &run_id.0, status_only)
            .await
            .map_err(|error| error.serve(&source.head().triple, Some(&run_id.0)))?;
        self.status(facts, &run_id.0, source.operations())
    }

    /// `run.status` for the run id `run_id` as the wire answers it: the run's status, or, for a
    /// run id a queued send was minted from and no run carries, what became of that send.
    pub async fn run_status_reply<B: SessionBackend>(
        &self,
        session: &Session<B>,
        run_id: &RunId,
    ) -> Result<broca_wire::RunStatusReply, crate::serve::ServeError> {
        self.run_status_reply_from(&StatusSource::session(session), run_id, false)
            .await
    }

    pub(crate) async fn run_status_reply_from<B: SessionBackend>(
        &self,
        source: &StatusSource<'_, B>,
        run_id: &RunId,
        status_only: bool,
    ) -> Result<broca_wire::RunStatusReply, crate::serve::ServeError> {
        use broca_core::delivery_order::QueuedSendFate;
        use broca_wire::{QueuedSendState, RunStatusReply};
        let refused = |error: StatusError| error.serve(&source.head().triple, Some(&run_id.0));
        if let Some(facts) = self
            .facts_from(source, &run_id.0, status_only)
            .await
            .map_err(refused)?
        {
            return self
                .status(Some(facts), &run_id.0, source.operations())
                .map(Into::into);
        }
        // No run carries this id. It may still be the id a queued send was minted from, which
        // callers poll until the send is a run; the session's records say what became of it.
        Ok(
            match queued_send_fate_from(source, &run_id.0)
                .await
                .map_err(refused)?
            {
                None => broca_wire::RunStatusResponse::Unknown.into(),
                Some(QueuedSendFate::Pending) => RunStatusReply::Send(QueuedSendState::Pending),
                Some(QueuedSendFate::Ended(reason)) => RunStatusReply::Send(match reason {
                    broca_records::record::SendEndReason::Superseded { .. } => {
                        QueuedSendState::Superseded
                    }
                    broca_records::record::SendEndReason::Expired => QueuedSendState::Expired,
                    // The run's error is in the same record and answered above, so only a record
                    // that lost it gets here.
                    broca_records::record::SendEndReason::CatalogWithdrawn
                    | broca_records::record::SendEndReason::RoutingRefused
                    | broca_records::record::SendEndReason::StartRefused
                    | broca_records::record::SendEndReason::SpendLimitReached
                    | broca_records::record::SendEndReason::CredentialVaultUnavailable
                    | broca_records::record::SendEndReason::SelectionChanged
                    // Nothing says whether a send in a damaged log was delivered.
                    | broca_records::record::SendEndReason::DeliveryUnknown => {
                        QueuedSendState::Unknown
                    }
                }),
                Some(QueuedSendFate::Retracted) => RunStatusReply::Send(QueuedSendState::Retracted),
                // Delivered into a run that was already going: the send is part of that run now,
                // so its status is that run's, with the send's receipt.
                Some(QueuedSendFate::Delivered { run_id: into, .. }) => RunStatusReply::Run {
                    status: Box::new(self.run_status_from(source, &into, status_only).await?),
                    delivered: Some(
                        SendLookup { source }
                            .message_receipt(run_id)
                            .await
                            .map_err(refused)?
                            .unwrap_or_else(|| receipt::names_the_run(&into)),
                    ),
                },
                // A run naming the send started: the lookup above found no run with this id, so it
                // started under another, which the send's own receipt names.
                Some(QueuedSendFate::Started) => broca_wire::RunStatusResponse::Unknown.into(),
            },
        )
    }

    /// `run.result` for the run `run_id`: its state and, once it completed, its final message.
    pub async fn run_result<B: SessionBackend>(
        &self,
        session: &Session<B>,
        run_id: &RunId,
    ) -> Result<broca_wire::RunResultResponse, crate::serve::ServeError> {
        use crate::serve::ServeError;
        let unknown = || ServeError::UnknownRun(run_id.0.clone());
        let refused = |error: StatusError| error.serve(&session.head().triple, Some(&run_id.0));
        let facts = self
            .facts(session, &run_id.0)
            .await
            .map_err(refused)?
            .ok_or_else(unknown)?;
        let awaits = facts
            .wait
            .snapshot(crate::store_awaits::now_ms(), None, None, None)
            .awaits;
        let RunFacts {
            state,
            admission_error_detail,
            nothing_ran,
            interrupt_reason,
            wake_directive,
            final_message,
            ..
        } = facts;
        let auth_selection = crate::serve::frozen_auth_selection(&state);
        let detail = state.budget_detail.clone();
        let context_ceiling = state.context_ceiling.clone();
        let structured_output = state.structured_output.clone();
        let usage = (!crate::store_head::terminal_error::omit_usage(
            state.error.as_ref(),
            admission_error_detail.as_deref(),
            state.run_usage.steps,
        ))
        .then(|| state.run_usage.clone());
        let finish = state.finish.clone();
        let spend_limit = state.spend_limit.clone();
        let status = crate::serve::run_status_response_with_reader_policy(Some(state), false);
        let (state, mut reason, error) = crate::serve::result_state(status).ok_or_else(unknown)?;
        if state == "interrupted" {
            reason = interrupt_reason;
        }
        let show_awaits = state == "error"
            || (state == "paused"
                && reason.as_deref()
                    == Some(broca_protocol::PauseReason::SpendingUnsettled.as_str()));
        let mut directives = None;
        let final_message = if state == "completed" {
            let message = final_message
                .ok_or_else(|| refused(damaged("a completed run's final message wasn't read")))?
                .map_err(|error| error.serve(&session.head().triple, &run_id.0))?;
            if wake_directive {
                directives = crate::serve::wake_directives(&message.text);
            }
            Some(message)
        } else {
            None
        };
        crate::serve::checked_run_result(
            broca_wire::RunResultResponse {
                awaits: if show_awaits { awaits } else { None },
                finish: if matches!(state.as_str(), "active" | "paused") {
                    None
                } else {
                    finish
                },
                auth_selection,
                directives,
                usage,
                detail,
                context_ceiling,
                run_id: run_id.0.clone(),
                state,
                reason,
                spend_limit,
                error: error.map(|error| {
                    error
                        .with_admission_detail(admission_error_detail)
                        .with_nothing_ran(nothing_ran)
                }),
                final_message,
                structured_output,
            },
            self.session_name,
        )
    }
}

/// A run's `run.status` from its facts. `live_step` is the
/// in-flight step an active run serves, from the actor running it.
pub(crate) fn status_response(
    facts: Option<RunFacts>,
    run_id: &str,
    live_step: Option<broca_protocol::provider::InFlightStep>,
) -> Result<broca_wire::RunStatusResponse, crate::serve::ServeError> {
    use broca_wire::RunStatusResponse;
    let Some(mut facts) = facts else {
        return Ok(RunStatusResponse::Unknown);
    };
    if facts.state.state == RunIndexState::Active {
        facts.state.live_step = live_step;
    }
    let wait = facts.wait.snapshot(
        crate::store_awaits::now_ms(),
        facts
            .state
            .live_step
            .as_ref()
            .and_then(|step| step.retry_awaits.as_deref()),
        facts
            .state
            .ceiling_deadline_ms
            .or(facts.state.ride_wait_deadline_ms),
        None,
    );
    if matches!(
        facts.state.state,
        RunIndexState::Active | RunIndexState::Paused
    ) && wait.reason.is_some()
    {
        facts.state.state = if wait.state == "paused" {
            RunIndexState::Paused
        } else {
            RunIndexState::Active
        };
    }
    let omit_usage = crate::store_head::terminal_error::omit_usage(
        facts.state.error.as_ref(),
        facts.admission_error_detail.as_deref(),
        facts.state.run_usage.steps,
    );
    let mut response =
        crate::serve::run_status_response_with_reader_policy(Some(facts.state), false);
    match &mut response {
        RunStatusResponse::Active {
            awaits,
            reason,
            step,
            deadline_ms,
            held_calls,
            ..
        } => {
            *awaits = wait.awaits;
            if wait.reason.is_some() {
                *reason = wait.reason;
            }
            use broca_wire::ReportedStep;
            use cortexkit_role_llm_runner::run::{RunStatusStep, RunStatusStepPhase as Phase};
            let preparing = || Phase::Unknown("preparing".into());
            if !facts.model_started && step.is_none() {
                return crate::serve::checked_run_status(response, run_id);
            }
            if deadline_ms.is_some()
                && matches!(
                    reason.as_deref(),
                    Some("context_ceiling_wait" | "compaction_wait")
                )
            {
                *step = Some(ReportedStep::Phase(RunStatusStep::new(Phase::Waiting)));
            } else if let Some(ReportedStep::Live(live)) = step {
                live.liveness.phase.get_or_insert_with(preparing);
            } else {
                let phase = if facts.open_tools || !held_calls.is_empty() {
                    Phase::RunningTools
                } else {
                    preparing()
                };
                *step = Some(ReportedStep::Phase(RunStatusStep::new(phase)));
            }
        }
        RunStatusResponse::Paused {
            awaits,
            resume_not_before_ms,
            ..
        } => {
            *awaits = wait.awaits;
            *resume_not_before_ms = resume_not_before_ms.or_else(|| facts.wait.account_resume_ms());
        }
        RunStatusResponse::Error {
            error,
            awaits,
            usage,
            ..
        } => {
            *awaits = wait.awaits;
            if omit_usage {
                *usage = None;
            }
            *error = error.take().map(|error| {
                error
                    .with_admission_detail(facts.admission_error_detail)
                    .with_nothing_ran(facts.nothing_ran)
            });
        }
        RunStatusResponse::Interrupted { reason, .. } => *reason = facts.interrupt_reason,
        RunStatusResponse::Completed { directives, .. } if facts.wake_directive => {
            *directives = facts
                .final_message
                .and_then(Result::ok)
                .and_then(|message| crate::serve::wake_directives(&message.text));
        }
        _ => {}
    }
    crate::serve::checked_run_status(response, run_id)
}

/// What became of the queued send minted from `run_id` (submission `sub-<run_id>`), from the
/// records naming that submission: the first record that settles it wins. `None` when no queued
/// send has that submission.
pub async fn queued_send_fate<B: SessionBackend>(
    session: &Session<B>,
    run_id: &str,
) -> Result<Option<broca_core::delivery_order::QueuedSendFate>, StatusError> {
    queued_send_fate_from(&StatusSource::session(session), run_id).await
}

pub(crate) mod spending_end;
type ObservedQueuedFate = (
    broca_core::delivery_order::QueuedSendFate,
    Option<spending_end::Projection>,
);

impl<B: SessionBackend> StatusSource<'_, B> {
    fn pending_queued_records<'r>(
        &self,
        records: &'r [(u64, Record)],
        submission_id: &str,
    ) -> Option<&'r [(u64, Record)]> {
        self.operations().pending_queued_records(
            records,
            submission_id,
            self.head()
                .features
                .iter()
                .any(|name| name == broca_records::floor::SELECTED_TURN_FEATURE),
        )
    }
}

async fn queued_send_fate_from<B: SessionBackend>(
    source: &StatusSource<'_, B>,
    run_id: &str,
) -> Result<Option<broca_core::delivery_order::QueuedSendFate>, StatusError> {
    Ok(observed_queued_fate(source, run_id)
        .await?
        .map(|(fate, _)| fate))
}

async fn observed_queued_fate<B: SessionBackend>(
    source: &StatusSource<'_, B>,
    run_id: &str,
) -> Result<Option<ObservedQueuedFate>, StatusError> {
    use broca_core::delivery_order::QueuedSendFate;
    let submission = format!("sub-{run_id}");
    if source.operations().bound_send(&submission).is_some() {
        return Ok(Some((QueuedSendFate::Pending, None)));
    }
    let mut records = source.find_id(IdKind::SubmissionId, &submission).await?;
    if let Some(current) = source.pending_queued_records(&records, &submission) {
        if !current
            .iter()
            .any(|(_, record)| matches!(record, Record::QueuedSend(_)))
        {
            return Err(damaged(format!(
                "the queued send {submission} has no request record"
            )));
        }
        return Ok(Some((QueuedSendFate::Pending, None)));
    }
    // A send that started its own run directly is named by that run's start.
    records.extend(
        source
            .find_id(IdKind::RunId, run_id)
            .await?
            .into_iter()
            .filter(|(_, record)| matches!(record, Record::RunStart(_))),
    );
    records.sort_by_key(|(seq, _)| *seq);
    records.dedup_by_key(|(seq, _)| *seq);
    let mut fate = None;
    for (_, record) in records {
        let mut spending = None;
        let settled = match &record {
            Record::QueuedSend(send) if send.submission_id == submission => {
                fate.get_or_insert((QueuedSendFate::Pending, None));
                continue;
            }
            Record::Delivery(delivery) if delivery.submission_id == submission => {
                QueuedSendFate::Delivered {
                    run_id: RunId(delivery.run_id.clone()),
                    mode: decode(&Value::String(delivery.mode.clone()), "a delivery's mode")?,
                }
            }
            Record::RunStart(start)
                if start.run_id == run_id
                    || start.submission_id.as_deref() == Some(submission.as_str()) =>
            {
                QueuedSendFate::Started
            }
            Record::SendEnded(ended) if ended.submission_id == submission => {
                QueuedSendFate::Ended(end_reason(ended.reason.as_ref().unwrap_or(&Value::Null))?)
            }
            Record::Retraction(retraction) if retraction.submission_id == submission => {
                match &retraction.ended {
                    Some(ended) => {
                        let reason = end_reason(&ended.reason)?;
                        spending =
                            spending_end::project(&reason, retraction.failure.as_ref(), run_id);
                        QueuedSendFate::Ended(reason)
                    }
                    None => QueuedSendFate::Retracted,
                }
            }
            _ => continue,
        };
        match fate {
            None | Some((QueuedSendFate::Pending, _)) => fate = Some((settled, spending)),
            Some(_) => {}
        }
    }
    if let Some((
        QueuedSendFate::Ended(broca_records::record::SendEndReason::SpendLimitReached),
        spending @ None,
    )) = &mut fate
    {
        *spending = source
            .find_id(IdKind::RunId, run_id)
            .await?
            .iter()
            .find_map(|(_, record)| {
                let Record::RunEnd(end) = record else {
                    return None;
                };
                (end.run_id == run_id).then_some(())?;
                spending_end::from_run_error(&end.error.as_ref()?.parse())
            });
    }
    Ok(fate)
}

/// The records `send.status` reads a send's fate from, looked up by id as they are needed: a
/// send's queued submission, the run it started, and a steer sent under its key.
struct SendLookup<'a, 'b, B: SessionBackend> {
    source: &'a StatusSource<'b, B>,
}

/// Whether the caller sent what `access` names: see [`authorization_own_from`].
pub(crate) async fn authorization_own<B: SessionBackend>(
    session: &Session<B>,
    parts: &dyn Parts,
    access: &crate::reader_admission::ReadAccess,
    deletion_generation: u64,
) -> Result<bool, crate::serve::ServeError> {
    let named = match (&access.send, &access.run) {
        (Some((_, send_id)), _) => send_id,
        (None, Some(run)) => &run.0,
        (None, None) => return Ok(false),
    };
    let Some(broca_protocol::BindPrincipal::Reserved { .. }) = access.principal else {
        return Ok(false);
    };
    let senders = broca_session_loop::plan::senders(&session.operations, parts)
        .map_err(|error| plan_unreadable(&session.head().triple, named, error))?;
    authorization_own_from(
        &StatusSource::session(session).with_deletion_generation(deletion_generation),
        access,
        &senders,
    )
    .await
}

/// Whether the caller sent what `access` names: a send recorded for it or for the one
/// predecessor its current plan names with `succeeds`, or the message that opened the run.
pub(crate) async fn authorization_own_from<B: SessionBackend>(
    source: &StatusSource<'_, B>,
    access: &crate::reader_admission::ReadAccess,
    senders: &[cortexkit_role_llm_runner::delivery_order::PlanSender],
) -> Result<bool, crate::serve::ServeError> {
    let principal = access.principal.as_ref();
    match (&access.send, &access.run) {
        (Some((assigned, send_id)), _) => {
            authorization_own_send_from(source, assigned.as_ref(), send_id, principal, senders)
                .await
        }
        (None, Some(run)) => authorization_opened_run(source, run, principal, senders).await,
        (None, None) => Ok(false),
    }
}

/// Whether the caller's own message opened `run`. A message that only joined it doesn't count.
async fn authorization_opened_run<B: SessionBackend>(
    source: &StatusSource<'_, B>,
    run: &RunId,
    principal: Option<&broca_protocol::BindPrincipal>,
    senders: &[cortexkit_role_llm_runner::delivery_order::PlanSender],
) -> Result<bool, crate::serve::ServeError> {
    use broca_protocol::BindPrincipal::Reserved;
    let Some(Reserved { module_id: caller }) = authorization_send_granted(principal, senders)
    else {
        return Ok(false);
    };
    let lookup = SendLookup { source };
    let failed = |error: StatusError| error.serve(&source.head().triple, Some(&run.0));
    if lookup.run_start(run).await.map_err(failed)?.is_none() {
        return Ok(false);
    }
    let sender = lookup.recorded_sender(run).await.map_err(failed)?;
    Ok(matches!(sender, Some(Reserved { module_id })
        if broca_protocol::same_module(&module_id, caller)))
}

async fn authorization_own_send_from<B: SessionBackend>(
    source: &StatusSource<'_, B>,
    assigned: Option<&RunId>,
    send_id: &str,
    principal: Option<&broca_protocol::BindPrincipal>,
    senders: &[cortexkit_role_llm_runner::delivery_order::PlanSender],
) -> Result<bool, crate::serve::ServeError> {
    let Some(sender) = authorization_send_granted(principal, senders) else {
        return Ok(false);
    };
    let lookup = SendLookup { source };
    let Ok((run, recorded)) = lookup
        .retry_run_id(assigned, send_id, sender, senders)
        .await
        .map_err(|error| error.serve(&source.head().triple, None))?
    else {
        return Ok(false);
    };
    Ok(lookup
        .recorded_sender(&run)
        .await
        .map_err(|error| error.serve(&source.head().triple, Some(&run.0)))?
        .as_ref()
        == Some(&recorded))
}

/// Only a named, attested sender can present an own-send proof.
pub(crate) fn authorization_send_granted<'a>(
    principal: Option<&'a broca_protocol::BindPrincipal>,
    senders: &[cortexkit_role_llm_runner::delivery_order::PlanSender],
) -> Option<&'a broca_protocol::BindPrincipal> {
    let sender @ broca_protocol::BindPrincipal::Reserved { module_id } = principal? else {
        return None;
    };
    senders
        .iter()
        .any(|entry| broca_protocol::same_module(module_id, &entry.module))
        .then_some(sender)
}

fn plan_unreadable(
    triple: &broca_session_store::head::SessionTriple,
    send_id: &str,
    error: String,
) -> crate::serve::ServeError {
    tracing::warn!(session = ?triple, %send_id, ?error, "read the session's sender plan");
    crate::serve::ServeError::Transient(
        "broca could not read this session's plan. Try again.".into(),
    )
}

/// The run id a send by a plan-named module `sender` under `send_id` takes, and the sender its
/// retry answers for: the run id the `send_id` derives (`base`) while no other sender's send
/// holds it, else one qualified by the sender's module, so two senders reusing a `send_id` never
/// answer each other's sends. A successor the plan names answers for its predecessor's send. The
/// same rule `send.status` reads a receipt by.
/// A malformed sender declaration still looks up the ordinary receipt using an empty list, but
/// returns `None` for the list so the displaced-send check cannot infer there is no predecessor.
pub(crate) async fn sender_send_run_id<B: SessionBackend>(
    session: &Session<B>,
    parts: &dyn Parts,
    assigned: Option<&RunId>,
    send_id: &str,
    sender: &broca_protocol::BindPrincipal,
    deletion_generation: u64,
    forgotten: Option<u64>,
) -> Result<(RunId, Option<Vec<PlanSender>>), PartReadError> {
    let senders = read_checked(parts, |parts| {
        let manifest = broca_session_loop::plan::sender_manifest(&session.operations, parts)?;
        Ok::<_, String>(match manifest.as_deref() {
            Some(manifest) => outgoing::declared_senders(manifest).ok(),
            None => Some(Vec::new()),
        })
    })?;
    let source = StatusSource::session(session)
        .with_deletion_generation(deletion_generation)
        .with_forgotten_generation(forgotten);
    let (run_id, _) = SendLookup { source: &source }
        .retry_run_id(
            assigned,
            send_id,
            sender,
            senders.as_deref().unwrap_or_default(),
        )
        .await?
        .map_err(PartReadError::Damaged)?;
    Ok((run_id, senders))
}

pub(crate) async fn base_send_run_id<B: SessionBackend>(
    session: &Session<B>,
    send_id: &str,
    deletion_generation: u64,
    forgotten: Option<u64>,
) -> Result<RunId, PartReadError> {
    let source = StatusSource::session(session)
        .with_deletion_generation(deletion_generation)
        .with_forgotten_generation(forgotten);
    Ok(SendLookup { source: &source }.base_run_id(send_id).await?)
}

/// The key of the call `call` in `step`, whose records begin at its assistant message: the last
/// copy of the call's id the step dispatched or answered, keyed by its intent, or by its
/// outcome when it had no intent.
fn carrier_key(step: &[(u64, Record)], call: &broca_protocol::ToolCallId) -> Option<String> {
    let mut key = None;
    for (_, record) in step {
        match record {
            Record::ToolIntent(intent) if &intent.tool_call_id == call => {
                if let Some(recorded) = &intent.call_key {
                    key = Some(recorded.clone());
                }
            }
            Record::ToolOutcome(outcome) if &outcome.tool_call_id == call => {
                if let Some(recorded) = &outcome.call_key {
                    key = Some(recorded.clone());
                }
            }
            _ => {}
        }
    }
    key
}

/// Read-only authorization attribution; the same immutable sender lookup used by send status.
pub(crate) async fn authorization_submission_sender<B: SessionBackend>(
    session: &Session<B>,
    submission_id: &str,
) -> Result<Option<broca_protocol::BindPrincipal>, StatusError> {
    let records = session.find_id(IdKind::SubmissionId, submission_id).await?;
    let records = session
        .operations
        .mode_queued_records(&records, submission_id)
        .unwrap_or(&records);
    SendLookup::<B>::submission_sender(records, submission_id)
}

impl<B: SessionBackend> SendLookup<'_, '_, B> {
    /// A queued receipt already fixes the run ID, even if the run has no start yet. Search
    /// the current head's index, including sealed history, rather than recreating that ID.
    async fn indexed_runs(
        &self,
        send_id: &str,
        sender: Option<&broca_protocol::BindPrincipal>,
    ) -> Result<Vec<RunId>, StatusError> {
        let mut candidates = Vec::new();
        if send_id.is_empty() {
            // Older indexes did not file empty keys. Keep the probes for their original
            // receipts even when a later sender has a new indexed receipt.
            let head = self.source.head();
            let generation = self.source.deletion_generation;
            for base in [
                Some(crate::send_fate::legacy_keyed_run_id(head, send_id)),
                Some(crate::send_fate::lineage_keyed_run_id(head, send_id)),
                (generation != 0)
                    .then(|| crate::send_fate::generation_keyed_run_id(head, send_id, generation)),
            ]
            .into_iter()
            .flatten()
            {
                if let Some(qualified) = sender.and_then(|sender| {
                    crate::send_fate::qualified_sender_run_id(&base, sender).ok()
                }) {
                    if self.run_sender(&qualified).await?.is_some() {
                        candidates.push(qualified);
                    }
                }
                if self.run_sender(&base).await?.is_some() {
                    candidates.push(base);
                }
            }
            if head.replacement_history().is_none() {
                return Ok(candidates);
            }
        }
        let indexed = self
            .source
            .find_id(IdKind::SendId, send_id)
            .await?
            .into_iter()
            .filter_map(|(_, record)| match record {
                // A seeded import writes its import_id into send_id. It has a separate
                // idempotency namespace, so it cannot answer a session.send retry.
                Record::RunStart(start) if start.seeded != Some(true) => Some(RunId(start.run_id)),
                Record::QueuedSend(send) => Some(crate::actor::run_id_of_queued(
                    &broca_protocol::SubmissionId(send.submission_id),
                )),
                _ => None,
            });
        candidates.extend(indexed);
        Ok(candidates)
    }

    async fn base_run_id(&self, send_id: &str) -> Result<RunId, StatusError> {
        Ok(self
            .indexed_runs(send_id, None)
            .await?
            .into_iter()
            .find(|id| crate::send_fate::sender_base(id).is_none())
            .unwrap_or_else(|| self.fresh_run_id(send_id)))
    }

    fn fresh_run_id(&self, send_id: &str) -> RunId {
        crate::send_fate::fresh_keyed_run_id(
            self.source.head(),
            send_id,
            self.source.deletion_generation,
            self.source.forgotten_generation,
        )
    }

    /// Resolve a module's own receipt first. If the unqualified key belongs to someone else,
    /// qualify the fresh ID for a different sender rather than reusing the holder's ID.
    async fn keyed_sender_run_id(
        &self,
        assigned: Option<&RunId>,
        send_id: &str,
        sender: &broca_protocol::BindPrincipal,
    ) -> Result<Result<RunId, String>, StatusError> {
        if let Some(base) = assigned {
            return self.sender_run_id(base, send_id, sender).await;
        }
        let runs = self.indexed_runs(send_id, Some(sender)).await?;
        let mut occupied = false;
        for run in runs {
            if let Some(base) = crate::send_fate::sender_base(&run) {
                if crate::send_fate::qualified_sender_run_id(&base, sender).as_ref() == Ok(&run) {
                    return Ok(
                        if self.run_sender(&run).await?.flatten().as_ref() == Some(sender) {
                            Ok(run)
                        } else {
                            Err("the qualified send ID has no matching durable sender".into())
                        },
                    );
                }
            } else if self.run_sender(&run).await?.flatten().as_ref() == Some(sender) {
                return Ok(Ok(run));
            } else {
                occupied = true;
            }
        }
        let base = self.fresh_run_id(send_id);
        if occupied || self.steer(send_id).await?.is_some() {
            Ok(crate::send_fate::qualified_sender_run_id(&base, sender))
        } else {
            Ok(Ok(base))
        }
    }

    /// Every record naming the queued submission minted from `run`, in seq order.
    async fn submission(&self, run: &RunId) -> Result<Vec<(u64, Record)>, StatusError> {
        Ok(self
            .source
            .find_id(IdKind::SubmissionId, &format!("sub-{}", run.0))
            .await?)
    }

    /// The call key named by `mode` for the delivery of the submission minted from `run`: the
    /// key of the ride envelope with which its text was appended, or, for a tool-result delivery
    /// recorded before envelopes existed, the key of the call whose result carried it.
    async fn delivered_call_key(
        &self,
        run: &RunId,
        mode: broca_protocol::DeliveryMode,
    ) -> Result<Option<String>, StatusError> {
        use crate::send_fate::{delivered_call_key, DeliveredCallKey};
        let submission = format!("sub-{}", run.0);
        let Some((seq, delivery)) =
            self.submission(run)
                .await?
                .into_iter()
                .find_map(|(seq, record)| match record {
                    Record::Delivery(delivery) if delivery.submission_id == submission => {
                        Some((seq, delivery))
                    }
                    _ => None,
                })
        else {
            return Ok(None);
        };
        let Some(call) = delivery.tool_call_id.clone() else {
            return Ok(None);
        };
        let step = self.step_through(seq).await?;
        // Both writers place the text a delivery appended before the delivery itself, in the
        // batch of the step whose call carried it.
        let ride = step
            .iter()
            .rev()
            .find_map(|(_, record)| match record {
                Record::ResultAppend(append)
                    if append.tool_call_id == call
                        && Some(&append.text) == delivery.appended_text.as_ref() =>
                {
                    Some(append.ride.clone())
                }
                _ => None,
            })
            .flatten();
        Ok(
            match delivered_call_key(ride.as_ref().map(|ride| ride.call_key.as_str()), mode) {
                DeliveredCallKey::Ride(key) => Some(key),
                DeliveredCallKey::Carrier => carrier_key(&step, &call),
                DeliveredCallKey::Nothing => None,
            },
        )
    }

    /// The records from the latest assistant message at or before `seq` through `seq`: the
    /// step whose batch a record at `seq` belongs to. Empty when no assistant message precedes.
    async fn step_through(&self, seq: u64) -> Result<Vec<(u64, Record)>, StatusError> {
        const WINDOW: u64 = 64;
        let mut read: Vec<(u64, Record)> = Vec::new();
        let mut end = seq;
        loop {
            let start = end.saturating_sub(WINDOW - 1).max(1);
            let mut window = self.source.records_between(start, end, false).await?;
            window.append(&mut read);
            read = window;
            if let Some(at) = read
                .iter()
                .rposition(|(_, record)| matches!(record, Record::Assistant(_)))
            {
                return Ok(read.split_off(at));
            }
            if start == 1 {
                return Ok(Vec::new());
            }
            end = start - 1;
        }
    }

    /// The first start of the run `run`, with its seq.
    async fn run_start(&self, run: &RunId) -> Result<Option<(u64, RunStart)>, StatusError> {
        Ok(self
            .source
            .find_id(IdKind::RunId, &run.0)
            .await?
            .into_iter()
            .find_map(|(seq, record)| match record {
                Record::RunStart(start) => Some((seq, *start)),
                _ => None,
            }))
    }

    /// The first steer sent under `send_id`, by its seq.
    async fn steer(&self, send_id: &str) -> Result<Option<u64>, StatusError> {
        Ok(self
            .source
            .find_id(IdKind::SendId, send_id)
            .await?
            .into_iter()
            .find_map(|(seq, record)| match record {
                Record::Steer(steer)
                    if steer
                        .receipt
                        .as_ref()
                        .map(broca_protocol::json::Json::parse)
                        .as_ref()
                        .and_then(|receipt| receipt.get("send_id"))
                        .and_then(Value::as_str)
                        == Some(send_id) =>
                {
                    Some(seq)
                }
                _ => None,
            }))
    }

    /// The run the steer at `seq` joined: the run whose start precedes it.
    async fn joined_run(&self, seq: u64) -> Result<Option<RunId>, StatusError> {
        if let Some(session) = self.source.unrecorded() {
            let start = session.run_start_before(seq).await?;
            return Ok(start.map(|(_, start)| RunId(start.run_id)));
        }
        let mut last = seq;
        while last > 1 {
            let first = last.saturating_sub(STEP_SPAN).max(1);
            let records = self.source.records_between(first, last - 1, false).await?;
            if let Some(start) = records.iter().rev().find_map(|(_, record)| match record {
                Record::RunStart(start) => Some(RunId(start.run_id.clone())),
                _ => None,
            }) {
                return Ok(Some(start));
            }
            last = first;
        }
        Ok(None)
    }

    /// Who sent the queued submission whose records are `records`, as
    /// `send_fate::recorded_submission_sender` reads it: a delegated send's `DeliveryOrdered`
    /// sender, else the one its queued record names. `None` when its records repeat.
    fn submission_sender(
        records: &[(u64, Record)],
        submission: &str,
    ) -> Result<Option<broca_protocol::BindPrincipal>, StatusError> {
        let mut queued = false;
        let mut ordered = false;
        let mut principal = None;
        let mut sent_by = None;
        for (_, record) in records {
            match record {
                Record::DeliveryOrdered(order) if order.submission_id == submission => {
                    if ordered || queued {
                        return Ok(None);
                    }
                    ordered = true;
                    sent_by = principal_of(order.sent_by.as_ref())?;
                }
                Record::QueuedSend(send) if send.submission_id == submission => {
                    if queued {
                        return Ok(None);
                    }
                    queued = true;
                    principal = principal_of(receipt_sender(
                        send.receipt
                            .as_ref()
                            .map(broca_protocol::json::Json::parse)
                            .as_ref(),
                    ))?;
                }
                _ => {}
            }
        }
        Ok(queued.then(|| sent_by.or(principal)).flatten())
    }

    /// Who sent the run `run`: `None` when the session holds no send of it, else the sender
    /// recorded, as `send_fate::run_sender` reads it.
    async fn run_sender(
        &self,
        run: &RunId,
    ) -> Result<Option<Option<broca_protocol::BindPrincipal>>, StatusError> {
        let submission = format!("sub-{}", run.0);
        let records = self.submission(run).await?;
        if let Some(current) = self.source.pending_queued_records(&records, &submission) {
            if !current
                .iter()
                .any(|(_, record)| matches!(record, Record::QueuedSend(_)))
            {
                return Err(damaged(format!(
                    "the queued send {submission} has no request record"
                )));
            }
            return Ok(Some(Self::submission_sender(current, &submission)?));
        }
        if records.iter().any(
            |(_, record)| matches!(record, Record::QueuedSend(send) if send.submission_id == submission),
        ) {
            return Ok(Some(Self::submission_sender(&records, &submission)?));
        }
        match self.run_start(run).await? {
            Some((_, start)) => Ok(Some(principal_of(start_sender(&start))?)),
            None => Ok(None),
        }
    }

    /// The run id a delegated sender's send under `send_id` took, as
    /// `send_fate::resolve_sender_run_id` decides it.
    async fn sender_run_id(
        &self,
        base: &RunId,
        send_id: &str,
        sender: &broca_protocol::BindPrincipal,
    ) -> Result<Result<RunId, String>, StatusError> {
        let qualified = match crate::send_fate::qualified_sender_run_id(base, sender) {
            Ok(qualified) => qualified,
            Err(error) => return Ok(Err(error)),
        };
        if let Some(recorded) = self.run_sender(&qualified).await? {
            return Ok(if recorded.as_ref() == Some(sender) {
                Ok(qualified)
            } else {
                Err("the qualified send ID has no matching durable sender".into())
            });
        }
        Ok(match self.run_sender(base).await? {
            Some(Some(recorded)) if &recorded == sender => Ok(base.clone()),
            Some(_) => Ok(qualified),
            None if self.steer(send_id).await?.is_some() => Ok(qualified),
            None => Ok(base.clone()),
        })
    }

    /// The run id and sender a retry by `sender` under `send_id` names, as
    /// `send_fate::resolve_retry_run_id` decides it: a successor sender may answer for its
    /// predecessor's send.
    async fn retry_run_id(
        &self,
        assigned: Option<&RunId>,
        send_id: &str,
        sender: &broca_protocol::BindPrincipal,
        senders: &[cortexkit_role_llm_runner::delivery_order::PlanSender],
    ) -> Result<Result<(RunId, broca_protocol::BindPrincipal), String>, StatusError> {
        if let broca_protocol::BindPrincipal::Reserved { module_id } = sender {
            if let Some(module) =
                cortexkit_role_llm_runner::sender_succession::predecessor(senders, module_id)
            {
                let predecessor = broca_protocol::BindPrincipal::Reserved {
                    module_id: module.into(),
                };
                let id = match self
                    .keyed_sender_run_id(assigned, send_id, &predecessor)
                    .await?
                {
                    Ok(id) => id,
                    Err(error) => return Ok(Err(error)),
                };
                if self.run_sender(&id).await?.flatten().as_ref() == Some(&predecessor)
                    || self.legacy_steer_sender(&id, send_id).await?.as_ref() == Some(&predecessor)
                {
                    return Ok(Ok((id, predecessor)));
                }
            }
        }
        Ok(self
            .keyed_sender_run_id(assigned, send_id, sender)
            .await?
            .map(|id| (id, sender.clone())))
    }

    /// Whether a steer's own receipt may answer for `own_run`: no delivery order names its
    /// submission, so its key is the owner's, as `send_fate::legacy_steers_allowed` decides.
    async fn legacy_steers_allowed(&self, own_run: &RunId) -> Result<bool, StatusError> {
        let submission = format!("sub-{}", own_run.0);
        if self.source.operations().bound_send(&submission).is_some() {
            return Ok(false);
        }
        let records = self.submission(own_run).await?;
        if self
            .source
            .pending_queued_records(&records, &submission)
            .is_some()
        {
            return Ok(false);
        }
        Ok(!records.iter().any(
            |(_, record)| matches!(record, Record::DeliveryOrdered(order) if order.submission_id == submission),
        ))
    }

    async fn legacy_steer_sender(
        &self,
        own_run: &RunId,
        send_id: &str,
    ) -> Result<Option<broca_protocol::BindPrincipal>, StatusError> {
        if self.legacy_steers_allowed(own_run).await? && self.steer(send_id).await?.is_some() {
            self.recorded_sender(own_run).await
        } else {
            Ok(None)
        }
    }

    /// The durable sender a receipt for `own_run` is authorized against, as
    /// `send_fate::recorded_send_sender` reads it: the first record of its delegated order,
    /// queued submission or start, else the session's first run's principal.
    async fn recorded_sender(
        &self,
        own_run: &RunId,
    ) -> Result<Option<broca_protocol::BindPrincipal>, StatusError> {
        let submission = format!("sub-{}", own_run.0);
        let mut records = self.submission(own_run).await?;
        if let Some(current) = self.source.pending_queued_records(&records, &submission) {
            return Self::submission_sender(current, &submission);
        }
        if let Some((seq, start)) = self.run_start(own_run).await? {
            records.push((seq, Record::RunStart(Box::new(start))));
        }
        records.sort_by_key(|(seq, _)| *seq);
        for (_, record) in &records {
            match record {
                Record::DeliveryOrdered(order)
                    if order.submission_id == submission && order.sent_by.is_some() =>
                {
                    return principal_of(order.sent_by.as_ref());
                }
                Record::QueuedSend(send) if send.submission_id == submission => {
                    return principal_of(receipt_sender(
                        send.receipt
                            .as_ref()
                            .map(broca_protocol::json::Json::parse)
                            .as_ref(),
                    ));
                }
                Record::RunStart(start) if start.run_id == own_run.0 => {
                    return principal_of(start_sender(start));
                }
                _ => {}
            }
        }
        principal_of(
            self.source
                .operations()
                .owner
                .first_start
                .as_ref()
                .and_then(|start| start.principal.as_ref()),
        )
    }
}

/// How far a forward or backward search for a run boundary reads at a time.
const STEP_SPAN: u64 = 256;

/// Who sent a queued send, by its receipt. A plan's sender may interrupt a turn, and its message
/// then runs under the session's own principal, so the receipt names the sender beside that one.
fn receipt_sender(receipt: Option<&Value>) -> Option<&Value> {
    let receipt = receipt?;
    [receipt.get("sent_by"), receipt.get("principal")]
        .into_iter()
        .flatten()
        .find(|value| !value.is_null())
}

/// Who sent the message that started a run at once, which the start keeps in the same two ways.
fn start_sender(start: &RunStart) -> Option<&Value> {
    start
        .run_choices
        .as_ref()
        .and_then(|choices| choices.pointer("/record/sent_by"))
        .filter(|value| !value.is_null())
        .or(start.principal.as_ref())
}

fn principal_of(
    value: Option<&Value>,
) -> Result<Option<broca_protocol::BindPrincipal>, StatusError> {
    value
        .filter(|value| !value.is_null())
        .map(|value| decode(value, "a recorded principal"))
        .transpose()
}

fn pending_send_awaits(
    operations: &broca_session_store::fold::operations::Operations,
    submission_id: &str,
    queued: Option<&broca_session_store::record::QueuedSend>,
    records: &[(u64, Record)],
) -> Result<Option<Box<cortexkit_role_llm_runner::awaits::RunAwaits>>, StatusError> {
    use crate::store_send_waits::{recorded_order_can_join, PendingWaits, WaitContext};
    let Some(pending) = operations
        .queue
        .iter()
        .find(|pending| pending.submission_id == submission_id)
    else {
        return Ok(None);
    };
    let context = WaitContext::from(operations);
    let facts = PendingWaits::from(pending);
    let joins = context.needs_order(&facts)
        && recorded_order_can_join(records, submission_id).map_err(damaged)?;
    let restart = queued.and_then(broca_session_loop::queue::send_awaits);
    Ok(context
        .active_wait(&facts, joins, restart.as_ref())
        .map(|wait| Box::new(wait.into_awaits(crate::store_awaits::now_ms()))))
}

impl Reader<'_> {
    /// What became of `send_id` in this session. A send recorded under another sender reads as
    /// unknown.
    pub async fn send_status<B: SessionBackend>(
        &self,
        session: &Session<B>,
        assigned: Option<&RunId>,
        send_id: &str,
        principal: Option<&broca_protocol::BindPrincipal>,
        deletion_generation: u64,
    ) -> Result<broca_wire::SendReplyWire, crate::serve::ServeError> {
        self.send_status_from(
            &StatusSource::session(session).with_deletion_generation(deletion_generation),
            assigned,
            send_id,
            principal,
            false,
            None,
        )
        .await
    }

    pub(crate) async fn read_send_status_from<B: SessionBackend>(
        &self,
        source: &StatusSource<'_, B>,
        assigned: Option<&RunId>,
        send_id: &str,
        principal: Option<&broca_protocol::BindPrincipal>,
        status_only: bool,
        include_replaced: bool,
    ) -> crate::store_reads::StoreReadReply {
        use crate::store_reads::StoreReadReply;
        let mut senders = Vec::new();
        let reply = self
            .send_status_from(
                source,
                assigned,
                send_id,
                principal,
                status_only,
                include_replaced.then_some(&mut senders),
            )
            .await;
        if include_replaced && matches!(&reply, Err(crate::serve::ServeError::UnknownSend)) {
            StoreReadReply::SendStatusMiss {
                chat: source.head().triple.clone(),
                stored_name: outgoing::StoredName::at(
                    source.head(),
                    source.operations().owner.opening_agent_id.as_ref(),
                ),
                senders,
            }
        } else {
            StoreReadReply::SendStatus(reply)
        }
    }

    async fn send_status_from<B: SessionBackend>(
        &self,
        source: &StatusSource<'_, B>,
        assigned: Option<&RunId>,
        send_id: &str,
        principal: Option<&broca_protocol::BindPrincipal>,
        status_only: bool,
        read_senders: Option<&mut Vec<PlanSender>>,
    ) -> Result<broca_wire::SendReplyWire, crate::serve::ServeError> {
        use crate::serve::ServeError;
        let lookup = SendLookup { source };
        let owner = &source.operations().owner;
        let triple = &source.head().triple;
        let own_run = self
            .own_run_of(&lookup, assigned, send_id, principal, read_senders)
            .await?;
        let refused = |error: StatusError| error.serve(triple, Some(&own_run.0));
        let legacy_steers = lookup
            .legacy_steers_allowed(&own_run)
            .await
            .map_err(refused)?;
        let outcome = self
            .send_outcome(&lookup, &own_run, send_id, legacy_steers, status_only)
            .await
            .map_err(refused)?
            .ok_or(ServeError::UnknownSend)?;
        // A chat moved as a whole copy ends the old session by releasing it while it is frozen.
        // Nothing thaws it then, so what still waits in it is never delivered.
        let operations = source.operations();
        if let crate::actor::SendOutcome::Pending { submission_id, .. } = &outcome {
            if operations.harness_freeze.is_some() && operations.released_at_ms.is_some() {
                return Err(ServeError::send_moved(submission_id.0.clone()));
            }
        }
        crate::serve::send_status_reply(outcome, &own_run, || {
            let Some(start) = owner.first_start.as_ref().filter(|start| {
                !owner.has_import_seed()
                    && start.run_id == own_run.0
                    && start.send_id.as_deref() == Some(send_id)
            }) else {
                return Ok(None);
            };
            let admission = self.first_admission(triple, start)?;
            let mut first = broca_core::FirstEpisodeV1::new(
                own_run.clone(),
                &admission.tools,
                admission.manifest.as_deref(),
            );
            first.mid_run_apply = start.declares_mid_run_apply();
            let cache = if let Some(cache) = source.cache.filter(|cache| cache.has_declarer()) {
                let Ok(config) = broca_session_loop::run::run_config_of_start(start, self.parts)
                else {
                    return Ok(None);
                };
                cache.declare(&config)
            } else {
                None
            };
            Ok(Some(crate::serve::first_send_baseline(first, cache)))
        })
    }

    /// The admission recorded in `start`, the session's first run's start.
    fn first_admission(
        &self,
        triple: &broca_session_store::head::SessionTriple,
        start: &RunStart,
    ) -> Result<broca_session_loop::run::Admission, crate::serve::ServeError> {
        broca_session_loop::run::admission_of_start(start, self.parts).map_err(|error| {
            damaged(format!("the session's first run's start: {error:?}"))
                .serve(triple, Some(&start.run_id))
        })
    }

    /// The run id that the send `send_id` of `principal` was given, which names every record of the
    /// send: its own, or that of the sender it succeeds in the plan. Another sender's send is an
    /// unknown one.
    async fn own_run_of<B: SessionBackend>(
        &self,
        lookup: &SendLookup<'_, '_, B>,
        assigned: Option<&RunId>,
        send_id: &str,
        principal: Option<&broca_protocol::BindPrincipal>,
        read_senders: Option<&mut Vec<PlanSender>>,
    ) -> Result<RunId, crate::serve::ServeError> {
        use crate::serve::ServeError;
        let source = lookup.source;
        let first_start = source.operations().owner.first_start.as_ref();
        let triple = &source.head().triple;
        let (own_run, lookup_sender) =
            if let Some(sender @ broca_protocol::BindPrincipal::Reserved { .. }) = principal {
                let admitted =
                    broca_session_loop::plan::sender_manifest(source.operations(), self.parts)
                        .map_err(|error| plan_unreadable(triple, send_id, error))?;
                let restricted = admitted.as_ref().is_some_and(|manifest| {
                    serde_json::from_str::<Value>(manifest.plan.as_json_text())
                        .ok()
                        .is_some_and(|plan| plan.get("readers").is_some())
                });
                let senders = if restricted {
                    broca_session_loop::plan::senders(source.operations(), self.parts)
                        .map_err(|error| plan_unreadable(triple, send_id, error))?
                } else {
                    match first_start {
                        Some(start) => self
                            .first_admission(triple, start)?
                            .manifest
                            .as_deref()
                            .map(|manifest| broca_core::admission::plan_senders(&manifest.plan))
                            .unwrap_or_default(),
                        None => Vec::new(),
                    }
                };
                let resolved = lookup
                    .retry_run_id(assigned, send_id, sender, &senders)
                    .await
                    .map_err(|error| error.serve(triple, None))?;
                if let Some(read_senders) = read_senders {
                    *read_senders = senders;
                }
                let (id, sender) = resolved.map_err(|_| ServeError::UnknownSend)?;
                (id, Some(sender))
            } else {
                let id = match assigned {
                    Some(id) => id.clone(),
                    None => lookup
                        .base_run_id(send_id)
                        .await
                        .map_err(|error| error.serve(triple, None))?,
                };
                (id, principal.cloned())
            };
        let refused = |error: StatusError| error.serve(triple, Some(&own_run.0));
        if lookup
            .recorded_sender(&own_run)
            .await
            .map_err(refused)?
            .is_some_and(|sender| Some(&sender) != lookup_sender.as_ref())
        {
            return Err(ServeError::UnknownSend);
        }
        Ok(own_run)
    }

    /// What became of the send `send_id` whose own run id is `own_run`, as a keyed retry of it
    /// is answered: the outcome `send.status` reads for it, from the same records. `None` when
    /// the session holds no such send. With `legacy_steers`, a steer sent under `send_id`
    /// answers for it.
    pub(crate) async fn recorded_send_outcome<B: SessionBackend>(
        &self,
        session: &Session<B>,
        own_run: &RunId,
        send_id: &str,
        legacy_steers: bool,
    ) -> Result<Option<crate::actor::SendOutcome>, StatusError> {
        let source = StatusSource::session(session);
        let lookup = SendLookup { source: &source };
        self.send_outcome(&lookup, own_run, send_id, legacy_steers, false)
            .await
    }

    /// The recorded fate of the send `send_id` whose own run id is `own_run`, as
    /// `send_fate::recorded_send_outcome` reads it from the session's records. `None` when the
    /// session holds no such send.
    async fn send_outcome<B: SessionBackend>(
        &self,
        lookup: &SendLookup<'_, '_, B>,
        own_run: &RunId,
        send_id: &str,
        legacy_steers: bool,
        status_only: bool,
    ) -> Result<Option<crate::actor::SendOutcome>, StatusError> {
        use crate::actor::SendOutcome;
        use broca_core::delivery_order::QueuedSendFate;
        let submission_id = broca_protocol::SubmissionId(format!("sub-{}", own_run.0));
        let bound = lookup
            .source
            .operations()
            .bound_send(&submission_id.0)
            .is_some();
        let current_or_later = if legacy_steers
            && !bound
            && lookup
                .source
                .operations()
                .queue
                .iter()
                .any(|pending| pending.submission_id == submission_id.0)
            && lookup.source.head().features.iter().any(|name| {
                matches!(
                    name.as_str(),
                    broca_records::floor::SELECTED_TURN_FEATURE
                        | broca_records::floor::PREPAID_REFUSAL_FEATURE
                )
            }) {
            Some(lookup.submission(own_run).await?)
        } else {
            None
        };
        if legacy_steers
            && !bound
            && current_or_later.as_ref().is_none_or(|records| {
                lookup
                    .source
                    .pending_queued_records(records, &submission_id.0)
                    .is_none()
            })
        {
            if let Some(seq) = lookup.steer(send_id).await? {
                let Some(target) = lookup.joined_run(seq).await? else {
                    return Ok(None);
                };
                let delivered = lookup.steer_delivery(seq, &target).await?;
                return Ok(Some(
                    self.run_outcome(lookup.source, &target, delivered, false, status_only)
                        .await?,
                ));
            }
        }
        let mut queued = None;
        let records = match current_or_later {
            Some(records) => records,
            None => lookup.submission(own_run).await?,
        };
        let current = lookup
            .source
            .pending_queued_records(&records, &submission_id.0);
        let records = current.unwrap_or(&records);
        let mut payer_refusal = None;
        for (_, record) in records {
            match record {
                Record::QueuedSend(send) if send.submission_id == submission_id.0 => {
                    // For a reused id with the spending refusal mode, use the same request
                    // as the actor's queue reader. Bound retries keep their own lookup.
                    if bound || current.is_none() || queued.is_none() {
                        queued = Some(send);
                    }
                }
                // One that names how the send ended is answered from the send's fate below: its
                // sender hears that the send was never delivered, and the run's own status holds
                // the error.
                Record::Retraction(retraction) if retraction.ended.is_none() => {
                    if let Some(failure) = retraction.failure.as_ref() {
                        let failure: broca_records::record::QueuedAdmissionFailure =
                            decode(failure, "a queued send's admission failure")?;
                        if retraction.submission_id == submission_id.0 && &failure.run_id == own_run
                        {
                            return Ok(Some(
                                self.run_outcome(lookup.source, own_run, None, false, status_only)
                                    .await?,
                            ));
                        }
                    }
                }
                Record::Retraction(retraction)
                    if crate::billing_owner::bills_linked_chats()
                        && retraction.submission_id == submission_id.0 =>
                {
                    if let Some(failure) = retraction.failure.as_ref() {
                        let failure: broca_records::record::QueuedAdmissionFailure =
                            decode(failure, "a queued send's admission failure")?;
                        if &failure.run_id == own_run {
                            payer_refusal = crate::billing_owner::reason(
                                failure.error.provider_code.as_deref(),
                            );
                        }
                    }
                }
                _ => {}
            }
        }
        let Some((fate, spending)) = observed_queued_fate(lookup.source, &own_run.0).await? else {
            return Ok(None);
        };
        if let Some(spending) = spending {
            return Ok(Some(SendOutcome::SpendingRefusalEnded {
                submission_id,
                reason: spending.reason,
                cause: spending.cause,
                detail: spending.detail,
            }));
        }
        Ok(Some(match fate {
            QueuedSendFate::Pending => SendOutcome::Pending {
                send_awaits: pending_send_awaits(
                    lookup.source.operations(),
                    &submission_id.0,
                    queued,
                    records,
                )?,
                submission_id,
            },
            QueuedSendFate::Ended(broca_records::record::SendEndReason::StartRefused)
                if payer_refusal.is_some() =>
            {
                SendOutcome::PayerUndelivered {
                    submission_id,
                    reason: payer_refusal.expect("matched a payer refusal"),
                }
            }
            QueuedSendFate::Ended(reason) => SendOutcome::SendEnded {
                submission_id,
                reason,
            },
            QueuedSendFate::Retracted => SendOutcome::Retracted { submission_id },
            QueuedSendFate::Delivered { run_id, mode } => {
                let delivered = self
                    .delivered_receipt(lookup, own_run, &run_id, mode)
                    .await?;
                self.run_outcome(lookup.source, &run_id, Some(delivered), true, status_only)
                    .await?
            }
            QueuedSendFate::Started => {
                self.run_outcome(
                    lookup.source,
                    own_run,
                    Some(crate::store_actor::turn_receipt(own_run)),
                    true,
                    status_only,
                )
                .await?
            }
        }))
    }

    /// The receipt of the queued send whose own run id is `own_run`, delivered by `mode` into the
    /// run `run_id`. Once nothing the session writes can change it, and the delivery is durable,
    /// it is kept with the facts of ended runs.
    async fn delivered_receipt<B: SessionBackend>(
        &self,
        lookup: &SendLookup<'_, '_, B>,
        own_run: &RunId,
        run_id: &RunId,
        mode: broca_protocol::DeliveryMode,
    ) -> Result<cortexkit_role_llm_runner::send::Delivered, StatusError> {
        let kept = self
            .settled
            .map(|(settled, addr)| (settled, settled_key(lookup.source, addr, &own_run.0)));
        if let Some(receipt) = kept
            .as_ref()
            .and_then(|(settled, key)| settled.receipt(key))
        {
            return Ok(receipt);
        }
        let (receipt, stands) = match lookup.recorded_receipt(own_run).await? {
            Some(recorded) => recorded,
            None => {
                let receipt = receipt::names_the_run(run_id);
                let receipt = match lookup.delivered_call_key(own_run, mode).await? {
                    Some(key) => receipt.with_call_key(key),
                    None => receipt,
                };
                (receipt, true)
            }
        };
        if let Some((settled, key)) = kept.filter(|_| stands && lookup.source.durable()) {
            settled.keep_receipt(key, receipt.clone());
        }
        Ok(receipt)
    }

    /// A recorded send's outcome from the state of the run carrying it, as `send_fate`'s
    /// `run_outcome` reads it. Reconciliation reports an unfinished run as active (or paused
    /// when `report_pause`), whether or not anything is running it.
    async fn run_outcome<B: SessionBackend>(
        &self,
        source: &StatusSource<'_, B>,
        run_id: &RunId,
        delivered: Option<cortexkit_role_llm_runner::send::Delivered>,
        report_pause: bool,
        status_only: bool,
    ) -> Result<crate::actor::SendOutcome, StatusError> {
        use crate::actor::SendOutcome;
        // The state a run ended in is all that its end adds to the outcome.
        let ended = self
            .settled
            .and_then(|(settled, addr)| settled.ended(&settled_key(source, addr, &run_id.0)));
        if let Some(reason) = ended.as_ref().and_then(crate::actor::indexed_finish_reason) {
            return Ok(SendOutcome::Finished {
                run_id: run_id.clone(),
                reason,
                delivered,
            });
        }
        // Reconciliation reads an unfinished run as running, whether or not anything runs it.
        let reader = Reader {
            live: true,
            ..self.clone()
        };
        let facts = reader.facts_from(source, &run_id.0, status_only).await?;
        let Some(state) = facts.map(|facts| facts.state) else {
            return Ok(SendOutcome::Error(
                "the run carrying a recorded send is missing from the session".into(),
            ));
        };
        Ok(
            if let Some(reason) = crate::actor::indexed_finish_reason(&state.state) {
                SendOutcome::Finished {
                    run_id: run_id.clone(),
                    reason,
                    delivered,
                }
            } else if let Some(reason) = state.pause_reason.filter(|_| report_pause) {
                SendOutcome::Paused {
                    run_id: run_id.clone(),
                    reason,
                    delivered,
                }
            } else {
                SendOutcome::Active {
                    run_id: run_id.clone(),
                    delivered,
                }
            },
        )
    }
}

mod held;
mod place;
mod receipt;
pub(crate) use place::SendPlace;

#[cfg(test)]
mod cap_tests;
#[cfg(test)]
mod liveness_tests;
#[cfg(test)]
mod walk_tests;

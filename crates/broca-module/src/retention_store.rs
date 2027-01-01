//! Retention of the sessions kept in the session store (`broca_session_store`).
//!
//! A session with a retention policy is placed in the store's ephemeral root
//! (`session-store-ephemeral/`). Each pass of the sweep walks that root and deletes every
//! session whose policy has expired ([`super::policy_of`]), read from the session's own records
//! ([`store_policy`]).
//!
//! A session is deleted only under its lease. The sweep leaves a held lease alone; an open actor
//! expires itself once no run is active. No actor can open while deletion holds the lease: an
//! open that finds it held waits for the deletion to finish
//! ([`RetentionService::store_deletion_in_flight`]). Deletion first publishes a sealed,
//! content-free expiry marker under `expired/`, then removes the session through
//! `Session::delete`: its head first, then its kept head versions, its logs and its objects,
//! which hold its media and its id index.
//!
//! A crash part way leaves at most logs and objects that no head names, which nothing reads.
//! Afterwards reads stay expired through the marker, while the next send may start a new
//! session carrying the marker's counter floors. Forgetting an address commits its index row
//! removal before unlinking the marker, which is the evidence for retrying the whole operation.

use std::collections::{HashMap, HashSet};
use std::sync::Mutex;

use broca_protocol::BindIdentity;
use broca_records::session_storage::StorageClass;
use broca_session_store::backend::{HeadStamp, LocalBackend, SessionAddr};
use broca_session_store::fold::operations::Operations;
use broca_session_store::head::{self, SessionTriple};
use broca_session_store::keys::Cipher;
use broca_session_store::record::{Placement, Record};
use broca_session_store::session::{Position, Session, SessionError};

use super::{policy_of, PolicyEvent, RetentionService, WithdrawBeforeDelete};
use crate::closed_view_load;
use crate::store_head::folder_claim::retirement::RetirementGuard;
use crate::store_open::StoreRuntime;

#[path = "retention_store_counters.rs"]
pub(crate) mod counters;
#[path = "retention_store_cuts.rs"]
mod cuts;
#[path = "retention_store_forget.rs"]
mod forget;
#[path = "retention_store_held.rs"]
mod held;
#[path = "retention_store_deadlines.rs"]
mod kept;
#[path = "retention_store_left.rs"]
mod left;
#[path = "retention_store_marks.rs"]
pub(crate) mod marks;
#[path = "retention_store_repair.rs"]
mod repair;

/// What retention keeps between passes about the sessions in the session store.
#[derive(Default)]
pub(super) struct StoreRetention {
    /// Last cut filename visited by retention, to give each cut a turn across bounded passes.
    cut_after: tokio::sync::Mutex<String>,
    /// Each session's deadline, as its records said at the stored position it was read at, by
    /// address. A pass reads a session's records again only once the session has changed. Kept
    /// on disk too ([`kept`]), so a restart's first pass doesn't read every session again.
    deadlines: Mutex<HashMap<String, (Position, Option<u64>)>>,
    /// The stamp each session's head file had when its deadline in `deadlines` was last confirmed,
    /// by address. A pass that finds the same stamp again knows the head didn't move, so it
    /// decides the session from its kept deadline without reading the head: tens of thousands
    /// of small head reads every pass otherwise cost more disk reads than anything else broca
    /// does while idle. Kept in memory only: a restart's first pass reads every head once.
    stamps: Mutex<HashMap<String, HeadStamp>>,
    /// The class of each session the last full pass found marked outside the ephemeral root
    /// ([`marks`]), by address, so a pass between full passes reads a due one from its own root.
    /// A session not named here lives in the ephemeral root.
    marked_classes: Mutex<HashMap<String, StorageClass>>,
    /// Whether `deadlines` was filled from the kept file, which the first pass does.
    loaded: std::sync::atomic::AtomicBool,
    /// Whether `deadlines` changed since it was last kept.
    changed: std::sync::atomic::AtomicBool,
    /// The forks a pass found with something to settle, until a full pass hands them on
    /// ([`RetentionService::take_unsettled_forks`]).
    unsettled_forks: Mutex<HashSet<BindIdentity>>,
    /// The forks handed on since this process started. A fork that owes spend is deleted only when
    /// it is named here, however long ago it was due: Model Runner may have been off since then, and
    /// nothing has tried to write the spend yet.
    handed_on_forks: Mutex<HashSet<BindIdentity>>,
    /// The sessions being deleted now, under their lease.
    deleting: Mutex<HashSet<BindIdentity>>,
    /// The sessions whose damaged log a pass is repairing now, under their lease.
    repairing: Mutex<HashSet<BindIdentity>>,
    /// Where the next full pass resumes listing expired addresses.
    forget_after: tokio::sync::Mutex<String>,
}

/// How long a fork's session is kept past its time while the usage export lacks what one of its
/// questions spent. The export refuses a write only for as long as its disk or its database is in
/// trouble. A week outlasts that, and a fork whose spend can never be written still goes.
const OWED_FORK_SPEND_KEPT_MS: u64 = 7 * 24 * 60 * 60 * 1000;

struct PreparedDeletion<'a> {
    next_tag: u64,
    withdrawal: Option<(&'a dyn WithdrawBeforeDelete, StorageClass)>,
    folder: RetirementGuard<'a>,
}

/// Until when the session holding `records` is kept because it is a fork's and what one of its
/// questions spent isn't in the usage export; `None` for any other session.
fn owed_fork_spend_until_ms(records: &[(u64, Record)]) -> Option<u64> {
    let fork = crate::fork_state::ForkState::fold(records.iter().map(|(_, record)| record));
    fork.ok()
        .flatten()
        .filter(crate::fork_state::ForkState::spend_owed)
        .map(|fork| {
            fork.retained_until_ms()
                .saturating_add(OWED_FORK_SPEND_KEPT_MS)
        })
}

/// Marks a session as being deleted (or repaired, in the other set) for as long as it lives,
/// including when that fails or panics part way.
struct Deleting<'a> {
    sessions: &'a Mutex<HashSet<BindIdentity>>,
    key: BindIdentity,
}

impl<'a> Deleting<'a> {
    fn start(sessions: &'a Mutex<HashSet<BindIdentity>>, key: &BindIdentity) -> Self {
        sessions
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(key.clone());
        Self {
            sessions,
            key: key.clone(),
        }
    }
}

impl Drop for Deleting<'_> {
    fn drop(&mut self) {
        self.sessions
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.key);
    }
}

/// The retention seconds, last activity and deadline of the session store's session whose records
/// are `records`, every one of both streams in seq order; `None` for a session whose first run
/// set no retention. The records' retention rules are: a run start carries its retention and
/// time; a queued send its time, and in its receipt the retention it set; a steer both in its
/// receipt; a run's end and pause their time. A send queued or steered by the store actor, or
/// converted from the old log format, uses these field names (`broca_session_loop::queue`).
///
/// A fork's session (see [`crate::fork_state`]) has no run: its retention seconds, last activity
/// and deadline come from its fork's records.
pub fn store_policy(records: &[(u64, Record)]) -> Option<(u64, u64, Option<u64>)> {
    // A fork's session runs nothing: its own records say how long it is kept
    // (`ForkState::retained_until_ms`). One whose records can't be folded has no deadline, so
    // nothing a reader can't decide is deleted.
    if !records
        .iter()
        .any(|(_, record)| matches!(record, Record::RunStart(_)))
    {
        if let Ok(Some(fork)) =
            crate::fork_state::ForkState::fold(records.iter().map(|(_, record)| record))
        {
            return Some((
                fork.retain_ms / 1_000,
                fork.last_at_ms(),
                Some(fork.retained_until_ms()),
            ));
        }
    }
    // Whether a session may keep content is fixed by its first run.
    let first = records.iter().find_map(|(_, record)| match record {
        Record::RunStart(start) => Some(start.retention_secs),
        _ => None,
    });
    if !matches!(first, Some(Some(_))) {
        return None;
    }
    Some(policy_of(
        records
            .iter()
            .filter_map(|(_, record)| policy_event(record)),
    ))
}

/// What `record` says about its session's retention clock, by the rules [`store_policy`] names;
/// `None` for a record that says nothing about it.
pub(crate) fn policy_event(record: &Record) -> Option<PolicyEvent> {
    let receipt_u64 = |receipt: &Option<broca_protocol::json::Json>, name: &str| {
        receipt
            .as_ref()
            .and_then(|receipt| receipt.parse().get(name)?.as_u64())
    };
    match record {
        Record::RunStart(start) => Some(PolicyEvent::Started {
            retention: start.retention_secs,
            ts_ms: start.ts_ms,
        }),
        Record::QueuedSend(send) => Some(PolicyEvent::Sent {
            retention: receipt_u64(&send.receipt, "retention"),
            ts_ms: send.ts_ms,
        }),
        Record::Steer(steer) => Some(PolicyEvent::Sent {
            retention: receipt_u64(&steer.receipt, "retention"),
            ts_ms: receipt_u64(&steer.receipt, "ts_ms"),
        }),
        Record::RunEnd(end) => Some(PolicyEvent::RunFinished { ts_ms: end.ts_ms }),
        Record::Pause(pause) => Some(PolicyEvent::RunPaused { ts_ms: pause.ts_ms }),
        _ => None,
    }
}

/// When the session whose records are `records`, folded into `operations`, is due for deletion.
/// A session whose starter (the first send carrying one) froze a storage policy is kept by that policy (llm-runner
/// `session_retention`, [`super::policy::deadline`]); any other by its older `retention`
/// seconds ([`store_policy`]). A release ends either sooner. `None` when nothing makes it due
/// or a harness move is holding the session.
/// A frozen policy that no longer decodes is refused: nothing a reader can't decide is deleted.
///
/// A repair of a damaged log that may have lost records tells the model so in a message. A session
/// whose deadline had come by then stays due: that message alone gives it no new time. It counts
/// as activity when the repair also ended a run or a queued send, since such work had kept the
/// session from coming due.
pub(crate) fn session_deadline(
    records: &[(u64, Record)],
    operations: &Operations,
) -> Result<Option<u64>, String> {
    let mut activity = None;
    let mut rest = records;
    while let Some(((_, record), later)) = rest.split_first() {
        rest = later;
        if let Some(repaired_at) = idle_repair_at(record, later) {
            let before = session_deadline_at(records, operations, activity)?;
            if before.is_some_and(|deadline| deadline <= repaired_at) {
                // The message's facts follow it and carry its time.
                if let Some(((_, Record::EntryFacts(_)), after)) = later.split_first() {
                    rest = after;
                }
                continue;
            }
        }
        activity = activity.max(record.activity_ms());
    }
    session_deadline_at(records, operations, activity)
}

/// When a repair that ended no work wrote `record`, its message to the model, which the records
/// `later` follow; `None` for any other record.
fn idle_repair_at(record: &Record, later: &[(u64, Record)]) -> Option<u64> {
    let Record::Input(input) = record else {
        return None;
    };
    if input.placement != Placement::DamageNotice {
        return None;
    }
    let ended_work = later
        .iter()
        .map(|(_, record)| record)
        .take_while(|record| {
            // What a repair writes after its message, in the same batch.
            matches!(
                record,
                Record::EntryFacts(_)
                    | Record::View(_)
                    | Record::ViewApplied(_)
                    | Record::ToolOutcome(_)
                    | Record::SendEnded(_)
                    | Record::RunEnd(_)
            )
        })
        .any(|record| match record {
            Record::RunEnd(end) => end.by_repair(),
            Record::SendEnded(ended) => ended.by_repair(),
            _ => false,
        });
    input.written_at_ms.filter(|_| !ended_work)
}

/// [`session_deadline`] of a session whose records carry `activity` as their newest time, from
/// only those of its `records` that [`deadline_record`] keeps.
pub(crate) fn session_deadline_at(
    records: &[(u64, Record)],
    operations: &Operations,
    activity: Option<u64>,
) -> Result<Option<u64>, String> {
    if harness_freeze_blocks_deletion(operations).is_some() {
        return Ok(None);
    }
    let legacy = || store_policy(records).and_then(|(_, _, deadline)| deadline);
    if operations.retention_policy.is_none() && operations.released_at_ms.is_none() {
        return Ok(legacy());
    }
    let legacy = operations.retention_policy.is_none().then(legacy).flatten();
    let starter = operations
        .retention_policy
        .as_ref()
        .map(cortexkit_role_llm_runner::session_retention::RetentionPolicy::from_value)
        .transpose()
        .map_err(|field| format!("the session's frozen retention policy is damaged at {field}"))?;
    let busy = has_work(operations);
    Ok(super::policy::deadline(
        starter.as_ref(),
        operations.released_at_ms,
        legacy,
        busy,
        activity,
    ))
}

/// The records [`store_policy`] reads, without the messages a send carries, and those that say
/// that the log was repaired. `None` for any other record.
pub(crate) fn deadline_record(mut record: Record) -> Option<Record> {
    match &mut record {
        Record::QueuedSend(send) => send.input = Vec::new(),
        Record::Steer(steer) => steer.input = Vec::new(),
        Record::RunStart(_)
        | Record::RunEnd(_)
        | Record::Pause(_)
        | Record::Fork(_)
        | Record::RecoveryCut(_) => {}
        _ => return None,
    }
    Some(record)
}

/// What a pass read of when a stored session is due.
enum Decided {
    Deadline(Option<u64>),
    /// Its log must be repaired before anything can be decided from it.
    Damaged,
}

/// What an operator's deletion of a session in the session store came to
/// ([`RetentionService::delete_store_session_for_operator`]).
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum OperatorDeletion {
    Deleted,
    /// No session is stored at the address.
    Absent,
    /// The session holds work a deletion would lose; says which.
    Busy(&'static str),
    /// An actor has the session open, holding its lease, or a move is finishing it.
    Held,
    /// Its log must be repaired before anything can be decided from it.
    Damaged,
}

/// Whether the session reads as never there once it is deleted: its starter sent a retention
/// policy, or released it. The runner contract's per-session retention promises the starter that
/// its data is gone.
fn policy_deleted(operations: &Operations) -> bool {
    operations.retention_policy.is_some() || operations.released_at_ms.is_some()
}

/// When the kept deadlines were last written: the newest time an earlier broca left here.
pub(super) fn newest_kept_ms(root: &std::path::Path) -> Option<u64> {
    kept::saved_at_ms(root)
}

fn described(error: impl std::fmt::Debug) -> String {
    format!("{error:?}")
}

impl RetentionService {
    /// Checks and deletes a stored session while its opener or actor still holds the lease. One that
    /// is due only by a clock that can't be believed is kept.
    pub(crate) async fn delete_store_under_lease(
        &self,
        runtime: &StoreRuntime,
        key: &BindIdentity,
        now_ms: u64,
    ) -> Result<bool, String> {
        let _deleting = Deleting::start(&self.store.deleting, key);
        let addr = SessionAddr(broca_core::session_addr(key));
        // A session with a storage policy may be kept in any root; one with only the older
        // retention is in the ephemeral one.
        let Some(class) =
            broca_records::session_storage::session_storage_class(runtime.state_root(), &addr.0)
                .map_err(|error| error.to_string())?
        else {
            return Ok(false);
        };
        let backend = LocalBackend::for_state_root(
            class.store_root(runtime.state_root()),
            runtime.state_root(),
        );
        self.delete_expired_store_session(
            runtime,
            &backend,
            class,
            &addr,
            key,
            &crate::store_open::triple(key),
            (now_ms, self.clock_believed(now_ms)),
            None,
        )
        .await
    }

    /// Whether retention is deleting the session `key` from the session store now, while holding
    /// its lease. An open that finds the lease held waits for this deletion rather than refusing
    /// the send.
    pub(crate) fn store_deletion_in_flight(&self, key: &BindIdentity) -> bool {
        self.store
            .deleting
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains(key)
    }

    /// Deletes every session in the session store's ephemeral root, and every session marked in
    /// its other roots ([`marks`]), whose retention policy expired at or before `now_ms`, each
    /// under its lease, and returns the sessions deleted. One that can't be decided or deleted
    /// now is logged and decided again on the next pass. This is the full pass: it lists every
    /// session folder and mark, and checks every head for a change (see
    /// [`crate::retention::FULL_PASS_EVERY`]).
    pub(crate) async fn sweep_store(
        &self,
        runtime: &StoreRuntime,
        now_ms: u64,
        startup: bool,
    ) -> Vec<BindIdentity> {
        use std::sync::atomic::Ordering;
        let root = StorageClass::Ephemeral.store_root(runtime.state_root());
        if !self.store.loaded.swap(true, Ordering::Relaxed) {
            let kept = kept::load(&root);
            let mut deadlines = self
                .store
                .deadlines
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            for (address, found) in kept {
                deadlines.entry(address).or_insert(found);
            }
        }
        let backend = LocalBackend::new(&root);
        // Listing checks a head file in each of tens of thousands of folders, which takes a
        // second or more of blocking file system calls: kept off the async worker threads.
        let listing = {
            let root = root.clone();
            tokio::task::spawn_blocking(move || {
                LocalBackend::new(root).stored_sessions_and_deletions()
            })
            .await
        };
        let (addresses, cut_short) = match listing {
            Ok(Ok(found)) => found,
            Ok(Err(error)) => {
                tracing::warn!(target: "retention", error = ?error,
                    "retention pass over the new storage deferred; its ephemeral root can't be listed");
                return Vec::new();
            }
            Err(error) => {
                tracing::warn!(target: "retention", %error,
                    "retention pass over the new storage deferred; listing its ephemeral root failed");
                return Vec::new();
            }
        };
        let mut sessions: Vec<(StorageClass, SessionAddr)> = addresses
            .into_iter()
            .map(|addr| (StorageClass::Ephemeral, addr))
            .collect();
        for class in marks::MARKED {
            match marks::marked(&class.store_root(runtime.state_root())) {
                Ok(marked) => sessions.extend(marked.into_iter().map(|addr| (class, addr))),
                Err(error) => tracing::warn!(target: "retention", class = class.name(), %error,
                    "retention pass skips a root's marked sessions; their marks can't be listed"),
            }
        }
        // A set, not a scan of the list for each cached deadline: the ephemeral root holds tens
        // of thousands of sessions, and the scan cost each pass their count squared.
        let listed: std::collections::HashSet<String> =
            sessions.iter().map(|(_, addr)| addr.0.clone()).collect();
        {
            let mut deadlines = self
                .store
                .deadlines
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let before = deadlines.len();
            deadlines.retain(|address, _| listed.contains(address.as_str()));
            if deadlines.len() != before {
                self.store.changed.store(true, Ordering::Relaxed);
            }
            self.store
                .stamps
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .retain(|address, _| listed.contains(address.as_str()));
            *self
                .store
                .marked_classes
                .lock()
                .unwrap_or_else(|e| e.into_inner()) = sessions
                .iter()
                .filter(|(class, _)| *class != StorageClass::Ephemeral)
                .map(|(class, addr)| (addr.0.clone(), *class))
                .collect();
        }
        self.finish_left_deletions(runtime);
        for addr in cut_short {
            let _memory =
                startup.then(|| crate::startup_memory::Pass::FullRetention.session(&addr.0));
            if let Err(error) = self.finish_store_deletion(runtime, &backend, &addr) {
                tracing::warn!(target: "retention", session = %addr.0, %error,
                    "a deletion a crash cut short is left to finish on the next pass");
            }
        }
        self.expire_each(runtime, &root, sessions, now_ms, startup)
            .await
    }

    /// A pass between full passes: deletes the sessions whose kept deadline is at or before
    /// `now_ms`, read again first, and lists nothing. A session no full pass has read yet, or one
    /// changed since the last, waits for the next full pass. Before the first full pass nothing
    /// is kept, so this reads nothing.
    pub(crate) async fn sweep_due_store(
        &self,
        runtime: &StoreRuntime,
        now_ms: u64,
    ) -> Vec<BindIdentity> {
        let root = StorageClass::Ephemeral.store_root(runtime.state_root());
        let due: Vec<SessionAddr> = self
            .store
            .deadlines
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .filter(|(_, (_, deadline))| deadline.is_some_and(|deadline| deadline <= now_ms))
            .map(|(address, _)| SessionAddr(address.clone()))
            .collect();
        let due = {
            let marked = self
                .store
                .marked_classes
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            due.into_iter()
                .map(|addr| {
                    let class = marked
                        .get(&addr.0)
                        .copied()
                        .unwrap_or(StorageClass::Ephemeral);
                    (class, addr)
                })
                .collect()
        };
        self.expire_each(runtime, &root, due, now_ms, false).await
    }

    /// Decides and deletes each session of `sessions`, each in the root of its class, then keeps
    /// the deadlines found in the ephemeral root `root` for the next restart.
    async fn expire_each(
        &self,
        runtime: &StoreRuntime,
        root: &std::path::Path,
        sessions: Vec<(StorageClass, SessionAddr)>,
        now_ms: u64,
        startup: bool,
    ) -> Vec<BindIdentity> {
        use std::sync::atomic::Ordering;
        let mut deleted = Vec::new();
        // Listed once, so that the many sessions without a mark cost nothing. When the marks
        // can't be listed, each session is asked for its own.
        let left: Option<HashSet<String>> =
            broca_records::move_fence::left::left_addresses(runtime.state_root())
                .ok()
                .map(|marked| marked.into_iter().collect());
        for (class, addr) in sessions {
            // A session that was left has no deadline, whatever its policy says: its messages
            // are a part of a chat that goes on elsewhere.
            if left.as_ref().is_none_or(|left| left.contains(&addr.0)) && runtime.keeps_off(&addr) {
                continue;
            }
            let mut memory =
                startup.then(|| crate::startup_memory::Pass::FullRetention.session(&addr.0));
            // A backend of its own for each session: a backend keeps every log it opens open
            // until it is dropped, and one shared across the whole pass held a file open for
            // each of the tens of thousands of sessions it read.
            let session_backend = LocalBackend::for_state_root(
                class.store_root(runtime.state_root()),
                runtime.state_root(),
            );
            match self
                .expire_store_session(
                    runtime,
                    &session_backend,
                    class,
                    &addr,
                    now_ms,
                    memory.as_mut(),
                )
                .await
            {
                Ok(Some(key)) => deleted.push(key),
                Ok(None) if class != StorageClass::Ephemeral => {
                    if let Err(error) = self
                        .unmark_settled(runtime, &session_backend, class, &addr)
                        .await
                    {
                        tracing::warn!(target: "retention", session = %addr.0, %error,
                            "a marked session's mark is kept; the session couldn't be read");
                    }
                }
                Ok(None) => {}
                Err(error) => {
                    tracing::warn!(target: "retention", session = %addr.0, %error,
                        "deletion deferred; the new storage's session couldn't be decided or deleted");
                }
            }
        }
        if self.store.changed.swap(false, Ordering::Relaxed) {
            let deadlines = self
                .store
                .deadlines
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone();
            if let Err(error) = kept::save(root, &deadlines) {
                // Only the next restart pays: its first pass reads the sessions again.
                self.store.changed.store(true, Ordering::Relaxed);
                tracing::warn!(target: "retention", %error,
                    "the retention deadlines found couldn't be kept on disk");
            }
        }
        deleted
    }

    /// Removes what remains of the session at `addr` after a crash cut its deletion short: its
    /// head is gone, so it reads as expired, but its logs and objects are still on disk. Under the
    /// session's lease, so no session is created at the address meanwhile; a lease held elsewhere
    /// leaves it to the next pass.
    fn finish_store_deletion(
        &self,
        runtime: &StoreRuntime,
        backend: &LocalBackend,
        addr: &SessionAddr,
    ) -> Result<(), String> {
        let Some(stored) = backend.deleted_head(addr).map_err(described)? else {
            return Ok(());
        };
        let triple = head::stored_triple(&stored).map_err(described)?;
        let key = BindIdentity::new(
            triple.project_root.clone(),
            triple.harness.clone(),
            triple.session.clone(),
        );
        if broca_core::session_addr(&key) != addr.0 {
            return Err(
                "the deleted session's head names a session filed under another address".into(),
            );
        }
        let Ok(_lease) = self.lease(&key) else {
            return Ok(());
        };
        let _deleting = Deleting::start(&self.store.deleting, &key);
        broca_records::move_fence::unlink(
            &runtime
                .state_root()
                .join("session-store-moves/streams")
                .join(&addr.0),
        )
        .map_err(|error| error.to_string())?;
        // The session's name is kept from when nothing of it is left, not from when the crash was.
        // A marker that can't be read is never forgotten, so it doesn't hold the deletion up.
        if let Err(error) = head::stored_session_id(&stored)
            .map_err(described)
            .and_then(|id| {
                broca_session_store::expired::deleted_at(
                    &StorageClass::Ephemeral.store_root(runtime.state_root()),
                    addr,
                    &id,
                    Some(self.clock.now_ms()),
                    runtime.deployment(),
                )
                .map_err(described)
            })
        {
            tracing::warn!(target: "retention", session = %addr.0, %error,
                "a deletion's marker couldn't be dated");
        }
        if backend.finish_deletion(addr).map_err(described)? {
            broca_provider::transport::cache_evidence_files::remove(runtime.state_root(), &addr.0);
            tracing::info!(target: "retention", session = %addr.0,
                "finished a deletion a crash had cut short");
        }
        Ok(())
    }

    /// Deletes the session at `addr` in the root of `class`, which `backend` reads, when its
    /// policy expired at or before `now_ms` and its lease is free, and returns who it was. `None`
    /// when it is kept.
    async fn expire_store_session(
        &self,
        runtime: &StoreRuntime,
        backend: &LocalBackend,
        class: StorageClass,
        addr: &SessionAddr,
        now_ms: u64,
        memory: Option<&mut crate::startup_memory::SessionMemory<'_>>,
    ) -> Result<Option<BindIdentity>, String> {
        // Taken before anything is read, so a write after this point gives a later pass another
        // stamp and the session is read again then.
        let Some(stamp) = backend.head_stamp(addr).map_err(described)? else {
            return Ok(None);
        };
        if backend.restore_key_absent(addr).map_err(described)? {
            // Only the encrypted ledger knows the deadline. The fence is not a deletion right.
            return Ok(None);
        }
        if self.unchanged_and_unexpired(addr, &stamp, now_ms) {
            return Ok(None);
        }
        let Some((stored, _)) = backend.read_stored_head(addr).map_err(described)? else {
            return Ok(None);
        };
        // A head names its session in the clear, so its lease can be named without the key. An
        // encrypted session's records can't be read before the deployment key has loaded.
        let triple = head::stored_triple(&stored).map_err(described)?;
        if head::stored_cipher(&stored).map_err(described)? != Cipher::None && !runtime.key_loaded()
        {
            return Ok(None);
        }
        let key = BindIdentity::new(
            triple.project_root.clone(),
            triple.harness.clone(),
            triple.session.clone(),
        );
        if broca_core::session_addr(&key) != addr.0 {
            return Err("the session's head names a session filed under another address".into());
        }
        if crate::fork_answer::fork_of(&key).is_some() {
            Box::pin(self.note_unsettled_fork(runtime, backend, addr, &key, &triple)).await;
        }
        // Decided first without the lease, so a session that hasn't expired costs no lease.
        let decided = self
            .store_deadline(runtime, backend, class, addr, &key, memory)
            .await?;
        let deadline = match decided {
            Decided::Deadline(deadline) => deadline,
            Decided::Damaged => {
                return self
                    .repair_then_expire(runtime, backend, class, addr, key, now_ms)
                    .await
            }
        };
        if self
            .store
            .deadlines
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains_key(&addr.0)
        {
            self.store
                .stamps
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(addr.0.clone(), stamp);
        }
        let Some(deadline) = deadline else {
            return Ok(None);
        };
        if deadline > now_ms {
            return Ok(None);
        }
        let slot = closed_view_load::acquire(&addr.0, "retention.delete").await;
        let lease = match self.lease(&key) {
            Ok(lease) => lease,
            Err(_) => {
                // An open actor holds the lease for as long as it is open: the session is in use.
                tracing::warn!(target: "retention", session = %addr.0,
                    "deletion deferred; lease or durable operation unavailable");
                return Ok(None);
            }
        };
        let deleting = Deleting::start(&self.store.deleting, &key);
        let deleted = self
            .delete_expired_store_session(
                runtime,
                backend,
                class,
                addr,
                &key,
                &triple,
                // The pass asked about the clock before it began.
                (now_ms, true),
                Some(slot),
            )
            .await;
        drop(deleting);
        drop(lease);
        Ok(deleted?.then_some(key))
    }

    /// Notes the fork whose session is `key` when its records leave something to settle. One that
    /// can't be read is passed over: deciding its deadline, which follows, says why.
    async fn note_unsettled_fork(
        &self,
        runtime: &StoreRuntime,
        backend: &LocalBackend,
        addr: &SessionAddr,
        key: &BindIdentity,
        triple: &SessionTriple,
    ) {
        let deployment = runtime.deployment();
        let Ok(Some(position)) = Session::stored_position(backend, addr, deployment).await else {
            return;
        };
        let view = closed_view_load::load(
            &addr.0,
            "retention.fork",
            Session::view_at(backend, addr.clone(), triple, deployment, &position),
        );
        let Ok(view) = view.await else {
            return;
        };
        let Ok(records) = view.records_from(0).await else {
            return;
        };
        let fork = crate::fork_state::ForkState::fold(records.iter().map(|(_, record)| record));
        if matches!(fork, Ok(Some(fork)) if fork.unsettled()) {
            self.store
                .unsettled_forks
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(key.clone());
        }
    }

    /// The forks that passes found with something to settle since this was last asked.
    pub(crate) fn take_unsettled_forks(&self) -> HashSet<BindIdentity> {
        let forks = std::mem::take(
            &mut *self
                .store
                .unsettled_forks
                .lock()
                .unwrap_or_else(|e| e.into_inner()),
        );
        self.store
            .handed_on_forks
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .extend(forks.iter().cloned());
        forks
    }

    /// Whether the session at `addr` is decided as kept without reading it: its head file still
    /// has the stamp it had when its deadline was confirmed, and that deadline is none or later
    /// than `now_ms`. A session whose kept deadline has passed is always read, so its deletion
    /// is decided from its records as they are now.
    fn unchanged_and_unexpired(&self, addr: &SessionAddr, stamp: &HeadStamp, now_ms: u64) -> bool {
        if self
            .store
            .stamps
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&addr.0)
            != Some(stamp)
        {
            return false;
        }
        self.store
            .deadlines
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&addr.0)
            .is_some_and(|(_, deadline)| deadline.is_none_or(|deadline| deadline > now_ms))
    }

    /// The deadline of the session `key` at `addr`, kept in the root of `class`, at its stored
    /// position: the kept one when the session hasn't changed since it was read, else the one its
    /// ledger gives, else, when the ledger can't tell, the one its whole history gives. A deadline
    /// of `None`: no retention policy, a run active or paused, or no record yet.
    async fn store_deadline(
        &self,
        runtime: &StoreRuntime,
        backend: &LocalBackend,
        class: StorageClass,
        addr: &SessionAddr,
        key: &BindIdentity,
        memory: Option<&mut crate::startup_memory::SessionMemory<'_>>,
    ) -> Result<Decided, String> {
        let deployment = runtime.deployment();
        let position = match Session::stored_position(backend, addr, deployment).await {
            Ok(Some(position)) => position,
            // A creation that never committed holds no record.
            Ok(None) => return Ok(Decided::Deadline(None)),
            Err(SessionError::NeedsRecovery) => return Ok(Decided::Damaged),
            Err(error) => return Err(self.unreadable_store_session(addr, error)),
        };
        if let Some(memory) = memory {
            memory.open_log_bytes(position.len);
        }
        if let Some(deadline) = Box::pin(runtime.deadline_at(key, class, position, self)).await {
            return Ok(Decided::Deadline(deadline));
        }
        // A writer moved the head between the probe and the read: decided on the next pass.
        let deadline = match closed_view_load::load(
            &addr.0,
            "retention.deadline",
            Session::view_at(
                backend,
                addr.clone(),
                &crate::store_open::triple(key),
                deployment,
                &position,
            ),
        )
        .await
        {
            Ok(view) if harness_freeze_blocks_deletion(&view.operations).is_some() => None,
            Ok(view) => match view.records_from(0).await {
                Ok(records) => session_deadline(&records, &view.operations)?,
                Err(SessionError::Moved) => return Ok(Decided::Deadline(None)),
                Err(error) => return Err(self.unreadable_store_session(addr, error)),
            },
            Err(SessionError::Moved) => return Ok(Decided::Deadline(None)),
            Err(SessionError::NeedsRecovery) => return Ok(Decided::Damaged),
            Err(error) => return Err(self.unreadable_store_session(addr, error)),
        };
        self.keep_deadline(&addr.0, position, deadline);
        Ok(Decided::Deadline(deadline))
    }

    /// The deadline retention found for the session at `addr` when it was read at `position`:
    /// `None` when none was found there, else whether that position gives it a deadline.
    pub(crate) fn kept_deadline(&self, addr: &str, position: &Position) -> Option<Option<u64>> {
        self.store
            .deadlines
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(addr)
            .filter(|(at, _)| at == position)
            .map(|(_, deadline)| *deadline)
    }

    /// Keeps `deadline` as the deadline the session at `addr` has at `position`, for later
    /// passes and reads to decide it by without reading its records again. A read may keep one
    /// from a position older than the head a pass last confirmed, so the head's stamp is
    /// forgotten too: the next pass reads the session's position again rather than trust it.
    pub(crate) fn keep_deadline(&self, addr: &str, position: Position, deadline: Option<u64>) {
        let previous = self
            .store
            .deadlines
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(addr.to_owned(), (position, deadline));
        self.store
            .stamps
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(addr);
        if previous != Some((position, deadline)) {
            self.store
                .changed
                .store(true, std::sync::atomic::Ordering::Relaxed);
        }
    }

    /// Removes the mark of the session at `addr` in the root of `class`, which `backend` reads,
    /// once nothing can make it due: it is gone, or it is neither released nor kept by a
    /// starter's policy that ends. A session not readable yet keeps its mark, and so does one
    /// whose deletion a crash cut short, until that deletion is finished here.
    async fn unmark_settled(
        &self,
        runtime: &StoreRuntime,
        backend: &LocalBackend,
        class: StorageClass,
        addr: &SessionAddr,
    ) -> Result<(), String> {
        let root = class.store_root(runtime.state_root());
        let Some((stored, _)) = backend.read_stored_head(addr).map_err(described)? else {
            // No pass lists every session outside the ephemeral root, so the mark is the only
            // way back to what a deletion cut short there left on disk.
            if backend.deleted_head(addr).map_err(described)?.is_some() {
                self.finish_store_deletion(runtime, backend, addr)?;
                if backend.deleted_head(addr).map_err(described)?.is_some() {
                    return Ok(());
                }
            }
            marks::remove(&root, addr).map_err(|error| error.to_string())?;
            // A session created at the address since its head was read above may have been
            // marked before that removal, ahead of the batch giving it a deadline: marked again,
            // so it isn't left unmarked. A needless mark costs a later pass one read.
            if backend.head_stamp(addr).map_err(described)?.is_some() {
                marks::mark(&root, addr).map_err(|error| error.to_string())?;
            }
            return Ok(());
        };
        if backend.restore_key_absent(addr).map_err(described)? {
            return Ok(());
        }
        let triple = head::stored_triple(&stored).map_err(described)?;
        if head::stored_cipher(&stored).map_err(described)? != Cipher::None && !runtime.key_loaded()
        {
            return Ok(());
        }
        let deployment = runtime.deployment();
        let Some(position) = Session::stored_position(backend, addr, deployment)
            .await
            .map_err(described)?
        else {
            return Ok(());
        };
        let view = closed_view_load::load(
            &addr.0,
            "retention.unmark",
            Session::view_at(backend, addr.clone(), &triple, deployment, &position),
        )
        .await
        .map_err(described)?;
        if marks::needs_mark(class, &view.operations) {
            return Ok(());
        }
        drop(view);
        // A writer marks the session before the batch that gives it a deadline, and holds the
        // session's lease while it writes: what was read above may be from before that batch.
        // So the mark goes only under the lease, when the session read again still needs none.
        // A lease held elsewhere leaves the mark to a later pass.
        let key = BindIdentity::new(
            triple.project_root.clone(),
            triple.harness.clone(),
            triple.session.clone(),
        );
        if broca_core::session_addr(&key) != addr.0 {
            return Err("the session's head names a session filed under another address".into());
        }
        let slot = closed_view_load::acquire(&addr.0, "retention.unmark").await;
        let Ok(_lease) = self.lease(&key) else {
            return Ok(());
        };
        // An open meanwhile waits for the lease rather than being refused, as it does for a
        // deletion.
        let _held = Deleting::start(&self.store.deleting, &key);
        let Some(position) = Session::stored_position(backend, addr, deployment)
            .await
            .map_err(described)?
        else {
            return Ok(());
        };
        let view = slot
            .load(Session::view_at(
                backend,
                addr.clone(),
                &triple,
                deployment,
                &position,
            ))
            .await
            .map_err(described)?;
        if !marks::needs_mark(class, &view.operations) {
            marks::remove(&root, addr).map_err(|error| error.to_string())?;
        }
        Ok(())
    }

    /// Counts the session at `addr` as unreadable and says why.
    fn unreadable_store_session(&self, addr: &SessionAddr, error: SessionError) -> String {
        self.mark_unreadable_address(addr.0.clone());
        format!("the session's records could not be read: {error:?}")
    }

    /// Deletes the session `key` at `addr` when, read again now under its lease, its policy has
    /// expired at or before `now_ms`. Returns whether it was deleted. The caller holds the lease.
    /// When the clock isn't `believed`, only a released session goes: its owner said so, and not
    /// the clock.
    #[allow(clippy::too_many_arguments)]
    async fn delete_expired_store_session(
        &self,
        runtime: &StoreRuntime,
        backend: &LocalBackend,
        class: StorageClass,
        addr: &SessionAddr,
        key: &BindIdentity,
        triple: &SessionTriple,
        (now_ms, believed): (u64, bool),
        slot: Option<closed_view_load::Slot>,
    ) -> Result<bool, String> {
        let state_root = runtime.state_root();
        // A head in two roots is damage, which is never resolved by deleting one of them.
        if broca_records::session_storage::session_storage_class(state_root, &addr.0)
            .map_err(|error| error.to_string())?
            != Some(class)
        {
            return Ok(false);
        }
        // A session frozen for a move, or moved away, waits for the move: deleting it here would
        // take the source a move still exports, or the moved head that refuses it here. Without
        // that head a later send could start the session again on this computer while it runs
        // on the other.
        if machine_residence_blocks_deletion(runtime, key)?.is_some() {
            return Ok(false);
        }
        // Under the lease no writer moves the head, so the session read here is the one deleted:
        // the store refuses the deletion if the head has moved past this position since.
        let deployment = runtime.deployment();
        let Some(position) = Session::stored_position(backend, addr, deployment)
            .await
            .map_err(|error| self.unreadable_store_session(addr, error))?
        else {
            return Ok(false);
        };
        // The opener and the expiring actor already hold the lease. They can wait for admission:
        // a view build reads the store without needing that lease or asking the actor to answer.
        let slot = match slot {
            Some(slot) => slot,
            None => closed_view_load::acquire(&addr.0, "retention.delete").await,
        };
        let view = slot
            .load(Session::view_at(
                backend,
                addr.clone(),
                triple,
                deployment,
                &position,
            ))
            .await
            .map_err(described)?;
        if harness_freeze_blocks_deletion(&view.operations).is_some() {
            return Ok(false);
        }
        if !believed && view.operations.released_at_ms.is_none() {
            return Ok(false);
        }
        let records = view
            .records_from(0)
            .await
            .map_err(|error| self.unreadable_store_session(addr, error))?;
        let Some(deadline) = session_deadline(&records, &view.operations)? else {
            return Ok(false);
        };
        if deadline > now_ms {
            return Ok(false);
        }
        // Spend not exported yet is recorded only in the session; it expires once the export
        // has it, which the session's next opening or run end retries. A runtime that exports no
        // spend never will, so there owed spend doesn't hold the session back: waiting would keep
        // a session that can't be deleted, which every later send to it would open again. The
        // same holds for spend that no export can ever take.
        if runtime.billing().is_some() {
            if owes_exportable_spend(runtime, class, key, &view, &records).await? {
                return Ok(false);
            }
            if let Some(until_ms) = owed_fork_spend_until_ms(&records) {
                let tried = self
                    .store
                    .handed_on_forks
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .contains(key);
                if now_ms < until_ms || !tried {
                    return Ok(false);
                }
                tracing::warn!(target: "retention", session = %addr.0, expired_at_ms = deadline,
                    "a fork is deleted although what it spent could not be written to the usage export; spending limits count that much too little");
            }
        }
        let prepared = self.prepare_deletion(runtime, key, &records)?;
        self.remove_read_session(
            runtime,
            backend,
            class,
            addr,
            key,
            triple,
            &view,
            &records,
            position.version,
            deadline,
            policy_deleted(&view.operations),
            &prepared,
        )
        .await?;
        self.store
            .handed_on_forks
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(key);
        tracing::info!(target: "retention", session = %addr.0, expired_at_ms = deadline,
            "expired session deleted from the new storage");
        Ok(true)
    }

    /// Deletes the session `key` at `addr` for the operator, when it holds no work a deletion
    /// would lose: no run active or paused, no queued send, no spend still to export. With
    /// `paused_run`, a paused run is deleted too, unless it waits on calls a provider holds:
    /// that run is still waiting for their results, which the provider may yet deliver. It may be
    /// kept in either storage class, with or without a retention policy. Deletion is
    /// retention's: the expiry marker first (dated `now_ms`), so reads of its runs answer expired
    /// and a session created at the address later carries its counter floors, then what a move
    /// left, then the session. An actor holding the session open holds its lease, so the
    /// session is refused [`OperatorDeletion::Held`] until it closes idle.
    pub(crate) async fn delete_store_session_for_operator(
        &self,
        runtime: &StoreRuntime,
        key: &BindIdentity,
        now_ms: u64,
        paused_run: bool,
    ) -> Result<OperatorDeletion, String> {
        let state_root = runtime.state_root();
        let addr = SessionAddr(broca_core::session_addr(key));
        let Some(class) =
            broca_records::session_storage::session_storage_class(state_root, &addr.0)
                .map_err(|error| error.to_string())?
        else {
            return Ok(OperatorDeletion::Absent);
        };
        if let Some(why) = machine_residence_blocks_deletion(runtime, key)? {
            return Ok(OperatorDeletion::Busy(why));
        }
        let slot = closed_view_load::acquire(&addr.0, "retention.operator_delete").await;
        let Ok(lease) = self.lease(key) else {
            // A read can distinguish a durable freeze from a writer holding the lease. It
            // cannot authorize deletion: a held lease always keeps the session.
            drop(slot);
            return Ok(match runtime.current_view(key).await {
                Ok(Some(view)) => harness_freeze_blocks_deletion(&view.operations)
                    .map_or(OperatorDeletion::Held, OperatorDeletion::Busy),
                _ => OperatorDeletion::Held,
            });
        };
        let deleting = Deleting::start(&self.store.deleting, key);
        let backend = LocalBackend::for_state_root(class.store_root(state_root), state_root);
        let triple = crate::store_open::triple(key);
        let deployment = runtime.deployment();
        let position = match Session::stored_position(&backend, &addr, deployment).await {
            Ok(Some(position)) => position,
            Ok(None) => return Ok(OperatorDeletion::Absent),
            Err(SessionError::NeedsRecovery) => return Ok(OperatorDeletion::Damaged),
            Err(error) => return Err(described(error)),
        };
        let view = slot
            .load(Session::view_at(
                &backend,
                addr.clone(),
                &triple,
                deployment,
                &position,
            ))
            .await;
        let view = match view {
            Ok(view) => view,
            Err(SessionError::NeedsRecovery) => return Ok(OperatorDeletion::Damaged),
            Err(error) => return Err(described(error)),
        };
        let operations = &view.operations;
        if let Some(why) = harness_freeze_blocks_deletion(operations) {
            return Ok(OperatorDeletion::Busy(why));
        }
        if let Some(run) = operations.run.as_ref().filter(|run| run.finished.is_none()) {
            let deletable = paused_run
                && run
                    .paused
                    .is_some_and(|reason| reason != broca_protocol::PauseReason::ToolHeld);
            if !deletable {
                return Ok(OperatorDeletion::Busy("a run is active or paused"));
            }
        }
        if !operations.queue.is_empty() {
            return Ok(OperatorDeletion::Busy("sends are queued"));
        }
        let records = view.records_from(0).await.map_err(described)?;
        if owes_exportable_spend(runtime, class, key, &view, &records).await? {
            return Ok(OperatorDeletion::Busy("a run's spend is not exported yet"));
        }
        if owed_fork_spend_until_ms(&records).is_some_and(|until_ms| now_ms < until_ms) {
            return Ok(OperatorDeletion::Busy(
                "a fork question's spend is not exported yet",
            ));
        }
        let abandoned = crate::spend_card::paused_run(operations).and_then(|run| {
            records
                .iter()
                .rev()
                .find_map(|(_, record)| match record {
                    Record::Pause(pause) if pause.run_id == run.run_id => Some(pause),
                    _ => None,
                })?
                .spend_limit
                .as_deref()
                .cloned()
                .map(|pause| (broca_protocol::RunId(run.run_id.clone()), pause))
        });
        let prepared = self.prepare_deletion(runtime, key, &records)?;
        self.remove_read_session(
            runtime,
            &backend,
            class,
            &addr,
            key,
            &triple,
            &view,
            &records,
            position.version,
            now_ms,
            policy_deleted(&view.operations),
            &prepared,
        )
        .await?;
        if let Some(abandoned) = abandoned {
            crate::spend_card::withdraw(runtime.executor(), abandoned);
        }
        // The session left no work, but the set of sessions to recover at startup may still name
        // it; a startup would find no session there.
        crate::store_open::recovery_index::remove(&class.store_root(state_root), &addr)
            .map_err(|error| error.to_string())?;
        drop(prepared);
        drop(deleting);
        drop(lease);
        tracing::info!(target: "retention", session = %addr.0, "session deleted for the operator");
        Ok(OperatorDeletion::Deleted)
    }

    /// Resolve fallible reads before retiring folder evidence, withdrawing calls or writing a fence.
    /// The caller already holds the session lease and keeps it until the returned guard drops.
    fn prepare_deletion<'a>(
        &'a self,
        runtime: &'a StoreRuntime,
        key: &BindIdentity,
        records: &[(u64, Record)],
    ) -> Result<PreparedDeletion<'a>, String> {
        let withdrawal = if let Some(withdraw) = self.withdraw.get() {
            let class = runtime
                .class_of(key)
                .map_err(|error| error.to_string())?
                .ok_or("the deleted session has no storage class")?;
            Some((withdraw.as_ref(), class))
        } else {
            None
        };
        let next_tag = counters::next_tag(records)?.unwrap_or(1);
        let folder = runtime
            .retire_folder_evidence(key)
            .map_err(|error| error.to_string())?;
        Ok(PreparedDeletion {
            next_tag,
            withdrawal,
            folder,
        })
    }

    /// Deletes the session `key` at `addr` in the root of `class`, read as `view` and `records`
    /// at head version `version`, under its lease: the expiry marker dated `expired_at_ms`, then
    /// any artifacts left by a move, then the session, then what the module caches of it. With
    /// `policy_deleted` the session reads as never there afterwards, not as expired.
    #[allow(clippy::too_many_arguments)]
    async fn remove_read_session(
        &self,
        runtime: &StoreRuntime,
        backend: &LocalBackend,
        class: StorageClass,
        addr: &SessionAddr,
        key: &BindIdentity,
        triple: &SessionTriple,
        view: &broca_session_store::session::SessionView<&LocalBackend>,
        records: &[(u64, Record)],
        version: broca_session_store::backend::Version,
        expired_at_ms: u64,
        policy_deleted: bool,
        prepared: &PreparedDeletion<'_>,
    ) -> Result<(), String> {
        let state_root = runtime.state_root();
        let deployment = runtime.deployment();
        // While the ledger still names them, so each withdrawal can say whose call it is.
        if let Some((withdraw, class)) = prepared.withdrawal {
            let calls = held::held_at_deletion(runtime, class, view.head().cipher(), records);
            if !calls.is_empty() {
                withdraw.withdraw_before_delete(calls).await;
            }
        }
        let next_notice_seq = records
            .iter()
            .filter_map(|(_, record)| match record {
                Record::Compaction(record) => {
                    serde_json::from_value::<StoredNotice>(record.body.clone().parse()).ok()
                }
                _ => None,
            })
            .filter(|notice| notice.kind == "compaction_notice")
            .filter_map(|notice| notice.seq?.checked_add(1))
            .max()
            .unwrap_or(1);
        broca_session_store::expired::write(
            &StorageClass::Ephemeral.store_root(state_root),
            addr,
            &view.head().session_id,
            broca_session_store::expired::Marker {
                format: 1,
                triple: triple.clone(),
                expired_at_ms,
                seq: 0,
                next_tag: prepared.next_tag,
                next_notice_seq,
                runs: records
                    .iter()
                    .filter_map(|(_, record)| match record {
                        Record::RunStart(start) => Some(start.run_id.clone()),
                        _ => None,
                    })
                    .collect(),
                history_version: Some(view.head().history_version),
                policy_deleted: policy_deleted.then_some(true),
                deleted_at_ms: Some(self.clock.now_ms()),
            },
            view.head().cipher(),
            deployment,
        )
        .map_err(described)?;
        // Outside the ephemeral root no pass lists every session, so a deletion a crash cuts
        // short there is found again only through the session's mark: it stays until the
        // session is gone.
        let marked = (class != StorageClass::Ephemeral).then(|| class.store_root(state_root));
        if let Some(root) = &marked {
            marks::mark(root, addr).map_err(|error| error.to_string())?;
        }
        // The cached move stream copies the session's content, so it goes before the session: a
        // crash between the two leaves the session to be deleted again, never the copy behind.
        broca_records::move_fence::unlink(
            &state_root.join("session-store-moves/streams").join(&addr.0),
        )
        .map_err(|error| error.to_string())?;
        // So do the files that hold the whole text of its cut tool results.
        if let Some(outputs) = self.outputs.get() {
            outputs.forget(key);
        }
        Session::delete(backend, addr, version)
            .await
            .map_err(described)?;
        prepared.folder.invalidate();
        runtime.forget_sealed_view_summary(addr);
        // Retire the candidate while the lease still excludes a new writer. A failed unlink
        // does not undo the deletion; startup can retry it from the durable expiry marker.
        if policy_deleted && runtime.policy_deleted_without_head(key) {
            if let Err(error) =
                crate::store_open::recovery_index::remove(&class.store_root(state_root), addr)
            {
                tracing::warn!(target: "lifecycle", %error, session = %addr.0,
                    "could not retire deleted session recovery candidate");
            }
        }
        if let Some(root) = &marked {
            marks::remove(root, addr).map_err(|error| error.to_string())?;
        }
        self.store
            .deadlines
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&addr.0);
        self.unreadable
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&addr.0);
        // Still under the lease, so no session created at the address afterwards loses its routes.
        if let Some(evict) = self.evict.get() {
            evict(key, expired_at_ms);
        }
        broca_provider::transport::cache_evidence_files::remove(state_root, &addr.0);
        crate::diagnostics::retention_deleted(key);
        // Under the lease, too. It comes last, because a caller that is dropped while it waits here
        // skips what would follow.
        if let Some(forget) = self.forget_requests.get() {
            forget(key).await;
        }
        Ok(())
    }
}

/// Whether the session `key`, read as `view` in the root of `class`, holds spend that an export
/// can still take ([`crate::store_billing::owes_exportable_spend`]). Nothing but the export says
/// whether it holds a cache warm recorded after its run was billed, so those among `records`, all of
/// the session's, are inserted here, and only one that couldn't be is still owed.
async fn owes_exportable_spend(
    runtime: &StoreRuntime,
    class: StorageClass,
    key: &BindIdentity,
    view: &broca_session_store::session::SessionView<&LocalBackend>,
    records: &[(u64, Record)],
) -> Result<bool, String> {
    let parts = runtime.parts_for(class, view.head().cipher());
    let keys_pending = runtime.deployment().has_pending_keys();
    if crate::store_billing::owes_exportable_spend(view, key, parts, keys_pending).await? {
        return Ok(true);
    }
    let Some(billing) = runtime.billing() else {
        return Ok(false);
    };
    let exported = billing.insert_late_warms(view, key, parts, records).await;
    Ok(!exported)
}

/// The part of a stored compaction record that numbers notices: records written by the earlier
/// compaction protocol keep its advance notices as `{"type": "compaction_notice", "seq": N, ...}`,
/// and a session deleted with them records the next free number in its expiry marker
/// (`broca_session_store::expired::Marker`), so a session recreated at the address numbers on.
#[derive(serde::Deserialize)]
struct StoredNotice {
    #[serde(rename = "type")]
    kind: String,
    seq: Option<u64>,
}

#[cfg(test)]
#[path = "retention_store_tests.rs"]
mod tests;

/// Why a session frozen for a move to another harness is kept. Its owner releases it once the chat
/// goes on elsewhere as a copy. From then on it goes as any other released session does, though its
/// freeze was never lifted.
pub(crate) fn harness_freeze_blocks_deletion(operations: &Operations) -> Option<&'static str> {
    (operations.harness_freeze.is_some() && operations.released_at_ms.is_none())
        .then_some("the session is frozen for a harness move")
}

/// Whether the session still has something to do, which keeps it from coming due. A frozen
/// session starts no run by itself, and a released one takes no send that could start one. So a
/// queued send that waits for another send's run will wait forever there, and holds nothing.
pub(crate) fn has_work(operations: &Operations) -> bool {
    let over = operations.harness_freeze.is_some() || operations.released_at_ms.is_some();
    operations
        .run
        .as_ref()
        .is_some_and(|run| run.finished.is_none())
        || operations
            .queue
            .iter()
            .any(|pending| !over || crate::store_open::left::starts_a_run(pending))
}

/// Checks the machine-move fence before loading the view. A retained moved head refuses new
/// sessions at the same address, so the old session cannot run on both computers. A part that a
/// move holds is a session that was left, and is kept as one.
fn machine_residence_blocks_deletion(
    runtime: &StoreRuntime,
    key: &BindIdentity,
) -> Result<Option<&'static str>, String> {
    match runtime.check_move(key, true) {
        Ok(()) => Ok(None),
        Err(crate::registry::OpenError::SessionMoving { .. }) => {
            Ok(Some("the session is being moved to another computer"))
        }
        Err(
            crate::registry::OpenError::SessionMoved { .. }
            | crate::registry::OpenError::SessionArchived { .. },
        ) => Ok(Some("the session moved to another computer")),
        Err(crate::registry::OpenError::SessionLeft) => Ok(Some(
            "the session's chat went on in another session, which may still need its messages",
        )),
        Err(error) => Err(format!("{error:?}")),
    }
}

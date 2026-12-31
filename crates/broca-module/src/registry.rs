//! The session registry: process-global admission for one actor per session.
//!
//! Every `session.*`/`run.*` op for a session is routed through this registry so a
//! teardown can never race a concurrent op. The registry mutex is held only for the fast
//! state check and slot transition, never across the slow lease acquire and session load. It
//! admits exactly one `Opening` per session (concurrent opens share it), tags each `Open` slot
//! with a generation (so a stale handle a racing op grabbed can be detected), and serializes
//! Open↔Closing↔Closed. Actor teardown stops subscribers and closes the session before
//! releasing the lease, so a replacement actor cannot overlap the old writer or routes.
//!
//! See `docs/session-actors.md` §2.

use broca_diagnostics::JobKind;

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use broca_protocol::{BindIdentity, BindPrincipal, RunId};
use broca_session_store::backend::SessionAddr;
use tokio::sync::{broadcast, mpsc, watch};

fn spawn_blocking<F, T>(kind: JobKind, work: F) -> tokio::task::JoinHandle<T>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    broca_diagnostics::spawn_blocking(kind, work)
}

const CLOSE_REOPEN_MAX_RETRIES: usize = 3;
const CLOSE_REOPEN_BACKOFF: std::time::Duration = std::time::Duration::from_millis(50);
/// How long a retention pass waits for the forks it settles, which go on beside it afterwards.
const FORK_SETTLE_WAIT: std::time::Duration = std::time::Duration::from_secs(10);

static SESSION_READS: AtomicU64 = AtomicU64::new(0);
static ACTOR_OPENS: AtomicU64 = AtomicU64::new(0);

tokio::task_local! {
    static SERVED_REQUEST_ACTOR_OPENED: Arc<AtomicBool>;
}

/// Run one served operation with a task-local marker for a successful actor open it starts.
///
/// The marker belongs to the opening request, not to a process-wide counter delta: other
/// sessions may open actors concurrently while this request is running.
pub async fn with_request_actor_opened<F: Future>(future: F) -> (F::Output, bool) {
    let opened = Arc::new(AtomicBool::new(false));
    let output = SERVED_REQUEST_ACTOR_OPENED
        .scope(opened.clone(), future)
        .await;
    (output, opened.load(Ordering::Relaxed))
}

/// `session.read` requests served by this process since boot.
///
/// This process-local lifetime count resets on restart; it is not a fleet total. Diff two
/// readings to derive a rate.
pub fn session_reads() -> u64 {
    SESSION_READS.load(Ordering::Relaxed)
}

/// Counts one `session.read` the handler serves.
pub(crate) fn count_session_read() {
    SESSION_READS.fetch_add(1, Ordering::Relaxed);
}

/// Registry actor opening attempts made by this process since boot.
///
/// Existing actors bypass the opening path and do not increment this process-local lifetime
/// count. It resets on restart and is not a fleet total; diff two readings to derive a rate.
pub fn actor_opens() -> u64 {
    ACTOR_OPENS.load(Ordering::Relaxed)
}

/// The tool list a session's latest episode was admitted with, as frozen on its `RunStarted`.
#[derive(Debug, Clone, PartialEq)]
pub struct SessionReadTools {
    /// The run whose `RunStarted` recorded `tools`.
    pub run_id: RunId,
    pub tools: Arc<Vec<broca_protocol::request::Tool>>,
}

/// The session identity a lineage is keyed by — the same triple the lease + log + store
/// partition use, so one identity covers the whole session.
pub type LineageKey = BindIdentity;

/// Why opening a lineage failed (as distinct from declining one caller's proposed creation).
#[derive(Debug, Clone)]
pub enum OpenError {
    HistoryRewriting,
    HistoryChanged,
    SessionMoving {
        cut_id: String,
    },
    SessionMoved {
        holder: Option<String>,
    },
    SessionArchived {
        archive: String,
    },
    /// The session's chat runs in another session now, for good.
    SessionLeft,
    Expired {
        expired_at_ms: u64,
    },
    RetentionInvalid(crate::retention::InvalidRetention),
    SessionClassInvalid(String),
    SessionAddress(broca_store::session_address::SessionAddressError),
    /// The session's lease is held by another live writer (another process/host).
    LeaseHeld(String),
    /// The lease store / log / replay failed while opening.
    Open(String),
    /// The session's damaged log must be repaired before anything can be read from it. A kind of
    /// its own, since a request has the log repaired on meeting it, and a request that has waited
    /// for a running repair is refused in similar words.
    NeedsRecovery,
    /// broca is stopping, so it opens no session. Nothing was written for the request.
    ModuleStopping,
    /// A read failure whose typed cause is still available.
    Classified {
        reason: String,
        class: broca_protocol::ErrorClass,
    },
    /// A send creating a head asked for `feature`, which the session store doesn't serve on a
    /// session's creating send yet. A head starts nowhere else, so it is refused, permanently,
    /// before any session is opened or created.
    NotServedOnNewStorage {
        feature: &'static str,
    },
    /// The session doesn't exist: the session store doesn't hold it, and no creating send or
    /// import asked for it. Nothing was created.
    UnknownSession,
}

impl std::fmt::Display for OpenError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::HistoryRewriting => {
                f.write_str("history is being rewritten; retry after its writer finishes recovery")
            }
            Self::HistoryChanged => {
                f.write_str("history changed while the page was read; read the newest page")
            }
            Self::SessionMoving { cut_id } => write!(f, "session_moving {{cutId: {cut_id}}}"),
            Self::SessionMoved {
                holder: Some(holder),
            } => {
                write!(f, "session_moved {{holder: {holder}}}")
            }
            Self::SessionMoved { holder: None } => f.write_str("session_moved"),
            Self::SessionArchived { archive } => write!(f, "This Fonso is archived in {archive}."),
            Self::SessionLeft => f.write_str("this session's chat went on in another session"),
            OpenError::Expired { expired_at_ms } => write!(f, "lineage expired at {expired_at_ms}"),
            OpenError::RetentionInvalid(_) => write!(f, "invalid retention"),
            OpenError::SessionClassInvalid(message) => f.write_str(message),
            OpenError::SessionAddress(error) => write!(f, "{error}"),
            OpenError::LeaseHeld(s) => write!(f, "session '{s}' held by a live writer"),
            OpenError::Open(s) | OpenError::Classified { reason: s, .. } => {
                write!(f, "open failed: {s}")
            }
            OpenError::NeedsRecovery => {
                write!(f, "open failed: {}", crate::store_open::NEEDS_RECOVERY)
            }
            OpenError::ModuleStopping => f.write_str("open failed: module is stopping"),
            OpenError::NotServedOnNewStorage { feature } => {
                f.write_str(&crate::store_actor::unserved_message(feature))
            }
            OpenError::UnknownSession => f.write_str("session does not exist"),
        }
    }
}

impl std::error::Error for OpenError {}

/// A cloneable handle to an open actor: the command channel + the actor's GENERATION (its
/// identity, used to detect a stale handle after a re-open).
#[derive(Clone)]
pub struct ActorHandle {
    pub gen: u64,
    pub(crate) tx: mpsc::Sender<crate::actor::LineageCmd>,
    /// The persisted identity of the opened session. Mailbox fixtures without a session have none.
    pub(crate) session_id: Option<broca_session_store::codec::Id128>,
    /// 1 while this session is driving a run, 0 while it is idle. Written by the actor at its
    /// own state transitions and read without touching the actor, so a health probe never
    /// queues behind the command loop.
    ///
    /// This exists because the durable run index cannot answer "is anything running right
    /// now". It CAN hold `active` rows, so a reader gets a confident zero rather than an
    /// obvious refusal -- and that zero is only as current as the last write. An operator
    /// deciding whether a restart will cut somebody's turn needs the present, not a
    /// well-formed reading of the recent past.
    pub(crate) run_in_flight: Arc<AtomicU64>,
    /// The session's first episode, once the actor knows it: set when the actor admits the
    /// session's first episode, or reads its history and finds it. Never changes after.
    pub(crate) first_episode: Arc<std::sync::OnceLock<FirstAdmission>>,
}

/// In-memory facts from the admitting run. The send key distinguishes a retry of the admitting
/// send from a different send that joined its run.
#[derive(Clone)]
pub(crate) struct FirstAdmission {
    pub(crate) episode: broca_core::FirstEpisodeV1,
    pub(crate) send_id: Option<String>,
}

impl ActorHandle {
    /// Send a command to the actor (awaiting if its channel is full — backpressure on the
    /// command queue). `Err` means the channel is CLOSED (the actor began Closing or
    /// exited), so the caller must re-route through the registry (re-open). The command is
    /// returned in the error so the caller can retry it.
    pub(crate) async fn send(
        &self,
        cmd: crate::actor::LineageCmd,
    ) -> Result<(), Box<crate::actor::LineageCmd>> {
        self.tx.send(cmd).await.map_err(|e| Box::new(e.0))
    }
}

#[derive(Clone)]
enum OpenNotice {
    Finished(Result<ActorHandle, OpenError>),
    /// There is no shared open result. Each waiter must use its own authority to open.
    Retry,
}

struct OpenGuard {
    inner: Arc<Inner>,
    key: LineageKey,
    gen: u64,
    ready: broadcast::Sender<OpenNotice>,
    committed: bool,
}

impl OpenGuard {
    fn new(
        inner: Arc<Inner>,
        key: LineageKey,
        gen: u64,
        ready: broadcast::Sender<OpenNotice>,
    ) -> Self {
        Self {
            inner,
            key,
            gen,
            ready,
            committed: false,
        }
    }

    fn commit(mut self) {
        self.committed = true;
    }
}

impl Drop for OpenGuard {
    fn drop(&mut self) {
        // A creation the open didn't take, because the session already existed or the open
        // failed first, ends with the open: it must not decide a later one.
        take_creation(&self.inner, &self.key, self.gen);
        if self.committed {
            return;
        }
        let mut slots = self.inner.slots.lock().unwrap();
        // Only this open's own slot: an actor that ended early may have cleared it, and a
        // later caller may have claimed the session for a new open since.
        if matches!(slots.get(&self.key), Some(Entry::Opening { gen, .. }) if *gen == self.gen) {
            slots.remove(&self.key);
        }
        drop(slots);
        // Wake waiters parked on `ready` with the same fail-closed open error.
        let _ = self.ready.send(OpenNotice::Finished(Err(OpenError::Open(
            "open cancelled or opener task dropped".into(),
        ))));
    }
}

/// Takes what the request opening `key` as generation `gen` creates the session with. The
/// creation another open left is not `gen`'s, and stays.
fn take_creation(inner: &Inner, key: &LineageKey, gen: u64) -> Option<CreatingSession> {
    let mut eligible = inner.store_eligible.lock().unwrap();
    if eligible.get(key).is_none_or(|(owner, _)| *owner != gen) {
        return None;
    }
    eligible.remove(key).map(|(_, creation)| creation)
}

pub(crate) struct CreatingSession {
    pub(crate) how: StoreCreation,
    pub(crate) reservation: Option<broca_store::session_address::ScopeReservation>,
}

/// One registry slot for a session.
enum Entry {
    /// An open is in flight; `ready` wakes coalesced waiters even if the open fails.
    Opening {
        gen: u64,
        /// Whether the request opening the session may create it.
        creates: bool,
        ready: broadcast::Sender<OpenNotice>,
    },
    /// An actor is live. `gen` is its identity (a finalizer/close only acts on its OWN
    /// generation, so it can't clobber a newer actor).
    Open { gen: u64, handle: ActorHandle },
    /// The actor is tearing down; ops await `done` then re-open (the close holds the slot
    /// so a new op can't race a half-torn state).
    Closing {
        gen: u64,
        done: broadcast::Sender<()>,
    },
    // (a Closed/Failed session is the ABSENT entry — removing the slot.)
}

/// A winning request's check against the runtime that would create its chat.
#[doc(hidden)]
pub type CreationCheck<'a> = dyn Fn(&crate::store_open::StoreRuntime) -> bool + Sync + 'a;

/// Constructs + spawns the actor for a session (acquire lease → replay → spawn the actor
/// task → return its handle). The registry stays agnostic to the lease/log/executor by
/// depending on this seam — the race harness supplies a fake opener (fake lease + fake
/// executor) so the admission concurrency is deterministically testable.
#[async_trait]
pub trait LineageOpener: Send + Sync {
    /// See [`crate::executor::RunExecutor::send_list_check`].
    fn send_list_check(&self) -> Option<Arc<dyn crate::executor::SendListCheck>> {
        None
    }

    async fn check_creating_plan_selection(
        &self,
        plan: &serde_json::Value,
    ) -> crate::executor::CreatingPlanSelection {
        self.check_plan_selection(plan)
            .await
            .map_err(crate::executor::CreatingPlanSelectionError::Invalid)
    }

    async fn check_plan_selection(
        &self,
        plan: &serde_json::Value,
    ) -> Result<
        Option<cortexkit_role_llm_runner::head_selection::PlanModel>,
        cortexkit_role_llm_runner::head_selection::PlanModelProblem,
    > {
        cortexkit_role_llm_runner::head_selection::check_plan(
            plan,
            &broca_wire::broca_role_describe(env!("CARGO_PKG_VERSION")).role,
            |_| None,
        )
    }
    /// The context limit a fresh run of `model` would freeze when its send names none
    /// (`RunExecutor::compaction_context_limit`, which says why a send's own limit doesn't
    /// count). An opener that runs nothing answers `Err`.
    async fn compaction_context_limit(
        &self,
        _model: &cortexkit_role_llm_runner::head_selection::PlanModel,
    ) -> Result<Option<u64>, String> {
        Err("this runner can't resolve a model's context limit".into())
    }
    /// Retire routes synchronously when retention deletes a session without an actor.
    fn on_session_deleted(&self, _session: &LineageKey) {}
    fn retire_session_transport(&self, _session: &LineageKey) {}
    fn retire_idle_session_transport(&self, _session: &LineageKey) {}
    fn retire_all_transports(&self) {}
    async fn save_cache_evidence(&self, _deadline: tokio::time::Instant) {}

    async fn media_profile(
        &self,
        _request: &broca_protocol::request::SubmissionRequest,
    ) -> Result<Option<Box<broca_provider::media_profile::MediaProfile>>, broca_core::RunError>
    {
        Ok(None)
    }
    /// The session store this opener serves sessions from and creates them in.
    fn store_slot(&self) -> &Arc<crate::store_open::StoreSlot>;
    /// Try the writer lease without opening an actor. A missing or busy lease leaves recovery
    /// registrations alone.
    fn try_recovery_lease(&self, _key: &LineageKey) -> Option<Box<dyn broca_core::LeaseHandle>> {
        None
    }
    /// The session store's runtime, once it has opened. It opens at the module's start, before
    /// any request is served, unless that open failed; then it opens when the deployment key
    /// loads.
    fn store_runtime(&self) -> Option<Arc<crate::store_open::StoreRuntime>> {
        self.store_slot().runtime()
    }
    /// The runtime a new session is created through, or why none can be created yet: the
    /// retryable `key_unavailable` while the deployment key of encrypted sessions still loads
    /// (the first seconds after a start).
    fn store_creating(&self) -> Result<Arc<crate::store_open::StoreRuntime>, OpenError> {
        let slot = self.store_slot();
        slot.creating_runtime()
            .ok_or_else(|| crate::store_open::key_unavailable(slot.key_id()))
    }
    /// Where model calls are published as step events, when this opener publishes them.
    fn step_events(&self) -> Option<Arc<crate::step_events::StepEvents>> {
        None
    }
    /// The runtime holding session `key`, if the session store keeps it; `None` for a session
    /// it doesn't keep. A session it keeps is refused `key_unavailable` while its deployment key
    /// hasn't loaded. A head that can't be checked is an error, never `None`.
    fn store_holding(
        &self,
        key: &LineageKey,
    ) -> Result<Option<Arc<crate::store_open::StoreRuntime>>, OpenError> {
        self.store_slot().holding(key)
    }
    /// Refuses a session that is moving to or from this computer, or has moved away; `write`
    /// says whether the caller would change it.
    fn check_move(&self, key: &LineageKey, write: bool) -> Result<(), OpenError> {
        let store = match self.store_holding(key)? {
            Some(store) => {
                store.check_move(key, write)?;
                store
            }
            None => match self.store_slot().runtime() {
                Some(store) => {
                    store.check_absent(key, write)?;
                    store
                }
                None => return Ok(()),
            },
        };
        if write {
            store.check_waits(key)?;
        }
        Ok(())
    }
    /// [`check_move`](Self::check_move) for a request that only asks what became of a message
    /// or a run, which a session that was left still answers.
    fn check_move_for_fate(&self, key: &LineageKey) -> Result<(), OpenError> {
        match self.store_holding(key)? {
            Some(store) => store.check_move_for(key, crate::store_open::MoveAccess::Fate),
            None => match self.store_slot().runtime() {
                Some(store) => store.check_absent(key, false),
                None => Ok(()),
            },
        }
    }
    /// Whether the session store keeps `key`. A head that can't be checked is an error, never
    /// `false`.
    fn serves_from_store(&self, key: &LineageKey) -> Result<bool, OpenError> {
        Ok(self.store_holding(key)?.is_some())
    }
    /// Read-only admission capability. Hookless test openers inherit the fail-closed default;
    /// an opener with a hook executor must report it without acquiring a lease or
    /// opening a session's log.
    fn hook_plane_available(&self) -> bool {
        false
    }

    /// Whether this opener's executor has a compaction plane. Defaults to false, the same
    /// fail-closed reading as the hook plane, without acquiring a lease or
    /// opening a session's log.
    fn compaction_supported(&self) -> bool {
        false
    }
    fn backup_classes(&self) -> Vec<String> {
        vec!["head".into()]
    }

    /// Open the actor for `key`, registering it under `gen`. The opener gives the actor a
    /// [`RegistryHandle`] (so the actor's close/finalizer can transition its own slot) and
    /// returns the actor's command handle.
    async fn open_with_retention(
        &self,
        key: &LineageKey,
        gen: u64,
        registry: RegistryHandle,
        retention: Option<u64>,
    ) -> Result<ActorHandle, OpenError> {
        if retention.is_some() {
            return Err(OpenError::Open("retention opener is not configured".into()));
        }
        self.open(key, gen, registry).await
    }
    async fn open_with_class(
        &self,
        key: &LineageKey,
        gen: u64,
        registry: RegistryHandle,
        retention: Option<u64>,
        _session_class: Option<String>,
    ) -> Result<ActorHandle, OpenError> {
        self.open_with_retention(key, gen, registry, retention)
            .await
    }
    /// Like `open_with_class`, but run `check` under the creation lease, only if a chat would
    /// be created. A true result suppresses creation and returns `Ok(None)` to the opener's caller.
    /// Openers that can create a store chat with outgoing receipts must implement this check.
    #[doc(hidden)]
    async fn open_with_creation_check(
        &self,
        key: &LineageKey,
        gen: u64,
        registry: RegistryHandle,
        retention: Option<u64>,
        session_class: Option<String>,
        _check: &CreationCheck<'_>,
    ) -> Result<Option<ActorHandle>, OpenError> {
        if self
            .store_slot()
            .runtime()
            .is_some_and(|store| store.has_outgoing_receipts())
        {
            return Err(OpenError::Open(
                "session opener does not check guarded creation".into(),
            ));
        }
        self.open_with_class(key, gen, registry, retention, session_class)
            .await
            .map(Some)
    }

    /// File-backed implementations classify status under the same session lease used
    /// for opening, and must refuse expired retained history without creating a writer.
    async fn open_for_status(
        &self,
        key: &LineageKey,
        gen: u64,
        registry: RegistryHandle,
    ) -> Result<ActorHandle, OpenError> {
        self.open(key, gen, registry).await
    }

    async fn open(
        &self,
        key: &LineageKey,
        gen: u64,
        registry: RegistryHandle,
    ) -> Result<ActorHandle, OpenError>;
}

/// The process-global registry.
#[derive(Clone)]
pub struct LineageRegistry {
    inner: Arc<Inner>,
}

/// Coordinates discovery needed to prove that an unrecorded session is new.
#[async_trait]
pub trait SessionInventoryReadiness: Send + Sync {
    fn start(&self);
    async fn wait(&self) -> Result<(), broca_store::session_address::SessionAddressError>;
}

mod adopt;
pub mod exporting;
mod harness_move;
mod idle_warm;
pub(crate) use idle_warm::{HARNESS_FROZEN, RELEASED_OR_MOVING, WARM_WITHHELD};
pub mod leaving;
pub(crate) mod media_head;
mod moved_away;
mod moving_in;
mod owner_payer_target;
use owner_payer_target::{Attempts, Slots};
#[doc(hidden)]
pub use owner_payer_target::{
    ClosedBindAuthorization, ClosedBindPublication, ClosedBindRelease, ClosedOwnerPayerSlot,
    ClosedOwnerPayerTarget, ClosedOwnerRead, ClosedOwnerSession, ClosedOwnerUnavailable,
    OwnerPayerTarget, OwnerPayerTargetSlot, RetentionDeadline, StoredScopeOwner,
};
mod parked;
mod reopen;
pub(crate) mod repair;
mod run_event_fetch;
pub mod store_move;
pub mod store_restore;

/// A failed durability boundary. Historical events survive successful session recovery.
#[derive(Clone, Debug)]
pub struct SealFailure {
    pub session: String,
    pub generation: u64,
    pub stage: SealFailureStage,
    pub timestamp: std::time::SystemTime,
    pub error: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SealFailureStage {
    Seal,
    SealDeadline,
    FinalSync,
    WriterShutdown,
}

#[derive(Default)]
struct SealState {
    failures: Vec<SealFailure>,
    recovery_debt: HashMap<LineageKey, SealFailure>,
}

/// Snapshot at the final stop's return point, not a later sampling of the actor slots.
#[derive(Clone, Debug)]
pub struct ShutdownReport {
    pub complete: bool,
    pub cause: &'static str,
    pub elapsed: std::time::Duration,
    pub budget: std::time::Duration,
    pub remaining_sessions: Vec<(String, &'static str)>,
    pub current_failures: Vec<SealFailure>,
    pub lifetime_failures: usize,
    pub recovery_debt: Vec<SealFailure>,
    pub latest_failure: Option<SealFailure>,
}

impl std::fmt::Display for ShutdownReport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}; elapsed={:?}; budget={:?}; remaining_sessions={:?}; current_failures={:?}; lifetime_failures={}; recovery_debt_sessions={}; recovery_debt={:?}; latest_failure={:?}",
            self.cause,
            self.elapsed,
            self.budget,
            self.remaining_sessions,
            self.current_failures,
            self.lifetime_failures,
            self.recovery_debt.len(),
            self.recovery_debt,
            self.latest_failure,
        )
    }
}

pub struct MoveSessionGuard {
    /// Actors retired by a mutating cut: each closed its writer, handed over the
    /// still-held session lease (absent if the writer could not close cleanly), and left
    /// its registry slot `Closing` under a close token this guard now owns. Dropping the
    /// guard releases each lease and then commits each slot closed, all before the cut
    /// gates release, so the next cut lock or opener finds the slot already absent
    /// instead of racing the retired actor's exit.
    retired: Vec<RetiredActor>,
    gates: Vec<tokio::sync::OwnedMutexGuard<()>>,
    actors: Vec<tokio::sync::oneshot::Sender<()>>,
    pub busy: Vec<(LineageKey, Option<String>)>,
    pub(crate) busy_run_ids: HashMap<LineageKey, RunId>,
}

/// One actor generation a mutating cut retired; see [`MoveSessionGuard`].
struct RetiredActor {
    key: LineageKey,
    tenure: Option<crate::actor::CutTenure>,
    close: CloseToken,
}

impl Drop for MoveSessionGuard {
    fn drop(&mut self) {
        // Release the lease before the slot turns absent, and turn the slot absent
        // before the gates (dropped with the fields below) let anyone else in.
        for retired in self.retired.drain(..) {
            drop(retired.tenure);
            retired.close.commit();
        }
    }
}

impl MoveSessionGuard {
    /// Whether this guard holds the session lease handed over by `key`'s closed actor.
    pub fn holds_tenure(&self, key: &LineageKey) -> bool {
        self.retired
            .iter()
            .any(|retired| &retired.key == key && retired.tenure.is_some())
    }
}

/// How a move holds an open session actor while it works on that session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CutLockMode {
    /// The move only reads. Open actors pause and later resume with their writer.
    Inspect,
    /// The move may publish or remove move markers for the session. An idle actor that
    /// owns its tenure through its writer closes that writer and hands the still-held
    /// lease to the guard; the guard commits its slot closed when released. Other actors
    /// pause as for `Inspect`; a busy actor refuses without changing its writer.
    Mutate,
    /// The session's chat goes on in another session (`LineageRegistry::leave_session`). As
    /// [`CutLockMode::Mutate`], but a queued send that only waits for a run to ride on doesn't
    /// make the actor busy: it is never going to be delivered here.
    Leave,
    /// A restore from backup replaces the session (`fence_for_restore`): any idle actor closes,
    /// tearing down its subscribers and joining its writer, and hands its session lease to the
    /// guard, whether its writer or the actor itself held it. A busy actor refuses without
    /// changing its writer.
    Retire,
}

type ToolRouteHealth = dyn Fn(&[LineageKey]) -> serde_json::Value + Send + Sync;

/// What creates a session in the session store, which decides the class of root it is created in
/// (`broca_records::session_storage::placement`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StoreCreation {
    /// A send: its session is durable when its `session_class` is one of `backup_classes`.
    Send,
    /// A file import, which only ever brings a long-lived agent head onto broca: its session is
    /// durable whatever its label.
    Import,
    /// A send labelled [`HEAD_SESSION_CLASS`], placed as a send is. A head starts only in the
    /// session store; if it can't be created there, it is refused.
    Head,
    /// A send carrying a storage policy (llm-runner `session_retention`), which picks its root
    /// whatever its label or `backup_classes` say (`crate::retention::policy::class_for`).
    Placed(broca_records::session_storage::StorageClass),
}

/// The session label of an agent head. A session a send with this label creates starts in the
/// new storage whenever the module has one (see [`StoreCreation::Head`]).
pub const HEAD_SESSION_CLASS: &str = "head";

/// What the `route.bind` checks know about a session's ownership.
// Built once per bind check and consumed at once, so the size gap between variants costs
// nothing worth a heap allocation.
#[allow(clippy::large_enum_variant)]
#[derive(Debug, Clone, PartialEq)]
pub enum BindOwnership {
    /// Read from the session's history, or authoritatively empty: no history at all, or the
    /// session expired.
    Known(broca_core::SessionOwnershipV1),
    /// This registry has no read-only history source, so it has nothing to check a bind
    /// against (the same answer a handler without history gives).
    NoHistorySource,
    /// Ownership could not be established: the validated read failed, or its coverage was
    /// unproven and decoding the whole log failed too. Callers must not treat this as a
    /// session without an owner.
    Unreadable(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SlotCounts {
    pub open: usize,
    pub opening: usize,
    pub closing: usize,
    /// Sessions driving a run at this instant.
    ///
    /// Distinct from `open`, and the distinction is the whole point: a slot stays Open while its
    /// session sits idle and closes on a TTL rather than when work finishes, so `open` answers
    /// "how many sessions exist" and this answers "is anything running". An operator deciding
    /// whether a restart will cut somebody's turn needs the second, and reading the first instead
    /// gives a plausible number about a different question.
    pub runs_in_flight: usize,
    /// System One batch calls (`classify.run`) running at this instant. They hold no session,
    /// so they are counted beside `runs_in_flight` rather than in it, and the stop's grace
    /// waits for them only as long as it waits for runs: a batch never extends the grace.
    pub batches_in_flight: usize,
}

/// A handle the actor uses to transition ITS OWN slot during close/finalize. Cloneable,
/// cheap; it never holds the registry lock across an await.
#[derive(Clone)]
pub struct RegistryHandle {
    inner: Arc<Inner>,
}

impl LineageRegistry {
    /// Prevent opening absent actors and pause existing actors, in session-ref order, so two
    /// moves sharing sessions lock them in the same order. The returned guard remains held through the durable cut completion.
    /// This is the inspection mode: no actor closes and the guard takes no tenure.
    pub async fn lock_move_sessions(
        &self,
        sessions: &[LineageKey],
        reject_open: bool,
    ) -> Result<MoveSessionGuard, OpenError> {
        self.lock_move_sessions_with_mode(sessions, reject_open, CutLockMode::Inspect)
            .await
    }

    /// Route a `run.cancel` to the lineage (same reopen-retry discipline as `send`).
    pub async fn route_cancel(
        &self,
        key: &LineageKey,
        run_id: broca_protocol::RunId,
    ) -> Result<crate::actor::CancelOutcome, OpenError> {
        self.route_cancel_at(key, run_id, broca_records::record::RunCancelAt::Now)
            .await
    }

    /// Supply the durable identity inventory before accepting routed session binds.
    pub fn set_session_address_inventory(&self, inventory: Arc<broca_store::SqliteStore>) {
        // The answers to requests that stop everything a session runs lie in the same database.
        self.inner.stop_alls.set_replies(Arc::clone(&inventory));
        self.set_session_address_resolver(inventory);
    }

    pub fn set_session_address_resolver(
        &self,
        inventory: Arc<dyn broca_store::SessionAddressResolver>,
    ) {
        assert!(
            self.inner.session_address_inventory.set(inventory).is_ok(),
            "session address inventory already configured"
        );
    }

    /// Share one repair coordinator across services using this registry.
    pub fn set_session_inventory_readiness(
        &self,
        readiness: Arc<dyn SessionInventoryReadiness>,
    ) -> Arc<dyn SessionInventoryReadiness> {
        self.inner
            .session_inventory_readiness
            .get_or_init(|| readiness)
            .clone()
    }

    /// Resolve a bind's session address through the configured inventory. A scoped bind passes
    /// its stamp as `reservation`, recorded only when the pair is new (see
    /// [`broca_store::SessionAddressResolver::resolve_session_address`]).
    pub async fn resolve_session_address(
        &self,
        bind: &broca_protocol::BindIdentity,
        workdir: Option<&std::path::Path>,
        reservation: Option<&broca_store::session_address::ScopeReservation>,
    ) -> Result<broca_protocol::BindIdentity, broca_store::session_address::SessionAddressError>
    {
        use broca_store::session_address::SessionAddressError;
        let inventory = self
            .inner
            .session_address_inventory
            .get()
            .cloned()
            .ok_or_else(|| {
                SessionAddressError::store_error("session address inventory is not configured")
            })?;
        let bind = bind.clone();
        let workdir = workdir.map(std::path::Path::to_path_buf);
        let reservation = reservation.cloned();
        let resolve = || {
            let inventory = inventory.clone();
            let bind = bind.clone();
            let workdir = workdir.clone();
            let reservation = reservation.clone();
            spawn_blocking(broca_diagnostics::JobKind::StoreWrite, move || {
                inventory.resolve_session_address(&bind, workdir.as_deref(), reservation.as_ref())
            })
        };
        let first = resolve().await.map_err(SessionAddressError::store_error)?;
        use broca_store::session_address::InventoryUnavailable;
        if !matches!(
            first,
            Err(SessionAddressError::Unavailable(
                InventoryUnavailable::IncompleteInventory | InventoryUnavailable::GapMarker
            ))
        ) {
            return first;
        }
        let Some(readiness) = self.inner.session_inventory_readiness.get() else {
            return first;
        };
        let ready = readiness.wait().await;
        let resolved = resolve().await.map_err(SessionAddressError::store_error)?;
        // Another writer can record the pair while discovery runs. Its positive
        // evidence remains usable even if unrelated discovery failed or timed out.
        if resolved.is_ok() || matches!(resolved, Err(SessionAddressError::Ambiguous)) {
            return resolved;
        }
        ready?;
        match resolved {
            Err(SessionAddressError::Unavailable(InventoryUnavailable::IncompleteInventory)) => {
                Err(SessionAddressError::Unavailable(
                    InventoryUnavailable::MigrationFailed(
                        "inventory changed before the new session could be reserved".into(),
                    ),
                ))
            }
            result => result,
        }
    }

    /// The scope (owner and ref) whose scoped `route.bind` reserved `key`'s address, if one did.
    /// `Ok(None)` also when this registry has no session address inventory: no bind can have
    /// reserved an address through it. An unreadable reservation is an error, never `None`, so
    /// a reserved session is not opened to everyone because its row could not be read.
    pub async fn scope_reservation(
        &self,
        key: &LineageKey,
    ) -> Result<Option<broca_core::scope_admission::ScopeReservation>, String> {
        let Some(inventory) = self.inner.session_address_inventory.get().cloned() else {
            return Ok(None);
        };
        let key = key.clone();
        spawn_blocking(JobKind::StoreRead, move || {
            inventory
                .scope_reservation(&key)
                .map_err(|error| format!("cannot read the session's scope reservation: {error}"))
        })
        .await
        .map_err(|error| error.to_string())?
    }

    /// Refuses the first send of a session whose address an owner's scoped bind reserved for
    /// somebody else. A reservation that cannot be read refuses the send as transient, never as
    /// "not reserved", which would let anyone start the session. broca's own sends pass.
    pub(crate) async fn check_first_send_scope(
        &self,
        key: &LineageKey,
        principal: Option<&broca_protocol::BindPrincipal>,
        scope: &broca_protocol::SendScope,
    ) -> Result<(), crate::serve::ServeError> {
        use crate::serve::ServeError;
        if *scope == broca_protocol::SendScope::Internal {
            return Ok(());
        }
        let ownership = broca_core::SessionOwnershipV1 {
            reservation: self
                .scope_reservation(key)
                .await
                .map_err(ServeError::Transient)?,
            ..Default::default()
        };
        broca_core::scope_admission::check_scope_reservation(&ownership, principal, scope)
            .map_err(ServeError::ScopeRefused)
    }

    /// `ownership` with [`broca_core::SessionOwnershipV1::reservation`] filled in from the
    /// inventory while the session has no episode. A session with episodes is returned as it
    /// is, without a read: its history decides who owns it.
    pub async fn with_scope_reservation(
        &self,
        key: &LineageKey,
        mut ownership: broca_core::SessionOwnershipV1,
    ) -> Result<broca_core::SessionOwnershipV1, String> {
        if ownership.episodes == 0 {
            ownership.reservation = self.scope_reservation(key).await?;
        }
        Ok(ownership)
    }

    pub(crate) async fn media_profile(
        &self,
        request: &broca_protocol::request::SubmissionRequest,
    ) -> Result<Option<Box<broca_provider::media_profile::MediaProfile>>, broca_core::RunError>
    {
        self.inner.opener.media_profile(request).await
    }

    pub(crate) fn send_list_check(&self) -> Option<Arc<dyn crate::executor::SendListCheck>> {
        self.inner.opener.send_list_check()
    }

    /// Where the sends to `key` wait for their model list.
    pub(crate) fn send_line(&self, key: &LineageKey) -> Arc<crate::send_list::SendLine> {
        let mut lines = self.inner.send_lines.lock().unwrap();
        if let Some(line) = lines.get(key).and_then(std::sync::Weak::upgrade) {
            return line;
        }
        lines.retain(|_, line| line.strong_count() != 0);
        let line = Arc::default();
        lines.insert(key.clone(), Arc::downgrade(&line));
        line
    }

    pub(crate) async fn check_creating_plan_selection(
        &self,
        plan: &serde_json::Value,
    ) -> crate::executor::CreatingPlanSelection {
        self.inner.opener.check_creating_plan_selection(plan).await
    }

    pub(crate) async fn check_plan_selection(
        &self,
        plan: &serde_json::Value,
    ) -> Result<
        Option<cortexkit_role_llm_runner::head_selection::PlanModel>,
        cortexkit_role_llm_runner::head_selection::PlanModelProblem,
    > {
        self.inner.opener.check_plan_selection(plan).await
    }

    /// The context limit a fresh run of `model` would freeze when its send names none, from
    /// the opener (`LineageOpener::compaction_context_limit`).
    pub(crate) async fn compaction_context_limit(
        &self,
        model: &cortexkit_role_llm_runner::head_selection::PlanModel,
    ) -> Result<Option<u64>, String> {
        self.inner.opener.compaction_context_limit(model).await
    }
    pub fn active_event_sessions(&self) -> Vec<LineageKey> {
        self.inner
            .slots
            .lock()
            .unwrap()
            .iter()
            .filter_map(|(session, entry)| match entry {
                Entry::Open { handle, .. } if handle.run_in_flight.load(Ordering::Relaxed) != 0 => {
                    Some(session.clone())
                }
                _ => None,
            })
            .collect()
    }

    /// The command channels of every open actor, for a report that asks each of them.
    pub(crate) fn open_actor_senders(&self) -> Vec<mpsc::Sender<crate::actor::LineageCmd>> {
        self.inner
            .slots
            .lock()
            .unwrap()
            .values()
            .filter_map(|entry| match entry {
                Entry::Open { handle, .. } => Some(handle.tx.clone()),
                _ => None,
            })
            .collect()
    }

    /// In-memory actor identities for route ownership diagnostics; never included in health JSON.
    pub fn open_sessions(&self) -> Vec<LineageKey> {
        self.inner
            .slots
            .lock()
            .unwrap()
            .iter()
            .filter_map(|(key, entry)| match entry {
                Entry::Open { .. } => Some(key.clone()),
                _ => None,
            })
            .collect()
    }

    /// Install what asks the tool modules to stop a session's work, for `session.stop_all`. Without
    /// it no module can be reached.
    pub fn set_session_stopper(&self, stopper: Arc<dyn crate::stop_all::SessionStopper>) {
        self.inner.stop_alls.set_modules(stopper);
    }

    pub(crate) fn stop_alls(&self) -> &crate::stop_all::StopAlls {
        &self.inner.stop_alls
    }

    pub fn set_tool_route_health(&self, health: Arc<ToolRouteHealth>) {
        let _ = self.inner.tool_route_health.set(health);
    }

    pub fn tool_routes_health(&self) -> serde_json::Value {
        let open = self.open_sessions();
        let mut health = self.inner.tool_route_health.get().map_or_else(
            || {
                serde_json::json!({
                    "open_session_actors": open.len(), "cached_routes": 0,
                    "cached_routes_per_provider": {}, "oldest_route_idle_secs": null,
                    "routes_for_closed_sessions": 0, "goodbye_failures_since_boot": 0,
                    "pending_goodbyes": 0,
                    "goodbye_retry_overflows_since_boot": 0,
                    "goodbye_giveups_since_boot": 0,
                })
            },
            |health| health(&open),
        );
        let holds = self.inner.actor_idle_holds.lock().unwrap();
        let mut reasons = std::collections::BTreeMap::<&str, usize>::new();
        for key in &open {
            if let Some((_, held)) = holds.get(key).filter(|(_, held)| !held.is_empty()) {
                for reason in held {
                    *reasons.entry(reason).or_default() += 1;
                }
            } else {
                *reasons.entry("idle_ttl").or_default() += 1;
            }
        }
        health["open_actor_reasons"] = serde_json::json!(reasons);
        health
    }
    pub async fn route_run_event(
        &self,
        session: &LineageKey,
        event_key: &str,
        principal: Option<&BindPrincipal>,
    ) -> Result<broca_wire::RunEventGetResponse, crate::serve::ServeError> {
        let row = if let Some(store) = self.inner.run_index.clone() {
            let key = event_key.to_owned();
            spawn_blocking(JobKind::StoreRead, move || store.read_run_event(&key))
                .await
                .map_err(|e| crate::serve::ServeError::Open(e.to_string(), None))?
                .map_err(|e| crate::serve::ServeError::Open(e, None))?
        } else {
            None
        };
        let caller = run_event_fetch::Caller::from(principal);
        let event = match run_event_fetch::authorize(row, session, &caller) {
            Ok(event) => event,
            Err(absence) => {
                self.inner
                    .run_event_absences
                    .record(&caller, absence, event_key);
                return Ok(broca_wire::RunEventGetResponse::Absent);
            }
        };
        Ok(broca_wire::RunEventGetResponse::Found {
            event_key: event_key.to_owned(),
            jcs: String::from_utf8(event.body)
                .map_err(|e| crate::serve::ServeError::Open(e.to_string(), None))?,
        })
    }
    fn cut_gate(&self, key: &LineageKey) -> Arc<tokio::sync::Mutex<()>> {
        let reference = broca_core::session_refs::legacy_session_ref(
            &key.harness,
            &key.project_root.to_string_lossy(),
            &key.session,
        );
        let mut gates = self.inner.cut_gates.lock().unwrap();
        gates.retain(|_, gate| gate.strong_count() != 0);
        let gate = gates
            .get(&reference)
            .and_then(std::sync::Weak::upgrade)
            .unwrap_or_else(|| Arc::new(tokio::sync::Mutex::new(())));
        gates.insert(reference, Arc::downgrade(&gate));
        gate
    }

    /// How many hold the gate of the session `key` or wait for it.
    #[cfg(feature = "test-clock")]
    #[doc(hidden)]
    pub fn cut_gate_users_for_test(&self, key: &LineageKey) -> usize {
        let reference = broca_core::session_refs::legacy_session_ref(
            &key.harness,
            &key.project_root.to_string_lossy(),
            &key.session,
        );
        let gates = self.inner.cut_gates.lock().unwrap();
        gates.get(&reference).map_or(0, |gate| gate.strong_count())
    }

    pub(crate) async fn lock_session_change(
        &self,
        key: &LineageKey,
    ) -> tokio::sync::OwnedMutexGuard<()> {
        let gate = {
            let mut gates = self.inner.change_gates.lock().unwrap();
            gates.retain(|_, gate| gate.strong_count() != 0);
            let gate = gates
                .get(key)
                .and_then(std::sync::Weak::upgrade)
                .unwrap_or_else(|| Arc::new(tokio::sync::Mutex::new(())));
            gates.insert(key.clone(), Arc::downgrade(&gate));
            gate
        };
        gate.lock_owned().await
    }

    /// Like [`Self::lock_move_sessions`], choosing how open actors are held. In
    /// [`CutLockMode::Mutate`] the guard may receive closed actors' session leases.
    pub async fn lock_move_sessions_with_mode(
        &self,
        sessions: &[LineageKey],
        reject_open: bool,
        mode: CutLockMode,
    ) -> Result<MoveSessionGuard, OpenError> {
        let mut sorted = sessions.to_vec();
        sorted.sort_by_key(|key| {
            broca_core::session_refs::legacy_session_ref(
                &key.harness,
                &key.project_root.to_string_lossy(),
                &key.session,
            )
        });
        sorted.dedup_by(|a, b| {
            broca_core::session_refs::legacy_session_ref(
                &a.harness,
                &a.project_root.to_string_lossy(),
                &a.session,
            ) == broca_core::session_refs::legacy_session_ref(
                &b.harness,
                &b.project_root.to_string_lossy(),
                &b.session,
            )
        });
        let mut guard = MoveSessionGuard {
            retired: Vec::new(),
            gates: Vec::new(),
            actors: Vec::new(),
            busy: Vec::new(),
            busy_run_ids: HashMap::new(),
        };
        for key in sorted {
            guard.gates.push(self.cut_gate(&key).lock_owned().await);
            if matches!(mode, CutLockMode::Mutate) {
                self.handle().stop_idle_warm(&key, RELEASED_OR_MOVING);
            }
            let handle = {
                let slots = self.inner.slots.lock().unwrap();
                if let Some((bound, _)) = slots.get_key_value(&key) {
                    if broca_core::session_refs::legacy_session_ref(
                        &bound.harness,
                        &bound.project_root.to_string_lossy(),
                        &bound.session,
                    ) != broca_core::session_refs::legacy_session_ref(
                        &key.harness,
                        &key.project_root.to_string_lossy(),
                        &key.session,
                    ) {
                        return Err(OpenError::Open(
                            "session actor belongs to a different carried bind triple".into(),
                        ));
                    }
                }
                match slots.get(&key) {
                    Some(Entry::Open { handle, .. }) => Some(handle.clone()),
                    Some(Entry::Opening { .. } | Entry::Closing { .. }) => {
                        return Err(OpenError::Open("session is opening or closing".into()))
                    }
                    None => None,
                }
            };
            if let Some(handle) = handle {
                if reject_open {
                    return Err(OpenError::Open("busy: session has an open actor".into()));
                }
                let (reply, wait) = tokio::sync::oneshot::channel();
                handle
                    .send(crate::actor::LineageCmd::CutLock { reply, mode })
                    .await
                    .map_err(|_| OpenError::Open("actor closed during cut lock".into()))?;
                let crate::actor::CutLockReply {
                    busy,
                    busy_run_id,
                    release,
                    retired,
                } = wait
                    .await
                    .map_err(|_| OpenError::Open("actor closed during cut lock".into()))?;
                if let Some(run_id) = busy_run_id {
                    guard.busy_run_ids.insert(key.clone(), run_id);
                }
                guard.busy.push((key.clone(), busy));
                guard.actors.push(release);
                if let Some(crate::actor::RetiredForCut { tenure, close }) = retired {
                    // Only a mutating cut may retire an actor or take its session lease.
                    debug_assert_ne!(mode, CutLockMode::Inspect);
                    guard.retired.push(RetiredActor {
                        key: key.clone(),
                        tenure,
                        close,
                    });
                }
            }
            self.inner.opener.retire_idle_session_transport(&key);
        }
        Ok(guard)
    }
    pub fn check_move(&self, key: &LineageKey, write: bool) -> Result<(), OpenError> {
        self.refuse_restoring(key)?;
        self.inner.opener.check_move(key, write)
    }

    /// [`Self::check_move`] for a request that a session that was left still answers.
    pub(crate) fn check_move_for_fate(&self, key: &LineageKey) -> Result<(), OpenError> {
        self.refuse_restoring(key)?;
        self.inner.opener.check_move_for_fate(key)
    }

    fn refuse_restoring(&self, key: &LineageKey) -> Result<(), OpenError> {
        // A restore holding a session the store doesn't serve yet refuses it until the restore
        // publishes it; the store answers for every session it serves. Both are known in
        // memory, so this check reads nothing.
        if !self.inner.opener.serves_from_store(key)? {
            if let Some(refusal) = self.inner.restore_fences.refusal(key) {
                return Err(refusal);
            }
        }
        Ok(())
    }

    pub fn compaction_supported(&self) -> bool {
        self.inner.opener.compaction_supported()
    }

    /// What serves `session.fork_*` on heads kept in the session store, dated by retention's
    /// clock. Refused retryably until the session store's runtime has opened.
    pub fn fork_manager(
        &self,
    ) -> Result<Arc<crate::fork_answer::ForkManager>, crate::fork_answer::ForkError> {
        if let Some(forks) = self.inner.forks.get() {
            return Ok(Arc::clone(forks));
        }
        let runtime = self.store_runtime().ok_or_else(|| {
            crate::fork_answer::ForkError::Transient(
                "the session store hasn't opened yet; retry once it has".into(),
            )
        })?;
        // Retention's clock when the daemon installed it; else the clock it would install, read
        // from the same state root.
        let clock = match self.inner.retention.get() {
            Some(service) => service.clock.clone(),
            None => broca_core::Clock::for_state_root(runtime.state_root()).unwrap_or_default(),
        };
        Ok(Arc::clone(self.inner.forks.get_or_init(|| {
            Arc::new(
                crate::fork_answer::ForkManager::new(runtime, clock)
                    .with_step_events(self.inner.opener.step_events()),
            )
        })))
    }

    /// The runtime serving sessions kept in the session store, for reads that take no lease.
    pub fn store_runtime(&self) -> Option<Arc<crate::store_open::StoreRuntime>> {
        self.inner.opener.store_runtime()
    }

    /// Where a send's attachments are uploaded: beside the sessions, under the state root.
    pub(crate) fn upload_store(&self) -> Option<broca_core::media_uploads::Uploads> {
        self.store_runtime()
            .map(|store| broca_core::media_uploads::Uploads::at(store.state_root()))
    }
    pub fn backup_classes(&self) -> Vec<String> {
        self.inner.opener.backup_classes()
    }

    pub fn set_spending_card_startup(&self, startup: crate::spend_card::Startup) {
        let _ = self.inner.spending_card_startup.set(startup);
    }

    pub fn spending_card_startup(&self) -> Option<&crate::spend_card::Startup> {
        self.inner.spending_card_startup.get()
    }

    /// The runtime a new session is created through, or the retryable `key_unavailable` while
    /// the deployment key of encrypted sessions still loads.
    pub(crate) fn store_creating(&self) -> Result<Arc<crate::store_open::StoreRuntime>, OpenError> {
        self.inner.opener.store_creating()
    }

    pub fn new(opener: Arc<dyn LineageOpener>) -> Self {
        let runtime = opener.store_runtime();
        let folders = runtime
            .as_ref()
            .map_or(&[][..], |store| store.chat_parts.folders.as_slice());
        Self::new_with_run_index(opener, None, folders)
    }

    /// Build a registry that reads published run-event bodies (`run.event.get`) from
    /// `run_index`, the outbox the run-event publisher writes.
    pub fn new_with_run_index(
        opener: Arc<dyn LineageOpener>,
        run_index: Option<Arc<dyn broca_core::RunEventBodies>>,
        part_folders: &[crate::chat_parts::PartFolder],
    ) -> Self {
        Self {
            inner: Arc::new(Inner {
                session_address_inventory: std::sync::OnceLock::new(),
                session_inventory_readiness: std::sync::OnceLock::new(),
                tool_route_health: std::sync::OnceLock::new(),
                spending_card_startup: std::sync::OnceLock::new(),
                stop_alls: Default::default(),
                actor_idle_holds: Mutex::new(HashMap::new()),
                waiting_subscribers: Mutex::new(HashMap::new()),
                parked_subscribers: parked::Parked::default(),
                actor_close_reasons: Mutex::default(),
                idle_warms: Mutex::new(HashMap::new()),
                idle_warm_stops: Mutex::new(HashSet::new()),
                #[cfg(test)]
                reopen_after: std::sync::OnceLock::new(),
                #[cfg(test)]
                reopens: AtomicUsize::new(0),
                batches_in_flight: Arc::new(AtomicUsize::new(0)),
                retention: std::sync::OnceLock::new(),
                late_results: std::sync::OnceLock::new(),
                forks: std::sync::OnceLock::new(),
                package_sources: moving_in::Sources::default(),
                history_stores: crate::sealed_history::offer::HistoryStores::reading(part_folders),
                owners: Mutex::new(HashMap::new()),
                restore_fences: Default::default(),
                repairs: Default::default(),
                store_restorer: std::sync::OnceLock::new(),
                #[cfg(test)]
                close_started: tokio::sync::watch::channel(0).0,
                plan_admitter: std::sync::OnceLock::new(),
                slots: Mutex::new(Slots::default()),
                closed_payer_attempts: Mutex::new(Attempts::default()),
                cut_gates: Mutex::new(HashMap::new()),
                change_gates: Mutex::new(HashMap::new()),
                send_lines: Mutex::new(HashMap::new()),
                next_gen: AtomicU64::new(1),
                store_eligible: Mutex::new(HashMap::new()),
                opener,
                run_index,
                run_event_absences: run_event_fetch::AbsenceLog::default(),
                stopping: tokio_util::sync::CancellationToken::new(),
                accepting_drain: tokio_util::sync::CancellationToken::new(),
                accepting_drain_deadline_ms: std::sync::OnceLock::new(),
                seal: tokio_util::sync::CancellationToken::new(),
                seal_state: Mutex::new(SealState::default()),
                shutdown_report: Mutex::new(None),
                restart_resume_generation: watch::channel(0).0,
                sign_in_waits: Default::default(),
                routing_hints: Default::default(),
                cache: crate::cache::CacheTable::default(),
                packages: Default::default(),
            }),
        }
    }

    /// Install what reads a frozen config's prompt-cache declaration. Set once, before serving;
    /// only the first installation takes effect.
    pub fn set_cache_declarer(&self, declarer: Arc<dyn crate::cache::CacheDeclarer>) {
        self.inner.cache.set_declarer(declarer);
    }

    /// What `config` declares about its prompt cache, when a declarer is installed and can read
    /// it.
    pub fn cache_declaration(
        &self,
        config: &broca_records::record::RunConfig,
    ) -> Option<crate::cache::CacheDeclaration> {
        self.inner.cache.declare(config)
    }

    /// The session's prompt-cache clock, from memory: `None` when this process has sent no
    /// request of the session.
    pub fn cache_clock_reading(&self, key: &LineageKey) -> Option<broca_core::CacheClockReading> {
        self.inner.cache.reading(key)
    }

    /// The cache declaration of the episode `run_id`, when it admitted the session in this
    /// process.
    pub fn admitted_cache(
        &self,
        key: &LineageKey,
        run_id: &RunId,
    ) -> Option<crate::cache::CacheDeclaration> {
        self.inner.cache.admitted(key, run_id)
    }

    /// Route a `session.warm` to the lineage (same reopen-retry discipline as `send`).
    pub async fn route_warm(
        &self,
        key: &LineageKey,
        lineage_id: Option<String>,
    ) -> Result<crate::actor::WarmOutcome, OpenError> {
        self.route_warm_mode(key, lineage_id, false).await
    }

    async fn route_warm_mode(
        &self,
        key: &LineageKey,
        lineage_id: Option<String>,
        idle_auto: bool,
    ) -> Result<crate::actor::WarmOutcome, OpenError> {
        use crate::actor::{LineageCmd, WarmOutcome};
        loop {
            if idle_auto && !self.inner.opener.serves_from_store(key)? {
                return Err(OpenError::Open(
                    "idle warming requires session storage".into(),
                ));
            }
            self.check_move(key, true)?;
            self.check_expired(key, None).await?;
            // A session that doesn't exist has sent no model request to warm.
            let handle = match self.actor_for(key).await {
                Err(OpenError::UnknownSession) => {
                    return Ok(WarmOutcome::Refused(broca_wire::WarmRefusal::new(
                        broca_wire::WarmRefusalDetail::NoStepYet,
                    )))
                }
                handle => handle?,
            };
            let (reply, rx) = tokio::sync::oneshot::channel();
            let cmd = LineageCmd::Warm {
                lineage_id: lineage_id.clone(),
                idle_auto,
                reply,
            };
            if handle.send(cmd).await.is_err() {
                continue;
            }
            match rx.await {
                Ok(WarmOutcome::Reopen) => continue,
                Ok(other) => return Ok(other),
                Err(_) => continue,
            }
        }
    }

    /// The compaction-runner wire adapter uses `bind` before acknowledging its
    /// route, then the same session-bound entry point for all three operations.
    pub async fn route_compaction_v2(
        &self,
        key: &LineageKey,
        caller: Option<String>,
        method: String,
        params: Box<serde_json::value::RawValue>,
    ) -> Result<Box<serde_json::value::RawValue>, broca_core::compaction_v2::protocol::wire::Refusal>
    {
        use broca_core::compaction_v2::protocol::wire::{not_permitted_reasons, Refusal};
        let internal = |message: String| Refusal::new("internal_error", message, None);
        let not_held =
            || Refusal::compaction_not_permitted(not_permitted_reasons::SESSION_NOT_HELD);
        let entries = method == "session.entries";
        let move_list = method == broca_wire::head_import::OP_HARNESS_MOVE_LIST_PAGE;
        let store = self.store_holding(key).map_err(|error| {
            if (entries || move_list)
                && matches!(error, OpenError::Open(_) | OpenError::Classified { .. })
                && self.policy_deleted_without_head(key)
            {
                if move_list {
                    crate::store_entries::move_list::gone()
                } else {
                    not_held()
                }
            } else {
                internal(error.to_string())
            }
        })?;
        if let Some(store) = store {
            let addr = SessionAddr(broca_core::session_addr(key));
            store.refuse_left(&addr).map_err(|error| match error {
                OpenError::SessionLeft => Refusal::new(
                    cortexkit_role_llm_runner::errors::SESSION_LEFT,
                    error.to_string(),
                    None,
                ),
                error => internal(error.to_string()),
            })?;
            let reply = if method == "session.apply_view" {
                crate::store_entries::apply_view(self, &store, key, caller, params).await
            } else {
                crate::store_entries::compaction_runner(self, &store, key, caller, method, params)
                    .await
            };
            // The copy that a move or an archive leaves here can't be read, and asking again
            // doesn't help. Where the session went isn't said: a caller that may not ask gets
            // this answer too.
            if matches!(&reply, Err(error) if error.code == "internal_error") && store.has_left(key)
            {
                return Err(Refusal::new(
                    cortexkit_role_llm_runner::errors::SESSION_HELD_ELSEWHERE,
                    "this session moved to another computer or is archived".to_owned(),
                    None,
                ));
            }
            if (entries || move_list)
                && matches!(&reply, Err(error) if error.code == "internal_error")
                && self.policy_deleted_without_head(key)
            {
                return Err(if move_list {
                    crate::store_entries::move_list::gone()
                } else {
                    not_held()
                });
            }
            return reply;
        }
        // A session the store doesn't hold exists nowhere, so no compaction provider holds it.
        Err(if move_list {
            crate::store_entries::move_list::gone()
        } else {
            not_held()
        })
    }

    /// Install the admitter for sends carrying a fetch plan. Set once, before serving; only the
    /// first installation takes effect.
    pub fn set_plan_admitter(&self, admitter: Arc<dyn broca_fetch_plan::PlanAdmitter>) {
        let _ = self.inner.plan_admitter.set(admitter);
    }

    /// The installed admitter for sends carrying a fetch plan, or `None` if none was installed.
    pub fn plan_admitter(&self) -> Option<Arc<dyn broca_fetch_plan::PlanAdmitter>> {
        self.inner.plan_admitter.get().cloned()
    }

    /// Query the executor's hook adapter without opening a session actor.
    pub fn hook_plane_available(&self) -> bool {
        self.inner.opener.hook_plane_available()
    }

    /// Read the immutable first sender without opening an actor (which could resume work).
    /// Prefer the materialized admission index; an unprojected or legacy session needs one
    /// durable-WAL fallback. Eviction forgets only the optimization, never the recorded sender.
    pub async fn frozen_sender(
        &self,
        key: &LineageKey,
    ) -> Result<Option<Option<broca_protocol::BindPrincipal>>, OpenError> {
        match self.check_authorization_expired(key).await {
            // A deleted session has no sender: the next send starts a new one.
            Err(OpenError::Expired { .. } | OpenError::UnknownSession) => return Ok(None),
            Err(error) => return Err(error),
            Ok(()) => {}
        }
        if let Some(store) = self.store_holding(key)? {
            let ownership = store_ownership_checks(self, &store, key).await?.owner;
            return Ok((ownership.episodes > 0).then_some(ownership.first_principal));
        }
        Ok(None)
    }

    /// Cancel/retract ownership from a live reader, a checkpoint plus its durable suffix, or
    /// the complete log when no checkpoint is usable. Never open an actor to obtain it. Refused
    /// while a repair may have lost who owns the session: its records would admit everybody.
    pub(crate) async fn owner_ownership(
        &self,
        key: &LineageKey,
    ) -> Result<broca_core::SessionOwnershipV1, OpenError> {
        self.check_authorization_expired(key).await?;
        let checks = self.durable_ownership_checks(key).await?;
        Ok(checks.with_known_owner()?.owner)
    }

    /// Whether the caller may cancel a run of the session or retract a message, as its owner.
    pub(crate) async fn owner_access(
        &self,
        key: &LineageKey,
        principal: Option<&broca_protocol::BindPrincipal>,
        scope: &broca_protocol::SendScope,
    ) -> Result<(), crate::serve::ServeError> {
        let ownership = self.owner_ownership(key).await?;
        broca_core::scope_admission::decide_owner_access(&ownership, principal, scope)
            .map_err(crate::serve::ServeError::ScopeRefused)
    }

    /// Read the submission's original sender even after delivery or retraction, so retries
    /// retain the same authorization. Missing or ambiguous attribution grants no exception.
    pub(crate) async fn recorded_submission_sender(
        &self,
        key: &LineageKey,
        submission_id: &str,
    ) -> Result<Option<broca_protocol::BindPrincipal>, OpenError> {
        if let Some(store) = self.store_holding(key)? {
            use crate::store_reads::query;
            let sender = store
                .read(
                    self,
                    key,
                    query::AuthorizationSubmissionSender(submission_id.into()),
                )
                .await
                .map_err(crate::store_reads::open_error)?;
            return match sender {
                None => Ok(None),
                Some(sender) => sender.map_err(crate::store_reads::open_error),
            };
        }
        Ok(None)
    }

    /// Cold grant lookup never opens an actor, whose recovery could write history.
    pub(crate) async fn interrupt_cancel_granted(
        &self,
        key: &LineageKey,
        module_id: &str,
    ) -> Result<bool, OpenError> {
        self.check_authorization_expired(key).await?;
        let Some(store) = self.store_holding(key)? else {
            return Ok(false);
        };
        let checks = store_ownership_checks(self, &store, key).await?;
        Ok(checks
            .interrupt_senders
            .iter()
            .any(|sender| broca_protocol::same_module(sender, module_id)))
    }

    /// The checks a cancel's authorization makes before its ownership lookup: an expired
    /// session's authorization, and a session this registry can't serve for another reason than
    /// a move. A moving or moved session goes on to the ownership lookup's full log validation.
    async fn check_cancel_reachable(
        &self,
        key: &LineageKey,
    ) -> Result<(), crate::serve::ServeError> {
        self.check_authorization_expired(key).await?;
        match self.check_move(key, true) {
            Err(
                OpenError::SessionMoving { .. }
                | OpenError::SessionMoved { .. }
                | OpenError::SessionArchived { .. }
                | OpenError::SessionLeft,
            )
            | Ok(()) => Ok(()),
            Err(error) => Err(error.into()),
        }
    }

    pub(crate) async fn resolve_cancel_authority(
        &self,
        key: &LineageKey,
        principal: Option<&broca_protocol::BindPrincipal>,
        scope: &broca_protocol::SendScope,
        at: broca_records::record::RunCancelAt,
    ) -> Result<crate::actor::CancelAuthority, crate::serve::ServeError> {
        use crate::{actor::CancelAuthority, serve::ServeError};
        self.check_cancel_reachable(key).await?;
        let ownership = self.owner_ownership(key).await?;
        let refusal =
            match broca_core::scope_admission::decide_owner_access(&ownership, principal, scope) {
                Ok(()) => return Ok(CancelAuthority::Owner),
                Err(refusal) => refusal,
            };
        if let (
            broca_records::record::RunCancelAt::Now,
            Some(broca_protocol::BindPrincipal::Reserved { module_id }),
        ) = (at, principal)
        {
            if self.interrupt_cancel_granted(key, module_id).await? {
                return Ok(CancelAuthority::Sender);
            }
        }
        Err(ServeError::ScopeRefused(refusal))
    }

    /// Upload authorization uses the session owner and the sender grants from the first plan.
    pub(crate) async fn upload_ownership(
        &self,
        key: &LineageKey,
    ) -> Result<crate::store_authorization::OwnershipChecks, OpenError> {
        self.check_authorization_expired(key).await?;
        self.durable_ownership_checks(key).await?.with_known_owner()
    }

    /// Upload link authorization must not rediscover the store after its caller pins a runtime.
    pub(crate) async fn upload_ownership_in(
        &self,
        key: &LineageKey,
        store: &crate::store_open::StoreRuntime,
    ) -> Result<crate::store_authorization::OwnershipChecks, crate::serve::ServeError> {
        allow_move_for_ownership(self.check_expired_on(store, key, None, None, true).await)?;
        self.refuse_restoring(key)?;
        allow_move_for_ownership(store.check_move(key, true))?;
        read_store_ownership_checks(self, store, key, None).await
    }

    async fn durable_ownership_checks(
        &self,
        key: &LineageKey,
    ) -> Result<crate::store_authorization::OwnershipChecks, OpenError> {
        allow_move_for_ownership(self.check_move(key, true))?;
        match self.store_holding(key)? {
            Some(store) => store_ownership_checks(self, &store, key).await,
            // A session no send created has no run, so no owner yet.
            None => Ok(Default::default()),
        }
    }

    /// The ownership summary of a session's durable history, read without opening its actor,
    /// for the prechecks that run before a session's actor sees a send or a bind. `None` when
    /// this registry has no read-only source or the history cannot be read. Each caller treats
    /// `None` as unknown: the session's actor makes the same decision authoritatively. The
    /// stamped-bind adoption check must not skip on unknown and uses [`Self::bind_ownership`].
    pub async fn session_ownership_for_bind(
        &self,
        key: &LineageKey,
    ) -> Option<broca_core::SessionOwnershipV1> {
        match self.bind_ownership(key).await {
            BindOwnership::Known(ownership) => Some(ownership),
            BindOwnership::NoHistorySource => None,
            BindOwnership::Unreadable(error) => {
                tracing::warn!(
                    target: "scope",
                    error = %error,
                    "route.bind ownership unknown, history unreadable",
                );
                None
            }
        }
    }

    /// The ownership a `route.bind` is checked against. The validated reader answers first,
    /// from the live session, a cached or stored checkpoint plus its log suffix, or the whole
    /// log. When that reader cannot prove it covered the whole history, the whole log is
    /// decoded instead, as stores without range proofs serve it. A validated-read error, or a
    /// failed whole-log fallback, is [`BindOwnership::Unreadable`]; a validated-read error is
    /// never retried against any other source.
    pub async fn bind_ownership(&self, key: &LineageKey) -> BindOwnership {
        let ownership = match self.bind_history_ownership(key).await {
            BindOwnership::Known(ownership) => ownership,
            other => return other,
        };
        // A session with no episode yet belongs to whoever reserved its address under a scope,
        // if anyone did; every check that reads this ownership applies that reservation.
        match self.with_scope_reservation(key, ownership).await {
            Ok(ownership) => BindOwnership::Known(ownership),
            Err(error) => BindOwnership::Unreadable(error),
        }
    }

    /// Bind and send prechecks need only the decisions derived from the full ownership summary.
    pub(crate) async fn bind_checks(
        &self,
        key: &LineageKey,
    ) -> Result<crate::store_authorization::OwnershipChecks, String> {
        let mut checks = match self.bind_ownership_store(key).await? {
            Some(store) => store_ownership_checks(self, &store, key)
                .await
                .map_err(|error| error.to_string())?,
            None => Default::default(),
        };
        checks.owner = self.with_scope_reservation(key, checks.owner).await?;
        Ok(checks)
    }

    pub(crate) async fn optional_bind_checks(
        &self,
        key: &LineageKey,
    ) -> Option<crate::store_authorization::OwnershipChecks> {
        match self.bind_checks(key).await {
            Ok(checks) => Some(checks),
            Err(error) => {
                tracing::warn!(
                    target: "scope",
                    error = %error,
                    "route.bind ownership unknown, history unreadable",
                );
                None
            }
        }
    }

    async fn bind_history_ownership(&self, key: &LineageKey) -> BindOwnership {
        match self.bind_ownership_store(key).await {
            Ok(Some(store)) => match store_session_ownership(self, &store, key).await {
                Ok(ownership) => BindOwnership::Known(ownership),
                Err(error) => BindOwnership::Unreadable(error.to_string()),
            },
            Ok(None) => BindOwnership::Known(broca_core::SessionOwnershipV1::default()),
            Err(error) => BindOwnership::Unreadable(error),
        }
    }

    async fn bind_ownership_store(
        &self,
        key: &LineageKey,
    ) -> Result<Option<Arc<crate::store_open::StoreRuntime>>, String> {
        if matches!(
            self.check_expired(key, None).await,
            Err(OpenError::Expired { .. })
        ) {
            return Ok(None);
        }
        self.store_holding(key).map_err(|error| error.to_string())
    }

    pub(crate) fn handle(&self) -> RegistryHandle {
        RegistryHandle {
            inner: self.inner.clone(),
        }
    }
}

/// Who asks for a session's actor, where that changes how the session may be opened.
#[derive(Clone, Copy)]
enum OpenedFor<'a> {
    Anyone,
    /// A send. A session that it creates is reserved for its scope.
    Send(&'a broca_protocol::SendScope),
    /// A bind that compares payers. Only the closed session it saw may be opened, not one that
    /// has come or gone since.
    Payer(&'a ClosedOwnerPayerTarget),
}

/// What an expiry check does with a session whose stored records need a repair first.
#[derive(Clone, Copy)]
enum RepairNeed {
    Repair,
    Refuse,
    /// Hand back what was read, an expired deadline included, and change nothing.
    Report,
}

fn allow_move_for_ownership<T>(result: Result<T, OpenError>) -> Result<(), OpenError> {
    match result {
        // Check ownership before disclosing that a session was moved, archived or left.
        Err(
            OpenError::SessionMoving { .. }
            | OpenError::SessionMoved { .. }
            | OpenError::SessionArchived { .. }
            | OpenError::SessionLeft,
        )
        | Ok(_) => Ok(()),
        Err(error) => Err(error),
    }
}

async fn store_ownership_checks(
    registry: &LineageRegistry,
    store: &crate::store_open::StoreRuntime,
    key: &LineageKey,
) -> Result<crate::store_authorization::OwnershipChecks, OpenError> {
    read_store_ownership_checks(registry, store, key, None)
        .await
        .map_err(crate::store_reads::open_error)
}

async fn read_store_ownership_checks(
    registry: &LineageRegistry,
    store: &crate::store_open::StoreRuntime,
    key: &LineageKey,
    probe: Option<&mut crate::store_open::OwnershipProbe>,
) -> Result<crate::store_authorization::OwnershipChecks, crate::serve::ServeError> {
    use crate::serve::ServeError;
    let checks = match store
        .read_probed(
            registry,
            key,
            crate::store_reads::query::AuthorizationChecks,
            None,
            (false, probe),
        )
        .await?
    {
        None => Default::default(),
        Some((checks, _)) => *checks.map_err(|reason| ServeError::Open(reason, None))?,
    };
    registry.note_owner(key, &checks.owner);
    Ok(checks)
}

/// The full ownership summary for callers that need the first run's tools and frozen plan.
async fn store_session_ownership(
    registry: &LineageRegistry,
    store: &crate::store_open::StoreRuntime,
    key: &LineageKey,
) -> Result<broca_core::SessionOwnershipV1, OpenError> {
    use crate::store_reads::query;
    let ownership = match store
        .read(registry, key, query::AuthorizationOwnership)
        .await
        .map_err(crate::store_reads::open_error)?
    {
        None => broca_core::SessionOwnershipV1::default(),
        Some(ownership) => ownership.map_err(OpenError::Open)?,
    };
    registry.note_owner(key, &ownership);
    Ok(ownership)
}

/// How many sessions' owners the reader census keeps before it starts over.
const OWNERS_CACHED: usize = 4096;

/// A session's owners as its history names them: the principal of its first send, and the
/// owner of the scope it runs under.
#[derive(Clone)]
struct OwnerFacts {
    first: Option<broca_protocol::BindPrincipal>,
    scope_owner: Option<broca_protocol::BindPrincipal>,
}

impl LineageRegistry {
    /// Keeps who owns `key`, as an ownership read just found it, for the reader census. A
    /// session no run started has no owner yet and is forgotten.
    fn note_owner(&self, key: &LineageKey, ownership: &broca_core::SessionOwnershipV1) {
        let mut owners = self.inner.owners.lock().unwrap();
        if ownership.episodes == 0 {
            owners.remove(key);
            return;
        }
        if owners.len() >= OWNERS_CACHED && !owners.contains_key(key) {
            owners.clear();
        }
        owners.insert(
            key.clone(),
            OwnerFacts {
                first: ownership.first_principal.clone(),
                scope_owner: ownership.scope.as_ref().map(|scope| scope.owner.clone()),
            },
        );
    }

    /// Whether `principal` owns `key`, from the last ownership read of it: the principal of its
    /// first send, or its scope's owner. `None` when no read has been kept. It reads no storage.
    pub(crate) fn cached_session_owner(
        &self,
        key: &LineageKey,
        principal: Option<&broca_protocol::BindPrincipal>,
    ) -> Option<bool> {
        let owners = self.inner.owners.lock().unwrap();
        let facts = owners.get(key)?;
        Some(principal.is_some_and(|principal| {
            facts.first.as_ref() == Some(principal) || facts.scope_owner.as_ref() == Some(principal)
        }))
    }

    /// Resolve `key` to a live actor handle, opening (or awaiting an in-flight open, or
    /// awaiting a close then re-opening) as needed. Exactly one actor per session.
    pub async fn actor_for(&self, key: &LineageKey) -> Result<ActorHandle, OpenError> {
        self.actor_for_retention(key, None).await
    }

    async fn actor_for_retention(
        &self,
        key: &LineageKey,
        retention: Option<u64>,
    ) -> Result<ActorHandle, OpenError> {
        self.actor_for_mode(key, retention, None, false, None).await
    }

    /// [`Self::actor_for`] for a request that may name the session's `retention` and class, and
    /// may create it: `creation` says how. Only this request's own open can use it. A session is
    /// placed once, for good, by the send or import that starts it, so an open that another
    /// request began, which knows none of that, never creates it on this one's behalf.
    pub(crate) async fn actor_for_mode(
        &self,
        key: &LineageKey,
        retention: Option<u64>,
        session_class: Option<String>,
        status: bool,
        creation: Option<StoreCreation>,
    ) -> Result<ActorHandle, OpenError> {
        self.actor_for_inner(
            key,
            retention,
            session_class,
            status,
            creation,
            OpenedFor::Anyone,
        )
        .await
    }

    async fn actor_for_inner(
        &self,
        key: &LineageKey,
        retention: Option<u64>,
        session_class: Option<String>,
        status: bool,
        creation: Option<StoreCreation>,
        opened_for: OpenedFor<'_>,
    ) -> Result<ActorHandle, OpenError> {
        Ok(self
            .actor_for_checked(
                key,
                retention,
                session_class,
                status,
                creation,
                (opened_for, None),
            )
            .await?
            .expect("an open without a creation check cannot suppress creation"))
    }

    async fn actor_for_checked(
        &self,
        key: &LineageKey,
        retention: Option<u64>,
        session_class: Option<String>,
        status: bool,
        creation: Option<StoreCreation>,
        (opened_for, check): (OpenedFor<'_>, Option<&CreationCheck<'_>>),
    ) -> Result<Option<ActorHandle>, OpenError> {
        let witness = match opened_for {
            OpenedFor::Payer(target) => Some(target),
            OpenedFor::Anyone | OpenedFor::Send(_) => None,
        };
        // A refused creating send may still be removing its head. Wait before probing the
        // store, not after a Windows delete-pending error has been returned as an open error.
        self.wait_for_session_close(key).await;
        self.check_move(key, true)?;
        let mut close_retries = 0;
        loop {
            if self.inner.stopping.is_cancelled() {
                return Err(OpenError::ModuleStopping);
            }
            // Fast path under the lock: classify the slot + claim a transition. The slow
            // open/await happens AFTER the lock is dropped.
            enum Action {
                Open(broadcast::Sender<OpenNotice>, u64),
                /// Another request's open, and whether that request may create the session.
                Wait(broadcast::Receiver<OpenNotice>, bool),
                WaitClose(broadcast::Receiver<()>),
                Have(ActorHandle),
            }
            let cut_gate = self.cut_gate(key).lock_owned().await;
            let action = if let Some(done) = self.closing_session(key) {
                if witness.is_some() {
                    return Err(OpenError::UnknownSession);
                }
                // The actor may have started closing while we acquired the gate. Subscribe
                // now, but drop the gate before awaiting the close, as for any other close.
                Action::WaitClose(done)
            } else {
                self.check_move(key, true)?;
                let mut slots = self.inner.slots.lock().unwrap();
                if self.inner.stopping.is_cancelled() {
                    return Err(OpenError::ModuleStopping);
                }
                if witness.is_some_and(|target| !target.is_current_in(&slots)) {
                    return Err(OpenError::UnknownSession);
                }
                match slots.get(key) {
                    None => {
                        let (tx, rx) = broadcast::channel(1);
                        let _ = rx; // a fresh subscribe below gets the value
                        let gen = self.inner.next_gen.fetch_add(1, Ordering::SeqCst);
                        slots.insert(
                            key.clone(),
                            Entry::Opening {
                                gen,
                                creates: creation.is_some(),
                                ready: tx.clone(),
                            },
                        );
                        if let Some(how) = creation {
                            let reservation = match opened_for {
                                OpenedFor::Send(broca_protocol::SendScope::Stamped(stamp)) => {
                                    Some(broca_store::session_address::ScopeReservation {
                                        owner: stamp.scope.owner.clone(),
                                        scope_ref: stamp.scope.scope_ref.clone(),
                                    })
                                }
                                _ => None,
                            };
                            let mut eligible = self.inner.store_eligible.lock().unwrap();
                            eligible
                                .insert(key.clone(), (gen, CreatingSession { how, reservation }));
                        }
                        Action::Open(tx, gen)
                    }
                    Some(Entry::Opening { ready, creates, .. }) => {
                        Action::Wait(ready.subscribe(), *creates)
                    }
                    // An actor that is gone without clearing its slot can't answer anything:
                    // the slot is cleared so this caller opens the session afresh, rather than
                    // every caller retrying a closed channel forever.
                    Some(Entry::Open { handle, .. }) if handle.tx.is_closed() => {
                        slots.remove(key);
                        continue;
                    }
                    Some(Entry::Open { handle, .. }) => Action::Have(handle.clone()),
                    Some(Entry::Closing { done, .. }) => Action::WaitClose(done.subscribe()),
                }
            };
            drop(cut_gate);
            match action {
                Action::Have(handle) => return Ok(Some(handle)),
                Action::Wait(mut rx, creates) => {
                    return match rx.recv().await {
                        // The open answered for a request that may not create the session: that
                        // it doesn't exist, or, to a status read, that it expired. This one may
                        // create it, so it opens the session itself.
                        Ok(OpenNotice::Finished(Err(_))) if creation.is_some() && !creates => {
                            continue;
                        }
                        Ok(OpenNotice::Retry) => continue,
                        Ok(OpenNotice::Finished(result)) => result.map(Some),
                        Err(error) => Err(OpenError::Open(format!(
                            "opener result channel closed before resolving: {error}"
                        ))),
                    };
                }
                Action::WaitClose(mut rx) => {
                    if close_retries >= CLOSE_REOPEN_MAX_RETRIES {
                        return Err(OpenError::Open(format!(
                            "session '{}' did not settle after {CLOSE_REOPEN_MAX_RETRIES} close/reopen retries",
                            key.session
                        )));
                    }
                    close_retries += 1;
                    let _ = rx.recv().await;
                    tokio::time::sleep(CLOSE_REOPEN_BACKOFF).await;
                }
                Action::Open(ready, gen) => {
                    // Slow open, OFF the lock and in THIS task — but the slot is already
                    // claimed (Opening), so a concurrent op coalesces onto `ready` rather
                    // than starting a second open. On ANY outcome we resolve `ready` AND
                    // fix the slot, so no waiter hangs. If this task is cancelled or panics
                    // mid-await, `OpenGuard` clears the Opening slot.
                    let open_guard =
                        OpenGuard::new(self.inner.clone(), key.clone(), gen, ready.clone());
                    #[cfg(all(test, feature = "test-clock"))]
                    if let Some(runtime) = self.store_runtime() {
                        use crate::store_open::closed_payer::{blocking, Probe};
                        blocking(|| runtime.closed_payer_test.reach_cut(Probe::OpeningClaimed));
                    }
                    let result = async {
                        ACTOR_OPENS.fetch_add(1, Ordering::Relaxed);
                        if status {
                            self.inner
                                .opener
                                .open_for_status(key, gen, self.handle())
                                .await
                                .map(Some)
                        } else if let Some(check) = check {
                            self.inner
                                .opener
                                .open_with_creation_check(
                                    key,
                                    gen,
                                    self.handle(),
                                    retention,
                                    session_class.clone(),
                                    check,
                                )
                                .await
                        } else {
                            self.inner
                                .opener
                                .open_with_class(
                                    key,
                                    gen,
                                    self.handle(),
                                    retention,
                                    session_class.clone(),
                                )
                                .await
                                .map(Some)
                        }
                    }
                    .await;
                    let mut published = false;
                    {
                        let mut slots = self.inner.slots.lock().unwrap();
                        let still_opening = matches!(
                            slots.get(key),
                            Some(Entry::Opening { gen: g, .. }) if *g == gen
                        );
                        match &result {
                            // The actor runs from before the slot is published, and one that
                            // already ended (its session expired, or the module stopped) has
                            // closed or cleared this slot itself, or left its channel closed.
                            // Publishing it would hand every later caller a handle nothing
                            // answers, so the slot is left for the next caller to open afresh.
                            Ok(Some(handle)) if still_opening && !handle.tx.is_closed() => {
                                slots.insert(
                                    key.clone(),
                                    Entry::Open {
                                        gen,
                                        handle: handle.clone(),
                                    },
                                );
                                published = true;
                            }
                            Ok(_) => {
                                if still_opening {
                                    slots.remove(key);
                                }
                            }
                            Err(_) => {
                                slots.remove(key);
                            }
                        }
                    }
                    if let (Ok(Some(handle)), true) = (&result, published) {
                        let _ = SERVED_REQUEST_ACTOR_OPENED.try_with(|opened| {
                            opened.store(true, Ordering::Relaxed);
                        });
                        // Only now that every new read finds the actor: one that found none
                        // before may still be loading a view (see `StoreRuntime::read`).
                        if let Some(runtime) = self.store_runtime() {
                            runtime.views().let_go(&broca_core::session_addr(key));
                        }
                        self.attach_waiting(key, handle);
                    }
                    let notice = match &result {
                        Ok(None) => OpenNotice::Retry,
                        Ok(Some(handle)) => OpenNotice::Finished(Ok(handle.clone())),
                        Err(error) => OpenNotice::Finished(Err(error.clone())),
                    };
                    let _ = ready.send(notice);
                    open_guard.commit();
                    return result;
                }
            }
        }
    }

    /// Route a send to the lineage's actor. A send that has waited for its model list keeps its
    /// place among the session's waiting sends until it is answered. Closing actors and `Reopen`
    /// answers re-route the send to the next actor.
    pub async fn route_submission(
        &self,
        key: &LineageKey,
        send: crate::session_cmd::ActorSend,
    ) -> Result<crate::actor::SendOutcome, OpenError> {
        Ok(Box::pin(self.route_waiting_submission(key, &send, None))
            .await?
            .expect("no creation check was supplied"))
    }

    /// A guarded send keeps its place in line but must not create a chat for a displaced receipt.
    pub(crate) async fn route_waiting_submission(
        &self,
        key: &LineageKey,
        send: &crate::session_cmd::ActorSend,
        mut guard: Option<crate::serve::AbsentSendGuard>,
    ) -> Result<Option<crate::actor::SendOutcome>, OpenError> {
        use crate::actor::{LineageCmd, SendOutcome};
        if let Some(class) = &send.session_class {
            broca_protocol::request::validate_session_class(class)
                .map_err(|message| OpenError::SessionClassInvalid(message.into()))?;
        }
        crate::retention::validate_retention(send.retention, None, false)
            .map_err(OpenError::RetentionInvalid)?;
        let proposed = send.plan.as_ref().and_then(|plan| plan.manifest.as_deref());
        // Opening a new actor writes its log header. Refuse an invalid hand-back request
        // or an unscoped plan with hand-back grants before that write.
        if (send.request.urgent_yield || proposed.is_some()) && self.store_holding(key)?.is_none() {
            let scope_owner = crate::notice_yield::scope_owner(None, &send.request.scope);
            if let Err(outcome) = crate::notice_yield::check(
                proposed,
                scope_owner.as_deref(),
                send.request.urgent_yield,
                send.request.principal.as_ref(),
                send.delivery,
                send.order.as_deref(),
                &[],
            ) {
                return Ok(Some(outcome));
            }
        }
        if let Some(manifest) = proposed {
            let policy: serde_json::Value = serde_json::from_str(manifest.plan.as_json_text())
                .expect("an opaque plan is valid JSON");
            if let Some(policy) = policy.as_object().filter(|policy| {
                policy.contains_key(cortexkit_role_llm_runner::app_readers::PLAN_READERS)
            }) {
                // A session that can't be created yet (its key still loading after a start) is
                // refused as retryable, as the opener refuses it.
                if self.store_holding(key)?.is_none() {
                    self.store_creating()?;
                }
                if let Err(error) = crate::reader_admission::check_plan(policy, true) {
                    let message = match error {
                        crate::serve::ServeError::InvalidParams { message, .. } => message,
                        error => return Err(OpenError::Open(error.to_string())),
                    };
                    return Ok(Some(SendOutcome::DeliveryRefused {
                        code: "invalid_params",
                        field: "plan.readers",
                        message,
                    }));
                }
            }
        }
        // How the session starts if this send creates it: in the root its storage policy picks,
        // else as its label and retention always placed it.
        let creation = if let Some(policy) = &send.request.retention_policy {
            StoreCreation::Placed(crate::retention::policy::class_for(policy))
        } else if send.session_class.as_deref() == Some(HEAD_SESSION_CLASS) {
            StoreCreation::Head
        } else {
            StoreCreation::Send
        };
        if !send.request.message_marks.is_empty() {
            // Refuse invalid marks before opening a writer, including its new-WAL header.
            // Ownership replay is large; carrying it inline multiplies the send future's stack
            // footprint at every await site, overflowing unoptimized lifecycle tests.
            let ownership = match Box::pin(self.bind_checks(key)).await {
                Ok(checks) => checks.owner,
                Err(error) => return Ok(Some(SendOutcome::Error(error))),
            };
            let marks = match broca_core::scope_admission::admit_message_marks(
                &send.request.message_marks,
                &ownership,
                send.request.principal.as_ref(),
                &send.request.scope,
                send.order.as_deref().map(|order| order.modes.as_slice()),
            ) {
                Ok(marks) => marks,
                Err(field) => {
                    return Ok(Some(SendOutcome::StructuredOutputInvalid {
                        field: field.into(),
                    }));
                }
            };
            // A notice is news for a session that is there to read it, never a session's first
            // message (llm-runner §9.7.3): to a name with no session, never created or deleted
            // after release or expiry, it is refused `unknown_session` and writes nothing.
            if marks.is_some_and(|marks| marks.notice) && self.store_holding(key)?.is_none() {
                return Err(OpenError::UnknownSession);
            }
        }
        let list_check = self.send_list_check();
        if list_check.is_some() {
            send.list_wait.follow(self.send_line(key));
        }
        loop {
            // This pass can use the preliminary decision once. Any later pass may find the head
            // gone again, so it gets its own check. The real opener only asks at creation.
            let preliminary = guard.as_mut().and_then(|guard| guard.preliminary.take());
            let check = |store: &crate::store_open::StoreRuntime| {
                preliminary.unwrap_or_else(|| {
                    crate::serve::displaced_first_send(
                        store,
                        key,
                        &send.key,
                        send.request.principal.as_ref(),
                        send.plan.as_deref(),
                        send.opening_agent_id.as_ref(),
                    )
                })
            };
            let handle = self
                .actor_for_checked(
                    key,
                    send.retention,
                    send.session_class.clone(),
                    false,
                    Some(creation),
                    (
                        OpenedFor::Send(&send.request.scope),
                        guard.as_ref().map(|_| &check as &CreationCheck<'_>),
                    ),
                )
                .await?;
            // Only the sender is needed here; don't carry the handle's other snapshots in the
            // send future while it waits on the actor.
            let Some(tx) = handle.map(|handle| handle.tx) else {
                return Ok(None);
            };
            let (reply, rx) = tokio::sync::oneshot::channel();
            let cmd = LineageCmd::Send {
                send: send.clone(),
                reply,
            };
            let sent = tokio::time::Instant::now();
            if tx.send(cmd).await.is_err() {
                continue;
            }
            match rx.await {
                Ok(SendOutcome::Reopen) => continue,
                Ok(SendOutcome::WaitsForList) => {
                    let check = list_check
                        .as_deref()
                        .expect("only this check makes it wait");
                    if let Err(at) = send.list_wait.wait(self, check).await {
                        return Ok(Some(SendOutcome::ModuleStopping(at)));
                    }
                }
                Ok(other) => {
                    crate::store_timing::reply_wait(key, "session.send", sent);
                    return Ok(Some(other));
                }
                Err(_) => continue,
            }
        }
    }

    /// Route a provider-free import through the lineage actor so it shares the lease and writer.
    pub async fn route_import(
        &self,
        key: &LineageKey,
        request: broca_core::ImportRequest,
    ) -> Result<crate::actor::ImportOutcome, OpenError> {
        use crate::actor::{ImportOutcome, LineageCmd};
        loop {
            let handle = self
                .actor_for_mode(key, None, None, false, Some(StoreCreation::Send))
                .await?;
            let (reply, rx) = tokio::sync::oneshot::channel();
            let cmd = LineageCmd::Import {
                request: Box::new(request.clone()),
                reply,
            };
            if handle.send(cmd).await.is_err() {
                continue;
            }
            match rx.await {
                Ok(ImportOutcome::Reopen) => continue,
                Ok(other) => return Ok(other),
                Err(_) => continue,
            }
        }
    }

    /// Route a command only the session store serves to the session's store actor. An import may
    /// create its session there; nothing else creates one. An imported session is a head, and a
    /// head starts in the session store whenever the opener has one, so an import needs only the
    /// store runtime. Any other command is refused by name unless the session store already keeps
    /// the session, as it keeps a head, whose compaction provider applies its views through here.
    pub async fn route_store_command(
        &self,
        key: &LineageKey,
        command: crate::store_import::StoreCommand,
    ) -> Result<crate::store_import::StoreOutcome, OpenError> {
        use crate::actor::LineageCmd;
        use crate::store_import::{StoreCommand, StoreOutcome};
        let creates = matches!(command, StoreCommand::Import(_) | StoreCommand::MoveIn(_));
        // An import that asks for retention creates its session in the ephemeral store, as a
        // send that does.
        let retention = match &command {
            StoreCommand::Import(import) => import.params.retention,
            _ => None,
        };
        if creates {
            self.store_creating()?;
        }
        let creation = creates.then_some(StoreCreation::Import);
        loop {
            let handle = self
                .actor_for_mode(key, retention, None, false, creation)
                .await?;
            let (reply, rx) = tokio::sync::oneshot::channel();
            let cmd = LineageCmd::Store {
                command: command.clone(),
                reply,
            };
            let sent = tokio::time::Instant::now();
            if handle.send(cmd).await.is_err() {
                continue;
            }
            match rx.await {
                Ok(StoreOutcome::Reopen) | Err(_) => continue,
                Ok(other) => {
                    let operation = crate::store_timing::store_operation(&command);
                    crate::store_timing::reply_wait(key, operation, sent);
                    return Ok(other);
                }
            }
        }
    }

    pub async fn route_cancel_at(
        &self,
        key: &LineageKey,
        run_id: broca_protocol::RunId,
        at: broca_records::record::RunCancelAt,
    ) -> Result<crate::actor::CancelOutcome, OpenError> {
        self.route_cancel_inner(key, run_id, at, None).await
    }

    pub async fn route_cancel_from(
        &self,
        key: &LineageKey,
        run_id: broca_protocol::RunId,
        at: broca_records::record::RunCancelAt,
        principal: Option<broca_protocol::BindPrincipal>,
        scope: broca_protocol::SendScope,
    ) -> Result<crate::actor::CancelOutcome, OpenError> {
        self.route_cancel_inner(key, run_id, at, Some((principal, scope)))
            .await
    }

    async fn route_cancel_inner(
        &self,
        key: &LineageKey,
        run_id: broca_protocol::RunId,
        at: broca_records::record::RunCancelAt,
        caller: Option<(
            Option<broca_protocol::BindPrincipal>,
            broca_protocol::SendScope,
        )>,
    ) -> Result<crate::actor::CancelOutcome, OpenError> {
        use crate::actor::{CancelOutcome, LineageCmd};
        loop {
            self.check_move(key, true)?;
            self.check_expired(key, Some(&run_id.0)).await?;
            // A session that doesn't exist has no run to cancel.
            let handle = match self.actor_for(key).await {
                Err(OpenError::UnknownSession) => return Ok(CancelOutcome::NotActive),
                handle => handle?,
            };
            let (reply, rx) = tokio::sync::oneshot::channel();
            let cmd = match &caller {
                Some((principal, scope)) => LineageCmd::CancelFrom {
                    run_id: run_id.clone(),
                    at,
                    principal: principal.clone(),
                    scope: scope.clone(),
                    reply,
                },
                None => LineageCmd::Cancel {
                    run_id: run_id.clone(),
                    at,
                    reply,
                },
            };
            if handle.send(cmd).await.is_err() {
                continue;
            }
            match rx.await {
                Ok(CancelOutcome::Reopen) => continue,
                Ok(other) => return Ok(other),
                Err(_) => continue,
            }
        }
    }

    /// Route a `session.subscribe` to the lineage: attach a control-stream subscriber from
    /// `from`, delivering to `sink`. Same reopen-retry discipline as `send`. The actor
    /// takes the attach barrier (register→sync→spawn) and acks `Attached`.
    pub async fn route_subscribe(
        &self,
        key: &LineageKey,
        from: crate::fanout::FromCursor,
        sink: mpsc::Sender<crate::fanout::Delivery>,
    ) -> Result<crate::actor::SubscribeOutcome, OpenError> {
        self.route_subscribe_inner(key, from, false, false, sink)
            .await
    }

    /// [`Self::route_subscribe`] or, when `live`, an attach future-only at the durable head the
    /// actor's attach barrier selects, for a subscriber that opted in to block order when
    /// `block_order` is set.
    pub(crate) async fn route_subscribe_ordered(
        &self,
        key: &LineageKey,
        from: crate::fanout::FromCursor,
        live: bool,
        block_order: bool,
        sink: mpsc::Sender<crate::fanout::Delivery>,
    ) -> Result<crate::actor::SubscribeOutcome, OpenError> {
        self.route_subscribe_inner(key, from, live, block_order, sink)
            .await
    }

    /// Attach future-only at the durable head selected by the actor's attach barrier.
    #[cfg(test)]
    pub(crate) async fn route_subscribe_live(
        &self,
        key: &LineageKey,
        sink: mpsc::Sender<crate::fanout::Delivery>,
    ) -> Result<crate::actor::SubscribeOutcome, OpenError> {
        self.route_subscribe_inner(key, crate::fanout::FromCursor::Start, true, false, sink)
            .await
    }

    async fn route_subscribe_inner(
        &self,
        key: &LineageKey,
        from: crate::fanout::FromCursor,
        live: bool,
        block_order: bool,
        sink: mpsc::Sender<crate::fanout::Delivery>,
    ) -> Result<crate::actor::SubscribeOutcome, OpenError> {
        use crate::actor::{LineageCmd, SubscribeOutcome};
        loop {
            self.check_expired(key, None).await?;
            let handle = match self.actor_for(key).await {
                // Nothing has written the session yet: a subscriber from the start, or from now,
                // waits for its first send and then follows it from its start, which is all there
                // is to follow. A cursor can only name a session that exists.
                Err(OpenError::UnknownSession)
                    if matches!(from, crate::fanout::FromCursor::Start) =>
                {
                    self.wait_for_creation(key, sink.clone(), block_order).await;
                    return Ok(SubscribeOutcome::Attached);
                }
                handle => handle?,
            };
            let (reply, rx) = tokio::sync::oneshot::channel();
            let cmd = LineageCmd::Subscribe {
                from,
                live,
                block_order,
                sink: sink.clone(),
                reply,
            };
            if handle.send(cmd).await.is_err() {
                continue;
            }
            match rx.await {
                Ok(SubscribeOutcome::Reopen) => continue,
                Ok(other) => return Ok(other),
                Err(_) => continue,
            }
        }
    }

    /// Holds `sink` until the session `key` is created, after telling it it's attached: a
    /// display reset, as every attach starts with. A session that opened meanwhile hands it on
    /// at once.
    async fn wait_for_creation(
        &self,
        key: &LineageKey,
        sink: mpsc::Sender<crate::fanout::Delivery>,
        block_order: bool,
    ) {
        let reset = Arc::new(broca_protocol::display::DisplayEvent::DisplayReset);
        let _ = sink.send(crate::fanout::Delivery::Display(reset)).await;
        {
            // A subscriber that left before its session was created leaves nothing behind.
            let mut waiting = self.inner.waiting_subscribers.lock().unwrap();
            waiting.retain(|_, sinks| {
                sinks.retain(|(held, _)| !held.is_closed());
                !sinks.is_empty()
            });
            waiting
                .entry(key.clone())
                .or_default()
                .push((sink, block_order));
        }
        let open = match self.inner.slots.lock().unwrap().get(key) {
            Some(Entry::Open { handle, .. }) => Some(handle.clone()),
            _ => None,
        };
        if let Some(handle) = open {
            self.attach_waiting(key, &handle);
        }
    }

    /// Attaches every subscriber waiting for the session `key` to its now open actor, from the
    /// session's start. One whose actor closes before it attaches is dropped; its subscription
    /// ends, and it subscribes again.
    fn attach_waiting(&self, key: &LineageKey, handle: &ActorHandle) {
        let sinks = self
            .inner
            .waiting_subscribers
            .lock()
            .unwrap()
            .remove(key)
            .unwrap_or_default();
        for (sink, block_order) in sinks.into_iter().filter(|(sink, _)| !sink.is_closed()) {
            let handle = handle.clone();
            tokio::spawn(async move {
                let (reply, _) = tokio::sync::oneshot::channel();
                let _ = handle
                    .send(crate::actor::LineageCmd::Subscribe {
                        from: crate::fanout::FromCursor::Start,
                        live: false,
                        block_order,
                        sink,
                        reply,
                    })
                    .await;
            });
        }
    }

    /// Route a `session.retract` to the lineage: retract a still-pending queued submission
    /// (same reopen-retry discipline). Serialized by the actor (the retract decision +
    /// tombstone write happen under the actor's single-task ordering, not a side path).
    pub async fn route_retract(
        &self,
        key: &LineageKey,
        submission_id: broca_protocol::SubmissionId,
    ) -> Result<crate::actor::RetractOutcome, OpenError> {
        use crate::actor::{LineageCmd, RetractOutcome};
        loop {
            self.check_move(key, true)?;
            self.check_expired(key, None).await?;
            // A session that doesn't exist has no queued send to retract.
            let handle = match self.actor_for(key).await {
                Err(OpenError::UnknownSession) => return Ok(RetractOutcome::NotPending),
                handle => handle?,
            };
            let (reply, rx) = tokio::sync::oneshot::channel();
            let cmd = LineageCmd::Retract {
                submission_id: submission_id.clone(),
                reply,
            };
            if handle.send(cmd).await.is_err() {
                continue;
            }
            match rx.await {
                Ok(RetractOutcome::Reopen) => continue,
                Ok(other) => return Ok(other),
                Err(_) => continue,
            }
        }
    }

    /// Route a `session.refresh` acceptance through the lineage actor so it shares the lease
    /// and writer with runs. The manifest was fetched by the serve layer.
    pub async fn route_session_refresh(
        &self,
        key: &LineageKey,
        generation: u64,
        policy: String,
        manifest: Box<broca_records::record::PlanManifest>,
        refetch: Vec<String>,
        system_note: Option<String>,
    ) -> Result<crate::actor::SessionRefreshOutcome, OpenError> {
        use crate::actor::{LineageCmd, SessionRefreshOutcome};
        loop {
            self.check_move(key, true)?;
            self.check_expired(key, None).await?;
            let handle = self.actor_for(key).await?;
            let (reply, rx) = tokio::sync::oneshot::channel();
            let cmd = LineageCmd::SessionRefresh {
                generation,
                policy: policy.clone(),
                manifest: manifest.clone(),
                refetch: refetch.clone(),
                system_note: system_note.clone(),
                reply,
            };
            if handle.send(cmd).await.is_err() {
                continue;
            }
            match rx.await {
                Ok(SessionRefreshOutcome::Reopen) => continue,
                Ok(other) => return Ok(other),
                Err(_) => continue,
            }
        }
    }

    /// Route a `session.refresh_policy` change through the lineage actor.
    pub async fn route_session_refresh_policy(
        &self,
        key: &LineageKey,
        generation: u64,
        policy: String,
        send_id: String,
    ) -> Result<crate::actor::SessionRefreshPolicyOutcome, OpenError> {
        use crate::actor::{LineageCmd, SessionRefreshPolicyOutcome};
        loop {
            self.check_move(key, true)?;
            self.check_expired(key, None).await?;
            let handle = self.actor_for(key).await?;
            let (reply, rx) = tokio::sync::oneshot::channel();
            let cmd = LineageCmd::SessionRefreshPolicy {
                generation,
                policy: policy.clone(),
                send_id: send_id.clone(),
                reply,
            };
            if handle.send(cmd).await.is_err() {
                continue;
            }
            match rx.await {
                Ok(SessionRefreshPolicyOutcome::Reopen) => continue,
                Ok(other) => return Ok(other),
                Err(_) => continue,
            }
        }
    }

    /// Route a `session.flush_prefix` through the lineage actor.
    pub async fn route_session_flush_prefix(
        &self,
        key: &LineageKey,
        send_id: String,
    ) -> Result<crate::actor::SessionFlushPrefixOutcome, OpenError> {
        use crate::actor::{LineageCmd, SessionFlushPrefixOutcome};
        loop {
            self.check_move(key, true)?;
            self.check_expired(key, None).await?;
            // A session that doesn't exist has no prefix to flush.
            let handle = match self.actor_for(key).await {
                Err(OpenError::UnknownSession) => {
                    return Ok(SessionFlushPrefixOutcome::Flushed {
                        pending_generation: None,
                    })
                }
                handle => handle?,
            };
            let (reply, rx) = tokio::sync::oneshot::channel();
            let cmd = LineageCmd::SessionFlushPrefix {
                send_id: send_id.clone(),
                reply,
            };
            if handle.send(cmd).await.is_err() {
                continue;
            }
            match rx.await {
                Ok(SessionFlushPrefixOutcome::Reopen) => continue,
                Ok(other) => return Ok(other),
                Err(_) => continue,
            }
        }
    }

    /// Route a `session.release` (llm-runner `session_retention`) through the session's actor. A
    /// session that doesn't exist, never created or already deleted, answers `absent`.
    pub async fn route_session_release(
        &self,
        key: &LineageKey,
        principal: Option<broca_protocol::BindPrincipal>,
        scope: &broca_protocol::SendScope,
        expect: Option<cortexkit_role_llm_runner::session_retention::ReleaseExpect>,
    ) -> Result<crate::actor::ReleaseOutcome, OpenError> {
        use crate::actor::{LineageCmd, ReleaseOutcome};
        use cortexkit_role_llm_runner::session_retention::ReleaseState;
        if let Some(outcome) = self
            .release_left(key, principal.as_ref(), scope, expect.as_ref())
            .await?
        {
            return Ok(outcome);
        }
        if let Some(outcome) = self
            .release_moved(key, principal.as_ref(), scope, expect.as_ref())
            .await?
        {
            return Ok(outcome);
        }
        loop {
            // actor_for checks move fences before trying to open the session.
            let handle = match self.actor_for(key).await {
                Err(OpenError::UnknownSession | OpenError::Expired { .. }) => {
                    return Ok(ReleaseOutcome::Released(ReleaseState::absent()))
                }
                // Deletion can win after preflight. A prior marker alone is not enough: a
                // newly created session may hold the address.
                Err(OpenError::Open(_)) if self.policy_deleted_without_head(key) => {
                    return Ok(ReleaseOutcome::Released(ReleaseState::absent()));
                }
                handle => handle?,
            };
            let (reply, rx) = tokio::sync::oneshot::channel();
            let cmd = LineageCmd::Release {
                principal: principal.clone(),
                scope: scope.clone(),
                expect: expect.clone(),
                reply,
            };
            if handle.send(cmd).await.is_err() {
                continue;
            }
            match rx.await {
                Ok(ReleaseOutcome::Reopen) | Err(_) => continue,
                Ok(other) => return Ok(other),
            }
        }
    }

    /// The session's first episode, as its open actor knows it, with no read of the log or the
    /// store. `None` when no actor holds the session or it has not learned the episode yet.
    pub(crate) fn first_episode(&self, key: &LineageKey) -> Option<FirstAdmission> {
        match self.inner.slots.lock().unwrap().get(key) {
            Some(Entry::Open { handle, .. }) => handle.first_episode.get().cloned(),
            _ => None,
        }
    }

    /// The session store's runtime when it keeps the session `key`; `None` when this module has
    /// no session store runtime for it. A session it keeps is refused `key_unavailable` while
    /// the deployment key hasn't loaded.
    pub(crate) fn store_holding(
        &self,
        key: &LineageKey,
    ) -> Result<Option<Arc<crate::store_open::StoreRuntime>>, OpenError> {
        self.inner.opener.store_holding(key)
    }

    pub(crate) fn read_store_holding(
        &self,
        key: &LineageKey,
    ) -> Result<Option<Arc<crate::store_open::StoreRuntime>>, crate::serve::ServeError> {
        self.store_holding(key)
            .map_err(|error| self.read_error_after_retention(key, error.into()))
    }

    pub(crate) fn policy_deleted_without_head(&self, key: &LineageKey) -> bool {
        self.store_runtime()
            .is_some_and(|store| store.policy_deleted_without_head(key))
    }

    pub(crate) fn retention_refusal_without_head(&self, key: &LineageKey) -> Option<OpenError> {
        self.store_runtime()?.retention_refusal_without_head(key)
    }

    /// Transcript and head reads distinguish retention expiry from policy deletion.
    pub(crate) fn session_read_error_after_retention(
        &self,
        key: &LineageKey,
        error: crate::serve::ServeError,
    ) -> crate::serve::ServeError {
        use crate::serve::ServeError;
        if matches!(error, ServeError::Open(..)) {
            self.retention_refusal_without_head(key)
                .map_or(error, ServeError::from)
        } else {
            error
        }
    }

    /// Preserve the original storage refusal unless a storage policy deleted the session.
    pub(crate) fn read_error_after_retention(
        &self,
        key: &LineageKey,
        error: crate::serve::ServeError,
    ) -> crate::serve::ServeError {
        use crate::serve::ServeError;
        if matches!(error, ServeError::Open(..)) && self.policy_deleted_without_head(key) {
            ServeError::UnknownSession
        } else {
            error
        }
    }

    /// Expiring logs blocked from deletion because they are unreadable and the indexed
    /// deadline cannot be proved to include every log record.
    pub fn retention_unreadable_sessions(&self) -> usize {
        self.inner
            .retention
            .get()
            .map_or(0, |service| service.unreadable_sessions())
    }

    /// A closed session's status comes from the store; its actor opens only when the session
    /// needs recovering first.
    pub async fn route_status(
        &self,
        key: &LineageKey,
    ) -> Result<crate::actor::LineageStatus, OpenError> {
        self.check_move(key, false)?;
        if matches!(
            self.check_move(key, true),
            Err(OpenError::SessionMoving { .. })
        ) {
            return Ok(crate::actor::LineageStatus::Idle);
        }
        use crate::actor::{LineageCmd, LineageStatus};
        loop {
            let live = {
                let slots = self.inner.slots.lock().unwrap();
                match slots.get(key) {
                    Some(Entry::Open { handle, .. }) => Some(handle.clone()),
                    _ => None,
                }
            };
            let Some(handle) = live else {
                // A closed session's actor answers once opened, when it needs recovering; any
                // other closed session, or one the store doesn't hold, has nothing running.
                if let Some(store) = self.store_holding(key)? {
                    if crate::store_status::status_needs_actor(self, &store, key).await? {
                        self.actor_for_mode(key, None, None, true, None).await?;
                        continue;
                    }
                }
                return Ok(LineageStatus::Idle);
            };
            let (reply, rx) = tokio::sync::oneshot::channel();
            if handle.send(LineageCmd::Status { reply }).await.is_err() {
                continue;
            }
            match rx.await {
                Ok(LineageStatus::Closing) => continue,
                Ok(other) => return Ok(other),
                Err(_) => continue,
            }
        }
    }

    /// Stop starting work without closing admission. A dispatched call may finish normally
    /// or hand back as held. Only the replacement process starts work again.
    pub fn begin_accepting_drain(&self, deadline_ms: u64) {
        let _ = self.inner.accepting_drain_deadline_ms.set(deadline_ms);
        self.inner.accepting_drain.cancel();
    }

    /// The caller has stopped dispatch and observed all runs at a step boundary.
    pub async fn save_restart_cache(&self, deadline: tokio::time::Instant) {
        let deadline =
            deadline.min(tokio::time::Instant::now() + std::time::Duration::from_secs(1));
        if deadline > tokio::time::Instant::now() {
            let evidence = self.inner.opener.save_cache_evidence(deadline);
            let shapes = async {
                if let Some(runtime) = self.store_runtime() {
                    runtime.restart_shapes.clone().save(deadline).await;
                }
            };
            let _ = tokio::time::timeout_at(deadline, async {
                tokio::join!(evidence, shapes);
            })
            .await;
        }
    }

    /// Stop admission and queued dispatch, asking active runs to stop at their next step boundary.
    /// This does not seal actors or start a deadline: the daemon's drain window belongs to
    /// in-flight work. Its channel-0 GOODBYE (or connection loss) starts the final seal budget.
    /// The daemon's drain command is irreversible; only a replacement process admits work again.
    pub fn begin_stop(&self) {
        {
            let slots = self.inner.slots.lock().unwrap();
            self.begin_stop_locked(&slots);
        }
        self.stop_idle_warms();
    }

    fn begin_stop_locked(&self, _slots: &Slots) {
        self.inner.stopping.cancel();
    }

    fn stop_idle_warms(&self) {
        let idle_heads: Vec<_> = self
            .inner
            .idle_warms
            .lock()
            .unwrap()
            .keys()
            .cloned()
            .collect();
        for key in idle_heads {
            self.handle().stop_idle_warm(&key, "shutdown");
        }
    }

    /// Whether the module drains for a restart or stops, so that background reads begin nothing.
    pub(crate) fn begins_no_reads(&self) -> bool {
        self.inner.accepting_drain.is_cancelled() || self.inner.stopping.is_cancelled()
    }

    /// Whether this process is about to end, so that a run paused for the restart goes on only in
    /// the next one.
    pub fn leaves_paused_runs_to_the_next_process(&self) -> bool {
        self.begins_no_reads()
    }

    /// A child token for boot work to stop when the module begins draining.
    /// Cancelling the child cannot stop the registry itself.
    pub fn stopping_signal(&self) -> tokio_util::sync::CancellationToken {
        self.inner.stopping.child_token()
    }

    pub(crate) fn try_recovery_lease(
        &self,
        key: &LineageKey,
    ) -> Option<Box<dyn broca_core::LeaseHandle>> {
        self.inner.opener.try_recovery_lease(key)
    }

    /// Stop admission, allow short runs to finish, then seal and close all remaining actors.
    /// The shared 20-second budget reserves ten seconds below the supervisor's SIGKILL ceiling
    /// for scheduling and process exit. Actors seal concurrently; large log reads never extend it.
    /// The actors' five-second deadline covers the Interrupted write, not child/writer joins.
    /// A blocked join retains its slot and lease until complete; this method still returns at
    /// the total deadline, leaving process exit to end the writer without releasing its lease early.
    /// False means actors present during this stop could not finish: leave their logs to crash
    /// recovery, not cancellation. Earlier failures do not taint this result; unresolved recovery
    /// debt and lifetime failure events remain visible in [`Self::shutdown_report`].
    ///
    /// The ceiling is subc's default module drain timeout, 30 seconds. The supervisor drains
    /// routes, sends GOODBYE on channel 0, then waits for child exit before SIGKILL. Changing
    /// that default requires reviewing this budget too; this budget is not derived from it.
    ///
    /// Do not read the module status's `drain_timeout_ms` to set these constants. It can change
    /// under a running child through config rescan, and `ck module restart <m> --drain-ms N`
    /// applies a timeout to one shutdown without changing status. `--now` means zero, so a
    /// boot-time status read cannot predict the timeout for a later restart.
    ///
    /// Sealing starts when serve returns after channel-0 GOODBYE. The fixed budget bounds our
    /// wait after that event; it does not attempt to track the supervisor's mutable policy.
    pub async fn stop_and_seal(&self) -> bool {
        self.stop_and_seal_with_budget(
            std::time::Duration::from_secs(10),
            std::time::Duration::from_secs(20),
        )
        .await
    }

    pub(crate) async fn stop_and_seal_with_budget(
        &self,
        grace: std::time::Duration,
        total: std::time::Duration,
    ) -> bool {
        // Include failures already reported by a closing slot that still belongs to this stop,
        // but never import a previous generation's failure when its session has reopened.
        let (stopping_generations, first_failure) = {
            let slots = self.inner.slots.lock().unwrap();
            let generations: HashSet<_> = slots
                .values()
                .map(|entry| match entry {
                    Entry::Opening { gen, .. }
                    | Entry::Open { gen, .. }
                    | Entry::Closing { gen, .. } => *gen,
                })
                .collect();
            let first_failure = self.inner.seal_state.lock().unwrap().failures.len();
            self.begin_stop_locked(&slots);
            (generations, first_failure)
        };
        self.stop_idle_warms();
        let started = tokio::time::Instant::now();
        let deadline = started + total;
        while started.elapsed() < grace.min(total) {
            let counts = self.slot_counts();
            if counts.runs_in_flight == 0 && counts.opening == 0 && counts.batches_in_flight == 0 {
                break;
            }
            tokio::time::sleep_until(
                (tokio::time::Instant::now() + std::time::Duration::from_millis(10)).min(deadline),
            )
            .await;
        }
        self.inner.seal.cancel();
        self.clear_parked_subscribers();
        self.inner.opener.retire_all_transports();
        loop {
            let counts = self.slot_counts();
            let payer_pending = self
                .inner
                .closed_payer_attempts
                .lock()
                .unwrap()
                .pending_at(deadline);
            if counts.open + counts.opening + counts.closing == 0 && !payer_pending {
                self.save_restart_cache(deadline).await;
                return self.record_shutdown_report(
                    &stopping_generations,
                    first_failure,
                    false,
                    started,
                    total,
                );
            }
            if tokio::time::Instant::now() >= deadline {
                return self.record_shutdown_report(
                    &stopping_generations,
                    first_failure,
                    true,
                    started,
                    total,
                );
            }
            tokio::time::sleep_until(
                (tokio::time::Instant::now() + std::time::Duration::from_millis(10)).min(deadline),
            )
            .await;
        }
    }

    fn record_shutdown_report(
        &self,
        stopping_generations: &HashSet<u64>,
        first_failure: usize,
        deadline_expired: bool,
        started: tokio::time::Instant,
        total: std::time::Duration,
    ) -> bool {
        let mut remaining_sessions: Vec<_> = self
            .inner
            .slots
            .lock()
            .unwrap()
            .iter()
            .map(|(key, entry)| {
                let state = match entry {
                    Entry::Open { .. } => "open",
                    Entry::Opening { .. } => "opening",
                    Entry::Closing { .. } => "closing",
                };
                (key.session.clone(), state)
            })
            .collect();
        remaining_sessions.sort_unstable();
        let state = self.inner.seal_state.lock().unwrap();
        let current_failures = state
            .failures
            .iter()
            .enumerate()
            .filter(|(index, event)| {
                *index >= first_failure || stopping_generations.contains(&event.generation)
            })
            .map(|(_, event)| event.clone())
            .collect::<Vec<_>>();
        let complete =
            !deadline_expired && remaining_sessions.is_empty() && current_failures.is_empty();
        let cause = if deadline_expired {
            "registry total shutdown deadline expired"
        } else if !remaining_sessions.is_empty() {
            "shutdown slots remaining"
        } else if current_failures
            .iter()
            .any(|event| event.stage == SealFailureStage::SealDeadline)
        {
            "actor shutdown seal deadline expired"
        } else if current_failures.iter().any(|event| {
            matches!(
                event.stage,
                SealFailureStage::FinalSync | SealFailureStage::WriterShutdown
            )
        }) {
            "fresh final-sync or writer shutdown failure"
        } else if !current_failures.is_empty() {
            "actor bounded shutdown seal failed"
        } else {
            "current shutdown complete"
        };
        let mut recovery_debt: Vec<_> = state.recovery_debt.values().cloned().collect();
        recovery_debt.sort_by(|a, b| a.session.cmp(&b.session));
        *self.inner.shutdown_report.lock().unwrap() = Some(ShutdownReport {
            complete,
            cause,
            elapsed: started.elapsed(),
            budget: total,
            remaining_sessions,
            current_failures,
            lifetime_failures: state.failures.len(),
            recovery_debt,
            latest_failure: state.failures.last().cloned(),
        });
        complete
    }

    pub fn shutdown_report(&self) -> Option<ShutdownReport> {
        self.inner.shutdown_report.lock().unwrap().clone()
    }

    /// The gauge the System One batch service raises for each batch call it runs, so health
    /// and the stop's grace see batches beside session runs.
    pub fn batches_in_flight_gauge(&self) -> Arc<AtomicUsize> {
        Arc::clone(&self.inner.batches_in_flight)
    }

    /// Cheap inspection: count how many registry slots are opening, open, or closing.
    pub fn slot_counts(&self) -> SlotCounts {
        let slots = self.inner.slots.lock().unwrap();
        let mut counts = SlotCounts {
            open: 0,
            opening: 0,
            closing: 0,
            runs_in_flight: 0,
            batches_in_flight: self.inner.batches_in_flight.load(Ordering::Relaxed),
        };
        for entry in slots.values() {
            match entry {
                Entry::Opening { .. } => counts.opening += 1,
                Entry::Open { handle, .. } => {
                    counts.open += 1;
                    // An atomic the actor writes at its own state transitions, so this reports the
                    // present rather than a past someone computed. Only Open slots are counted:
                    // an Opening actor has admitted nothing yet, and a Closing one has already
                    // stopped taking work.
                    if handle.run_in_flight.load(Ordering::Relaxed) != 0 {
                        counts.runs_in_flight += 1;
                    }
                }
                Entry::Closing { .. } => counts.closing += 1,
            }
        }
        counts
    }

    /// Test/inspection: the current slot state name for a key (None = absent/closed).
    /// The actor of `key` when the registry holds it open, without opening one.
    pub(crate) fn open_handle(&self, key: &LineageKey) -> Option<ActorHandle> {
        match self.inner.slots.lock().unwrap().get(key) {
            Some(Entry::Open { handle, .. }) => Some(handle.clone()),
            _ => None,
        }
    }

    fn closing_session(&self, key: &LineageKey) -> Option<broadcast::Receiver<()>> {
        match self.inner.slots.lock().unwrap().get(key) {
            Some(Entry::Closing { done, .. }) => Some(done.subscribe()),
            _ => None,
        }
    }

    /// Waits for the actor now closing for `key` to finish teardown, including any attempt to
    /// discard a session left by a refused creating send. Returns at once when no actor for
    /// `key` is closing.
    pub async fn wait_for_session_close(&self, key: &LineageKey) {
        if let Some(mut done) = self.closing_session(key) {
            let _ = done.recv().await;
        }
    }

    pub fn slot_state(&self, key: &LineageKey) -> Option<&'static str> {
        let slots = self.inner.slots.lock().unwrap();
        slots.get(key).map(|e| match e {
            Entry::Opening { .. } => "opening",
            Entry::Open { .. } => "open",
            Entry::Closing { .. } => "closing",
        })
    }

    #[cfg(test)]
    pub(crate) fn opening_waiters(&self, key: &LineageKey) -> usize {
        match self.inner.slots.lock().unwrap().get(key) {
            Some(Entry::Opening { ready, .. }) => ready.receiver_count(),
            _ => 0,
        }
    }

    /// What the open actor serving `key` last said keeps it from closing idle, under the
    /// reasons [`Self::tool_routes_health`] counts (`live_subscriber` for a subscriber still
    /// attached). Empty when no actor holds the session open or it named nothing.
    pub fn idle_holds(&self, key: &LineageKey) -> Vec<&'static str> {
        let slots = self.inner.slots.lock().unwrap();
        let Some(Entry::Open { gen, .. }) = slots.get(key) else {
            return Vec::new();
        };
        self.inner
            .actor_idle_holds
            .lock()
            .unwrap()
            .get(key)
            .filter(|(owner, _)| owner == gen)
            .map(|(_, holds)| holds.clone())
            .unwrap_or_default()
    }

    /// Let a session's run take a late result just deposited for one of its provider-held
    /// calls: open the session if it is closed (its open-time recovery runs first), then ask its
    /// actor to resume a run paused on held calls. A live run needs nothing more.
    pub async fn resume_held_run(&self, session: &LineageKey) -> Result<(), String> {
        // A restore holds this session: the delivery is retried on a later pull, which finds
        // the session as the restore left it.
        if self.inner.restore_fences.fenced(session) {
            return Err("session_moving: a restore holds this session".into());
        }
        for _ in 0..3 {
            let handle = self
                .actor_for(session)
                .await
                .map_err(|error| error.to_string())?;
            let (reply, rx) = tokio::sync::oneshot::channel();
            if handle
                .send(crate::actor::LineageCmd::ResumeHeld { reply })
                .await
                .is_err()
            {
                // The actor began closing: re-route through a fresh open.
                continue;
            }
            // A closing actor drops the reply: re-route through a fresh open.
            match rx.await {
                Ok(result) => return result,
                Err(_) => continue,
            }
        }
        Err("session actor kept closing while a late result waited".into())
    }

    pub(crate) async fn route_held_result(
        &self,
        entry: crate::held_slots::HeldIntake,
    ) -> Result<crate::held_slots::HeldIntakeDecision, String> {
        let session = &entry.registration.bind;
        if self.inner.restore_fences.fenced(session) {
            return Err("session_moving: a restore holds this session".into());
        }
        let actor = self
            .actor_for(session)
            .await
            .map_err(|error| error.to_string())?;
        let (reply, rx) = tokio::sync::oneshot::channel();
        actor
            .send(crate::actor::LineageCmd::AcceptHeldResult {
                entry: Box::new(entry),
                reply,
            })
            .await
            .map_err(|_| "session actor closed before accepting a late result")?;
        rx.await
            .map_err(|_| "session actor closed before deciding a late result".to_owned())?
    }

    pub(crate) async fn settle_late_result(
        &self,
        session: &LineageKey,
        call_key: &str,
        result: broca_core::UncutResult,
    ) -> Result<crate::held_slots::LateSettlement, String> {
        use crate::held_slots::LateSettlement;
        if self.inner.restore_fences.fenced(session) {
            return Err("session_moving: a restore holds this session".into());
        }
        let actor = match self.actor_for(session).await {
            Ok(actor) => actor,
            Err(
                error @ (OpenError::SessionMoved { .. }
                | OpenError::SessionArchived { .. }
                | OpenError::SessionLeft
                | OpenError::Expired { .. }
                | OpenError::UnknownSession),
            ) => return Ok(LateSettlement::Refused(error.to_string())),
            Err(error) => return Err(error.to_string()),
        };
        let (reply, rx) = tokio::sync::oneshot::channel();
        actor
            .send(crate::actor::LineageCmd::SettleLateResult {
                call_key: call_key.to_owned(),
                result,
                reply,
            })
            .await
            .map_err(|_| "session actor closed before its hooks saw a late result")?;
        rx.await
            .map_err(|_| "session actor closed before its hooks answered".to_owned())?
            .map(LateSettlement::Settled)
    }

    /// Boot recovery for provider-held calls: open every session that has an intake
    /// registration, so its open-time recovery runs (a missing `RunPaused`, an owed batch commit,
    /// a crash-orphan seal) before any late result is pulled for it. At most `concurrency`
    /// sessions open at once. Returns how many opened and the sessions that could not be.
    pub async fn open_registered_sessions(
        &self,
        sessions: Vec<LineageKey>,
        concurrency: usize,
    ) -> (usize, Vec<(LineageKey, OpenError)>) {
        self.open_boot_sessions(sessions, concurrency, None).await
    }

    /// Reopen sessions that commands could not open before the deployment key loaded.
    pub async fn reopen_key_deferred_sessions(
        &self,
        sessions: Vec<LineageKey>,
        concurrency: usize,
    ) -> (usize, Vec<(LineageKey, OpenError)>) {
        let pass = crate::startup_memory::Pass::KeyDeferredReopens;
        let _memory = pass.start();
        self.open_boot_sessions(sessions, concurrency, Some(pass))
            .await
    }

    async fn open_boot_sessions(
        &self,
        sessions: Vec<LineageKey>,
        concurrency: usize,
        pass: Option<crate::startup_memory::Pass>,
    ) -> (usize, Vec<(LineageKey, OpenError)>) {
        use futures::stream::{self, StreamExt};
        let mut seen = HashSet::new();
        let runtime = self.store_runtime();
        let sessions: Vec<LineageKey> = sessions
            .into_iter()
            .filter(|session| seen.insert(session.clone()))
            // Nothing is owed to or by a session that was left.
            .filter(|session| {
                !runtime.as_ref().is_some_and(|runtime| {
                    let addr = SessionAddr(broca_core::session_addr(session));
                    matches!(runtime.left_mark(&addr), Ok(Some(_)))
                })
            })
            .collect();
        let outcomes: Vec<(LineageKey, Result<(), OpenError>)> = stream::iter(sessions)
            .map(|session| async move {
                let opened = crate::closed_view_load::startup_writer(
                    pass,
                    Box::pin(self.actor_for(&session)),
                )
                .await
                .map(|_| ());
                (session, opened)
            })
            .buffer_unordered(concurrency.max(1))
            .collect()
            .await;
        let mut opened = 0;
        let mut failed = Vec::new();
        for (session, outcome) in outcomes {
            match outcome {
                Ok(()) => opened += 1,
                Err(error) => failed.push((session, error)),
            }
        }
        (opened, failed)
    }

    /// Ask only queued account waits to recheck. An account becoming available is not proof
    /// that someone signed in, and does not reopen a chat paused for authentication.
    pub fn routing_changed(&self) {
        self.inner.routing_hints.send_replace(());
    }

    /// The person's usable sign-ins changed, so every run that waits for one looks again. A
    /// session that is closed is opened for it, and opening looks.
    pub async fn sign_ins_changed(&self) {
        let waits = &self.inner.sign_in_waits;
        waits.tell();
        let waiting = waits.waiting();
        if waiting.is_empty() {
            return;
        }
        let (_, failed) = self.open_boot_sessions(waiting, 4, None).await;
        for (session, error) in failed {
            // Its run no longer waits on this computer. Any other failure may pass, and the
            // session is tried again with the next change.
            if matches!(
                error,
                OpenError::SessionMoved { .. }
                    | OpenError::SessionArchived { .. }
                    | OpenError::SessionLeft
                    | OpenError::Expired { .. }
                    | OpenError::UnknownSession
            ) {
                waits.note(&session, false);
            }
            tracing::info!(
                target: "accounts",
                session = %session.session,
                %error,
                "a session whose run waits for a sign-in could not be opened to look at it",
            );
        }
    }

    /// Allows restart admission once dependency routes are registered. The deployment-key
    /// loader owns store discovery.
    pub fn enable_restart_resumes(&self) {
        self.inner
            .restart_resume_generation
            .send_modify(|generation| *generation += 1);
    }
}

impl RegistryHandle {
    /// Adds the serving layer's fields to a head the actor already read, without routing
    /// another read to that actor.
    pub(crate) async fn finish_head(
        &self,
        store: &crate::store_open::StoreRuntime,
        key: &LineageKey,
        built: crate::store_head::StoreHead,
        principal: Option<&broca_protocol::BindPrincipal>,
        scope: &broca_protocol::SendScope,
    ) -> broca_wire::HeadResponse {
        let registry = LineageRegistry {
            inner: Arc::clone(&self.inner),
        };
        crate::store_head::finish_head(&registry, store, key, built, principal, scope).await
    }

    /// Takes the mark that the request opening `key` as generation `gen` may create it, which
    /// says how the session it creates is placed. `None` when the request opening it may not
    /// create it.
    pub(crate) fn take_store_eligible(
        &self,
        key: &LineageKey,
        gen: u64,
    ) -> Option<CreatingSession> {
        take_creation(&self.inner, key, gen)
    }

    pub(crate) fn reserve_address_for_creation(
        &self,
        key: &LineageKey,
        reservation: Option<&broca_store::session_address::ScopeReservation>,
    ) -> Result<(), OpenError> {
        let Some(inventory) = self.inner.session_address_inventory.get() else {
            return Ok(());
        };
        let mut result = Ok(());
        crate::store_open::blocking::section(&mut || {
            result = inventory.reserve_for_creation(key, reservation);
        });
        result.map_err(OpenError::SessionAddress)
    }

    /// Marks the open of `key` as generation `gen` as one a creating `creation` the store actor
    /// serves asked for, as a send or import does when it opens its session, so a test can open
    /// the session directly.
    #[cfg(test)]
    pub(crate) fn mark_store_eligible(&self, key: &LineageKey, gen: u64, creation: StoreCreation) {
        self.inner.store_eligible.lock().unwrap().insert(
            key.clone(),
            (
                gen,
                CreatingSession {
                    how: creation,
                    reservation: None,
                },
            ),
        );
    }

    /// See [`LineageRegistry::scope_reservation`].
    pub(crate) async fn scope_reservation(
        &self,
        key: &LineageKey,
    ) -> Result<Option<broca_core::scope_admission::ScopeReservation>, String> {
        LineageRegistry {
            inner: self.inner.clone(),
        }
        .scope_reservation(key)
        .await
    }

    pub(crate) fn restart_resume_ready(&self) -> bool {
        *self.inner.restart_resume_generation.borrow() != 0
    }

    /// See [`crate::sign_in_waits`].
    pub(crate) fn sign_in_waits(&self) -> &crate::sign_in_waits::SignInWaits {
        &self.inner.sign_in_waits
    }

    pub(crate) fn routing_hints(&self) -> watch::Receiver<()> {
        self.inner.routing_hints.subscribe()
    }

    pub(crate) fn restart_resume_changes(&self) -> watch::Receiver<u64> {
        self.inner.restart_resume_generation.subscribe()
    }

    #[cfg(all(test, feature = "test-clock"))]
    pub(crate) fn enable_restart_resumes_for_test(&self) {
        self.inner
            .restart_resume_generation
            .send_modify(|generation| *generation += 1);
    }

    /// Whether a cache declarer is installed.
    pub(crate) fn declares_cache(&self) -> bool {
        self.inner.cache.has_declarer()
    }

    /// What `config` declares about its prompt cache; `None` without an installed declarer.
    pub(crate) fn cache_declaration(
        &self,
        config: &broca_records::record::RunConfig,
    ) -> Option<crate::cache::CacheDeclaration> {
        self.inner.cache.declare(config)
    }

    /// Whether an effort change keeps `model`'s cached prefix, as the installed declarer reads
    /// the catalog; `false` without one.
    pub(crate) fn effort_change_keeps_cache(&self, model: &broca_protocol::ModelHandle) -> bool {
        self.inner.cache.effort_change_keeps_cache(model)
    }

    /// Whether `model`'s route takes a system-role turn mid-conversation (see
    /// [`crate::cache::CacheDeclarer::turn_system_form`]).
    pub(crate) fn turn_system_form(&self, model: &broca_protocol::ModelHandle) -> bool {
        self.inner.cache.turn_system_form(model)
    }

    pub(crate) fn writes_tool_addition_notes(&self) -> bool {
        self.inner.cache.writes_tool_addition_notes()
    }

    /// Remember the cache declaration of the episode that admitted the session, for the reply
    /// to the admitting send.
    pub(crate) fn note_admitted_cache(
        &self,
        key: &LineageKey,
        run_id: RunId,
        declaration: crate::cache::CacheDeclaration,
    ) {
        self.inner.cache.note_admitted(key, run_id, declaration);
    }

    pub(crate) fn is_stopping(&self) -> bool {
        self.inner.stopping.is_cancelled()
    }

    pub(crate) fn is_accepting_drain(&self) -> bool {
        self.inner.accepting_drain.is_cancelled()
    }

    pub(crate) fn accepting_drain_deadline_ms(&self) -> Option<u64> {
        if self.is_accepting_drain() {
            self.inner.accepting_drain_deadline_ms.get().copied()
        } else {
            None
        }
    }

    pub(crate) fn accepting_drain_signal(&self) -> tokio_util::sync::CancellationToken {
        self.inner.accepting_drain.child_token()
    }

    pub(crate) fn seal_signal(&self) -> tokio_util::sync::CancellationToken {
        self.inner.seal.clone()
    }

    /// A token that trips when this registry begins to stop, for a run to read. A child token,
    /// so cancelling it can never stop the registry itself.
    pub(crate) fn stopping_signal(&self) -> tokio_util::sync::CancellationToken {
        self.inner.stopping.child_token()
    }

    /// Begin closing THIS actor's slot: CAS `Open{gen} → Closing` only if the slot is
    /// still `Open` at the SAME generation (a newer actor must never be clobbered). On
    /// success returns a `CloseToken` the actor signals when the teardown completes.
    /// Returns `None` if the slot isn't `Open{gen}` (a re-open already replaced this
    /// actor) — the actor should just exit without touching the slot.
    pub fn begin_close(&self, key: &LineageKey, gen: u64) -> Option<CloseToken> {
        let mut slots = self.inner.slots.lock().unwrap();
        match slots.get(key) {
            // An actor runs from before its opener publishes it, so one can end while its slot
            // still reads opening; it closes that slot as it would an open one, and the opener
            // then leaves it alone.
            Some(Entry::Open { gen: g, .. } | Entry::Opening { gen: g, .. }) if *g == gen => {
                let (done, _rx) = broadcast::channel(1);
                slots.insert(
                    key.clone(),
                    Entry::Closing {
                        gen,
                        done: done.clone(),
                    },
                );
                #[cfg(test)]
                self.inner
                    .close_started
                    .send_modify(|generation| *generation = generation.wrapping_add(1));
                Some(CloseToken {
                    inner: self.inner.clone(),
                    key: key.clone(),
                    gen,
                    done,
                    resolved: false,
                })
            }
            _ => None,
        }
    }

    /// Finalizer for an UNEXPECTED actor exit (panic / fatal error): CAS
    /// `Open{gen} → absent` for this actor's OWN generation only, so a racing op stops
    /// grabbing the dead handle and re-opens. A no-op if the slot is already past this
    /// generation (a newer actor) or already Closing/absent.
    pub fn finalize_exit(&self, key: &LineageKey, gen: u64) {
        let mut slots = self.inner.slots.lock().unwrap();
        // An actor that ends before its opener publishes it clears the opening slot too, so
        // the opener never publishes a handle nothing answers.
        if let Some(Entry::Open { gen: g, .. } | Entry::Opening { gen: g, .. }) = slots.get(key) {
            if *g == gen {
                slots.remove(key);
            }
        }
        let mut holds = self.inner.actor_idle_holds.lock().unwrap();
        if holds.get(key).is_some_and(|(owner, _)| *owner == gen) {
            holds.remove(key);
        }
    }

    /// Records what keeps generation `gen`'s actor for `key` from closing idle. Returns false,
    /// recording nothing, unless that generation holds the slot open.
    pub(crate) fn note_idle_holds(
        &self,
        key: &LineageKey,
        gen: u64,
        reasons: Vec<&'static str>,
    ) -> bool {
        let slots = self.inner.slots.lock().unwrap();
        if matches!(slots.get(key), Some(Entry::Open { gen: owner, .. }) if *owner == gen) {
            self.inner
                .actor_idle_holds
                .lock()
                .unwrap()
                .insert(key.clone(), (gen, reasons));
            return true;
        }
        false
    }
}

/// The actor holds this for the duration of its close teardown. On `commit()` the slot
/// goes `Closing → absent` (Closed) and waiters are woken; on `abort()` it goes
/// `Closing → Open{gen}` (the close was cancelled because work raced in). Dropping it
/// without either is treated as a commit (the actor is gone regardless).
pub struct CloseToken {
    inner: Arc<Inner>,
    key: LineageKey,
    /// The generation of the actor that is closing.
    gen: u64,
    done: broadcast::Sender<()>,
    /// True once `commit`/`abort` ran. If the token is DROPPED still false (the actor task
    /// panicked mid-teardown), `Drop` treats it as a commit so the slot can't get stuck
    /// `Closing` forever (which would block every re-open of the session).
    resolved: bool,
}

impl CloseToken {
    /// The close finished: remove the slot (Closed) and wake the `actor_for` waiters.
    pub fn commit(mut self) {
        self.resolved = true;
        self.clear();
    }

    /// Removes the slot and what the closing actor last reported holding it open, then wakes
    /// the waiters. A later actor for the session reports its own holds once it is open, so
    /// nothing of the closed one is kept for a session that may never open again.
    fn clear(&self) {
        {
            let mut slots = self.inner.slots.lock().unwrap();
            slots.remove(&self.key);
        }
        let mut holds = self.inner.actor_idle_holds.lock().unwrap();
        if holds
            .get(&self.key)
            .is_some_and(|(owner, _)| *owner == self.gen)
        {
            holds.remove(&self.key);
        }
        drop(holds);
        let _ = self.done.send(());
    }
}

impl Drop for CloseToken {
    fn drop(&mut self) {
        // `commit`/`abort` set `resolved`. If we get here UNresolved, the actor task was
        // dropped mid-teardown (a panic between begin_close and commit). Treat it as a
        // commit — remove the `Closing` slot and wake the re-open waiters — so the session
        // doesn't get stuck `Closing` forever (which would deadlock every future open of it).
        if self.resolved {
            return;
        }
        self.clear();
    }
}

impl LineageRegistry {
    pub(crate) fn set_late_results(
        &self,
        intake: std::sync::Weak<crate::late_results_puller::LateResultsIntake>,
    ) {
        let _ = self.inner.late_results.set(intake);
    }

    pub(crate) fn late_results(
        &self,
    ) -> Option<Arc<crate::late_results_puller::LateResultsIntake>> {
        self.inner.late_results.get()?.upgrade()
    }

    /// Install before actors or requests can read retained sessions, so every reader and writer
    /// uses the same expiry clock.
    pub fn set_retention_service(&self, service: Arc<crate::retention::RetentionService>) {
        let inner = Arc::downgrade(&self.inner);
        service.set_evictor(Arc::new(move |key, expired_at_ms| {
            if let Some(inner) = inner.upgrade() {
                let registry = LineageRegistry { inner };
                // Deletion invokes this callback while it still holds the session lease.
                // Repeated cache eviction after that lease is released must not close routes
                // belonging to a session recreated at the same address.
                if registry.evict_retention_caches(key) {
                    registry.expire_parked_subscribers(key, expired_at_ms);
                    registry.inner.opener.on_session_deleted(key);
                }
            }
        }));
        let inner = Arc::downgrade(&self.inner);
        service.set_forget_requests(Arc::new(move |key| match inner.upgrade() {
            Some(inner) => inner.stop_alls.forget(key),
            None => Box::pin(async {}),
        }));
        let _ = self.inner.retention.set(service);
    }

    /// Deletes the retained sessions whose policy has expired, each under its lease, in a full
    /// pass (see [`crate::retention::FULL_PASS_EVERY`]).
    pub async fn sweep_once(&self, now_ms: u64) -> Result<usize, OpenError> {
        self.sweep(now_ms, true, false).await
    }

    /// One retention pass: a full one, or one that reads only the sessions whose kept deadline
    /// has come.
    async fn sweep(&self, now_ms: u64, full: bool, startup: bool) -> Result<usize, OpenError> {
        let Some(service) = self.inner.retention.get().cloned() else {
            return Ok(0);
        };
        let _memory = startup.then(|| crate::startup_memory::Pass::FullRetention.start());
        // Request dumps expire on the same cadence. The sweep logs its own failures, so even a
        // panic in it must not stop this pass from deleting due sessions.
        let dump_root = service.state_root.clone();
        if let Err(error) =
            tokio::task::spawn_blocking(move || crate::retention::sweep_request_dumps(&dump_root))
                .await
        {
            tracing::warn!(target: "retention", %error, "request dump sweep did not finish");
        }
        let uploads = broca_core::media_uploads::Uploads::at(&service.state_root);
        // Uploads are dated by the system's clock in seconds, as the request that began each was.
        let now = broca_core::clock::epoch_millis().unwrap_or(0) / 1000;
        match tokio::task::spawn_blocking(move || uploads.remove_expired(now)).await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => {
                tracing::warn!(target: "retention", ?error, "expired uploads could not be removed");
            }
            Err(error) => {
                tracing::warn!(target: "retention", %error, "expired upload sweep did not finish");
            }
        }
        let now_ms = if service
            .clock
            .refresh()
            .map_err(|e| OpenError::Open(e.to_string()))?
        {
            service.clock.now_ms()
        } else {
            now_ms
        };
        if full {
            service.clean_outputs(now_ms).await;
        }
        let mut deleted = 0;
        if let Some(runtime) = self.store_runtime() {
            let found = if full {
                service.sweep_store(&runtime, now_ms, startup).await
            } else {
                service.sweep_due_store(&runtime, now_ms).await
            };
            // Each deletion already evicted the session's caches while it held the lease. An
            // eviction here, after the lease is gone, could stop the warming timer and close the
            // transport of a session a send created at the same address since.
            deleted = found.len();
            if full && !startup {
                let registry = self.clone();
                let service = service.clone();
                tokio::spawn(async move {
                    let result = service
                        .forget_expired(&runtime, now_ms, &registry.inner.stopping, || {
                            registry.pace_forgetting()
                        })
                        .await;
                    if let Err(error) = result {
                        tracing::warn!(target: "retention", %error, "expired session forgetting did not finish");
                    }
                });
            }
        }
        if full {
            self.settle_forks(service.take_unsettled_forks()).await;
        }
        tracing::info!(target: "retention", deleted, full, "retention sweep complete");
        Ok(deleted)
    }

    fn pace_forgetting(&self) -> bool {
        self.inner.batches_in_flight.load(Ordering::Relaxed) != 0
            || self.inner.slots.lock().unwrap().values().any(|slot| {
                    matches!(slot, Entry::Open { handle, .. } if handle.run_in_flight.load(Ordering::Relaxed) != 0)
            })
    }

    /// Settles each of `forks`, which a restart or a failed write left with a question's spend or
    /// a routing admission still owed. They are settled one after the other in a task of their
    /// own: routing may take its time to answer, and neither the pass nor a stop waits for it
    /// longer than [`FORK_SETTLE_WAIT`]. A fork that stays unsettled is found again by a later
    /// full pass.
    async fn settle_forks(&self, forks: std::collections::HashSet<LineageKey>) {
        if forks.is_empty() {
            return;
        }
        let Ok(manager) = self.fork_manager() else {
            return;
        };
        let stopping = self.inner.stopping.clone();
        let settling = tokio::spawn(async move {
            for fork in forks {
                if stopping.is_cancelled() {
                    return;
                }
                manager.settle(&fork).await;
            }
        });
        let _ = tokio::time::timeout(FORK_SETTLE_WAIT, settling).await;
    }

    /// Runs a pass every five minutes, the first and every [`crate::retention::FULL_PASS_EVERY`]th
    /// of them full. A clock-change notification also runs a full pass immediately, so tests can
    /// advance time rather than wait days.
    pub async fn run_retention_sweeper(&self) -> Result<(), OpenError> {
        let Some(service) = self.inner.retention.get().cloned() else {
            return Ok(());
        };
        tracing::info!(target: "retention", interval_ms = crate::retention::SWEEP_INTERVAL_MS, "retention sweep armed");
        let mut changes = service.clock.subscribe();
        let mut interval = tokio::time::interval(std::time::Duration::from_millis(
            crate::retention::SWEEP_INTERVAL_MS,
        ));
        let clock = service.clock.clone();
        let poll = clock.poll_changes();
        tokio::pin!(poll);
        tokio::select! {
            _ = self.inner.stopping.cancelled() => Ok(()),
            result = &mut poll => result.map_err(|e| OpenError::Open(e.to_string())),
            _ = async {
                let mut since_full = 0;
                let mut startup = true;
                loop {
                    let clock_changed = tokio::select! {
                        _ = interval.tick() => false,
                        _ = changes.changed() => true,
                    };
                    self.retention_pass(&service, clock_changed, &mut since_full, &mut startup)
                        .await;
                }
            } => Ok(()),
        }
    }

    /// One pass of the sweeper, or nothing at all while the computer's clock can't be believed.
    /// `since_full` and `startup` carry from one pass to the next, and a skipped pass leaves them.
    pub(crate) async fn retention_pass(
        &self,
        service: &crate::retention::RetentionService,
        clock_changed: bool,
        since_full: &mut u32,
        startup: &mut bool,
    ) {
        let now_ms = service.clock.now_ms();
        // Only a test changes the clock's offset.
        if !clock_changed && !service.clock_believed(now_ms) {
            return;
        }
        let full;
        (full, *since_full) = crate::retention::next_pass(*since_full, clock_changed);
        if full {
            self.inner.stop_alls.prune(now_ms).await;
        }
        drop(service.sweep_exchanges_after_start(
            now_ms,
            full,
            *startup,
            self.inner.stopping.clone(),
        ));
        if self.sweep(now_ms, full, *startup).await.is_err() {
            tracing::warn!(target: "retention", "retention sweep deferred; retrying next pass");
        }
        *startup = false;
    }

    pub(crate) async fn check_authorization_expired(
        &self,
        key: &LineageKey,
    ) -> Result<(), OpenError> {
        allow_move_for_ownership(self.check_expired(key, None).await)
    }

    pub(crate) async fn check_expired(
        &self,
        key: &LineageKey,
        run: Option<&str>,
    ) -> Result<(), OpenError> {
        let Some(runtime) = self.store_runtime() else {
            return Ok(());
        };
        self.check_expired_on(&runtime, key, run, None, true)
            .await
            .map(|_| ())
    }

    /// Check the same expiry barrier as every operation, retaining its stored snapshot so a
    /// read can serve it without loading an over-budget view again. Use the runtime serving
    /// the request rather than checking policy on one store and loading a view from another.
    /// `class` is the root the
    /// session is kept in when the caller already found it (`Some(None)`: no root holds it), so
    /// it isn't looked for again.
    pub(crate) async fn check_expired_on(
        &self,
        runtime: &crate::store_open::StoreRuntime,
        key: &LineageKey,
        run: Option<&str>,
        class: Option<Option<broca_records::session_storage::StorageClass>>,
        repair: bool,
    ) -> Result<crate::store_open::ExpiryRead, OpenError> {
        let need = if repair {
            RepairNeed::Repair
        } else {
            RepairNeed::Refuse
        };
        self.expiry_read(runtime, key, run, class, need).await
    }

    /// What a bind learns about the expiry of a closed session. It only reports: recovery is
    /// left to the ordinary opener, also when the expiry can't be judged without it.
    pub(crate) async fn probe_bind_expiry(
        &self,
        runtime: &crate::store_open::StoreRuntime,
        key: &LineageKey,
        class: Option<Option<broca_records::session_storage::StorageClass>>,
    ) -> Result<crate::store_open::ExpiryRead, OpenError> {
        self.expiry_read(runtime, key, None, class, RepairNeed::Report)
            .await
    }

    async fn expiry_read(
        &self,
        runtime: &crate::store_open::StoreRuntime,
        key: &LineageKey,
        run: Option<&str>,
        class: Option<Option<broca_records::session_storage::StorageClass>>,
        need: RepairNeed,
    ) -> Result<crate::store_open::ExpiryRead, OpenError> {
        let now_ms = self
            .inner
            .retention
            .get()
            .map_or(0, |service| service.clock.now_ms());
        let check = || {
            let actor_open = self.open_handle(key).is_some();
            runtime.expiry_with_position(
                key,
                run,
                now_ms,
                actor_open,
                self.inner.retention.get().map(|service| service.as_ref()),
                class,
            )
        };
        let mut read = check().await?;
        if matches!(need, RepairNeed::Report) {
            return Ok(read);
        }
        if read.needs_repair {
            if matches!(need, RepairNeed::Refuse) {
                return Err(OpenError::NeedsRecovery);
            }
            match self.repair_damaged(key).await {
                Ok(()) => {
                    read = check().await?;
                    read.repaired = true;
                }
                Err(repair::NotRepaired::Running) => return Err(repair::still_repairing()),
                // The operation's own read of the session refuses it.
                Err(repair::NotRepaired::Failed(_)) => {}
            }
        }
        if let Some(expired_at_ms) = read.deadline {
            return Err(crate::store_open::StoreRuntime::expired_refusal(
                expired_at_ms,
                read.view.as_deref(),
            ));
        }
        Ok(read)
    }

    fn evict_retention_caches(&self, key: &LineageKey) -> bool {
        self.handle().stop_idle_warm(key, "expired");
        // The session is gone, so whether its warming was refused no longer applies: keeping
        // the mark would only grow the set, and would refuse warming to a session created at
        // the same address.
        self.inner.idle_warm_stops.lock().unwrap().remove(key);
        self.inner.opener.retire_session_transport(key);
        self.inner.cache.remove(key);
        if let Some(runtime) = self.store_runtime() {
            runtime.settled_runs().forget_media(
                &broca_core::session_addr(key),
                crate::store_status::ForgetMediaReason::Retention,
            );
        }
        true
    }
}

impl RegistryHandle {
    pub(crate) fn retention_service(&self) -> Option<Arc<crate::retention::RetentionService>> {
        self.inner.retention.get().cloned()
    }

    pub(crate) fn store_runtime(&self) -> Option<Arc<crate::store_open::StoreRuntime>> {
        self.inner.opener.store_runtime()
    }

    pub(crate) fn backup_classes(&self) -> Vec<String> {
        self.inner.opener.backup_classes()
    }
}

/// A subscriber waiting for its session to be created: its sink, and whether it opted in to
/// block order.
type WaitingSubscriber = (mpsc::Sender<crate::fanout::Delivery>, bool);

struct Inner {
    /// The sessions a move into the session store holds (see `store_move`), by address, and the
    /// reads in flight per address that take no session lease, which such a move waits out.
    restore_fences: store_move::RestoreFences,
    /// The damaged logs being repaired for the requests that need them (see [`repair`]).
    repairs: repair::Repairs,
    /// What runs `session.restore_from_backup`, installed by the daemon with its stores.
    store_restorer: std::sync::OnceLock<Arc<dyn store_restore::StoreRestorer>>,
    session_address_inventory: std::sync::OnceLock<Arc<dyn broca_store::SessionAddressResolver>>,
    session_inventory_readiness: std::sync::OnceLock<Arc<dyn SessionInventoryReadiness>>,
    tool_route_health: std::sync::OnceLock<Arc<ToolRouteHealth>>,
    spending_card_startup: std::sync::OnceLock<crate::spend_card::Startup>,
    stop_alls: crate::stop_all::StopAlls,
    actor_idle_holds: Mutex<HashMap<LineageKey, (u64, Vec<&'static str>)>>,
    /// Subscribers to sessions nothing has written yet, by session. They are attached from the
    /// session's start once its first send creates it.
    waiting_subscribers: Mutex<HashMap<LineageKey, Vec<WaitingSubscriber>>>,
    parked_subscribers: parked::Parked,
    actor_close_reasons: Mutex<std::collections::BTreeMap<&'static str, u64>>,
    idle_warms: Mutex<HashMap<LineageKey, idle_warm::Scheduled>>,
    idle_warm_stops: Mutex<HashSet<LineageKey>>,
    /// How soon a session whose write failed is opened again, when a test says so.
    #[cfg(test)]
    reopen_after: std::sync::OnceLock<std::time::Duration>,
    /// How many closed sessions were scheduled to be opened again.
    #[cfg(test)]
    reopens: AtomicUsize,
    /// Raised and lowered by the System One batch service (`classify.run` on the classifier
    /// route); read into `batches_in_flight`.
    batches_in_flight: Arc<AtomicUsize>,
    cut_gates: Mutex<HashMap<String, std::sync::Weak<tokio::sync::Mutex<()>>>>,
    /// Serialize refresh fetches without blocking sends or the actor's running episode.
    change_gates: Mutex<HashMap<LineageKey, std::sync::Weak<tokio::sync::Mutex<()>>>>,
    send_lines: Mutex<HashMap<LineageKey, std::sync::Weak<crate::send_list::SendLine>>>,
    retention: std::sync::OnceLock<Arc<crate::retention::RetentionService>>,
    /// The late-results intake, which reads sessions through this registry and so is held weakly.
    late_results:
        std::sync::OnceLock<std::sync::Weak<crate::late_results_puller::LateResultsIntake>>,
    /// Serves the fork operations of the heads kept in the session store, made on the first one.
    forks: std::sync::OnceLock<Arc<crate::fork_answer::ForkManager>>,
    /// Where the packages of chats that move here are read.
    package_sources: moving_in::Sources,
    /// Keep discovery independent of whether the session store has opened yet.
    history_stores: crate::sealed_history::offer::HistoryStores,
    /// Who owns each session whose ownership was read lately, for the reader census, which
    /// must not read storage itself. Bounded: emptied when it reaches [`OWNERS_CACHED`].
    owners: Mutex<HashMap<LineageKey, OwnerFacts>>,
    #[cfg(test)]
    close_started: tokio::sync::watch::Sender<u64>,
    /// The admitter for sends carrying a fetch plan: it fetches from every provider the plan
    /// names and builds the manifest to freeze. Unset, a send carrying a plan is refused.
    plan_admitter: std::sync::OnceLock<Arc<dyn broca_fetch_plan::PlanAdmitter>>,
    slots: Mutex<Slots>,
    closed_payer_attempts: Mutex<Attempts>,
    next_gen: AtomicU64,
    /// Sessions being opened by a creating send or import the store actor serves, with the
    /// generation of that open and how the session it creates is placed. The opener takes it for
    /// that generation only, and starts such a session in the new storage when it exists nowhere
    /// yet.
    store_eligible: Mutex<HashMap<LineageKey, (u64, CreatingSession)>>,
    opener: Arc<dyn LineageOpener>,
    run_index: Option<Arc<dyn broca_core::RunEventBodies>>,
    run_event_absences: run_event_fetch::AbsenceLog,
    stopping: tokio_util::sync::CancellationToken,
    accepting_drain: tokio_util::sync::CancellationToken,
    accepting_drain_deadline_ms: std::sync::OnceLock<u64>,
    seal: tokio_util::sync::CancellationToken,
    seal_state: Mutex<SealState>,
    shutdown_report: Mutex<Option<ShutdownReport>>,
    restart_resume_generation: watch::Sender<u64>,
    sign_in_waits: crate::sign_in_waits::SignInWaits,
    routing_hints: watch::Sender<()>,
    /// Every session's prompt-cache facts. Kept here rather than in the actor so they outlive
    /// the actor's idle close: a caller warms a session minutes after its last round.
    cache: crate::cache::CacheTable,
    /// The packages of frozen sessions that another runner is reading.
    packages: Arc<crate::move_package::Packages>,
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    pub(super) struct NeverOpener;
    #[async_trait]
    impl LineageOpener for NeverOpener {
        /// A session store whose runtime never opens: this opener keeps no sessions.
        fn store_slot(&self) -> &std::sync::Arc<crate::store_open::StoreSlot> {
            static SLOT: std::sync::OnceLock<std::sync::Arc<crate::store_open::StoreSlot>> =
                std::sync::OnceLock::new();
            SLOT.get_or_init(|| {
                std::sync::Arc::new(crate::store_open::StoreSlot::awaiting_key(
                    std::path::Path::new("/nonexistent-broca-test-store"),
                    1,
                ))
            })
        }
        async fn open(
            &self,
            _key: &LineageKey,
            _gen: u64,
            _registry: RegistryHandle,
        ) -> Result<ActorHandle, OpenError> {
            unreachable!("not used in this test")
        }
    }

    #[derive(Default)]
    struct TransportOpener {
        retired: Mutex<Vec<LineageKey>>,
        shutdowns: AtomicUsize,
        route_deletions: AtomicUsize,
        cache_saves: AtomicUsize,
        stall_cache_save: bool,
    }

    #[async_trait]
    impl LineageOpener for TransportOpener {
        /// A session store whose runtime never opens: this opener keeps no sessions.
        fn store_slot(&self) -> &std::sync::Arc<crate::store_open::StoreSlot> {
            static SLOT: std::sync::OnceLock<std::sync::Arc<crate::store_open::StoreSlot>> =
                std::sync::OnceLock::new();
            SLOT.get_or_init(|| {
                std::sync::Arc::new(crate::store_open::StoreSlot::awaiting_key(
                    std::path::Path::new("/nonexistent-broca-test-store"),
                    1,
                ))
            })
        }
        fn on_session_deleted(&self, _: &LineageKey) {
            self.route_deletions.fetch_add(1, Ordering::SeqCst);
        }
        fn retire_session_transport(&self, session: &LineageKey) {
            self.retired.lock().unwrap().push(session.clone());
        }

        fn retire_idle_session_transport(&self, session: &LineageKey) {
            self.retired.lock().unwrap().push(session.clone());
        }

        fn retire_all_transports(&self) {
            self.shutdowns.fetch_add(1, Ordering::SeqCst);
        }

        async fn save_cache_evidence(&self, _: tokio::time::Instant) {
            self.cache_saves.fetch_add(1, Ordering::SeqCst);
            if self.stall_cache_save {
                std::future::pending::<()>().await;
            }
        }

        async fn open(
            &self,
            _key: &LineageKey,
            _gen: u64,
            _registry: RegistryHandle,
        ) -> Result<ActorHandle, OpenError> {
            unreachable!("transport invalidation must not open an actor")
        }
    }

    #[tokio::test]
    async fn retained_transport_move_and_deletion_invalidate_without_opening_actors() {
        let opener = Arc::new(TransportOpener::default());
        let registry = LineageRegistry::new(opener.clone());
        let key = key();
        let _guard = registry
            .lock_move_sessions(std::slice::from_ref(&key), false)
            .await
            .unwrap();
        registry.evict_retention_caches(&key);
        assert_eq!(*opener.retired.lock().unwrap(), vec![key.clone(), key]);
        assert_eq!(
            opener.route_deletions.load(Ordering::SeqCst),
            0,
            "post-lease cache eviction cannot tear down a recreated actor's routes"
        );
    }

    #[tokio::test]
    async fn retained_transport_shutdown_invalidates_even_without_open_actors() {
        let opener = Arc::new(TransportOpener::default());
        let registry = LineageRegistry::new(opener.clone());
        assert!(
            registry
                .stop_and_seal_with_budget(
                    std::time::Duration::ZERO,
                    std::time::Duration::from_secs(1)
                )
                .await
        );
        assert_eq!(opener.shutdowns.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_stalled_cache_save_cannot_spend_the_rest_of_the_shutdown_budget() {
        use std::time::Duration;
        let opener = Arc::new(TransportOpener {
            stall_cache_save: true,
            ..Default::default()
        });
        let registry = LineageRegistry::new(opener.clone());
        let began = tokio::time::Instant::now();
        let stopped = tokio::time::timeout(
            Duration::from_secs(2),
            registry.stop_and_seal_with_budget(Duration::ZERO, Duration::from_secs(20)),
        )
        .await
        .expect("a stalled diagnostics save cannot delay shutdown");
        assert!(stopped);
        assert_eq!(opener.cache_saves.load(Ordering::SeqCst), 1);
        assert_eq!(began.elapsed(), Duration::from_secs(1));
    }

    /// An opener whose actors accept nothing: these tests only watch who opened them.
    struct GaugeOpener;

    #[tokio::test]
    async fn request_actor_open_flag_marks_only_the_request_that_opens_it() {
        let registry = LineageRegistry::new(Arc::new(GaugeOpener));
        let key = BindIdentity::new("/tmp/request-open", "agent", "session");

        let (opened, actor_opened) = with_request_actor_opened(registry.actor_for(&key)).await;
        assert!(opened.is_ok());
        assert!(actor_opened, "the request that opens the actor is marked");

        let (existing, actor_opened) = with_request_actor_opened(registry.actor_for(&key)).await;
        assert!(existing.is_ok());
        assert!(!actor_opened, "a request reusing the actor is not marked");
    }

    #[async_trait]
    impl LineageOpener for GaugeOpener {
        /// A session store whose runtime never opens: this opener keeps no sessions.
        fn store_slot(&self) -> &std::sync::Arc<crate::store_open::StoreSlot> {
            static SLOT: std::sync::OnceLock<std::sync::Arc<crate::store_open::StoreSlot>> =
                std::sync::OnceLock::new();
            SLOT.get_or_init(|| {
                std::sync::Arc::new(crate::store_open::StoreSlot::awaiting_key(
                    std::path::Path::new("/nonexistent-broca-test-store"),
                    1,
                ))
            })
        }
        async fn open(
            &self,
            _key: &LineageKey,
            gen: u64,
            _registry: RegistryHandle,
        ) -> Result<ActorHandle, OpenError> {
            Ok(ActorHandle {
                gen,
                tx: live_channel(),
                session_id: None,
                run_in_flight: Arc::new(AtomicU64::new(0)),
                first_episode: Arc::new(std::sync::OnceLock::new()),
            })
        }
    }

    /// A command channel whose actor stays alive, reading and ignoring every command, until the
    /// last handle to it is gone.
    fn live_channel() -> mpsc::Sender<crate::actor::LineageCmd> {
        let (tx, mut rx) = mpsc::channel(1);
        tokio::spawn(async move { while rx.recv().await.is_some() {} });
        tx
    }

    /// How an actor that ends before its opener publishes it leaves: clearing its slot, as at a
    /// stop, or closing it, as at an idle close or its session's expiry.
    #[derive(Clone, Copy, Debug)]
    enum EarlyExit {
        Finalized,
        Closed,
    }

    /// Opens actors that end before the opener returns, the first time only; later actors live.
    struct EndsBeforePublishOpener {
        exit: EarlyExit,
        opens: AtomicU64,
    }

    #[async_trait]
    impl LineageOpener for EndsBeforePublishOpener {
        /// A session store whose runtime never opens: this opener keeps no sessions.
        fn store_slot(&self) -> &std::sync::Arc<crate::store_open::StoreSlot> {
            static SLOT: std::sync::OnceLock<std::sync::Arc<crate::store_open::StoreSlot>> =
                std::sync::OnceLock::new();
            SLOT.get_or_init(|| {
                std::sync::Arc::new(crate::store_open::StoreSlot::awaiting_key(
                    std::path::Path::new("/nonexistent-broca-test-store"),
                    1,
                ))
            })
        }
        async fn open(
            &self,
            key: &LineageKey,
            gen: u64,
            registry: RegistryHandle,
        ) -> Result<ActorHandle, OpenError> {
            if self.opens.fetch_add(1, Ordering::SeqCst) > 0 {
                return Ok(ActorHandle {
                    gen,
                    tx: live_channel(),
                    session_id: None,
                    run_in_flight: Arc::new(AtomicU64::new(0)),
                    first_episode: Arc::new(std::sync::OnceLock::new()),
                });
            }
            // The actor's whole life, run to its end before the opener returns.
            let (tx, rx) = mpsc::channel(1);
            match self.exit {
                EarlyExit::Finalized => registry.finalize_exit(key, gen),
                EarlyExit::Closed => {
                    if let Some(close) = registry.begin_close(key, gen) {
                        close.commit();
                    }
                }
            }
            drop(rx);
            Ok(ActorHandle {
                gen,
                tx,
                session_id: None,
                run_in_flight: Arc::new(AtomicU64::new(0)),
                first_episode: Arc::new(std::sync::OnceLock::new()),
            })
        }
    }

    /// An actor that ends before its opener publishes it is never published: the session's
    /// slot is left clear, and the next caller opens a live actor instead of retrying a closed
    /// channel forever.
    #[tokio::test]
    async fn an_actor_ending_before_it_is_published_leaves_no_open_slot() {
        for exit in [EarlyExit::Finalized, EarlyExit::Closed] {
            let opener = Arc::new(EndsBeforePublishOpener {
                exit,
                opens: AtomicU64::new(0),
            });
            let registry = LineageRegistry::new(opener.clone());
            let session = key();
            let _ = registry.actor_for(&session).await;
            assert_eq!(registry.slot_state(&session), None, "{exit:?}");
            let handle = tokio::time::timeout(
                broca_test_support::EVENT_HANG_GUARD,
                registry.actor_for(&session),
            )
            .await
            .expect("the next open is bounded")
            .expect("the next open succeeds");
            assert!(!handle.tx.is_closed(), "{exit:?}: a live actor");
            assert_eq!(opener.opens.load(Ordering::SeqCst), 2, "{exit:?}");
        }
    }

    /// A slot left open on an actor that is gone is cleared by the next caller, which opens a
    /// live actor in its place.
    #[tokio::test]
    async fn a_slot_open_on_a_gone_actor_is_opened_afresh() {
        let opener = Arc::new(EndsBeforePublishOpener {
            exit: EarlyExit::Finalized,
            opens: AtomicU64::new(1),
        });
        let registry = LineageRegistry::new(opener.clone());
        let session = key();
        let (dead, _) = mpsc::channel(1);
        registry.inner.slots.lock().unwrap().insert(
            session.clone(),
            Entry::Open {
                gen: 1,
                handle: ActorHandle {
                    gen: 1,
                    tx: dead,
                    session_id: None,
                    run_in_flight: Arc::new(AtomicU64::new(0)),
                    first_episode: Arc::new(std::sync::OnceLock::new()),
                },
            },
        );
        let handle = registry.actor_for(&session).await.unwrap();
        assert!(!handle.tx.is_closed());
        assert_eq!(opener.opens.load(Ordering::SeqCst), 2);
    }

    fn key() -> LineageKey {
        BindIdentity::new("/tmp/x", "runner", "s1")
    }

    #[test]
    fn slot_counts_report_each_slot_state() {
        let reg = LineageRegistry::new(Arc::new(NeverOpener));
        let open_key = BindIdentity::new("/tmp/x", "runner", "open");
        let opening_key = BindIdentity::new("/tmp/x", "runner", "opening");
        let closing_key = BindIdentity::new("/tmp/x", "runner", "closing");
        let open_gen = reg.inner.next_gen.fetch_add(1, Ordering::SeqCst);
        let (ready, _ready_rx) = broadcast::channel(1);
        let (done, _done_rx) = broadcast::channel(1);
        let (dummy_tx, _rx) = mpsc::channel(1);

        let mut slots = reg.inner.slots.lock().unwrap();
        slots.insert(
            opening_key,
            Entry::Opening {
                gen: 1,
                creates: false,
                ready,
            },
        );
        slots.insert(
            open_key,
            Entry::Open {
                gen: open_gen,
                handle: ActorHandle {
                    gen: open_gen,
                    tx: dummy_tx,
                    session_id: None,
                    run_in_flight: Arc::new(AtomicU64::new(0)),
                    first_episode: Arc::new(std::sync::OnceLock::new()),
                },
            },
        );
        slots.insert(closing_key, Entry::Closing { gen: 3, done });
        drop(slots);

        assert_eq!(
            reg.slot_counts(),
            SlotCounts {
                open: 1,
                opening: 1,
                closing: 1,
                runs_in_flight: 0,
                batches_in_flight: 0,
            }
        );
    }

    #[test]
    fn dropping_an_unresolved_close_token_clears_the_closing_slot() {
        // A panic between begin_close and commit drops the CloseToken without commit/abort.
        // Its Drop must clear the `Closing` slot, or the session stays stuck Closing forever
        // (every future open of it would block on a Closing slot that never resolves).
        let reg = LineageRegistry::new(Arc::new(NeverOpener));
        let k = key();
        let gen = reg.inner.next_gen.fetch_add(1, Ordering::SeqCst);
        // Seed an Open slot at `gen`, then begin closing it.
        let (dummy_tx, _rx) = mpsc::channel(1);
        reg.inner.slots.lock().unwrap().insert(
            k.clone(),
            Entry::Open {
                gen,
                handle: ActorHandle {
                    gen,
                    tx: dummy_tx,
                    session_id: None,
                    run_in_flight: Arc::new(AtomicU64::new(0)),
                    first_episode: Arc::new(std::sync::OnceLock::new()),
                },
            },
        );
        let token = reg.handle().begin_close(&k, gen).expect("began close");
        assert_eq!(reg.slot_state(&k), Some("closing"));
        // Drop WITHOUT commit/abort (simulates a panic mid-teardown).
        drop(token);
        assert_eq!(
            reg.slot_state(&k),
            None,
            "dropping an unresolved CloseToken clears the Closing slot (treated as commit)"
        );
    }

    /// A closed actor's report of what held its session open goes with its slot, so a registry
    /// serving many short-lived sessions keeps nothing for those that closed.
    #[test]
    fn an_idle_close_forgets_what_held_the_session_open() {
        let reg = LineageRegistry::new(Arc::new(NeverOpener));
        for commit in [true, false] {
            let k = key();
            let gen = reg.inner.next_gen.fetch_add(1, Ordering::SeqCst);
            let (dummy_tx, _rx) = mpsc::channel(1);
            reg.inner.slots.lock().unwrap().insert(
                k.clone(),
                Entry::Open {
                    gen,
                    handle: ActorHandle {
                        gen,
                        tx: dummy_tx,
                        session_id: None,
                        run_in_flight: Arc::new(AtomicU64::new(0)),
                        first_episode: Arc::new(std::sync::OnceLock::new()),
                    },
                },
            );
            assert!(reg.handle().note_idle_holds(&k, gen, Vec::new()));
            assert!(reg.inner.actor_idle_holds.lock().unwrap().contains_key(&k));
            let token = reg.handle().begin_close(&k, gen).expect("began close");
            if commit {
                token.commit();
            } else {
                drop(token);
            }
            assert_eq!(reg.slot_state(&k), None);
            assert!(
                reg.inner.actor_idle_holds.lock().unwrap().is_empty(),
                "commit={commit}: the closed actor's holds are forgotten"
            );
        }
    }

    struct LeaseHeldOpener {
        calls: Arc<std::sync::atomic::AtomicU64>,
    }

    #[async_trait]
    impl LineageOpener for LeaseHeldOpener {
        /// A session store whose runtime never opens: this opener keeps no sessions.
        fn store_slot(&self) -> &std::sync::Arc<crate::store_open::StoreSlot> {
            static SLOT: std::sync::OnceLock<std::sync::Arc<crate::store_open::StoreSlot>> =
                std::sync::OnceLock::new();
            SLOT.get_or_init(|| {
                std::sync::Arc::new(crate::store_open::StoreSlot::awaiting_key(
                    std::path::Path::new("/nonexistent-broca-test-store"),
                    1,
                ))
            })
        }
        async fn open(
            &self,
            key: &LineageKey,
            _gen: u64,
            _registry: RegistryHandle,
        ) -> Result<ActorHandle, OpenError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Err(OpenError::LeaseHeld(key.session.clone()))
        }
    }

    #[test]
    fn lease_held_open_error_is_returned_without_retrying() {
        let calls = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let registry = LineageRegistry::new(Arc::new(LeaseHeldOpener {
            calls: calls.clone(),
        }));
        let session = key();
        let registry_for_op = registry.clone();
        let session_for_op = session.clone();
        let (result_tx, result_rx) = std::sync::mpsc::channel();
        let worker = std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("build test runtime");
            let result = runtime
                .block_on(registry_for_op.actor_for(&session_for_op))
                .map(|_| ());
            let _ = result_tx.send(result);
        });

        let error = result_rx
            .recv_timeout(Duration::from_millis(500))
            .expect("a permanent open error must return instead of hot-spinning")
            .expect_err("the held lease must be surfaced");
        worker.join().expect("open-error worker joins");

        assert!(matches!(error, OpenError::LeaseHeld(ref held) if held == "s1"));
        assert_eq!(calls.load(Ordering::SeqCst), 1, "open is not hot-retried");
        assert_eq!(registry.slot_state(&session), None);
    }

    struct GatedOpener {
        park: std::sync::Arc<std::sync::atomic::AtomicBool>,
        release: std::sync::Arc<tokio::sync::Notify>,
    }

    #[async_trait]
    impl LineageOpener for GatedOpener {
        /// A session store whose runtime never opens: this opener keeps no sessions.
        fn store_slot(&self) -> &std::sync::Arc<crate::store_open::StoreSlot> {
            static SLOT: std::sync::OnceLock<std::sync::Arc<crate::store_open::StoreSlot>> =
                std::sync::OnceLock::new();
            SLOT.get_or_init(|| {
                std::sync::Arc::new(crate::store_open::StoreSlot::awaiting_key(
                    std::path::Path::new("/nonexistent-broca-test-store"),
                    1,
                ))
            })
        }
        async fn open(
            &self,
            _key: &LineageKey,
            gen: u64,
            _registry: RegistryHandle,
        ) -> Result<ActorHandle, OpenError> {
            while self.park.load(std::sync::atomic::Ordering::SeqCst) {
                self.release.notified().await;
            }
            Ok(ActorHandle {
                gen,
                tx: live_channel(),
                session_id: None,
                run_in_flight: Arc::new(AtomicU64::new(0)),
                first_episode: Arc::new(std::sync::OnceLock::new()),
            })
        }
    }

    #[tokio::test]
    async fn closing_slot_retries_then_reopens() {
        let park = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let release = Arc::new(tokio::sync::Notify::new());
        let registry = LineageRegistry::new(Arc::new(GatedOpener { park, release }));
        let session = key();
        let (done, _done_rx) = broadcast::channel(1);
        registry.inner.slots.lock().unwrap().insert(
            session.clone(),
            Entry::Closing {
                gen: 1,
                done: done.clone(),
            },
        );

        let registry_for_open = registry.clone();
        let session_for_open = session.clone();
        let open =
            tokio::spawn(async move { registry_for_open.actor_for(&session_for_open).await });
        tokio::time::sleep(Duration::from_millis(10)).await;
        registry.inner.slots.lock().unwrap().remove(&session);
        let _ = done.send(());

        let handle = tokio::time::timeout(Duration::from_secs(1), open)
            .await
            .expect("close/reopen retry is bounded")
            .expect("actor_for task joins")
            .expect("transient Closing state recovers");
        assert!(handle.gen > 0);
        assert_eq!(registry.slot_state(&session), Some("open"));
    }

    /// If `actor_for` is aborted mid-open, `OpenGuard` must clear the `Opening` slot so a
    /// later `actor_for` completes (not hang forever). Revert `OpenGuard` to reproduce the hang.
    #[tokio::test]
    async fn opening_abort_clears_slot_and_next_actor_for_completes() {
        let park = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true));
        let release = std::sync::Arc::new(tokio::sync::Notify::new());
        let reg = LineageRegistry::new(Arc::new(GatedOpener {
            park: park.clone(),
            release: release.clone(),
        }));
        let k = key();

        let reg2 = reg.clone();
        let k_open = k.clone();
        let open_task = tokio::spawn(async move { reg2.actor_for(&k_open).await });

        for _ in 0..100 {
            tokio::time::sleep(Duration::from_millis(5)).await;
            if reg.slot_state(&k) == Some("opening") {
                break;
            }
        }
        assert_eq!(reg.slot_state(&k), Some("opening"));

        open_task.abort();
        let _ = open_task.await;

        for _ in 0..100 {
            tokio::time::sleep(Duration::from_millis(5)).await;
            if reg.slot_state(&k).is_none() {
                break;
            }
        }
        assert_eq!(
            reg.slot_state(&k),
            None,
            "Opening slot must be cleared when opener task is aborted"
        );

        park.store(false, std::sync::atomic::Ordering::SeqCst);
        release.notify_waiters();

        let handle = tokio::time::timeout(Duration::from_secs(2), reg.actor_for(&k))
            .await
            .expect("second actor_for must not hang on a stranded Opening slot")
            .expect("second open succeeds");
        assert!(handle.gen > 0);
        assert_eq!(reg.slot_counts().opening, 0);
        assert_eq!(reg.slot_counts().open, 1);
    }

    /// The property an operator relies on: a session that EXISTS is not a session that is
    /// WORKING. If these two ever report the same number the gauge has stopped answering its own
    /// question, and the failure is silent because both readings look reasonable.
    #[tokio::test]
    async fn an_open_but_idle_session_counts_as_open_and_not_in_flight() {
        let registry = LineageRegistry::new(Arc::new(NeverOpener));
        let handle = ActorHandle {
            gen: 1,
            tx: mpsc::channel(1).0,
            session_id: None,
            run_in_flight: Arc::new(AtomicU64::new(0)),
            first_episode: Arc::new(std::sync::OnceLock::new()),
        };
        registry
            .inner
            .slots
            .lock()
            .unwrap()
            .insert(test_key("idle"), Entry::Open { gen: 1, handle });

        let counts = registry.slot_counts();
        assert_eq!(counts.open, 1, "the session exists");
        assert_eq!(
            counts.runs_in_flight, 0,
            "an idle session must not read as running -- that is the reading a restart decision \
             is made on"
        );
    }

    #[tokio::test]
    async fn a_session_driving_a_run_counts_in_flight() {
        let registry = LineageRegistry::new(Arc::new(NeverOpener));
        let gauge = Arc::new(AtomicU64::new(0));
        let handle = ActorHandle {
            gen: 1,
            tx: mpsc::channel(1).0,
            session_id: None,
            run_in_flight: Arc::clone(&gauge),
            first_episode: Arc::new(std::sync::OnceLock::new()),
        };
        registry
            .inner
            .slots
            .lock()
            .unwrap()
            .insert(test_key("busy"), Entry::Open { gen: 1, handle });

        assert_eq!(registry.slot_counts().runs_in_flight, 0);
        // The actor owns this write; simulating it here keeps the test on the registry's read.
        gauge.store(1, Ordering::Relaxed);
        assert_eq!(
            registry.slot_counts().runs_in_flight,
            1,
            "the gauge is shared, so the registry sees the actor's transition without asking it"
        );
    }

    fn test_key(name: &str) -> LineageKey {
        BindIdentity::new(std::path::PathBuf::from("/tmp").join(name), "runner", name)
    }
}

//! The session actor for a session in the session store (`broca_session_store`).
//!
//! It takes the registry's session commands ([`crate::actor::LineageCmd`]) and answers with
//! the shared outcome types. It owns the session's `Session` for its whole life and is its
//! only writer. A run writes through a [`broca_session_loop::shared::ActorWriter`], whose
//! requests this actor serves in its own command loop, so the run's appends and the actor's
//! own (a cancel request, later steers and queued sends) take their seqs in one order.
//!
//! What it serves so far:
//! - a plain send that starts a run on an idle session;
//! - a keyed send's retry, answered from the records of the run it started, and a different
//!   payload under a used key, refused naming what differs;
//! - a send while the latest run is running or paused, queued durably and started when that
//!   run ends, and a queued send's retry;
//! - a steer into the running run, placed at its next step boundary;
//! - retracting a queued send before it runs;
//! - a run paused for sign-in, resumed by a retry of its own send;
//! - the session's status;
//! - cancelling the active run, now or at its next step boundary, by its owner, and at once
//!   by a module the session's plan grants `interrupt` (see `scopes`);
//! - on opening the session, its unfinished run: a running one is ended `Interrupted`,
//!   since only a process that ended without stopping it leaves one, and with no unfinished
//!   run the queue drains;
//! - going away when idle: in a module, through the registry's close, so a command racing
//!   the close is answered `Reopen` and re-routed;
//! - a module stop: the running run is ended `Interrupted` with the shutdown seal, never
//!   cancelled, since a cancel records a decision no caller made;
//! - a head's file-source import into the empty session, and installing its compaction
//!   provider's first view before the session's first step (see `store_import`);
//! - a plan's `pre_user` input transforms, on a send that starts a run, a steer and a queued
//!   send; a queued send's run reuses what they did when it drains;
//! - a send with an ordered delivery list, from the owner or a module the plan names, queued
//!   durably for the running run's boundaries, ending the undelivered send it supersedes,
//!   and starting a run on an idle session when its list names `idle_start` (see `ordered`).
//! - a send's attachments, staged from its uploads and stored as the session's own objects
//!   before the record that names them: a send's run start, its queued record or its steer;
//! - `session.warm` on an idle session, re-sending its most recent recorded request (see
//!   `warm`);
//! - a send's service tier level, admitted by the service-tier rule and sent at the level it
//!   was admitted at (see `service_tier`);
//! - keep-warm while a run waits on tool calls, re-sending the request its transport last sent
//!   (see `keep_warm`);
//! - a send under an agent-run scope, and a send reopening the session's scope at a later
//!   epoch, admitted by the scope rules (see `scopes`);
//! - deleting what the session's seals replaced once the grace period is over, at the first
//!   idle moment after it opens the session and after each seal (see `collect_unreferenced`).
//!
//! Every other command, and every send that needs an admission rule not built here yet, is
//! refused by name with nothing written. The rules move into shared functions as each one is
//! added here.

use std::sync::{Arc, LazyLock};

use broca_core::request_shape::RequestShapeCache;
use broca_core::{RunControl, RunRequest};
use broca_protocol::{BindIdentity, RunId, SubmissionRequest};
use broca_session_loop::durable::{PartStore, SetupParts};
use broca_session_loop::parts::{Parts, SharedParts};
use broca_session_loop::queue;
use broca_session_loop::shared::{ActorWriter, RunLink};
use broca_session_loop::writer::Writer;
use broca_session_store::backend::SessionBackend;
use broca_session_store::idindex::IdKind;
use broca_session_store::keys::{Cipher, DeploymentKey};
use broca_session_store::record::{
    Billed, CancelPoint, CancelRequest, PartRef, QueueEnd, QueuedSend, Record, Retraction,
};
use broca_session_store::session::{Session, SessionError};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::actor::{CancelOutcome, LineageCmd, LineageStatus, RetractOutcome, SendOutcome};
use crate::executor::{
    RunExecutor, RunKind, StoreRunEnd, StoreRunError, StoreRunJob, StoreRunMode,
};
use crate::session_cmd::RestartRecovery;

/// The refusal every unserved command and send gets: what it was, and that this storage doesn't
/// serve it yet.
fn unserved(what: &str) -> String {
    format!("{what} is not served yet for a session kept in the new storage")
}

const READ_PLAN_RETRY: &str = "broca could not read this session's plan. Try again.";
const READ_SEND_FAILED: &str = "broca could not read the record of this send. Retrying won't help.";
const SAVE_SEND_FAILED: &str = "broca could not save your message. Retrying won't help.";
const READ_RUN_FAILED: &str = "broca could not read this run's settings. Retrying won't help.";

// Reopening an idle session can still compare with a request the previous actor sent.
static REQUEST_SHAPES: LazyLock<RequestShapeCache> = LazyLock::new(RequestShapeCache::default);

fn warn_refusal(
    session: &BindIdentity,
    run_id: Option<&str>,
    operation: &str,
    error: impl std::fmt::Debug,
) {
    tracing::warn!(
        target: "broca.store_actor",
        ?session,
        ?run_id,
        ?error,
        operation,
        "store actor operation failed",
    )
}

/// One INFO line when a send's admission records a scope at another epoch than the one its
/// route was stamped with, for the same owner and ref: a send of a plan-named sender runs
/// under the session's frozen scope, which may be an epoch its owner has since re-synced past.
/// Quiet when the epochs match, which is the ordinary case.
fn log_admitted_epoch(
    session: &BindIdentity,
    stamped: Option<&broca_protocol::SessionScope>,
    admitted: Option<&broca_protocol::SessionScope>,
) {
    let (Some(stamped), Some(admitted)) = (stamped, admitted) else {
        return;
    };
    if stamped.owner == admitted.owner
        && stamped.scope_ref == admitted.scope_ref
        && stamped.scope_epoch != admitted.scope_epoch
    {
        tracing::info!(target: "broca.store_actor",
            session = %broca_core::session_addr(session),
            stamped_epoch = stamped.scope_epoch, admitted_epoch = admitted.scope_epoch,
            "send admitted under another epoch of its stamped scope");
    }
}

enum ActorSetupStore<B> {
    Fixed(SetupParts<B>),
    Configured {
        backend: B,
        deployment: Arc<DeploymentKey>,
        cipher: Cipher,
    },
}

impl<B: SessionBackend> PartStore for ActorSetupStore<B> {
    async fn store(&self, part: &PartRef, bytes: &[u8]) -> Result<(), SessionError> {
        match self {
            Self::Fixed(store) => store.store(part, bytes).await,
            Self::Configured {
                backend,
                deployment,
                cipher,
            } => {
                // An old session may be opened before the configured key loads. Only its writes
                // of new parts need that key, and they can use it as soon as it arrives.
                let key = deployment.setup_key_for(*cipher).ok_or(SessionError::Head(
                    broca_session_store::head::HeadError::NotLoaded,
                ))?;
                let (stored, _) = broca_session_store::setup::SetupStore::new(backend, &key)
                    .put(part.kind, bytes)
                    .await
                    .map_err(broca_session_loop::durable::setup_error)?;
                if stored.digest != part.digest {
                    return Err(SessionError::Backend(
                        broca_session_store::backend::BackendError::Corrupt(
                            "a setup part's bytes don't match the digest it was put under",
                        ),
                    ));
                }
                Ok(())
            }
        }
    }
}

/// A session actor over the session store.
pub struct StoreActor<B: SessionBackend> {
    held_release_pending: Option<broca_core::tool_plane::SteerYield>,
    key: BindIdentity,
    session: Session<B>,
    deletion_generation: u64,
    cache_evidence: Option<broca_core::provider::CacheEvidenceSource>,
    restart_shapes: Option<Arc<restart_shapes::RestartShapes>>,
    executor: Arc<dyn RunExecutor>,
    /// The setup parts store. The actor stores a queued send's tool list in it while the active
    /// run holds its own handle.
    parts: SharedParts,
    /// Where setup parts are stored durably before any record names them: the deployment's
    /// setup store. `None` keeps them in memory only, as tests do.
    storage: Option<ActorSetupStore<B>>,
    recovery_index: Option<std::path::PathBuf>,
    /// A successful file-and-directory barrier covers later runs until ownership is given up.
    recovery_registered: bool,
    run: Option<ActiveRun>,
    /// Non-durable one-shot hints, retained for queued sends and same-process pause resumes.
    /// Reopening the session loses them.
    one_shot_runs: std::collections::HashSet<RunId>,
    one_shot_submissions: std::collections::HashSet<broca_protocol::SubmissionId>,
    /// Sends that arrived while a sign-in probe was deciding, handled once it has: a keyed send,
    /// which may retry the paused send itself, and an interrupt, which ends the paused run or
    /// the resumed one depending on that decision. Every other command is served meanwhile.
    awaiting_probe: Vec<LineageCmd>,
    /// Set when the actor is to close as soon as nothing holds it open, instead of waiting out
    /// its idle timeout: after a one-shot run's durable end, and after the send that created the
    /// session was refused before its run started, so closing deletes the session it left
    /// untouched (see [`StoreActor::created_here`]).
    close_when_idle: bool,
    /// A late result raced the task's held pause; resume after its terminal is processed.
    held_resume_owed: bool,
    restart_admitting: bool,
    /// The live run wrote its resume before the boot sweep could ask for its outcome.
    restart_continued: bool,
    restart_waiters: Vec<oneshot::Sender<Result<RestartRecovery, String>>>,
    /// When a restart pause whose continuation was refused for the moment is tried again.
    restart_retry: restart::Retry,
    account_limit_timer: Option<account_limit_pause::TimedPause>,
    account_limit_retry: Option<account_limit_pause::WakeRetry>,
    spend_limit_timer: Option<spend_limit_pause::Timer>,
    queued_send_wait: Option<queued_send_wait::QueuedSendWait>,
    /// Set when ending a send that waited too long for the credential vault failed: when that is
    /// tried again at the earliest.
    vault_ends_not_before: u64,
    #[cfg(all(test, feature = "test-clock"))]
    spend_boundary_fault: std::sync::atomic::AtomicBool,
    #[cfg(all(test, feature = "test-clock"))]
    spend_release_config_fault: Arc<std::sync::atomic::AtomicBool>,
    spend_budget: Option<spend_limit_pause::TrackedBudget>,
    spend_release_scheduled: Option<RunId>,
    /// The session's retention deadline and the older retention seconds its sends are held to.
    /// A closing actor keeps the deadline with its head (see `keep_closing_head`).
    retention_timer: expiry::Timer,
    sign_in_check: Option<account_limit_pause::SignInCheck>,
    sign_in_in_flight: Option<account_limit_pause::TimedPause>,
    sign_in_open_owed: bool,
    sign_in_open_deadline: Option<tokio::time::Instant>,
    /// Set once the module stops the session: no queued send starts after it.
    stopping: bool,
    /// The seal of the run a graceful stop just stopped, for the run that seals it.
    stopped_seal: Option<broca_core::ShutdownSeal>,
    /// Where the session's spend facts are written. Without it, a run that ends stays owed
    /// until an actor that has it opens the session.
    billing: Option<crate::store_billing::StoreBilling>,
    step_exports: Option<crate::store_billing::step_export::StepExports>,
    /// Owed runs whose own records don't build their spend facts, found so while this actor
    /// has the session open. Each stays owed, but isn't read again at every run's end: the
    /// records never change, and reading them reads the whole history after the run.
    unbillable: std::collections::HashSet<String>,
    /// The session's compaction state, kept for the actor's whole life and handed to every
    /// run. A run restores it from the session's records the first time; after that it
    /// carries what holds only for this actor's life, such as whether the compaction
    /// provider was sent Setup yet.
    compaction_session: Arc<broca_core::compaction_v2::session::Session>,
    /// What a cut still checks about sealed history, shared with the next actor to open it.
    sealed_view_summaries: Arc<SealedSummaryCache>,
    /// `session.apply_view` commands waiting for the compaction state, which a run holds while
    /// it writes through this actor, or for `summary_build` (see `apply_view`).
    pending_views: Vec<apply_view::PendingView>,
    /// The read of sealed history the waiting views' check needs, off the actor.
    summary_build: Option<apply_view::SummaryBuild>,
    /// The last build failed, so the views that waited for it are checked with a read of the
    /// actor's own.
    summary_failed: bool,
    /// Holds each `summary_build` until notified, so a test can act while one is running.
    #[cfg(test)]
    summary_build_gate: Option<Arc<tokio::sync::Notify>>,
    /// The module's stop, once the actor serves in a module: work a send waits on, such as its
    /// input transforms, gives up when it fires.
    seal: CancellationToken,
    /// The session's subscriptions, once the actor can read its records apart from the writer
    /// (see [`StoreActor::with_readers`]); without it `session.subscribe` is refused by name.
    fanout: Option<crate::store_fanout::StoreFanout<B>>,
    /// Where finished runs' facts are kept, shared with the module's reads (see `with_settled`).
    settled: Option<Arc<crate::store_status::SettledRuns>>,
    /// Where a send's attachments are read from: the uploads its `content` names, committed
    /// beside the session. Without it, a send attaching any is refused.
    uploads: Option<broca_core::media_uploads::Uploads>,
    /// The media of the send whose run is starting, held until the run's start that places its
    /// messages is appended, which stores them first (see `HeldInputMedia`).
    held: broca_session_loop::HeldInputMedia,
    /// The session's image index, kept for the actor's life: every write's media events are
    /// applied to it before the write is answered, and each run renders its media from it (see
    /// `store_media`).
    media: crate::store_media::SessionIndex,
    /// Finds messages of the chat in the parts before this session (see `border`).
    earlier_messages: Option<Arc<dyn crate::chat_border::EarlierMessages>>,
    /// Handles on the session's storage that only read, which a run reads its media objects
    /// through while the actor writes. Without them a run that renders media refuses.
    readers: Option<Arc<dyn Fn() -> B + Send + Sync>>,
    /// The one-time build of the session's image index from its records, off the actor, which
    /// keeps answering commands meanwhile: what the records handed over, or why they can't be
    /// read.
    media_build: Option<JoinHandle<MediaHistory>>,
    /// The run waiting for the image index, which gets its media once the index is built.
    media_waiting: Option<oneshot::Sender<crate::store_media::RunMedia>>,
    /// Holds each build of the image index until notified, so a test can act while one is
    /// building.
    #[cfg(test)]
    media_build_gate: Option<Arc<tokio::sync::Notify>>,
    /// The module's registry, once the actor serves in one: what a warm reads the session's
    /// cache policy from. Without it no warm is supported.
    registry: Option<crate::registry::RegistryHandle>,
    /// The warm the executor is sending, if any.
    warm: Option<warm::PendingStoreWarm>,
    warm_slot: crate::keep_warm::WarmSlot,
    step_event_warm_stops: crate::step_events::WarmStops,
    step_event_warm_requests: crate::step_events::WarmRequests,
    step_message_ids: Option<broca_session_loop::entries::MessageIds>,
    step_attempt_requests: Option<broca_session_loop::writer::AttemptRequests>,
    request_shapes: broca_core::request_shape::RequestShapes,
    /// The newest plan the session accepted, which the running run's hook calls go by as well.
    accepted_plan: Arc<broca_core::hooks::AcceptedPlan>,
    /// Whether a run this actor admits declares `mid_run_apply`. A session gains the
    /// declaration only at a run start, so a run already going never gains it mid-run. Always
    /// on in production; a test turns it off to build a session from before the declaration.
    admit_mid_run_apply: bool,
    /// Whether each queued ordered send names `idle_start`, as `ordered::order_starts_runs`
    /// read it from its records.
    ordered_starts: std::sync::Mutex<std::collections::HashMap<String, bool>>,
    /// The seq the next record would have taken when this actor created the session, set only
    /// when it did. A session it created that still has it when the actor closes holds nothing
    /// anyone sent, and is deleted (see [`StoreActor::created_here`]).
    created: Option<u64>,
    /// Set when the session may hold deletions that have come due: when the actor opens it and
    /// after each seal. They run at the actor's next idle moment, or as it closes (see
    /// [`StoreActor::collect_unreferenced`]).
    collect_due: bool,
    admission: admission::Admission,
    /// The wall clock the session's deletions come due by, in milliseconds since the epoch: the
    /// clock its runs stamp their seals with.
    now_ms: Arc<dyn Fn() -> u64 + Send + Sync>,
    retention_clock: Option<broca_core::clock::Clock>,
    /// The authoritative folder and the opener's backup selection rule. Without placement
    /// information an unlabelled session cannot safely adopt a class.
    class_placement: Option<(broca_records::session_storage::StorageClass, Vec<String>)>,
    /// Where an import stages the session it writes before publishing it over this one (see
    /// `store_import_stage`). Without it an import is refused.
    import_staging: Option<Arc<dyn crate::store_import_stage::ImportStaging<B>>>,
    /// The most records an import appends in one batch: one log batch's limit, or fewer in tests
    /// that cut an import between its batches.
    import_batch: usize,
    /// A send reached this session over a route the daemon stamped with a head scope, so the
    /// session is a head and each run it starts is a head's turn (`RunRequest::head_turn`). The
    /// stamp isn't stored: until a head-stamped send arrives after the actor opens, a run that
    /// starts without one (a queued send drained after a restart) isn't marked.
    head_scoped: bool,
    /// A `session.release` this actor recorded, waiting to learn whether the actor deletes the
    /// session at once (`deleted`) or not (`pending`).
    release_waiter: Option<oneshot::Sender<crate::actor::ReleaseOutcome>>,
    /// The messages that came with the chat, read when the first send had to be compared with them
    /// (see `sent_before`).
    came_with_chat: Option<sent_before::CameWithChat>,
    /// The messages that were sent to the chat's last earlier session here, read by the first send
    /// that may repeat one of them.
    sent_to_earlier: Option<Arc<sent_before::SentToEarlier>>,
    /// Where a test stops an import as a crash would.
    #[cfg(test)]
    import_cut: Option<crate::store_import_stage::ImportCut>,
}

/// How an actor lives in the module's registry. Tests serve an actor without one.
pub struct Lifecycle {
    pub registry: crate::registry::RegistryHandle,
    /// The generation of the registry slot this actor serves.
    pub gen: u64,
    /// The session lease, held for the actor's whole life and released only after its session
    /// is closed, so no other process opens a writer beside it.
    pub lease: Box<dyn std::any::Any + Send>,
    /// How long the session waits idle before it closes.
    pub idle_ttl: std::time::Duration,
    /// The health gauge of whether the session is running a run, shared with its handle.
    pub run_in_flight: Arc<std::sync::atomic::AtomicU64>,
}

mod commands;
pub use commands::Commands;

/// Why the actor stopped serving commands.
enum Exit {
    Cut(oneshot::Sender<crate::actor::CutLockReply>),
    /// Every sender is gone.
    Closed,
    /// The session went idle at its idle deadline.
    Idle,
    Parked(Vec<crate::store_fanout::ParkedSubscription>),
    /// A write failed, so nobody knows how much of it is in the log and the session accepts no
    /// other. Opening the session again cuts the log back to what is known to be in it. The
    /// subscriptions that were up to date wait for that open.
    WriteFailed(Vec<crate::store_fanout::ParkedSubscription>),
    /// The module is stopping.
    Stop,
    Expired(u64),
}

/// The run the session is running.
struct ActiveRun {
    restart_from_seq: Option<u64>,
    /// The pause this task was started specifically to cancel, not a Stop it received later.
    cancelling_pause: Option<broca_protocol::PauseReason>,
    run_id: RunId,
    one_shot: bool,
    account_limit_resume: bool,
    preserve_auth_pause: bool,
    /// The actor's end of the run's writer.
    link: RunLink,
    /// Set once the run dropped its writer: it appends nothing more, and its end follows.
    writer_gone: bool,
    cancel: CancellationToken,
    /// The reply of the send that started the run, held until the run's start is durable, so
    /// the sender hears `active` only for a run that exists. A run drained from the queue has no
    /// sender waiting.
    admitting: Option<oneshot::Sender<SendOutcome>>,
    /// Whether the run's start is in the session yet. Until it is, commands wait.
    started: bool,
    history_reconcile: Option<u64>,
    /// The queued send the run started from, when it drained from the queue.
    submission: Option<broca_protocol::SubmissionId>,
    /// The latest time at which the run may start, when that send waited for the credential vault.
    start_by: Option<u64>,
    done: JoinHandle<StoreRunEnd>,
    /// The run's in-flight model step, which the run loop keeps current and `run.status`
    /// serves for the active run.
    step: broca_core::provider::LiveStepProgress,
    /// The media the run's tool calls captured, held until the record naming them is appended.
    tool_media: Arc<broca_session_loop::PendingMedia>,
    /// The actor's end of the run's keep-warm, for a run that keeps its cache warm.
    warming: Option<keep_warm::RunWarming>,
    /// Where the run leaves a weak handle on the compaction transcript it keeps, which the
    /// memory report sizes while the run holds it.
    window: broca_session_loop::shared::RunWindow,
    /// Counts the person's steers this run took (llm-runner `call_yield`): each one asks the
    /// run's waiting calls whose provider can hand them back to do so.
    steer_yields: tokio::sync::watch::Sender<broca_core::tool_plane::SteerYieldState>,
    /// The run's shutdown seal, which a graceful stop trips (`stop_for_shutdown`).
    seal: broca_core::ShutdownSeal,
}

/// A run to start: the send's request and what the run's start records about the send.
struct Start {
    conversation_key: Option<String>,
    run_id: RunId,
    one_shot: bool,
    request: SubmissionRequest,
    title: Option<String>,
    /// A keyed send's key and identity digest, which the run's start records so a retry can be
    /// answered from it.
    send_id: Option<String>,
    identity: Option<String>,
    /// Who sent the input, which the run's start records as the request's principal.
    sent_by: Option<broca_protocol::BindPrincipal>,
    /// The scope the run's start records, decided by `broca_core::decide_scope` against the
    /// session's owner summary: the scope a send freezes, adopts or repeats.
    scope: Option<broca_protocol::SessionScope>,
    /// The fetch plan's manifest the run starts under: the one the session's first run froze,
    /// or, for that first run, the one its send's plan fetched. Its start records it.
    manifest: Option<Arc<broca_records::record::PlanManifest>>,
    /// The session's label its start records: the one the session's first run froze, or, for
    /// that first run, the send's.
    session_class: Option<String>,
    /// What happened to the run's input before the run.
    prepared: Prepared,
    /// The send's display marks as its admission kept them (`admit_message_marks`), which the
    /// record that takes its input keeps: its run's start, its queued record or its steer.
    message_marks: Option<broca_protocol::MessageMarks>,
}

/// What happened to a run's input before the run, which the run's control hands the loop.
#[derive(Default)]
struct Prepared {
    retention: Option<u64>,
    /// The storage policy the send freezes, when it is the session's first carrying one: the
    /// record that takes the send writes it in its batch (`retention::admit_policy`).
    retention_policy: Option<serde_json::Value>,
    /// Whether the send named no tools of its own, before a plan filled them in. The run's
    /// start records it.
    tools_were_omitted: bool,
    /// Whether the send asked for no tools (`RunControl::send_disabled_tools`).
    send_disabled_tools: bool,
    /// When a fresh run's input was accepted: the time its `pre_user` transforms were told, and
    /// the one its message keeps. `None` takes the time the run starts.
    at_ms: Option<u64>,
    /// What the input transforms did to the run's input, which its start records.
    hooks: Option<Box<broca_records::record::Hooks>>,
    /// The error the run ends with before any model call, when a transform refused its input.
    pre_model_error: Option<broca_protocol::ProviderError>,
    /// The pending plan refresh the run applies by freezing its manifest, which its start's
    /// batch records.
    applies_refresh: Option<broca_protocol::session_change::AppliedChange>,
    /// What the run tells the model about a change still pending under `notes_until_rebuild`.
    plan_notes: Option<broca_protocol::session_change::NotesDelivery>,
    /// Whether the run starts at a prefix rebuild or applies a pending change.
    rebuild_point: bool,
    history_reconcile: Option<u64>,
}

/// What a run drained from the queue starts from.
struct Drained {
    submission: broca_protocol::SubmissionId,
    /// The queued record selected a fresh-turn level, possibly Standard by omission.
    frozen_tier: bool,
    /// When the queued send's message was accepted, which the message keeps.
    written_at_ms: Option<u64>,
    /// What the send's input transforms did when it was queued, as its record kept it.
    hooks: Option<Box<broca_records::record::Hooks>>,
    /// Where the queued record stored the send's media, which the run's input points at.
    media: broca_session_loop::HeldInputMedia,
}

/// How a keyed send is answered.
enum Keyed {
    /// The key names a send the session already took: this is the whole answer.
    Answered(SendOutcome),
    /// The key is new: the send starts a run that records it with this identity digest.
    Fresh(String),
    /// The key names the latest run, paused for sign-in, and the payload is the same: a retry
    /// resumes that run.
    Resume,
}

/// What woke the actor.
enum Event {
    Command(Option<LineageCmd>),
    Request(Option<broca_session_loop::shared::Request>),
    Done(Result<StoreRunEnd, tokio::task::JoinError>),
    MediaBuilt(Result<MediaHistory, tokio::task::JoinError>),
    SummaryBuilt(apply_view::SummaryBuilt),
    /// A warm's task ended.
    Warmed(
        Result<Result<broca_core::WarmSent, crate::executor::WarmError>, tokio::task::JoinError>,
    ),
    /// The active run's keep-warm sent a warm, whose record the actor appends.
    KeptWarm(Box<keep_warm::WarmRecord>),
    /// The session's idle deadline passed with no run active and no warm being sent.
    IdleDeadline,
    /// The session is idle and may hold deletions that have come due.
    Collect,
    AccountLimit(account_limit_pause::TimedPause),
    SpendLimit,
    /// The run of a queued send that waits is asked for again.
    QueuedSend,
    /// A queued send waited for the credential vault as long as it may.
    VaultDeadline,
    /// A restart pause refused for the moment is tried again.
    RestartRetry,
}

/// The next record of a warm the active run's keep-warm sent, or never when it keeps none.
async fn kept_warm(warming: &mut Option<keep_warm::RunWarming>) -> Box<keep_warm::WarmRecord> {
    match warming.as_mut() {
        Some(warming) => match warming.records.recv().await {
            Some(record) => Box::new(record),
            // The driver lives as long as the run's task; a run whose driver is gone sends no
            // more warms.
            None => std::future::pending().await,
        },
        None => std::future::pending().await,
    }
}

/// What a build of the session's image index read from its records: everything they handed over
/// through the build's seq, or why they couldn't be read.
type MediaHistory = Result<broca_session_store::fold::media::MediaFeed, String>;

/// The image index build's end, or never when none is building.
async fn media_built(
    build: &mut Option<JoinHandle<MediaHistory>>,
) -> Result<MediaHistory, tokio::task::JoinError> {
    match build {
        Some(build) => build.await,
        None => std::future::pending().await,
    }
}

macro_rules! send_phase {
    ($phases:expr, $phase:ident, $work:expr) => {{
        let started = std::time::Instant::now();
        let output = $work;
        $phases.details.note(
            $crate::store_actor::timing::SendPhase::$phase,
            started.elapsed(),
        );
        output
    }};
}

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    /// Serves `commands` until the session goes away: when the channel closes. Returns the
    /// session, for whoever closes it. A run still running when the channel closes is ended as a
    /// module stop ends it.
    pub async fn serve(self, commands: mpsc::UnboundedReceiver<LineageCmd>) -> Session<B> {
        self.serve_with_idle(commands, None).await
    }

    /// [`StoreActor::serve`], closing at the session's idle deadline `idle_ttl` after the last
    /// command, as an actor the registry opens does, unless something holds it open then.
    #[cfg(test)]
    pub(crate) async fn serve_idle(
        self,
        commands: mpsc::UnboundedReceiver<LineageCmd>,
        idle_ttl: std::time::Duration,
    ) -> Session<B> {
        self.serve_with_idle(commands, Some(idle_ttl)).await
    }

    async fn serve_with_idle(
        mut self,
        commands: impl Into<Commands>,
        idle_ttl: Option<std::time::Duration>,
    ) -> Session<B> {
        let mut commands = commands.into();
        let exit = self
            .serve_until_exit(&mut commands, None, idle_ttl, None, None)
            .await;
        self.finish_pending_warm().await;
        self.stop_for_shutdown().await;
        self.collect_on_exit(&exit).await;
        if !self.session.unsynced() && !self.session.poisoned() {
            self.retire_recovery();
        }
        self.session
    }

    pub fn new(
        key: BindIdentity,
        session: Session<B>,
        executor: Arc<dyn RunExecutor>,
        parts: Box<dyn Parts>,
    ) -> Self {
        let media = crate::store_media::SessionIndex::new::<B, B>(&session, None);
        let request_shapes = REQUEST_SHAPES.for_session(session.head().incarnation.0);
        Self {
            key,
            session,
            deletion_generation: 0,
            cache_evidence: None,
            restart_shapes: None,
            executor,
            parts: SharedParts::new(parts),
            storage: None,
            recovery_index: None,
            recovery_registered: false,
            run: None,
            one_shot_runs: Default::default(),
            one_shot_submissions: Default::default(),
            awaiting_probe: Vec::new(),
            close_when_idle: false,
            held_resume_owed: false,
            restart_admitting: false,
            restart_continued: false,
            restart_waiters: Vec::new(),
            restart_retry: restart::Retry::default(),
            account_limit_timer: None,
            account_limit_retry: None,
            spend_limit_timer: None,
            queued_send_wait: None,
            vault_ends_not_before: 0,
            #[cfg(all(test, feature = "test-clock"))]
            spend_boundary_fault: Default::default(),
            #[cfg(all(test, feature = "test-clock"))]
            spend_release_config_fault: Default::default(),
            spend_budget: None,
            spend_release_scheduled: None,
            retention_timer: Default::default(),
            sign_in_check: None,
            sign_in_in_flight: None,
            sign_in_open_owed: false,
            sign_in_open_deadline: None,
            stopping: false,
            stopped_seal: None,
            billing: None,
            step_exports: None,
            unbillable: Default::default(),
            compaction_session: Arc::default(),
            sealed_view_summaries: Arc::default(),
            pending_views: Vec::new(),
            summary_build: None,
            summary_failed: false,
            #[cfg(test)]
            summary_build_gate: None,
            held_release_pending: None,
            seal: CancellationToken::new(),
            fanout: None,
            settled: None,
            uploads: None,
            held: broca_session_loop::HeldInputMedia::default(),
            media,
            earlier_messages: None,
            readers: None,
            media_build: None,
            media_waiting: None,
            #[cfg(test)]
            media_build_gate: None,
            registry: None,
            warm: None,
            warm_slot: Default::default(),
            step_event_warm_stops: Default::default(),
            step_event_warm_requests: Default::default(),
            step_message_ids: None,
            step_attempt_requests: None,
            request_shapes,
            accepted_plan: Default::default(),
            admit_mid_run_apply: true,
            ordered_starts: Default::default(),
            created: None,
            collect_due: false,
            admission: Default::default(),
            now_ms: Arc::new(|| broca_core::clock::epoch_millis().unwrap_or(0)),
            retention_clock: None,
            class_placement: None,
            import_staging: None,
            import_batch: broca_session_store::session::MAX_BATCH_RECORDS,
            came_with_chat: None,
            sent_to_earlier: None,
            head_scoped: false,
            release_waiter: None,
            #[cfg(test)]
            import_cut: None,
        }
    }

    fn track_recovery(&mut self) -> Result<(), String> {
        if self.recovery_registered {
            return Ok(());
        }
        let Some(root) = &self.recovery_index else {
            return Ok(());
        };
        // LocalBackend's barriers run inline on the owning actor task; registration follows
        // the same ordering, once rather than adding a blocking-pool hop for each run.
        crate::store_open::recovery_index::insert(
            root,
            &broca_session_store::backend::SessionAddr(broca_core::session_addr(&self.key)),
        )
        .map_err(|error| format!("cannot register session recovery: {error}"))?;
        self.recovery_registered = true;
        Ok(())
    }

    /// Retires the session's recovery registration once its durable state owes a boot nothing,
    /// by the boot sweep's own rule (`recovery::needs_recovery`): a run paused for sign-in on an
    /// account routing didn't choose stays paused but is retired, since opening does nothing for
    /// it. A session whose latest run asked for warming stays registered, so a restart can find
    /// it and rebuild its warming timer while its cache lives; the boot sweep retires it after.
    fn retire_recovery(&mut self) {
        if self.run.is_some()
            || crate::store_open::recovery::needs_recovery(
                self.session.operations(),
                self.billing.is_some(),
                Some(&self.parts as &dyn broca_session_loop::parts::Parts),
            )
        {
            return;
        }
        if let Some(root) = &self.recovery_index {
            match crate::store_open::recovery_index::remove(
                root,
                &broca_session_store::backend::SessionAddr(broca_core::session_addr(&self.key)),
            ) {
                Ok(()) => self.recovery_registered = false,
                Err(error) => {
                    tracing::warn!(target: "lifecycle", %error, "could not retire session recovery candidate")
                }
            }
        }
    }

    /// The session's latest run's frozen config, with the run's later refreezes folded in, or
    /// `None` before any run and when that run was seeded from an import, which froze nothing a
    /// caller chose.
    fn latest_run_config(&self) -> Result<Option<broca_records::record::RunConfig>, String> {
        let Some(run) = self.session.operations().run.as_ref() else {
            return Ok(None);
        };
        let Some(start) = run
            .start
            .as_ref()
            .filter(|start| start.seeded != Some(true))
        else {
            return Ok(None);
        };
        warm::run_config(run, start, &self.parts)
            .map(Some)
            .map_err(|error| format!("the session's latest run start: {error:?}"))
    }

    /// Whether this actor created the session and nothing was appended to it since: no run
    /// start, no placed message and no ledger record, only the creating writer's own.
    fn created_and_untouched(&self) -> bool {
        self.run.is_none() && self.created == Some(self.session.next_seq())
    }

    /// The actor's session, the rest of the actor dropped.
    fn into_session(self) -> Session<B> {
        self.session
    }

    /// Attaches a subscriber from `from`, or after the session's last record when `live`.
    fn subscribe(
        &mut self,
        from: crate::fanout::FromCursor,
        live: bool,
        block_order: bool,
        sink: mpsc::Sender<crate::fanout::Delivery>,
    ) -> crate::actor::SubscribeOutcome {
        let Some(fanout) = self.fanout.as_mut() else {
            return crate::actor::SubscribeOutcome::Error(unserved("subscribe"));
        };
        let from = if live {
            crate::fanout::AttachFrom::Live
        } else {
            crate::fanout::AttachFrom::Cursor(from)
        };
        fanout.attach_ordered(&self.session, from, sink, block_order);
        crate::actor::SubscribeOutcome::Attached
    }

    /// The session's writer, storing setup parts not yet durable before each append.
    fn durable(
        &mut self,
    ) -> broca_session_loop::durable::Durable<'_, Session<B>, ActorSetupStore<B>> {
        broca_session_loop::durable::Durable {
            writer: &mut self.session,
            parts: &mut self.parts,
            store: self.storage.as_ref(),
            media: None,
        }
    }

    /// Appends `records`, ones the actor writes on its own, together and synced, after storing the
    /// bytes of each medium of `staged` their messages name, and tells the active run's copy of
    /// the folds. Returns the records as appended, which say where those bytes are.
    async fn append_own_batch_with_media(
        &mut self,
        records: &[Record],
        staged: &[crate::person_media::StagedMedia],
    ) -> Result<Vec<Record>, SessionError> {
        if records
            .iter()
            .any(|record| matches!(record, Record::QueuedSend(_)))
        {
            self.track_recovery().map_err(|error| {
                SessionError::Backend(broca_session_store::backend::BackendError::Io(
                    std::io::Error::other(error),
                ))
            })?;
        }
        let mut media = broca_session_loop::HeldInputMedia::default();
        for item in staged {
            media.hold(&item.reference, Arc::clone(&item.bytes));
        }
        let (seq, appended) = media.append(&mut self.durable(), records, true).await?;
        if let Some(running) = self.run.as_mut() {
            running.link.note_own(seq, &appended);
        }
        Ok(appended)
    }

    /// Serves the session as the module's actor for it, until it closes idle or the module
    /// stops, then gives its registry slot up. Idle subscribers can wait in the registry instead
    /// of keeping the actor open; a module stop still ends every subscription. The
    /// session is closed and the executor told before the lease goes, and only then does the
    /// slot read closed, so a reopen never finds another writer still on the session.
    pub async fn serve_in_registry(mut self, commands: impl Into<Commands>, life: Lifecycle) {
        let mut commands = commands.into();
        let seal = life.registry.seal_signal();
        self.registry = Some(life.registry.clone());
        let exit = self
            .serve_until_exit(
                &mut commands,
                Some(&seal),
                Some(life.idle_ttl),
                Some(&life.run_in_flight),
                Some((&life.registry, life.gen)),
            )
            .await;
        // A session retention expired is deleted, so its pending warm is aborted below instead.
        if !matches!(exit, Exit::Expired(_)) {
            self.finish_pending_warm().await;
        }
        let stop_reason = match &exit {
            Exit::Idle | Exit::Parked(_) | Exit::WriteFailed(_) => None,
            Exit::Expired(_) => Some("expired"),
            Exit::Cut(_) => Some(crate::registry::RELEASED_OR_MOVING),
            Exit::Closed => Some("released"),
            Exit::Stop => Some("shutdown"),
        };
        if let Some(reason) = stop_reason {
            life.registry.stop_idle_warm(&self.key, reason);
            self.close_session_releases();
        }
        let close = match &exit {
            Exit::Idle
            | Exit::Parked(_)
            | Exit::WriteFailed(_)
            | Exit::Expired(_)
            | Exit::Cut(_) => life.registry.begin_close(&self.key, life.gen),
            Exit::Closed | Exit::Stop => None,
        };
        // Sends still waiting for a sign-in probe's decision are answered so their callers
        // re-route through the registry, as commands that raced the close are.
        for command in std::mem::take(&mut self.awaiting_probe) {
            reopen(command);
        }
        if close.is_some() {
            // Commands that raced the close are answered so their callers re-route through the
            // registry, which reopens the session once this close is done.
            while let Some(command) = commands.try_recv() {
                reopen(command);
            }
        }
        self.stop_for_shutdown().await;
        if let Exit::Expired(deadline) = exit {
            if let Some(pending) = self.warm.take() {
                pending.task.abort();
                let _ = pending.task.await;
            }
            if let Some(fanout) = &mut self.fanout {
                fanout.expire(deadline).await;
            }
        }
        self.collect_on_exit(&exit).await;
        life.run_in_flight
            .store(0, std::sync::atomic::Ordering::SeqCst);
        let _ = tokio::time::timeout(
            crate::actor::ON_SESSION_CLOSE_TIMEOUT,
            self.executor.on_session_close(&self.key),
        )
        .await;
        let key = self.key.clone();
        // After a failed write the session in memory can hold records its log doesn't, such as
        // a run's end. Nothing durable may be decided from it: the next open reads the log.
        let write_failed = self.session.poisoned();
        let untouched = self.created_and_untouched() && !matches!(exit, Exit::Cut(_));
        // Paused cancellation and queue retraction can finish without a run task returning.
        // Retire their registration while the lease is still held, only from durable state.
        if !self.session.unsynced() && !write_failed {
            self.retire_recovery();
        }
        if matches!(exit, Exit::Idle | Exit::Parked(_)) && !untouched && !write_failed {
            self.keep_closing_head(&life.registry).await;
        }
        let release_waiter = self.release_waiter.take();
        let held_bytes = self.memory().session.holders.total;
        // Everything but the session is dropped here, before the lease, as the whole actor was.
        let session = self.into_session();
        if untouched {
            // Still under the lease, so no other writer opens the session while it goes.
            if let Err(error) = session.discard().await {
                tracing::warn!(
                    target: "broca.store_actor",
                    session = %key.session,
                    error = ?error,
                    "the session this actor created holds nothing, but could not be deleted",
                );
            }
        } else {
            drop(session);
        }
        crate::memory_relief::note_large_free(held_bytes);
        let deleted = matches!(exit, Exit::Expired(_))
            && close.is_some()
            && expiry::delete(&life.registry, &key).await;
        if let Some(reply) = release_waiter {
            use cortexkit_role_llm_runner::session_retention::ReleaseState;
            let state = if deleted {
                ReleaseState::deleted()
            } else {
                ReleaseState::pending()
            };
            let _ = reply.send(crate::actor::ReleaseOutcome::Released(state));
        }
        if matches!(exit, Exit::Idle | Exit::Parked(_)) {
            tracing::info!(
                session = %broca_core::session_addr(&key),
                reason = exit.close_reason(),
                "session closed idle"
            );
        }
        if matches!(exit, Exit::WriteFailed(_)) {
            tracing::warn!(
                session = %broca_core::session_addr(&key),
                "session closed after a failed write; the next request opens it again"
            );
        }
        life.registry.note_actor_close(exit.close_reason());
        let reopen_later = matches!(exit, Exit::WriteFailed(_)) && !untouched;
        match exit {
            Exit::Cut(reply) => {
                if let Some(close) = close {
                    let (release, _) = oneshot::channel();
                    let _ = reply.send(crate::actor::CutLockReply {
                        busy: None,
                        busy_run_id: None,
                        release,
                        retired: Some(crate::actor::RetiredForCut {
                            tenure: Some(crate::actor::CutTenure::store(life.lease)),
                            close,
                        }),
                    });
                    return;
                }
            }
            Exit::Parked(parked) | Exit::WriteFailed(parked) if close.is_some() && !untouched => {
                // Publish under the lease, so a sweep cannot delete this session before it
                // can find its subscribers, or a reopening actor start without them.
                life.registry.park_subscribers(&key, parked);
            }
            _ => {}
        }
        drop(life.lease);
        match close {
            Some(close) => close.commit(),
            None => life.registry.finalize_exit(&key, life.gen),
        }
        if reopen_later {
            life.registry.reopen_after_failed_write(&key);
        }
    }

    /// The command loop. With `seal`, the module's stop ends it; with `idle_ttl`, the session's
    /// idle deadline does, unless something holds the session open then (see
    /// [`StoreActor::idle_holds`]), and the deadline is set again; `gauge` reads whether a run
    /// is running. `slot`, the registry and the generation of the slot this actor serves, is
    /// told what holds the session open whenever that changes.
    async fn serve_until_exit(
        &mut self,
        commands: &mut Commands,
        seal: Option<&CancellationToken>,
        idle_ttl: Option<std::time::Duration>,
        gauge: Option<&Arc<std::sync::atomic::AtomicU64>>,
        slot: Option<(&crate::registry::RegistryHandle, u64)>,
    ) -> Exit {
        let never = CancellationToken::new();
        let seal = seal.unwrap_or(&never);
        self.seal = seal.clone();
        self.sign_in_open_deadline =
            Some(tokio::time::Instant::now() + std::time::Duration::from_secs(120));
        // The session feeds its media from before its first write here.
        self.media_open().await;
        self.recover().await;
        if !self.sign_in_open_owed {
            self.sign_in_open_deadline = None;
        }
        self.retire_recovery();
        if !self
            .registry
            .as_ref()
            .is_some_and(|registry| registry.has_idle_warm(&self.key))
        {
            self.arm_idle_warm().await;
        }
        // Deletions that came due while the session was closed run once the actor is idle, so
        // they never hold up a command or a run.
        self.collect_due = true;
        self.report_open_pause().await;
        let idle_after = |now: tokio::time::Instant| idle_ttl.map(|ttl| now + ttl);
        let mut idle_since = tokio::time::Instant::now();
        let mut idle_deadline = idle_after(idle_since);
        // What the registry was last told holds the session open; `None` until it took a note,
        // which it refuses until this actor's slot reads open.
        let mut noted: Option<Vec<&'static str>> = None;
        // Whether this actor answered a request that may write. A caller whose request raced a
        // close opens the session again, so one that closed on a failed write before answering
        // anyone would be opened and closed for that caller for as long as the disk stays full.
        let mut answered = false;
        let clock = self.retention_clock.clone().unwrap_or_default();
        let mut clock_changes = clock.subscribe();
        let mut saved_wake = held::SavedHeldWake::new(self.registry.as_ref());
        loop {
            if let Some(pending) = saved_wake.due(self) {
                Box::pin(self.resume_saved_held()).await;
                saved_wake.resumed(self, pending);
            }
            if answered && self.run.is_none() && self.session.poisoned() {
                return self.write_failed_exit().await;
            }
            self.probe_sign_in_on_open().await;
            // What the last event's writes handed over, before anything else reads the index.
            self.absorb_media();
            let expiry_deadline = self
                .retention_timer
                .deadline(
                    &self.session,
                    self.run.is_some(),
                    self.retention_clock.as_ref(),
                )
                .await;
            if expiry_deadline.is_some_and(|deadline| deadline <= clock.now_ms()) {
                return Exit::Expired(expiry_deadline.unwrap());
            }
            // A release that isn't due yet is pending: work or a harness move holds it.
            self.release_reply(false);
            if let Some(gauge) = gauge {
                gauge.store(
                    u64::from(self.run.is_some()),
                    std::sync::atomic::Ordering::SeqCst,
                );
            }
            if let Some((registry, gen)) = slot {
                let holds = self.idle_holds();
                if noted.as_ref() != Some(&holds)
                    && registry.note_idle_holds(&self.key, gen, holds.clone())
                {
                    noted = Some(holds);
                }
            }
            let spend_deadline = self.spend_deadline();
            let spend_due = spend_deadline.is_some_and(|deadline| deadline <= (self.now_ms)());
            let queued_send_deadline = self.queued_send_deadline();
            let vault_deadline = self.vault_wait_deadline();
            let restart_retry_at = self.restart_retry.at();
            let wait_for_saved_readiness = self.saved_held_ready();
            let built = media_built(&mut self.media_build);
            let summarized = apply_view::summary_built(&mut self.summary_build);
            let probe_wake = self
                .sign_in_open_deadline
                .filter(|_| self.sign_in_open_owed)
                .map(|deadline| {
                    deadline
                        .min(tokio::time::Instant::now() + std::time::Duration::from_millis(250))
                });
            let timed_pause = self.account_limit_timer.clone().filter(|_| {
                self.registry.as_ref().is_none_or(|registry| {
                    registry.restart_resume_ready()
                        && !registry.is_stopping()
                        && !registry.is_accepting_drain()
                })
            });
            let account_deadline = timed_pause.as_ref().map(|pause| {
                let retry = self.account_limit_retry.as_ref();
                pause
                    .resume_not_before_ms
                    .max(retry.map_or(0, |retry| retry.not_before_ms))
            });
            let spend_waiting_for_startup = self.spend_limit_timer.is_some()
                && self
                    .registry
                    .as_ref()
                    .is_some_and(|registry| !registry.restart_resume_ready());
            let collect_due = self.collect_due;
            // A warm the executor is sending ends whatever else the actor waits on.
            let has_warm = self.warm.is_some();
            let warm_task = self.warm.as_mut().map(|pending| &mut pending.task);
            let warmed = async move {
                match warm_task {
                    Some(task) => task.await,
                    None => std::future::pending().await,
                }
            };
            let event = match self.run.as_mut() {
                // Until the run's start is durable, commands wait while its admission is in
                // progress, including for a drained run: a cancel, a retraction or a second
                // send can only meet a run that exists.
                Some(active) => tokio::select! {
                    biased;
                    _ = seal.cancelled() => return Exit::Stop,
                    // A warm's record is taken before the run's next write, which the warm's
                    // tool wait came before.
                    record = kept_warm(&mut active.warming) => Event::KeptWarm(record),
                    request = active.link.next(), if !active.writer_gone => Event::Request(request),
                    end = &mut active.done => Event::Done(end),
                    _ = clock_changes.changed(), if vault_deadline.is_some() => continue,
                    _ = expiry::wait(vault_deadline, &clock) => Event::VaultDeadline,
                    result = warmed, if has_warm => Event::Warmed(result),
                    built = built => Event::MediaBuilt(built),
                    summarized = summarized => Event::SummaryBuilt(summarized),
                    command = commands.recv(), if active.started => Event::Command(command),
                },
                None => tokio::select! {
                    biased;
                    _ = seal.cancelled() => return Exit::Stop,
                    _ = saved_wake.wait(self.registry.as_ref()), if wait_for_saved_readiness => continue,
                    _ = async { if !spend_due { expiry::wait(spend_deadline, &clock).await; } } => Event::SpendLimit,
                    _ = clock_changes.changed() => continue,
                    _ = async {
                        match probe_wake {
                            Some(wake) => tokio::time::sleep_until(wake).await,
                            None => std::future::pending().await,
                        }
                    } => continue,
                    _ = expiry::wait(expiry_deadline, &clock) => continue,
                    result = warmed, if has_warm => Event::Warmed(result),
                    built = built => Event::MediaBuilt(built),
                    summarized = summarized => Event::SummaryBuilt(summarized),
                    command = commands.recv() => Event::Command(command),
                    _ = expiry::wait(account_deadline, &clock) => {
                        Event::AccountLimit(timed_pause.expect("an account-limit timer is armed"))
                    },
                    _ = expiry::wait(vault_deadline, &clock) => Event::VaultDeadline,
                    _ = expiry::wait(queued_send_deadline, &clock) => Event::QueuedSend,
                    _ = async {
                        match restart_retry_at {
                            Some(at) => tokio::time::sleep_until(at).await,
                            None => std::future::pending().await,
                        }
                    } => Event::RestartRetry,
                    _ = tokio::time::sleep(std::time::Duration::from_millis(250)), if spend_waiting_for_startup => continue,
                    // Only once no command is waiting: the session is idle.
                    () = std::future::ready(()), if collect_due => Event::Collect,
                    _ = async {
                        match idle_deadline {
                            Some(deadline) => tokio::time::sleep_until(deadline).await,
                            None => std::future::pending().await,
                        }
                    }, if !has_warm => Event::IdleDeadline,
                },
            };
            let worked = !matches!(event, Event::IdleDeadline | Event::Collect);
            let hold = event
                .hold_kind()
                .map(|kind| (kind, tokio::time::Instant::now()));
            let mut phases = send_preview::SendPhases::default();
            match event {
                Event::IdleDeadline => {
                    if let Some(exit) = self.at_idle_deadline(idle_since.elapsed()).await {
                        return exit;
                    }
                    idle_deadline = idle_after(tokio::time::Instant::now());
                }
                Event::Request(Some(request)) => {
                    self.serve_request_with_preview(request, Some(commands), &mut phases.preview)
                        .await;
                }
                Event::Request(None) => {
                    if let Some(active) = self.run.as_mut() {
                        active.writer_gone = true;
                    }
                }
                Event::Done(end) => {
                    let attempt = saved_wake.take_attempt();
                    self.finish_run(end).await;
                    saved_wake.run_ended(self, attempt);
                }
                Event::MediaBuilt(built) => self.media_built(built).await,
                Event::SummaryBuilt(built) => self.take_summary(built),
                Event::Warmed(result) => self.finish_warm(result).await,
                Event::KeptWarm(record) => self.record_kept_warm(*record).await,
                Event::Collect => self.collect_unreferenced().await,
                Event::AccountLimit(pause) => {
                    if let Err(error) = self.wake_account_limit(pause).await {
                        tracing::warn!(target: "broca.store_actor", %error, "account-limit wake could not be recovered");
                    }
                }
                Event::SpendLimit => self.wake_spend_limit().await,
                Event::QueuedSend => self.wake_queued_send().await,
                Event::VaultDeadline => self.vault_deadline_passed().await,
                Event::RestartRetry => self.retry_restart_resume().await,
                Event::Command(None) => return Exit::Closed,
                Event::Command(Some(command)) => {
                    idle_deadline = idle_after(tokio::time::Instant::now());
                    answered |= commands::may_write(&command);
                    if let LineageCmd::CutLock { reply, mode } = command {
                        self.settle_views(commands).await;
                        let mut busy = if let Some(work) = self.work_in_progress() {
                            Some(work)
                        } else if mode == crate::registry::CutLockMode::Leave {
                            crate::store_open::left::unfinished(self.session.operations())
                        } else if self.harness_frozen() {
                            // The freeze can have come after the move's own check.
                            Some(crate::move_files::store::HARNESS_FREEZE_BUSY)
                        } else {
                            crate::move_files::store::store_busy(&self.session)
                        };
                        if busy.is_none()
                            && matches!(
                                mode,
                                crate::registry::CutLockMode::Mutate
                                    | crate::registry::CutLockMode::Leave
                            )
                            && slot.is_some()
                        {
                            if self.session.sync().await.is_ok() {
                                self.report_hold(hold, commands);
                                return Exit::Cut(reply);
                            }
                            busy = Some("unknown");
                        }
                        // Planning read the store before taking this lock. The actor can
                        // have started a different run since that snapshot.
                        let busy_run_id =
                            self.run.as_ref().map(|run| run.run_id.clone()).or_else(|| {
                                crate::move_files::store::store_busy_run_id(&self.session, busy)
                            });
                        let (release, released) = oneshot::channel();
                        if reply
                            .send(crate::actor::CutLockReply {
                                busy: busy.map(str::to_owned),
                                busy_run_id,
                                release,
                                retired: None,
                            })
                            .is_ok()
                        {
                            let _ = released.await;
                        }
                        self.report_hold(hold, commands);
                        idle_since = tokio::time::Instant::now();
                        continue;
                    }
                    if self
                        .handle_with_preview(command, Some(commands), &mut phases)
                        .await
                    {
                        self.report_event_hold(hold, commands, &phases);
                        return Exit::Idle;
                    }
                }
            }
            self.report_event_hold(hold, commands, &phases);
            // Sends that waited for a sign-in probe's decision are handled once it has made it,
            // oldest first. They don't check `started`, as reading a new command does, because no
            // run can be starting here: the probe's decision is a record, so they are handled as
            // that record is written, while the probe's own task is still running and holds the
            // session, or, when the probe leaves the pause as it was, on the paused run.
            if !self.awaiting_probe.is_empty() && !self.sign_in_probing() {
                for command in std::mem::take(&mut self.awaiting_probe) {
                    let hold = Some((
                        crate::store_timing::command_kind(&command),
                        tokio::time::Instant::now(),
                    ));
                    let mut phases = send_preview::SendPhases::default();
                    let closes = self
                        .handle_with_preview(command, Some(commands), &mut phases)
                        .await;
                    self.report_event_hold(hold, commands, &phases);
                    if closes {
                        return Exit::Idle;
                    }
                }
            }
            self.release_held_after_steer().await;
            self.settle_queued_send_wait().await;
            self.retry_views(commands).await;
            if worked {
                idle_since = tokio::time::Instant::now();
            }
            if self.closes_now().await {
                return Exit::Idle;
            }
        }
    }

    /// Whether the actor closes now rather than at its idle timeout: only when
    /// [`StoreActor::close_when_idle`] was set and nothing holds the actor open (an active run,
    /// a live subscriber, a warm or a queued send that starts a run). Billing and cancel
    /// finalization are awaited before this check. The flag is consumed, so an actor a holder
    /// kept open waits for the ordinary idle close.
    async fn closes_now(&mut self) -> bool {
        std::mem::take(&mut self.close_when_idle)
            && self.idle_holds().is_empty()
            && matches!(
                self.queued_run_starts(None).await,
                Ok(ordered::QueueRunStarts::None)
            )
    }

    /// Serves the active run, and nothing else, until no run is active.
    async fn run_to_end(&mut self) {
        while self.run.is_some() {
            self.run_current_to_end().await;
        }
    }

    /// Serves the active run, and nothing else, until it ends and its end is recorded. A run the
    /// queue then starts is left for the command loop.
    async fn run_current_to_end(&mut self) {
        loop {
            self.absorb_media();
            let Some(active) = self.run.as_mut() else {
                return;
            };
            let event = tokio::select! {
                biased;
                record = kept_warm(&mut active.warming) => Event::KeptWarm(record),
                request = active.link.next(), if !active.writer_gone => Event::Request(request),
                end = &mut active.done => Event::Done(end),
                built = media_built(&mut self.media_build) => Event::MediaBuilt(built),
            };
            match event {
                Event::Request(Some(request)) => self.serve_request(request).await,
                Event::Request(None) => {
                    if let Some(active) = self.run.as_mut() {
                        active.writer_gone = true;
                    }
                }
                Event::Done(end) => return self.finish_run(end).await,
                Event::MediaBuilt(built) => self.media_built(built).await,
                Event::KeptWarm(record) => self.record_kept_warm(*record).await,
                Event::Command(_)
                | Event::SummaryBuilt(_)
                | Event::Warmed(_)
                | Event::IdleDeadline
                | Event::Collect
                | Event::AccountLimit(_)
                | Event::SpendLimit
                | Event::QueuedSend
                | Event::VaultDeadline
                | Event::RestartRetry => {
                    unreachable!("no command is read here, and no idle deadline is waited on")
                }
            }
        }
    }

    #[cfg(test)]
    async fn handle(&mut self, command: LineageCmd) -> bool {
        self.handle_with_preview(command, None, &mut send_preview::SendPhases::default())
            .await
    }

    /// Handles one command. Returns whether the actor should go away.
    async fn handle_with_preview(
        &mut self,
        command: LineageCmd,
        mailbox: Option<&mut Commands>,
        phases: &mut send_preview::SendPhases,
    ) -> bool {
        // A send can replay the previous provider request before starting a run. Keep the
        // dispatch body off the actor loop's stack while that check is running.
        Box::pin(self.dispatch_with_preview(command, mailbox, phases)).await
    }

    async fn dispatch_with_preview(
        &mut self,
        command: LineageCmd,
        mailbox: Option<&mut Commands>,
        phases: &mut send_preview::SendPhases,
    ) -> bool {
        if let LineageCmd::Send {
            delivery, order, ..
        } = &command
        {
            let delivery = if order.is_some() {
                "ordered"
            } else {
                delivery.as_str()
            };
            phases.details.requested_delivery = Some(delivery);
            phases.details.delivery = Some(delivery);
            phases.details.branch = Some("admission");
        }
        let waits_for_probe = matches!(
            &command,
            LineageCmd::Send { key, delivery, order, .. }
                if key.is_keyed()
                    || (order.is_none() && *delivery == broca_protocol::Delivery::Interrupt)
        );
        let harness_frozen = self.harness_frozen();
        if waits_for_probe && !harness_frozen && self.sign_in_probing() {
            phases.details.branch = Some("parked_probe");
            self.awaiting_probe.push(command);
            return false;
        }
        match command {
            LineageCmd::Import { request, reply } => {
                let (outcome, retire) = self.inline_import(*request).await;
                let _ = reply.send(outcome);
                retire
            }
            LineageCmd::Send {
                list_wait,
                session_class,
                retention,
                stop_sequences_named,
                conversation_key,
                title,
                run_id: assigned,
                request,
                kind,
                key,
                skip_materialization,
                delivery,
                plan,
                order,
                mut reply,
            } => {
                if harness_frozen {
                    let proposed = plan.as_ref().and_then(|plan| plan.manifest.as_deref());
                    let admitted = Box::pin(self.admit_frozen_send(
                        &request,
                        delivery,
                        order.as_deref(),
                        &key,
                        proposed,
                    ));
                    if let Err(outcome) = admitted.await {
                        let _ = reply.send(outcome);
                        return false;
                    }
                }
                if let Some(outcome) = self.sent_before(&request, delivery).await {
                    let _ = reply.send(outcome);
                    return false;
                }
                let run_id = match self.send_run_id(assigned.as_ref(), &key, phases).await {
                    Ok(run_id) => run_id,
                    Err(outcome) => {
                        let _ = reply.send(outcome);
                        return false;
                    }
                };
                if !self.admits_send_cache(request.cache.as_ref(), &run_id, key.send_id()) {
                    let _ = reply.send(SendOutcome::DeliveryRefused {
                        code: "invalid_params",
                        field: "cache",
                        message: cache_policy::CACHE_ON_EXISTING_SESSION.into(),
                    });
                    return false;
                }
                if self.session.operations().owner.awaiting_import_admission() {
                    // The import fixed ownership; the first owner send can admit the plan.
                    if let Err(outcome) = send_phase!(
                        phases,
                        Scope,
                        self.send_scope(&run_id, &request, delivery, false, false)
                            .await
                    ) {
                        let _ = reply.send(outcome);
                        return false;
                    }
                    if let Err(outcome) = send_phase!(
                        phases,
                        ImportReceipt,
                        self.check_move_start(&request, plan.as_deref()).await
                    ) {
                        let _ = reply.send(outcome);
                        return false;
                    }
                    if plan.is_none() {
                        let _ = reply.send(SendOutcome::DeliveryRefused {
                            code: "invalid_params",
                            field: "plan",
                            message: "an imported session's first owner send requires plan".into(),
                        });
                        return false;
                    }
                }
                let proposed = plan.as_ref().and_then(|plan| plan.manifest.as_deref());
                if request.urgent_yield || proposed.is_some() {
                    if let Err(outcome) =
                        self.check_notice_yield(&request, delivery, order.as_deref(), proposed)
                    {
                        let _ = reply.send(outcome);
                        return false;
                    }
                }
                // A send's display marks are admitted against the session's owner
                // summary and the principal and scope the send came with, before a plan
                // sender's send goes on under the session's principal. The record that takes
                // the send's input keeps them.
                let message_marks = if request.message_marks.is_empty() {
                    None
                } else {
                    let ownership = match self.ownership() {
                        Ok(ownership) => ownership,
                        Err(error) => {
                            let _ = reply.send(SendOutcome::Error(error));
                            return false;
                        }
                    };
                    match broca_core::scope_admission::admit_message_marks(
                        &request.message_marks,
                        &ownership,
                        request.principal.as_ref(),
                        &request.scope,
                        order.as_ref().map(|order| order.modes.as_slice()),
                    ) {
                        Ok(marks) => marks,
                        Err(field) => {
                            let _ = reply.send(SendOutcome::StructuredOutputInvalid {
                                field: field.into(),
                            });
                            return false;
                        }
                    }
                };
                let retention =
                    match send_phase!(phases, Retention, self.send_retention(retention).await) {
                        Ok(retention) => retention,
                        Err(outcome) => {
                            let _ = reply.send(outcome);
                            return false;
                        }
                    };
                // Checked against the principal the send came under, before a plan sender's send
                // goes on under the session's.
                let retention_policy = match self.admit_storage_policy(&request) {
                    Ok(policy) => policy,
                    Err(outcome) => {
                        let _ = reply.send(outcome);
                        return false;
                    }
                };
                // A send's label and its structured output are checked against the session
                // before the owner check, so a retry naming another label is refused rather
                // than answered.
                let session_class = match self.session_class(session_class.as_deref()) {
                    Ok(class) => class,
                    Err(outcome) => {
                        let _ = reply.send(outcome);
                        return false;
                    }
                };
                let joins_run = self.joining_run_id().is_some();
                if let Some(structured_output) = &request.structured_output {
                    let joins_active_run = delivery == broca_protocol::Delivery::Steer && joins_run;
                    let latest = match send_phase!(phases, FrozenSettings, self.latest_admission())
                    {
                        Ok(latest) => latest,
                        Err(error) => {
                            let _ = reply.send(SendOutcome::Error(error));
                            return false;
                        }
                    };
                    if let Err(field) = crate::actor::check_structured_output(
                        structured_output,
                        &request,
                        plan.as_deref(),
                        latest
                            .as_ref()
                            .map(|latest| (&*latest.render_config, latest.tools.as_slice())),
                        joins_active_run,
                    ) {
                        let _ = reply.send(SendOutcome::StructuredOutputInvalid { field });
                        return false;
                    }
                }
                // A send from a module other than the session's owner is admitted next: an
                // ordered list from a module the plan names, or a string `queue` or `steer`
                // from one, which stands for its list, or its granted `interrupt`. Its
                // template renders now, and the send then continues under the session's
                // frozen principal, as an internal send. The sender is recorded on its
                // `DeliveryOrdered` record alone.
                let mut request = request;
                let late_notice =
                    order.is_some() && ordered::internal_late_notice(&request.scope, &key);
                // The scope the send's route was stamped with, kept before a plan-named sender's
                // send continues as an internal send, to compare with the scope admission records.
                let stamped_scope = match &request.scope {
                    broca_protocol::SendScope::Stamped(bind) => Some(bind.scope.clone()),
                    _ => None,
                };
                let mut order = order.map(|order| *order);
                let mut ordered_by = None;
                if order.is_none() {
                    match self.string_sender(request.principal.as_ref(), &request.scope, delivery) {
                        Ok(crate::actor::StringSender::Owner) => {}
                        Ok(crate::actor::StringSender::AsOrder(as_order)) => {
                            order = Some(as_order);
                            phases.details.delivery = Some("ordered");
                        }
                        Ok(crate::actor::StringSender::Interrupt(owner)) => {
                            ordered_by = request.principal.replace(owner);
                            request.scope = broca_protocol::SendScope::Internal;
                        }
                        Err(outcome) => {
                            let _ = reply.send(outcome);
                            return false;
                        }
                    }
                }
                // An interrupt from the owner or a sender the plan grants one is made durable,
                // then cancels the running run; its message runs next.
                let interrupting =
                    order.is_none() && delivery == broca_protocol::Delivery::Interrupt;
                if let Some(order) = &order {
                    let admitted = match self.ordered_sender(&request, order, &key) {
                        Ok(owner) => match &order.template {
                            Some(template) => send_phase!(
                                phases,
                                OrderedTemplate,
                                self.ordered_template_input(
                                    &mut request,
                                    template,
                                    (assigned.as_ref(), &run_id),
                                    &key,
                                    phases
                                )
                                .await
                            )
                            .map(|()| owner),
                            None => Ok(owner),
                        },
                        Err(outcome) => Err(outcome),
                    };
                    match admitted {
                        Ok(Some(owner)) => {
                            ordered_by = request.principal.replace(owner);
                            request.scope = broca_protocol::SendScope::Internal;
                        }
                        Ok(None) => {}
                        Err(outcome) => {
                            let _ = reply.send(outcome);
                            return false;
                        }
                    }
                }
                // A plan-named module's keyed send takes the run id its `send_id` derives only
                // while no other sender's send holds it; another sender's send under the same
                // `send_id` is a different send.
                let run_id = match send_phase!(
                    phases,
                    SenderLookup,
                    self.sender_run_id(
                        assigned.as_ref(),
                        &run_id,
                        &key,
                        ordered_by.as_ref().or(request.principal.as_ref()),
                    )
                    .await
                ) {
                    Ok(run_id) => run_id,
                    Err(error) => {
                        warn_refusal(
                            &self.key,
                            Some(&run_id.0),
                            "resolve the sender's run id",
                            error,
                        );
                        let _ = reply.send(SendOutcome::Error(READ_SEND_FAILED.into()));
                        return false;
                    }
                };
                // A send that would freeze the session's scope must wait behind other queued
                // work that starts a run. Its own entry still routes it through the queue's
                // retry comparison, even when nothing else in the queue can start a run.
                let queued_run_starts = match send_phase!(
                    phases,
                    QueueState,
                    self.queued_run_starts(Some(&run_id)).await
                ) {
                    Ok(starts) => starts,
                    Err(error) => {
                        warn_refusal(
                            &self.key,
                            Some(&run_id.0),
                            "check queued sends before admission",
                            error,
                        );
                        let _ = reply.send(SendOutcome::Transient(
                            "broca could not check this session's queued messages. Try again."
                                .into(),
                        ));
                        return false;
                    }
                };
                // The owner and scope check comes first: a send the session's history refuses
                // is refused before any retry is answered.
                let planned_tools = plan
                    .as_ref()
                    .and_then(|plan| plan.manifest.as_ref())
                    .is_some_and(|manifest| !manifest.tools.is_empty());
                let scope = match send_phase!(
                    phases,
                    Scope,
                    self.send_scope(
                        &run_id,
                        &request,
                        delivery,
                        planned_tools,
                        matches!(queued_run_starts, ordered::QueueRunStarts::AnotherSend),
                    )
                    .await
                ) {
                    Ok(scope) => scope,
                    Err(outcome) => {
                        let _ = reply.send(outcome);
                        return false;
                    }
                };
                log_admitted_epoch(&self.key, stamped_scope.as_ref(), scope.as_ref());
                // The session's tools come next. The session's creating send froze them, so a
                // later send naming tools is refused before any retry, queue or steer path
                // could ignore them. A send retrying one the session recorded under the same
                // `send_id` is not refused here: its payload meets the retry's identity
                // comparison instead. An internal send keyed by run id carries the session's
                // own tools, so it is refused only when the session's fetch plan owns them.
                let frozen = match send_phase!(phases, FrozenSettings, self.frozen_manifest()) {
                    Ok(frozen) => frozen,
                    Err(error) => {
                        let _ = reply.send(SendOutcome::Transient(error));
                        return false;
                    }
                };
                if request.tools.is_some() {
                    let retry = match key.send_id() {
                        Some(send_id) => match send_phase!(
                            phases,
                            RecordedSend,
                            self.recorded_send(&run_id, send_id).await
                        ) {
                            Ok(recorded) => recorded,
                            Err(error) => {
                                let _ = reply.send(SendOutcome::Error(error));
                                return false;
                            }
                        },
                        None => false,
                    };
                    if crate::plan_episode::tools_are_frozen(
                        retry,
                        matches!(key, crate::actor::SendKey::RunId),
                        !self.session.operations().owner.needs_admission(),
                        frozen.is_some(),
                    ) {
                        let _ = reply.send(crate::plan_episode::tools_frozen_refusal());
                        return false;
                    }
                }
                // The session's fetch plan is next: a send's own plan meets the frozen one before
                // its key is looked at, so a retry under the same key with another plan is refused
                // by name. The first send freezes the plan its send fetched.
                let mut manifest = frozen.clone();
                let model_check = plan.as_ref().and_then(|plan| plan.model_check.clone());
                if let Some(plan) = plan {
                    if self.session.operations().owner.needs_admission() {
                        match plan.manifest {
                            Some(fetched) => manifest = Some(fetched),
                            // The serve layer saw a run when it checked the plan, so it fetched
                            // nothing, yet the session has none: the caller retries the send so
                            // the plan is checked against one history, as today.
                            None => {
                                let _ = reply.send(SendOutcome::Transient(
                                    "the session's history changed while its plan was checked; \
                                     retry the send"
                                        .into(),
                                ));
                                return false;
                            }
                        }
                    } else if let Err(refusal) = crate::plan_change::later_send_plan(
                        frozen.as_ref().map(|frozen| frozen.plan_identity.as_str()),
                        self.refreshed_identities(),
                        &plan.identity,
                    ) {
                        let _ = reply.send(SendOutcome::PlanRefused(refusal));
                        return false;
                    }
                }
                // A send joining or retrying the running run keeps the routing frozen at its
                // admission. A send that queues its own run can name different routing.
                let joins_running = delivery == broca_protocol::Delivery::Steer
                    || order.as_ref().is_some_and(ordered::joins_a_run);
                if let Some(start) = self
                    .running()
                    .and_then(|run| run.start.as_ref())
                    .filter(|start| joins_running || start.run_id == run_id.0)
                {
                    if request.account_route.as_ref().is_some_and(|requested| {
                        frozen_account_route(start).as_ref() != Some(requested)
                    }) {
                        let _ = reply.send(SendOutcome::AccountRouteFixed);
                        return false;
                    }
                    if request.route_decision_id.as_ref().is_some_and(|requested| {
                        start.route_decision_id.as_ref() != Some(requested)
                    }) {
                        let _ = reply.send(SendOutcome::RouteDecisionFixed);
                        return false;
                    }
                }
                let mut identity = None;
                if key.is_keyed() {
                    // Serve resolved plan.model on the imported head's admitting send, but a
                    // retry arrives with an inherited-model placeholder. Hash that retry with
                    // the admitting run's model, not the seed's model or a later selection.
                    if self.session.operations().imported_ids.is_some()
                        && request
                            .inherit_frozen
                            .contains(&broca_protocol::request::InheritedParam::Model)
                    {
                        if let Some(start) = self
                            .session
                            .operations()
                            .owner
                            .first_start
                            .as_ref()
                            .filter(|start| start.seeded != Some(true) && start.run_id == run_id.0)
                        {
                            match broca_session_loop::run::admission_of_start(start, &self.parts) {
                                Ok(admitted) => {
                                    request.model = admitted.model;
                                    request.variant = admitted.variant;
                                }
                                Err(error) => {
                                    warn_refusal(
                                        &self.key,
                                        Some(&run_id.0),
                                        "read the imported head's admitting run",
                                        error,
                                    );
                                    let _ = reply.send(SendOutcome::Transient("broca could not read this session's model settings. Try again.".into()));
                                    return false;
                                }
                            }
                        }
                    }
                    // A keyed send arriving while a sign-in probe decided waited for that
                    // decision (`awaiting_probe`), so a retry of the paused send finds the run
                    // either still paused, and resumes it below, or running again.
                    match send_phase!(
                        phases,
                        Keyed,
                        self.keyed(retries::KeyedSend {
                            run_id: &run_id,
                            key: &key,
                            request: &request,
                            delivery,
                            conversation_key: conversation_key.as_deref(),
                            order: order.as_ref(),
                            // An owner's steer does not answer a plan-named sender's key.
                            legacy_steers: ordered_by.is_none(),
                        })
                        .await
                    ) {
                        Ok(Keyed::Answered(outcome)) => {
                            phases.details.branch = Some("keyed_reply");
                            let _ = reply.send(outcome);
                            return false;
                        }
                        Ok(Keyed::Fresh(digest)) => identity = Some(digest),
                        Ok(Keyed::Resume) => {
                            phases.details.branch = Some("resume_auth");
                            // `keyed` found this `auth` to be the one the run was started with, and
                            // the run recorded the sign-in that came of it. A resume goes on with
                            // that one: the executor refuses `auth` on it, which ends the run.
                            request.auth = None;
                            let start = Start {
                                conversation_key,
                                run_id: run_id.clone(),
                                one_shot: skip_materialization,
                                sent_by: request.principal.clone(),
                                request: *request,
                                title,
                                send_id: key.send_id().map(str::to_owned),
                                identity: None,
                                scope,
                                manifest: None,
                                session_class: None,
                                prepared: Prepared::default(),
                                // The resumed run's start is already durable, with its marks.
                                message_marks: None,
                            };
                            let mode =
                                send_phase!(phases, SignIn, self.sign_in_recheck_mode().await);
                            if self.is_accepting_drain() {
                                let _ = reply.send(SendOutcome::Paused {
                                    delivered: Some(turn_receipt(&run_id)),
                                    run_id,
                                    reason: broca_protocol::PauseReason::AuthRequired,
                                });
                            } else {
                                self.start_run_with_preview(
                                    start,
                                    None,
                                    Some(reply),
                                    mode,
                                    mailbox,
                                    phases,
                                )
                                .await;
                            }
                            return false;
                        }
                        Err(error) => {
                            warn_refusal(
                                &self.key,
                                Some(&run_id.0),
                                "read an earlier send to answer a keyed retry",
                                error,
                            );
                            let _ = reply.send(SendOutcome::Error(READ_SEND_FAILED.into()));
                            return false;
                        }
                    }
                }
                // A session compacted under the first compaction protocol moved read-only: its
                // reads are served, and the new run loop can't continue it, so a new send is
                // refused by name before anything is written.
                if self.session.conversation().first_protocol_compaction
                    || self.session.operations().first_protocol_compaction
                {
                    let _ = reply.send(SendOutcome::NotServedOnNewStorage {
                        feature: FIRST_PROTOCOL_COMPACTION,
                    });
                    return false;
                }
                if let Some(what) = unserved_request(
                    kind,
                    retention.is_some(),
                    self.session.operations().owner.episodes > 0,
                ) {
                    let _ = reply.send(SendOutcome::Error(unserved(what)));
                    return false;
                }
                let mut request = *request;
                if let Err(outcome) = service_tier::requested_level(&request) {
                    let _ = reply.send(outcome);
                    return false;
                }
                if matches!(
                    &request.scope,
                    broca_protocol::SendScope::Stamped(bind)
                        if bind.kind == broca_protocol::ScopeKind::Head
                ) {
                    self.head_scoped = true;
                }
                // A send that declares tools on a scoped session is refused unless a plan gave the
                // session its tools: on a scoped route, a tool provider refuses a call that
                // doesn't name the plan's settings for that tool, and only a plan supplies them.
                if manifest.is_none()
                    && request
                        .tools
                        .as_ref()
                        .is_some_and(|tools| !tools.is_empty())
                    && (scope.is_some()
                        || matches!(request.scope, broca_protocol::SendScope::Stamped(_)))
                {
                    let _ = reply.send(SendOutcome::PlanRefused(
                        broca_fetch_plan::Refusal::ScopedToolsRequirePlan,
                    ));
                    return false;
                }
                let steering = order.is_none() && delivery == broca_protocol::Delivery::Steer;
                // A steer, an interrupt, or a delivery list that can join a run takes every
                // runner parameter it left to the session from the session's latest run
                // (llm-runner: a steer or interrupt "takes every parameter the runner freezes
                // for the session, when the send omits it, from the frozen value"). Only such
                // sends name parameters in `inherit_frozen`. The fill comes after the retry
                // lookup above, which matches the send as it arrived.
                if !request.inherit_frozen.is_empty() {
                    service_tier::own_level_wins(&mut request);
                    match send_phase!(phases, FrozenSettings, self.latest_run_config()) {
                        Ok(Some(config)) => {
                            crate::actor::inherit_frozen_parameters(&mut request, &config)
                        }
                        Ok(None) => {}
                        Err(error) => {
                            let _ = reply.send(SendOutcome::Error(error));
                            return false;
                        }
                    }
                }
                // The model a send leaves to the session: the plan's next-run selection
                // (`plan.model`, the latest refresh's, else the first run plan's), else the latest
                // run's. A plain send needs a selection; a steer, an interrupt or a joining list
                // falls back to the latest run. A steer into an unfinished run keeps its frozen
                // model, as does an ordered send joining one paused here; every ordered send while
                // a run is running keeps that run's model.
                let joins = order.as_ref().is_some_and(ordered::joins_a_run);
                if !(steering && joins_run)
                    && request
                        .inherit_frozen
                        .contains(&broca_protocol::request::InheritedParam::Model)
                {
                    // A session's first send runs on the plan it fetched; a later one on the
                    // session's choice.
                    let selection = if self.session.operations().owner.needs_admission() {
                        Ok(manifest
                            .as_deref()
                            .and_then(broca_core::head::manifest_selection))
                    } else {
                        broca_session_loop::plan::selection(self.session.operations(), &self.parts)
                    };
                    let selection = match selection {
                        Ok(selection) => selection,
                        Err(error) => {
                            let _ = reply.send(SendOutcome::Transient(error));
                            return false;
                        }
                    };
                    if selection.is_none() && !joins && !steering && !interrupting {
                        let _ = reply.send(SendOutcome::DeliveryRefused {
                            code: "invalid_params",
                            field: "model",
                            message: "model is required unless plan.model selected the \
                                      session's next-run model"
                                .into(),
                        });
                        return false;
                    }
                    match selection.filter(|_| {
                        order.is_none() || (self.run.is_none() && !(joins && joins_run))
                    }) {
                        Some(selection) => {
                            request
                                .inherit_frozen
                                .remove(&broca_protocol::request::InheritedParam::Model);
                            request.model = broca_protocol::ModelHandle::new(
                                &selection.provider,
                                &selection.model,
                            );
                            request.variant = selection.variant.clone();
                        }
                        // The model stays left to the session, as recorded by
                        // `record_frozen_model`.
                        None => {
                            match send_phase!(phases, FrozenSettings, self.latest_admission()) {
                                Ok(Some(latest)) => {
                                    request.model = latest.model;
                                    request.variant = latest.variant;
                                }
                                Ok(None) => {
                                    let _ = reply.send(SendOutcome::Error(
                                        "a send left its model to the session, which has no \
                                     episode to take it from"
                                            .into(),
                                    ));
                                    return false;
                                }
                                Err(error) => {
                                    let _ = reply.send(SendOutcome::Error(error));
                                    return false;
                                }
                            }
                        }
                    }
                }
                // A send that leaves its model to the session checks its plan's model-bearing
                // items against the resolved model. A steer that still leaves its model to the
                // session runs on the run it joins, so its plan is checked against the latest
                // run's frozen model and variant. Before any run there is no model to inherit,
                // so the check is skipped and admission refuses the send for its missing model.
                if let Some(plan) = &model_check {
                    let checked = if request
                        .inherit_frozen
                        .contains(&broca_protocol::request::InheritedParam::Model)
                    {
                        match send_phase!(phases, FrozenSettings, self.latest_admission()) {
                            Ok(latest) => latest.map(|latest| (latest.model, latest.variant)),
                            Err(error) => {
                                let _ = reply.send(SendOutcome::Transient(error));
                                return false;
                            }
                        }
                    } else {
                        Some((request.model.clone(), request.variant.clone()))
                    };
                    if let Some((model, variant)) = checked {
                        if let Err(refusal) = broca_fetch_plan::admit::check_plan_model(
                            plan,
                            model.provider_module_id.as_str(),
                            &model.model_id,
                            variant.as_deref(),
                        ) {
                            let _ = reply.send(SendOutcome::PlanRefused(refusal));
                            return false;
                        }
                    }
                }
                // A run paused for sign-in or an account limit still owns the session: another
                // send is neither queued behind it nor driven against it. A steer can join a run
                // paused for restart or waiting on a provider hold. An ordered send waits behind a pause,
                // unless its list could start one. An interrupt can't end a run waiting on calls
                // a provider holds; it ends any other paused run (`interrupt_paused`). A run
                // whose sign-in probe is still deciding is paused all the same.
                if self.run.is_none() || self.sign_in_probing() {
                    if let Some((paused, reason)) = self.paused() {
                        let starts_runs = order
                            .as_ref()
                            .is_none_or(broca_protocol::DeliveryOrder::starts_runs);
                        let refusal = match reason {
                            broca_protocol::PauseReason::ToolHeld if interrupting => {
                                Some(SendOutcome::RunPaused {
                                    run_id: paused,
                                    reason,
                                })
                            }
                            _ if interrupting => None,
                            broca_protocol::PauseReason::Restart
                            | broca_protocol::PauseReason::ToolHeld
                                if steering =>
                            {
                                None
                            }
                            broca_protocol::PauseReason::AuthRequired
                            | broca_protocol::PauseReason::AccountLimit
                                if starts_runs =>
                            {
                                Some(SendOutcome::RunPaused {
                                    run_id: paused,
                                    reason,
                                })
                            }
                            _ if steering => Some(SendOutcome::RunPaused {
                                run_id: paused,
                                reason,
                            }),
                            _ => None,
                        };
                        if let Some(refusal) = refusal {
                            phases.details.branch = Some("paused_refusal");
                            let _ = reply.send(refusal);
                            return false;
                        }
                    }
                }
                if let Err(outcome) =
                    self.check_send_list(&run_id, steering, order.as_ref(), &list_wait)
                {
                    phases.details.branch = Some(match outcome {
                        SendOutcome::WaitsForList => "model_list_wait",
                        _ => "model_list_refusal",
                    });
                    let _ = reply.send(outcome);
                    return false;
                }
                let start = Start {
                    conversation_key,
                    run_id,
                    one_shot: skip_materialization,
                    // A plan sender's interrupt shows its sender, though it runs under the
                    // session's principal.
                    sent_by: ordered_by.clone().or_else(|| request.principal.clone()),
                    request,
                    title,
                    send_id: key.send_id().map(str::to_owned),
                    identity,
                    scope,
                    manifest,
                    session_class,
                    prepared: Prepared {
                        retention,
                        retention_policy,
                        ..Prepared::default()
                    },
                    message_marks,
                };
                if let Some(order) = order {
                    phases.details.branch = Some("ordered_queue");
                    let origin = ordered::OrderedOrigin {
                        ordered_by,
                        late_notice,
                    };
                    self.queue_ordered(start, order, origin, reply, mailbox, phases)
                        .await;
                } else if steering && (self.run.is_some() || self.waiting_on_hold()) {
                    phases.details.branch = Some(if self.run.is_some() {
                        "steer_active"
                    } else {
                        "steer_tool_held"
                    });
                    let outcome = self
                        .steer(start, stop_sequences_named, &mut reply, mailbox, phases)
                        .await;
                    let _ = reply.send(outcome);
                } else if interrupting && self.run.is_some() {
                    phases.details.branch = Some("interrupt_active");
                    // The order guarantees that the interrupt's message is durable and queued
                    // ahead of every plain send before the running run is told to stop. A crash
                    // in between leaves the run unfinished with the interrupt at the queue's
                    // head, which the next open seals and drains (`recover`). The run ends
                    // `Cancelled`, and its end drains the interrupt.
                    let outcome = self
                        .queue(start, delivery, &mut reply, mailbox, phases)
                        .await;
                    if matches!(outcome, SendOutcome::Pending { .. }) {
                        if let Some(active) = &self.run {
                            send_phase!(phases, InterruptSignal, active.cancel.cancel());
                        }
                    }
                    let _ = reply.send(outcome);
                } else if let Some((paused, _)) = self.paused().filter(|_| interrupting || steering)
                {
                    // Only what the pause check above lets through gets here: an interrupt behind
                    // any pause but calls a provider holds, and a steer behind a restart.
                    let outcome = if interrupting {
                        phases.details.branch = Some("interrupt_paused");
                        self.interrupt_paused(start, &mut reply, mailbox, phases)
                            .await
                    } else {
                        phases.details.branch = Some("steer_restart_paused");
                        self.steer_restart_paused(start, paused, &mut reply, mailbox, phases)
                            .await
                    };
                    let _ = reply.send(outcome);
                } else if self.run.is_some() || self.running().is_some() || self.holds_queue() {
                    // A run whose end is written still owns the session until its task returns
                    // and `finish_run` takes it: a run started now would replace it, and the
                    // finished run's remaining work (its warm records, the queue drain, the
                    // one-shot close) would never be handled. The send waits behind it.
                    phases.details.branch = Some(if self.run.is_some() {
                        "queue_busy"
                    } else if self.paused().is_some() {
                        "queue_paused"
                    } else {
                        "queue_service_drain"
                    });
                    let outcome = self
                        .queue(start, delivery, &mut reply, mailbox, phases)
                        .await;
                    let _ = reply.send(outcome);
                } else if !matches!(queued_run_starts, ordered::QueueRunStarts::None) {
                    // When sends that start runs wait in an idle session's queue, a send arriving
                    // meanwhile is queued behind them and answered `pending`. The queue drains
                    // at a run's end and when the session opens; work still waiting here drains
                    // now, oldest first.
                    phases.details.branch = Some("queue_then_drain");
                    let mut mailbox = mailbox;
                    let outcome = self
                        .queue(start, delivery, &mut reply, mailbox.as_deref_mut(), phases)
                        .await;
                    let queued = matches!(outcome, SendOutcome::Pending { .. });
                    let _ = reply.send(outcome);
                    if queued {
                        self.drain_for(None, mailbox, phases).await;
                    }
                } else {
                    phases.details.branch = Some("start");
                    self.start_or_defer_send(start, delivery, reply, mailbox, phases)
                        .await;
                }
                false
            }
            LineageCmd::MemoryReport { reply } => {
                let _ = reply.send(crate::memory_report::MemoryAnswer::Store(Box::new(
                    self.memory(),
                )));
                false
            }
            LineageCmd::Status { reply } => {
                let _ = reply.send(self.lineage_status());
                false
            }
            LineageCmd::ResumeHeld { reply } => {
                let result = self.resume_held().await;
                let _ = reply.send(result);
                false
            }
            LineageCmd::AcceptHeldResult { entry, reply } => {
                let _ = reply.send(Box::pin(self.accept_held_result(*entry)).await);
                false
            }
            LineageCmd::SettleLateResult {
                call_key,
                result,
                reply,
            } => {
                let _ = reply.send(Box::pin(self.settle_late_result(&call_key, result)).await);
                false
            }
            LineageCmd::HarnessMove {
                caller,
                request,
                reply,
            } => {
                Box::pin(self.harness_move(caller, *request, reply)).await;
                false
            }
            LineageCmd::Cancel { run_id, at, reply } => {
                let _ = reply.send(self.cancel(&run_id, at).await);
                false
            }
            LineageCmd::CancelFrom {
                run_id,
                at,
                principal,
                scope,
                reply,
            } => {
                let _ = reply.send(
                    self.cancel_from(&run_id, at, principal.as_ref(), &scope)
                        .await,
                );
                false
            }
            LineageCmd::Retract {
                submission_id,
                reply,
            } => {
                let _ = reply.send(self.retract(submission_id).await);
                false
            }
            LineageCmd::Promote { ask, reply } => {
                let _ = reply.send(Box::pin(self.promote(*ask)).await);
                false
            }
            LineageCmd::SessionAdopt {
                request,
                principal,
                scope,
                opening,
                output_refs,
                reply,
            } => {
                let result =
                    Box::pin(self.adopt_session(*request, principal, *scope, opening, output_refs))
                        .await;
                self.close_when_idle |= self.created_and_untouched();
                let _ = reply.send(result);
                false
            }
            LineageCmd::SessionRefresh {
                generation,
                policy,
                manifest,
                refetch,
                system_note,
                reply,
            } => {
                let _ = reply.send(
                    self.session_refresh(generation, policy, manifest, refetch, system_note)
                        .await,
                );
                false
            }
            LineageCmd::SessionRefreshPolicy {
                generation,
                policy,
                send_id,
                reply,
            } => {
                let _ = reply.send(
                    self.session_refresh_policy(generation, policy, send_id)
                        .await,
                );
                false
            }
            LineageCmd::SessionFlushPrefix { send_id, reply } => {
                let _ = reply.send(self.session_flush_prefix(send_id).await);
                false
            }
            // The loop answers a recorded release once it knows whether the session is deleted
            // now (`release_reply` and the close).
            LineageCmd::Release {
                principal,
                scope,
                expect,
                reply,
            } => {
                match Box::pin(self.release(principal, &scope, expect.as_ref())).await {
                    Ok(()) => self.release_waiter = Some(reply),
                    Err(outcome) => drop(reply.send(outcome)),
                }
                false
            }
            LineageCmd::Warm {
                lineage_id,
                reply,
                idle_auto,
            } => {
                if self.stopping {
                    let _ = reply.send(crate::actor::WarmOutcome::Reopen);
                } else {
                    self.warm(lineage_id, reply, idle_auto).await;
                }
                false
            }
            LineageCmd::Store {
                command: crate::store_import::StoreCommand::ApplyView(command),
                reply,
            } => {
                self.apply_view_or_wait(*command, reply).await;
                false
            }
            LineageCmd::Store { command, reply } => {
                let (outcome, exit) = self.store_command(command).await;
                let _ = reply.send(outcome);
                exit
            }
            LineageCmd::Subscribe {
                from,
                live,
                block_order,
                sink,
                reply,
            } if self.fanout.is_some() => {
                let _ = reply.send(self.subscribe(from, live, block_order, sink));
                false
            }
            LineageCmd::StoreRead { request, reply } => {
                let _ = reply.send(self.store_read(&request).await);
                false
            }
            LineageCmd::ResumeRestart { reply } => {
                let result = if self.restart_admitting {
                    Ok(RestartRecovery::NotResumed)
                } else {
                    Box::pin(self.resume_restart_pause()).await
                };
                if self.restart_admitting {
                    self.restart_waiters.push(reply);
                } else {
                    let _ = reply.send(result);
                }
                false
            }
            other => {
                refuse(other);
                false
            }
        }
    }

    /// Where a run starting now gets what it renders its media from (see `store_media`): the
    /// session's image index, sent at once when it applied everything the session handed over.
    /// When the open found no saved index to start from, it is built once from the session's
    /// records, off the actor: the run waits for it before its first model call, while the
    /// actor keeps answering commands.
    async fn run_media(&mut self) -> crate::store_media::StoreRunMediaWait {
        self.media_open().await;
        self.absorb_media();
        let (sender, wait) = oneshot::channel();
        // Only the starting run waits: an earlier run that waited has ended.
        self.media_waiting = Some(sender);
        if self.media_build.is_none() {
            self.build_media();
        }
        self.deliver_media();
        wait
    }

    /// Starts feeding the session's media to its index, once: from the saved index and what the
    /// open log's records after it handed over (see `SessionIndex::open`).
    async fn media_open(&mut self) {
        if self.media.opened() {
            return;
        }
        let timing = broca_session_store::metrics::Phase::MediaFold.start();
        let parts = self.parts.clone();
        self.media.open(&mut self.session, &parts).await;
        #[cfg(test)]
        if self.media_build_gate.is_some() {
            let last = self.session.next_seq().saturating_sub(1);
            self.media.build_from_records(last);
        }
        let addr = broca_core::session_addr(&self.key);
        timing.finish_with(move || Some(addr));
    }

    /// A new image index for the session as it stands, reading media objects over the actor's
    /// readers when it has them; not yet fed (see [`StoreActor::media_open`]).
    fn fresh_media_index(&self) -> crate::store_media::SessionIndex {
        match &self.readers {
            Some(readers) => crate::store_media::SessionIndex::new(&self.session, Some(readers())),
            None => crate::store_media::SessionIndex::new::<B, B>(&self.session, None),
        }
    }

    /// Starts the session's image index again, after the session was replaced by another
    /// history (an import published over it): what the old one held or was building is dropped.
    pub(super) async fn reopen_media(&mut self) {
        self.sealed_view_summaries.remove(self.session.address());
        self.media_build = None;
        self.media = self.fresh_media_index();
        self.request_shapes = REQUEST_SHAPES.for_session(self.session.head().incarnation.0);
        self.media_open().await;
    }

    /// Applies to the session's index what the session's writes handed over since it last did.
    fn absorb_media(&mut self) {
        let parts = self.parts.clone();
        self.media.absorb(&mut self.session, &parts);
    }

    /// Brings the session's image index up to every record written, for a seal that must save
    /// it: built here and now from all the records when it never was and no build is running,
    /// then given what the writes since handed over. A build that fails leaves the index failed,
    /// as a background build's failure does, and the seal saves none.
    pub(super) async fn media_current_now(&mut self) {
        self.media_open().await;
        if let Some(through) = self.media.start_build() {
            let history = self.session.media_history(through).await.map_err(|error| {
                format!("the session's media index couldn't be built from its records: {error:?}")
            });
            let last = self.session.next_seq().saturating_sub(1);
            let parts = self.parts.clone();
            self.media.built(history, last, &parts);
        }
        self.absorb_media();
    }

    /// Starts building the session's image index from its records, read over a handle of its
    /// own, on a blocking thread, when it waits for that build.
    fn build_media(&mut self) {
        let Some(through) = self.media.start_build() else {
            return;
        };
        let Some(readers) = &self.readers else {
            let last = self.session.next_seq().saturating_sub(1);
            let parts = self.parts.clone();
            self.media.built(
                Err(
                    "the session's records can't be read apart from its writer, so its media \
                     index can't be built"
                        .into(),
                ),
                last,
                &parts,
            );
            return;
        };
        let records = self.session.stored_records(readers());
        let key = self.key.clone();
        #[cfg(test)]
        let gate = self.media_build_gate.clone();
        self.media_build = Some(tokio::task::spawn_blocking(move || {
            let timing = broca_session_store::metrics::Phase::MediaFold.start();
            let addr = broca_core::session_addr(&key);
            let _timing = timing.with_session(move || Some(addr));
            #[cfg(test)]
            if let Some(gate) = gate {
                futures::executor::block_on(gate.notified());
            }
            futures::executor::block_on(records.media_history(through)).map_err(|error| {
                format!("the session's media index couldn't be built from its records: {error:?}")
            })
        }));
    }

    /// Takes in what a build of the image index read, then what the session handed over
    /// meanwhile, and sends the waiting run its media.
    async fn media_built(&mut self, built: Result<MediaHistory, tokio::task::JoinError>) {
        self.media_build = None;
        if built.as_ref().is_err_and(|error| error.is_cancelled()) {
            // Teardown is not a media failure. Keep the run waiting for its media rather
            // than delivering a permanent failure that could end it or refuse its send.
            self.stopping = true;
            return;
        }
        let history = built.unwrap_or_else(|error| {
            Err(format!("the session's media index build failed: {error}"))
        });
        let last = self.session.next_seq().saturating_sub(1);
        let parts = self.parts.clone();
        self.media.built(history, last, &parts);
        self.absorb_media();
        self.deliver_media();
    }

    /// Sends the waiting run its media, once the session's index applied everything the
    /// session handed over.
    fn deliver_media(&mut self) {
        if !self.media.ready() {
            return;
        }
        if let Some(waiting) = self.media_waiting.take() {
            let _ = waiting.send(self.media.for_run());
        }
    }

    /// Bills every run whose billing is owed, oldest first: its spend facts are inserted into
    /// the usage export, then a `Billed` record settles it, never before the insert commits.
    /// A run that can't be billed stays owed, and the next run's end or the next open tries
    /// again; billing never fails a run. A run whose own records can't build its facts is tried
    /// once per open of the session, not again at every later run's end.
    async fn bill_owed(&mut self) {
        let Some(billing) = self.billing.clone() else {
            return;
        };
        let owed = self.session.operations().billing_owed.clone();
        for run_id in owed {
            if self.unbillable.contains(&run_id) {
                continue;
            }
            let inserted = billing
                .insert(&self.session, &self.key, &self.parts, &run_id)
                .await;
            let settled = match inserted {
                Ok(()) => {
                    let record = Record::Billed(Billed {
                        run_id: run_id.clone(),
                    });
                    Writer::append(&mut self.durable(), std::slice::from_ref(&record), false)
                        .await
                        .map(drop)
                        .map_err(|error| {
                            format!("the run's billing could not be recorded: {error:?}")
                        })
                }
                Err(crate::store_billing::BillingFailure::Unbillable(error)) => {
                    tracing::warn!(
                        target: "broca.store_actor",
                        session = %self.key.session,
                        run_id = %run_id,
                        error = %error,
                        "the run's records don't build its spend facts; it stays owed and is tried again only when the session next opens",
                    );
                    self.unbillable.insert(run_id);
                    continue;
                }
                Err(crate::store_billing::BillingFailure::Failed(error)) => Err(error),
            };
            if let Err(error) = settled {
                tracing::warn!(
                    target: "broca.store_actor",
                    session = %self.key.session,
                    run_id = %run_id,
                    error = %error,
                    "the run's spend facts were not written; it stays owed and is billed again at the next run's end or open",
                );
            }
        }
    }

    /// The run recovery carries on or ends: the session's unfinished `run`, under the request
    /// its start froze. The resumed run renders from its start record, not from this request;
    /// the request names what the executor resolves the run's provider by.
    fn recovery_start(
        &self,
        run: &broca_session_store::fold::operations::Run,
    ) -> Result<Start, String> {
        let start = run
            .start
            .as_ref()
            .ok_or_else(|| format!("the run {} has no start in the session", run.run_id))?;
        let admission = broca_session_loop::run::admission_of_start(start, &self.parts)
            .map_err(|error| format!("{error:?}"))?;
        let request = serde_json::from_value(serde_json::json!({
            "model": admission.model,
            "input": [],
            "tools": admission.tools,
            "policy_allowed": admission.tools.iter().map(|tool| &tool.name).collect::<Vec<_>>(),
            "tool_choice": admission.tool_choice,
            "generation": admission.generation,
            "stop_when": admission.stop_when,
            "context_limit": admission.context_limit,
            "on_restart": admission.on_restart,
        }))
        .map_err(|error| format!("the run's frozen request: {error}"))?;
        Ok(Start {
            conversation_key: None,
            run_id: RunId(run.run_id.clone()),
            one_shot: false,
            request,
            title: None,
            send_id: None,
            identity: None,
            sent_by: None,
            scope: self.ownership()?.scope,
            // The run renders from its own start, which recorded any manifest and label.
            manifest: None,
            session_class: None,
            prepared: Prepared::default(),
            message_marks: None,
        })
    }

    /// The first class a run recorded, including a later adoption on an unlabelled session.
    fn frozen_session_class(&self) -> Option<String> {
        let owner = &self.session.operations().owner;
        owner
            .first_start
            .as_ref()
            .and_then(|start| start.session_class.clone())
            .or_else(|| owner.adopted_session_class.clone())
    }

    /// An unlabelled session may adopt a class only in its existing folder. Labelled sessions
    /// use the shared admission rule, without changing their class or placement.
    fn session_class(&self, requested: Option<&str>) -> Result<Option<String>, SendOutcome> {
        let class = self.frozen_session_class();
        let first = self.session.operations().owner.first_start.as_ref();
        let frozen = first.map(|_| class.as_deref());
        let Some(requested) = requested else {
            return Ok(frozen.flatten().map(str::to_owned));
        };
        match crate::session_class::admit(Some(requested), frozen) {
            Ok(crate::session_class::Admitted::Class(class)) => Ok(class),
            Ok(crate::session_class::Admitted::IgnoredOnUnlabelled(label)) => {
                if self
                    .class_placement
                    .as_ref()
                    .is_some_and(|(folder, backups)| {
                        broca_records::session_storage::placement(
                            first.is_some_and(|start| start.retention_secs.is_some()),
                            broca_records::session_storage::selected_for_backup(
                                Some(&label),
                                backups,
                            ),
                        ) == *folder
                    })
                {
                    return Ok(Some(label));
                }
                tracing::info!(
                    target: "broca.session_class",
                    session = %self.key.session,
                    label = %label,
                    "session_class ignored: its storage folder differs or is unknown"
                );
                Ok(None)
            }
            Err(message) => Err(SendOutcome::SessionClassInvalid(message)),
        }
    }

    /// The session's latest run as its start froze it, read back from the setup parts it
    /// names; `None` before the session's first run.
    fn latest_admission(&self) -> Result<Option<broca_session_loop::run::Admission>, String> {
        let Some(start) = self
            .session
            .operations()
            .run
            .as_ref()
            .and_then(|run| run.start.as_ref())
        else {
            return Ok(None);
        };
        broca_session_loop::run::admission_of_start(start, &self.parts)
            .map(Some)
            .map_err(|error| format!("the session's latest run start: {error:?}"))
    }

    /// The fetch plan's manifest the session's first run froze, read back from the setup parts
    /// its start names; `None` for a session admitted without a plan, or with no run yet. Shared
    /// with every other holder of the same manifest.
    fn frozen_manifest(&self) -> Result<Option<Arc<broca_records::record::PlanManifest>>, String> {
        broca_session_loop::plan::first_manifest(self.session.operations(), &self.parts)
    }

    /// What a later send's plan is checked against once the session takes a refresh, as defined
    /// by `crate::plan_change::later_send_plan`: the plan identities of the latest run's
    /// manifest and the latest accepted refresh. `None` before any refresh.
    fn refreshed_identities(&self) -> Option<(Option<&str>, Option<&str>)> {
        let plan = self
            .session
            .operations()
            .plan
            .as_ref()
            .filter(|plan| plan.accepted_generation > 0)?;
        Some((
            plan.current
                .as_ref()
                .and_then(|current| current.plan_identity()),
            plan.accepted
                .as_ref()
                .and_then(|accepted| accepted.plan_identity()),
        ))
    }

    /// The manifest a new run on `model` and `variant` freezes on a session that already ran,
    /// selected from session state by `crate::plan_change::run_manifest`: the latest run's
    /// manifest unless a pending refresh is due. A due refresh's manifest is used if its
    /// model-bearing items accept the run's model; otherwise the run is refused. When the
    /// pending refresh's manifest is used, the run start also records that it applied the
    /// refresh.
    async fn run_plan(
        &mut self,
        model: &broca_protocol::ModelHandle,
        variant: Option<&str>,
        scoped: bool,
        input: &[broca_protocol::Message],
        mailbox: Option<&mut Commands>,
        phases: &mut send_preview::SendPhases,
    ) -> Result<crate::plan_change::RunPlan, SendOutcome> {
        // A send awaits this inside command dispatch. Keep the plan and its history preview
        // out of the dispatcher's state machine, including on the ordered and queued paths.
        Box::pin(self.run_plan_inner(model, variant, scoped, input, mailbox, phases)).await
    }

    async fn run_plan_inner(
        &mut self,
        model: &broca_protocol::ModelHandle,
        variant: Option<&str>,
        scoped: bool,
        input: &[broca_protocol::Message],
        mut mailbox: Option<&mut Commands>,
        phases: &mut send_preview::SendPhases,
    ) -> Result<crate::plan_change::RunPlan, SendOutcome> {
        use broca_fetch_plan::session_change::{
            applies_at_run_start, model_key, Applying, EffectiveState, PendingState,
        };
        use broca_protocol::session_change::ON_NEXT_VIEW;
        let plan = self.session.operations().plan.clone().unwrap_or_default();
        let stored = |manifest| {
            broca_session_loop::run::stored_manifest(manifest, &self.parts).map_err(|error| {
                warn_refusal(
                    &self.key,
                    self.session
                        .operations()
                        .run
                        .as_ref()
                        .map(|run| run.run_id.as_str()),
                    "read the session's stored plan manifest",
                    error,
                );
                SendOutcome::Transient(READ_PLAN_RETRY.into())
            })
        };
        // The latest run's manifest; a session whose runs froze none has none.
        let current = match &plan.current {
            Some(current) => Some(stored(current)?),
            None => self.frozen_manifest().map_err(|error| {
                warn_refusal(
                    &self.key,
                    self.session
                        .operations()
                        .run
                        .as_ref()
                        .map(|run| run.run_id.as_str()),
                    "read the latest run's plan",
                    error,
                );
                SendOutcome::Transient(READ_PLAN_RETRY.into())
            })?,
        };
        let pending = plan
            .pending
            .as_ref()
            .map(|pending| {
                Ok::<_, SendOutcome>(PendingState {
                    generation: pending.generation,
                    policy: pending.policy.clone(),
                    manifest: stored(&pending.manifest)?,
                })
            })
            .transpose()?;
        // A latest run start that can't be read only loses this check: the run is then no
        // rebuild point for its effort.
        let latest = self.latest_admission().ok().flatten();
        let effort_rebuild = crate::plan_change::effort_change_rebuilds(
            latest
                .as_ref()
                .map(|latest| (&latest.model, latest.variant.as_deref())),
            model,
            variant,
            || {
                self.registry
                    .as_ref()
                    .is_some_and(|registry| registry.effort_change_keeps_cache(model))
            },
        );
        let adds_compaction = crate::plan_change::adds_compaction(
            self.session.operations().on_contract(),
            current.as_deref(),
            pending.as_ref(),
        );
        let last_cache = self.session.operations().last_cache_send.clone();
        let now_ms = (self.now_ms)();
        let rebuild = effort_rebuild
            || crate::plan_change::prefix_rebuilt(
                plan.rebuild_since_accept,
                adds_compaction,
                last_cache.as_ref(),
                now_ms,
            );
        // A change waiting under `notes_until_rebuild` (llm-runner `plan_notes`) follows rules of
        // its own (`crate::plan_notes`): a rebuild an earlier run already paid for is no reason
        // to apply it now, only a cache this run loses anyway is.
        let writes_additions = self
            .registry
            .as_ref()
            .is_some_and(|registry| registry.writes_tool_addition_notes());
        let tracks_removal_copies = plan
            .notes
            .iter()
            .any(|delivery| !delivery.moved_tools.is_empty());
        // The generic preview requests a spare copy on non-Claude routes. For a tool move
        // we also need the actual text anchors, to spot a hidden correction. Use the same
        // preview for both and preserve the conservative result for unrelated notes.
        let removal_route = latest
            .as_ref()
            .filter(|last| {
                tracks_removal_copies && last.render_config["family_id"] != "anthropic_messages"
            })
            .map(|last| (&last.model, last.render_config.as_ref()));
        let rendering_anchors = if (writes_additions || tracks_removal_copies)
            && plan
                .notes
                .iter()
                .any(|delivery| delivery.blocks == Some(true))
        {
            let read = || {
                Box::pin(broca_session_loop::run::next_note_anchors_for(
                    &self.session,
                    &self.parts,
                    &self.key,
                    removal_route,
                ))
            };
            match read().await {
                Ok(anchors) => Some(anchors),
                // Without the preview, an anchor at or after the window start counts as visible.
                // A failed read must not stop the send just to decide whether to repeat a note.
                Err(_) => match read().await {
                    Ok(anchors) => Some(anchors),
                    Err(error) => {
                        tracing::warn!(
                            session = %self.key.session,
                            error = ?error,
                            "plan-note preview could not read the session; deciding note delivery \
                             from the window start"
                        );
                        None
                    }
                },
            }
        } else {
            None
        };
        let mut history_reconcile = None;
        let mut notes_route = None;
        let next_view = pending
            .as_ref()
            .filter(|pending| pending.policy == ON_NEXT_VIEW);
        let view_point = match next_view {
            Some(pending) if self.session.operations().view_accepted.is_some() => {
                Box::pin(self.preview_next_view(pending.generation, mailbox.as_deref_mut(), phases))
                    .await
            }
            _ => false,
        };
        let riding = if let Some(pending) = pending.as_ref().filter(|pending| {
            matches!(
                pending.policy.as_str(),
                broca_core::plan_notes::NOTES_UNTIL_REBUILD | ON_NEXT_VIEW
            )
        }) {
            let last = self.last_send().await.unwrap_or_else(|_| {
                plan_prefix::report_failure(
                    self.session.head().incarnation.0,
                    &self.key,
                    "previous_attempt_unavailable",
                );
                None
            });
            let last_model = last.as_ref().map(|last| &last.model);
            let sent_effort_rebuild = crate::plan_change::effort_change_rebuilds(
                last.as_ref().and_then(plan_prefix::LastSend::effort),
                model,
                variant,
                || {
                    self.registry
                        .as_ref()
                        .is_some_and(|registry| registry.effort_change_keeps_cache(model))
                },
            );
            notes_route = Some((last_model.map(model_key), sent_effort_rebuild));
            let cache_lost = view_point
                || plan.flushed_since_accept
                || sent_effort_rebuild
                || last_model.is_some_and(|previous| model_key(previous) != model_key(model))
                || adds_compaction
                || Box::pin(self.reported_cache_lapsed(last_cache.as_ref(), model, now_ms)).await;
            let rewrites_history = match last.as_ref() {
                Some(last) if !cache_lost => {
                    Box::pin(self.compare_send_history(
                        last,
                        pending.generation,
                        input,
                        mailbox,
                        phases,
                    ))
                    .await
                }
                _ => false,
            };
            Some((cache_lost || rewrites_history, rewrites_history))
        } else {
            None
        };
        let notes = if let Some((pending, (cache_lost, rewrites_history))) =
            pending.as_ref().filter(|_| next_view.is_none()).zip(riding)
        {
            history_reconcile = rewrites_history.then_some(pending.generation);
            let mut noted_system = if cache_lost {
                None
            } else {
                crate::store_plan_change::noted_system(&self.session, &self.parts, &plan.notes)
                    .await
                    .map_err(SendOutcome::Transient)?
            };
            let resolved = latest
                .as_ref()
                .map(|previous| previous.render_config.as_ref());
            let turn_system = resolved
                .and_then(crate::plan_notes::text_form)
                .unwrap_or_else(|| {
                    self.registry
                        .as_ref()
                        .is_some_and(|registry| registry.turn_system_form(model))
                });
            let inherited_note = if plan.pending_note.is_none()
                && turn_system
                && !cache_lost
                && crate::plan_change::system_text_changed(
                    noted_system.as_deref().or(current.as_deref()),
                    &pending.manifest,
                ) {
                let inherited = crate::store_plan_change::inherited_system_note(
                    &self.session,
                    &self.parts,
                    pending,
                )
                .await
                .map_err(SendOutcome::Transient)?;
                if inherited.is_none() {
                    noted_system = None;
                }
                inherited
            } else {
                None
            };
            let spare = std::collections::BTreeSet::new();
            let window_start = Box::pin(self.first_sent(&plan.notes))
                .await
                .map_err(SendOutcome::Transient)?;
            let at_start = crate::plan_notes::at_start(&crate::plan_notes::Facts {
                current: current.as_deref(),
                noted_system: noted_system.as_deref(),
                pending: &pending.manifest,
                generation: pending.generation,
                system_note: plan.pending_note.as_deref().or(inherited_note.as_deref()),
                delivered: &plan.notes,
                window_start,
                cache_lost,
                turn_system,
                model_key: model_key(model),
                rendering_anchors: rendering_anchors.as_ref().map(|anchors| {
                    if removal_route.is_some() {
                        &spare
                    } else {
                        anchors
                    }
                }),
                removal_anchors: rendering_anchors.as_ref(),
                redelivery_enabled: writes_additions,
                tool_addition_form: resolved
                    .filter(|_| writes_additions)
                    .and_then(|frozen| crate::plan_notes::frozen_addition_form(model, frozen)),
                scoped,
            });
            Some((cache_lost, at_start))
        } else {
            None
        };
        let rebuild = if next_view.is_some() {
            riding.is_some_and(|(ready, _)| ready)
        } else {
            rebuild
        };
        let applying = match &notes {
            Some((_, crate::plan_notes::AtStart::Apply)) => pending.as_ref(),
            Some((_, crate::plan_notes::AtStart::Wait(_))) => None,
            None => crate::plan_change::pending_applying(
                pending.as_ref(),
                rebuild,
                plan.flushed_since_accept,
                plan.last_model.as_deref(),
                model,
            ),
        };
        // A pending change that doesn't apply yet may still lend this run its newer rich UI
        // stamp, when the stamp was declared for the system text the run keeps.
        let unchanged_without_notes = notes.is_some()
            && !crate::plan_notes::has_delivered_notes(&plan.notes)
            && applying
                .zip(current.as_deref())
                .is_some_and(|(pending, current)| {
                    crate::plan_notes::unchanged_surface(current, &pending.manifest)
                });
        let current = match applying {
            Some(_) => current,
            None => crate::plan_change::with_newer_stamp(current, pending.as_ref()),
        };
        let manifest =
            crate::plan_change::run_manifest(current.clone(), applying, false, model, variant)
                .map_err(SendOutcome::PlanRefused)?;
        let applies = applying.map(|pending| {
            let applied_by = match &notes {
                Some((true, crate::plan_notes::AtStart::Apply)) => "fold",
                Some((false, crate::plan_notes::AtStart::Apply)) => "append",
                _ => applies_at_run_start(
                    &pending.policy,
                    rebuild,
                    plan.flushed_since_accept,
                    plan.last_model.as_deref(),
                    &model_key(model),
                )
                .expect("the pending change applies at this run"),
            };
            let mut applied = EffectiveState::of(
                &pending.manifest,
                Applying {
                    generation: pending.generation,
                    applied_by,
                },
            )
            .applied_change();
            applied.removals = crate::plan_notes::removal_snapshot(
                current.as_deref(),
                &pending.manifest,
                &plan.notes,
                &[],
            );
            if pending.policy == ON_NEXT_VIEW {
                applied.reason = Some(crate::plan_change::NEXT_VIEW_REASON.into());
            }
            applied
        });
        let delivery = match notes {
            Some((_, crate::plan_notes::AtStart::Wait(delivery))) => delivery,
            _ => None,
        };
        let operations = self.session.operations();
        let (previous_model, effort_rebuild) = match &notes_route {
            Some((previous, effort)) => (previous.as_deref(), *effort),
            None => (plan.last_model.as_deref(), effort_rebuild),
        };
        // Applying a change of the plan's display word alone rewrites nothing the model is sent.
        let rewrites = applies.is_some()
            && !crate::plan_change::changes_only_display_metadata(applying, current.as_deref());
        let rebuild_point = (rewrites && (!unchanged_without_notes || adds_compaction))
            || effort_rebuild
            || crate::plan_change::run_rebuilds_prefix(
                previous_model,
                &model_key(model),
                plan.flushed_since_accept,
                crate::plan_change::view_waiting(operations) || self.applied_view_unsent(),
                operations.last_cache_send.as_ref(),
                (self.now_ms)(),
            );
        Ok((
            manifest,
            applies,
            rebuild_point,
            delivery,
            history_reconcile,
        ))
    }

    /// Freezes the session's fetch plan into a run about to start according to
    /// `crate::plan_episode`: a plan that confines its tools needs a scope, and the run takes
    /// the manifest's tools and, on the session's first run, its system text first. A later run
    /// takes the manifest selected by [`Self::run_plan`]. Returns the refusal sent to the
    /// sender when freezing fails. Whether the send named tools of its own is noted first, for
    /// the run's start to record.
    async fn freeze_plan(
        &mut self,
        start: &mut Start,
        mailbox: Option<&mut Commands>,
        phases: &mut send_preview::SendPhases,
    ) -> Result<(), SendOutcome> {
        // Whether the send named tools as it arrived, before its plan's tools fill them in.
        let tools_were_omitted = start.request.tools.is_none();
        start.prepared.tools_were_omitted = tools_were_omitted;
        start.prepared.send_disabled_tools =
            start.request.tools.as_ref().is_some_and(Vec::is_empty);
        let owner = &self.session.operations().owner;
        let needs_admission = owner.needs_admission();
        let first_run = needs_admission || owner.episodes == 0;
        if !needs_admission {
            let (manifest, applies, rebuild_point, plan_notes, history_reconcile) = self
                .run_plan(
                    &start.request.model,
                    start.request.variant.as_deref(),
                    start.scope.is_some(),
                    &start.request.input,
                    mailbox,
                    phases,
                )
                .await?;
            start.manifest = manifest;
            start.prepared.applies_refresh = applies;
            start.prepared.rebuild_point = rebuild_point;
            start.prepared.plan_notes = plan_notes;
            start.prepared.history_reconcile = history_reconcile;
        }
        crate::plan_episode::require_confining_scope(
            start.manifest.as_deref(),
            start.scope.as_ref(),
        )
        .map_err(SendOutcome::ScopeRefused)?;
        let Some(manifest) = start.manifest.clone() else {
            // Without a plan, a send that leaves its tools out runs on the latest run's. The
            // session's first run has none to take, so it runs with none.
            if tools_were_omitted {
                let latest = if first_run {
                    None
                } else {
                    self.latest_admission().map_err(SendOutcome::Transient)?
                };
                // The latest run's own `tools: []` carries over to a send that leaves its tools
                // out; a first run that runs with none because it named none doesn't.
                start.prepared.send_disabled_tools = latest
                    .as_ref()
                    .is_some_and(|latest| !latest.tools_were_omitted && latest.tools.is_empty());
                let inherited = latest
                    .map(|latest| Arc::unwrap_or_clone(latest.tools))
                    .unwrap_or_default();
                start.request.policy_allowed =
                    inherited.iter().map(|tool| tool.name.clone()).collect();
                start.request.tools = Some(inherited);
            }
            return Ok(());
        };
        crate::plan_episode::freeze_manifest(
            &manifest,
            &mut start.request,
            first_run,
            tools_were_omitted,
        )
        .map_err(|error| SendOutcome::ClassifiedError {
            class: error.admission_error_class(),
            reason: error.to_string(),
        })
    }

    /// `input`, a send delivered as `delivery` and accepted at `at_ms`, through the `pre_user`
    /// transforms (`crate::actor::pre_user`) of the newest plan the session accepted, called under
    /// the plan in force: `starting`, the plan of the run that the send starts, or else the
    /// session's. They run under `scope`,
    /// the scope a session's first send freezes, else under the one the session froze. They give
    /// up when the module stops or the sender waiting on `reply` stops waiting. A running run
    /// goes on writing while they run: a slow transform holds up only the send it transforms.
    ///
    /// What a module that the person allowed takes out of `sent` is gone from it afterwards.
    async fn transform_input(
        &mut self,
        sent: crate::actor::pre_user::SentWords<'_>,
        delivery: broca_protocol::Delivery,
        starting: Option<&broca_records::record::PlanManifest>,
        scope: Option<&broca_protocol::SessionScope>,
        at_ms: Option<u64>,
        (reply, mailbox, phases): (
            &mut oneshot::Sender<SendOutcome>,
            Option<&mut Commands>,
            &mut send_preview::SendPhases,
        ),
    ) -> Result<crate::actor::pre_user::PreparedInput, SendOutcome> {
        use crate::actor::pre_user;
        let started = std::time::Instant::now();
        let prepared = pre_user::PreparedInput {
            at_ms,
            input: sent.to_transform(),
            kept: None,
            hooks: None,
            refused: None,
        };
        let run_id = self.joining_run_id().map(|run_id| RunId(run_id.to_owned()));
        let plans = self.message_plans(starting).map_err(|error| {
            let run_id = run_id.as_ref().map(|run| run.0.as_str());
            warn_refusal(
                &self.key,
                run_id,
                "read the session's plan for the input transforms",
                error,
            );
            SendOutcome::Error(
                "broca could not read this session's plan. Retrying won't help.".into(),
            )
        })?;
        let Some((plan, plane)) = pre_user::input_transforms(plans, self.executor.hook_plane())
            .map_err(|outcome| {
                warn_refusal(&self.key, run_id.as_ref().map(|run| run.0.as_str()), "load input transforms", outcome);
                SendOutcome::Error("broca could not use the input hooks in this session's plan. Retrying won't help.".into())
            })?
        else {
            phases.details.note(timing::SendPhase::Hooks, started.elapsed());
            return Ok(prepared);
        };
        let scope = match scope {
            Some(scope) => Some(scope.clone()),
            None => {
                self.ownership()
                    .map_err(|error| {
                        warn_refusal(
                            &self.key,
                            run_id.as_ref().map(|run| run.0.as_str()),
                            "read ownership for input transforms",
                            error,
                        );
                        SendOutcome::Transient(
                            "broca could not check who owns this session. Try again.".into(),
                        )
                    })?
                    .scope
            }
        };
        let seal = self.seal.clone();
        let abandon = async move {
            tokio::select! {
                biased;
                _ = seal.cancelled() => SendOutcome::ModuleStopping(crate::serve::StoppingAt::Admission),
                _ = reply.closed() => SendOutcome::Transient("Sending your message was canceled. Try again.".into()),
            }
        };
        let key = self.key.clone();
        let transform = async move {
            pre_user::transform_input(
                broca_core::hooks::HookRuntime {
                    scope: scope.as_ref(),
                    plan: &plan,
                    plane: &plane,
                    bind: &key,
                    // A stop or interrupt aimed at the active run cannot cancel a different send.
                    cancel: None,
                    stop: None,
                },
                run_id.as_ref(),
                delivery,
                prepared,
                abandon,
            )
            .await
        };
        let result = self.while_serving_run(transform, mailbox, phases).await;
        if let Ok(prepared) = &result {
            if sent.keep_only(prepared.kept.as_deref()) {
                // The prepared history comparison still holds the words that a module took out.
                phases.ordered_history = send_preview::OrderedHistory::Off;
            }
        }
        let elapsed = started.elapsed();
        phases.hooks += elapsed;
        phases.details.note(timing::SendPhase::Hooks, elapsed);
        result
    }

    /// Awaits `work`, serving the running run's writes and reads meanwhile, so the run doesn't
    /// stall behind it. Commands wait except for reads during a writer's off-actor preview.
    /// A run that ends meanwhile is seen ending only once `work` is done.
    async fn while_serving_run<T>(
        &mut self,
        work: impl std::future::Future<Output = T>,
        mut mailbox: Option<&mut Commands>,
        phases: &mut send_preview::SendPhases,
    ) -> T {
        // Both futures live on the heap: inlined, they would grow every command handler that
        // transforms input by a whole request's state.
        let mut work = Box::pin(work);
        loop {
            let request = match self.run.as_mut() {
                Some(active) if !active.writer_gone => tokio::select! {
                    biased;
                    done = &mut work => return done,
                    request = active.link.next() => request,
                },
                _ => return work.await,
            };
            match request {
                Some(request) => send_phase!(
                    phases,
                    HookWriter,
                    Box::pin(self.serve_request_with_preview(
                        request,
                        mailbox.as_deref_mut(),
                        &mut phases.preview,
                    ))
                    .await
                ),
                None => {
                    if let Some(active) = self.run.as_mut() {
                        active.writer_gone = true;
                    }
                }
            }
        }
    }

    /// The session's owner summary, from its run starts.
    fn ownership(&self) -> Result<broca_core::SessionOwnershipV1, String> {
        broca_session_loop::owner::ownership(&self.session.operations().owner)
            .map_err(|error| format!("the session's owner summary: {error}"))
    }

    /// Before a run starts, the scope whose stamped `route.bind` reserved the session's address,
    /// read from the module's session inventory (`LineageRegistry::scope_reservation`). It is
    /// `None` once a run has started, since the session's history names its owner then, and when
    /// the actor serves in no module. An unreadable reservation is an error, never `None`, so a
    /// reserved session is never opened to everyone because its row couldn't be read.
    async fn scope_reservation(
        &self,
    ) -> Result<Option<broca_core::scope_admission::ScopeReservation>, String> {
        match &self.registry {
            Some(registry)
                if self.session.operations().owner.episodes == 0
                    && self.session.operations().owner.opened_plan.is_none() =>
            {
                registry.scope_reservation(&self.key).await
            }
            _ => Ok(None),
        }
    }

    /// The scope a send's run would record is refused by the shared rule when the session's
    /// history refuses the send's principal or scope, and refused as busy when the send would
    /// freeze a scope while a run or another send queued to start a run holds the session,
    /// since only a run's start can carry it. A send from broca itself
    /// (`SendScope::Internal`) carries the scope the session already froze. While the session
    /// has no run start, a caller's send also meets the scope reservation: only the scope that
    /// reserved the session's address may start it; an unreadable reservation refuses the send
    /// as transient.
    ///
    /// Before any of that, a send under an agent-run scope that declares tools, of its own or
    /// through its plan (`planned_tools`), is refused, since an agent run is model-only. A send
    /// that reopens the session's scope at a later epoch records that epoch, and is admitted
    /// only when its run starts at once (see `scopes`).
    async fn send_scope(
        &self,
        run_id: &RunId,
        request: &SubmissionRequest,
        delivery: broca_protocol::Delivery,
        planned_tools: bool,
        other_queued_run_starts: bool,
    ) -> Result<Option<broca_protocol::SessionScope>, SendOutcome> {
        let (ownership, decision) = self.authorize_send_scope(request, planned_tools).await?;
        match decision {
            broca_core::ScopeDecision::Reopen(reopened) => {
                let frozen = ownership
                    .scope
                    .as_ref()
                    .expect("only a scoped session can be reopened");
                match self.reopen_cannot_start_now(
                    run_id,
                    delivery,
                    frozen,
                    request,
                    other_queued_run_starts,
                ) {
                    Some(refused) => Err(refused),
                    None => Ok(Some(reopened)),
                }
            }
            decision @ broca_core::ScopeDecision::Freeze(_) => {
                if let Some(active) = self.run.as_ref().filter(|active| active.run_id != *run_id) {
                    return Err(SendOutcome::ScopeFreezeBusy {
                        reason: crate::actor::ScopeFreezeBusyReason::RunActive,
                        run_id: Some(active.run_id.clone()),
                    });
                }
                if self.run.is_none() && self.paused().is_none() && other_queued_run_starts {
                    return Err(SendOutcome::ScopeFreezeBusy {
                        reason: crate::actor::ScopeFreezeBusyReason::QueueNonempty,
                        run_id: None,
                    });
                }
                Ok(decision.scope().cloned())
            }
            decision => Ok(decision.scope().cloned()),
        }
    }

    /// The session's latest run and why it paused, while it is paused.
    fn paused(&self) -> Option<(RunId, broca_protocol::PauseReason)> {
        let run = self.session.operations().run.as_ref()?;
        let reason = run.paused.filter(|_| run.finished.is_none())?;
        Some((RunId(run.run_id.clone()), reason))
    }

    /// Whether the active run is a sign-in probe that hasn't decided yet. At open, and when a
    /// timed recheck comes due, a run paused for sign-in on a routed account gets a probe, which
    /// may ask routing for another account and move the run there. Until the probe records the
    /// run resumed, the session's run is still the paused one, though the probe's task is out,
    /// and commands treat it as paused.
    fn sign_in_probing(&self) -> bool {
        self.run
            .as_ref()
            .is_some_and(|active| active.preserve_auth_pause)
            && !self.session.operations().run_going
            && self
                .paused()
                .is_some_and(|(_, reason)| reason == broca_protocol::PauseReason::AuthRequired)
    }

    /// The session's latest run while it is unfinished and either running here or paused: the
    /// run a new send would have to wait behind.
    fn running(&self) -> Option<&broca_session_store::fold::operations::Run> {
        let run = self.session.operations().run.as_ref()?;
        (run.finished.is_none() && (self.run.is_some() || run.paused.is_some())).then_some(run)
    }

    /// Whether the session recorded a send retried with the caller's `send_id` under run
    /// `run_id`: a run started as `run_id`, a send queued as it (including if retracted or ended),
    /// or a steer sent under `send_id`.
    async fn recorded_send(&self, run_id: &RunId, send_id: &str) -> Result<bool, String> {
        let holds = |kind, id: String, wanted: fn(&Record) -> bool| async move {
            self.session
                .find_id(kind, &id)
                .await
                .map(|found| found.iter().any(|(_, record)| wanted(record)))
                .map_err(|error| format!("{error:?}"))
        };
        Ok(holds(IdKind::RunId, run_id.0.clone(), |record| {
            matches!(record, Record::RunStart(_))
        })
        .await?
            || holds(
                IdKind::SubmissionId,
                format!("sub-{}", run_id.0),
                |record| matches!(record, Record::QueuedSend(_)),
            )
            .await?
            || holds(IdKind::SendId, send_id.to_owned(), |record| {
                matches!(record, Record::Steer(_))
            })
            .await?)
    }

    /// Marks the run started once its start is in the session, and tells a waiting sender it
    /// is active.
    fn answer_admission(&mut self) {
        let Some(active) = self.run.as_mut() else {
            return;
        };
        // The session folds a batch before writing it, so a start whose write failed is in its
        // state too; the failed write leaves the session poisoned. Such a run never started: its
        // sender hears the run's failure when the run ends (`finish_run`), never `active`.
        let started = !self.session.poisoned()
            && self
                .session
                .operations()
                .run
                .as_ref()
                .and_then(|run| run.start.as_ref())
                .is_some_and(|start| start.run_id == active.run_id.0);
        if started {
            active.started = true;
            plan_prefix::report_reconcile(&self.key, active.history_reconcile.take());
            // The hints are kept only while they can still be read: a one-shot run while it is
            // the latest run, which is the only one resumed or warmed, and a one-shot send while
            // it is still queued. Anything older, retracted or ended goes now, so the sets stay
            // as small as the queue for the actor's whole life.
            self.one_shot_runs.retain(|run| *run == active.run_id);
            if active.one_shot {
                self.one_shot_runs.insert(active.run_id.clone());
            }
            let queue = &self.session.operations().queue;
            self.one_shot_submissions.retain(|submission| {
                queue
                    .iter()
                    .any(|queued| queued.submission_id == submission.0)
            });
            if let Some(reply) = active.admitting.take() {
                // The run's start is durable, so this send was admitted whatever happens here:
                // a failure to read the first run's settings only leaves the answer without its
                // baseline. Answering "transient" would tell the caller to retry a run that is
                // already running.
                if let Err(error) = self.admission.learn(
                    &self.session,
                    &self.parts,
                    &self.key,
                    self.registry.as_ref(),
                ) {
                    tracing::warn!(
                        target: "broca.store_actor",
                        run_id = %active.run_id.0,
                        %error,
                        "admitted send answered without its baseline"
                    );
                }
                let _ = reply.send(SendOutcome::Active {
                    run_id: active.run_id.clone(),
                    delivered: Some(turn_receipt(&active.run_id)),
                });
            }
        }
        if active.cancelling_pause == Some(broca_protocol::PauseReason::Restart)
            && self
                .session
                .operations()
                .run
                .as_ref()
                .is_some_and(|run| run.finished == Some(broca_protocol::RunFinishReason::Cancelled))
        {
            tracing::info!(target: "lifecycle", session = %broca_core::session_addr(&self.key),
                run_id = %active.run_id.0, outcome = "cancelled",
                "store restart resume outcome");
            active.cancelling_pause = None;
        }
        if self.restart_admitting {
            let run_id = active.run_id.clone();
            if self.restart_wait_over() {
                tracing::info!(target: "lifecycle", session = %broca_core::session_addr(&self.key),
                    run_id = %run_id.0, outcome = "continued", "store restart resume outcome");
                self.finish_restart_waiters(Ok(self.restart_recovery()));
            }
        }
    }

    /// The run's task ended: answer a sender still waiting whose run never started, then start
    /// the next queued send. If a drained run is refused at admission, end its queued send
    /// with the refusal and try the next one.
    async fn finish_run(&mut self, end: Result<StoreRunEnd, tokio::task::JoinError>) {
        if end.as_ref().is_err_and(|error| error.is_cancelled()) {
            // Runtime teardown can cancel the task before its actor stops polling. Leave the
            // run and queued sends untouched for crash recovery, not permanently failed.
            // A panic still follows the failure path below: the runner itself failed, and
            // ending that run lets later sends proceed.
            self.stopping = true;
            if let Some(reply) = self.run.take().and_then(|active| active.admitting) {
                let _ = reply.send(SendOutcome::Transient(
                    "the run's task stopped before its start was written".into(),
                ));
            }
            return;
        }
        // A warm the run's keep-warm sent before the run ended is recorded, even when its record
        // arrived with the run's end.
        while let Some(record) = self
            .run
            .as_mut()
            .and_then(|active| active.warming.as_mut())
            .and_then(|warming| warming.records.try_recv().ok())
        {
            self.record_kept_warm(record).await;
        }
        let Some(active) = self.run.take() else {
            return;
        };
        // The run's task has ended: whatever it left in its display channel is published before
        // anything the actor writes or withdraws for it below (a failed run's end, a refusal).
        active.link.flush_all_display().await;
        self.settle_moved_here(&active.run_id);
        // Whatever the run's start stored of its send's media is the session's now; a run that
        // never wrote its start leaves nothing for the next one.
        self.held.clear();
        // A run task that panicked says nothing about whether the send could be
        // admitted, so its answer below stays unclassified.
        let task_failed = end.is_err();
        let result = match end {
            Ok(end) => end.result,
            Err(error) => Err(StoreRunError::Admission(broca_core::RunError::Config(
                format!("the run's task ended without finishing: {error}"),
            ))),
        };
        let completed = result.is_ok();
        // The loop can write a pause before it returns, even if its final result is an error.
        // Stop or an accepted interrupt at that boundary wins over any pause continuation.
        let pause_owes_end = self.unfinished_run().is_some_and(|run| {
            run.run_id == active.run_id.0
                && run.paused.is_some()
                && (run.cancel.is_some() || self.interrupt_waits_on_pause())
        });
        let spend_paused = result
            .as_ref()
            .is_ok_and(|finished| finished.paused == Some(broca_protocol::PauseReason::SpendLimit));
        let malformed_spend_refusal = matches!(&result,
            Err(StoreRunError::Admission(broca_core::RunError::AccountSelectionRefused(refusal)))
                if refusal.routing_code == broca_protocol::spend_budget::SPEND_LIMIT_REACHED);
        let restart_error = if active.restart_from_seq.is_some() && self.restart_admitting {
            result.as_ref().err().map(|error| match error {
                StoreRunError::Admission(error) => error.to_string(),
                StoreRunError::Loop(error) => format!("{error:?}"),
            })
        } else {
            None
        };
        // The vault or the network can still be missing right after a start. That says nothing
        // about whether the run can continue.
        let refused_for_now = matches!(&result,
            Err(StoreRunError::Admission(error))
                if error.admission_error_class() == broca_protocol::ErrorClass::Transient);
        if !active.account_limit_resume || !refused_for_now {
            self.account_limit_retry = None;
        }
        if active.account_limit_resume && !pause_owes_end {
            if refused_for_now && self.retry_account_limit(&active.run_id) {
                restart::warn_resume_failed("the account-limit wake was refused for the moment");
            } else if let Err(error) = &result {
                // A refused admission keeps its own class, as for any other paused run; a
                // failure inside the loop is permanent.
                let class = match error {
                    StoreRunError::Admission(error) => error.admission_error_class(),
                    StoreRunError::Loop(_) => broca_protocol::ErrorClass::Permanent,
                };
                if let Err(error) = self
                    .refuse_account_limit_resume(&active.run_id, class, format!("{error:?}"))
                    .await
                {
                    tracing::error!(target: "broca.store_actor", %error, "could not end a refused account-limit resume");
                }
            }
        }
        let started = self
            .session
            .operations()
            .run
            .as_ref()
            .and_then(|run| run.start.as_ref())
            .is_some_and(|start| start.run_id == active.run_id.0);
        // A run whose execution failed after its start wrote no end. Left so, the session would hold
        // a run nothing runs: no queued send drains behind it, and a new send's run is refused.
        // It ends here with the error instead. A paused run keeps waiting when admission
        // fails temporarily: dependencies can recover before the next resume trigger. Only
        // a permanent refusal makes an existing pause unserviceable by the same request.
        let sign_in_outcome = result
            .as_ref()
            .ok()
            .and_then(|finished| finished.sign_in.clone());
        let loop_failed = match &result {
            Err(error)
                if started
                    && restart_error.is_none()
                    && !active.account_limit_resume
                    && !pause_owes_end =>
            {
                let unfinished = self.session.operations().run.as_ref().is_some_and(|run| {
                    run.run_id == active.run_id.0
                        && run.finished.is_none()
                        && !(active.preserve_auth_pause
                            && run.paused == Some(broca_protocol::PauseReason::AuthRequired))
                        && !(self.spend_limit_timer.is_some()
                            && run.paused == Some(broca_protocol::PauseReason::SpendLimit))
                        && pauses::resume_failure_ends_run(run, error)
                });
                unfinished.then(|| match error {
                    StoreRunError::Loop(error) => format!("{error:?}"),
                    StoreRunError::Admission(error) => error.to_string(),
                })
            }
            _ => None,
        };
        let mut drain = true;
        if let (Some(submission), false, Err(error)) = (&active.submission, started, &result) {
            let error = match error {
                StoreRunError::Admission(error) => error.clone(),
                StoreRunError::Loop(error) => broca_core::RunError::Config(format!("{error:?}")),
            };
            let settled = self
                .settle_refused_send(submission, &active.run_id, error, active.start_by)
                .await;
            if let Err(error) = settled {
                // The send stays queued, and the queue behind it waits: the failed append left
                // the writer poisoned, so a drain now would start a queued send whose start can't
                // be written either, and end up here again, in a loop. The rest of the run's end
                // goes on.
                tracing::error!(
                    target: "broca.store_actor",
                    session = %self.key.session,
                    submission_id = %submission.0,
                    error = %error,
                    "a refused queued send could not be ended",
                );
                if let Some(reply) = active.admitting {
                    let _ = reply.send(SendOutcome::Error(SAVE_SEND_FAILED.into()));
                }
                drain = false;
            } else if let Some(reply) = active.admitting {
                // A send whose sender waited on the run it drained into was queued first: it
                // remains answered `pending`, waiting for its run or ended with the refusal.
                let _ = reply.send(self.naming_vault_wait(SendOutcome::Pending {
                    submission_id: submission.clone(),
                    send_awaits: None,
                }));
            }
        } else if let Some(reply) = active.admitting {
            let _ = reply.send(match result {
                Ok(_) => {
                    warn_refusal(
                        &self.key,
                        Some(&active.run_id.0),
                        "start a run",
                        "the run ended without writing its start",
                    );
                    SendOutcome::Error(
                        "broca could not start a run for your message. Retrying won't help.".into(),
                    )
                }
                Err(StoreRunError::Admission(error)) if task_failed => {
                    warn_refusal(
                        &self.key,
                        Some(&active.run_id.0),
                        "the run task failed before admission",
                        error,
                    );
                    SendOutcome::Error(
                        "broca could not start a run for your message. Retrying won't help.".into(),
                    )
                }
                // A run refused before its start is answered with the refusal's own code,
                // detail and class, never as an unclassified open failure.
                Err(StoreRunError::Admission(error)) => {
                    crate::actor::admission_refusal_outcome(error, &self.key, &active.run_id)
                }
                Err(StoreRunError::Loop(error)) => {
                    warn_refusal(
                        &self.key,
                        Some(&active.run_id.0),
                        "the session loop failed before admission",
                        error,
                    );
                    SendOutcome::Error(
                        "broca could not start a run for your message. Retrying won't help.".into(),
                    )
                }
            });
        } else if let Err(error) = result {
            if restart_error.is_none() {
                tracing::error!(
                    target: "broca.store_actor",
                    session = %self.key.session,
                    run_id = %active.run_id.0,
                    error = ?error,
                    "run execution failed on the new storage",
                );
            }
        }
        if self.restart_admitting && (pause_owes_end || spend_paused || malformed_spend_refusal) {
            // Routing may decline even a resume's admission. A new spend pause stays parked;
            // a malformed refusal leaves the prior pause intact for another admission.
            // A pause that owes cancellation won't resume either.
            self.finish_restart_waiters(if pause_owes_end || spend_paused {
                Ok(RestartRecovery::NotResumed)
            } else {
                Err(restart_error
                    .unwrap_or_else(|| "routing returned an unusable spend refusal".into()))
            });
        } else if let Some(from) = active.restart_from_seq.filter(|_| self.restart_admitting) {
            let result = if self.restart_stopping() {
                Err("shutdown interrupted restart admission".into())
            } else {
                let recorded = self
                    .session
                    .records_from(from)
                    .await
                    .map(|records| {
                        records
                            .iter()
                            .any(|(_, record)| matches!(record, Record::Resumed(_)))
                    })
                    .map_err(|error| format!("read restart admission records: {error:?}"));
                match recorded {
                    Ok(false) if refused_for_now => {
                        self.restart_retry.later();
                        restart::warn_resume_failed(restart_error.as_deref().unwrap_or_default());
                        Ok(())
                    }
                    Ok(recorded) => {
                        self.end_restart_refused(
                            &active.run_id,
                            restart_error.unwrap_or_else(|| {
                                "restart resume ended without making progress".into()
                            }),
                            recorded,
                        )
                        .await
                    }
                    Err(error) => Err(error),
                }
            };
            if let Err(error) = &result {
                tracing::warn!(target: "lifecycle", %error, "restart resume could not be sealed");
            }
            self.finish_restart_waiters(result.map(|()| RestartRecovery::NotResumed));
        }
        if let Some(message) = loop_failed {
            self.end_failed_run(&active.run_id, message).await;
        }
        self.finish_sign_in_check(sign_in_outcome).await;
        // The run's end, if it wrote one, is durable now: a run's last batch ends with a
        // barrier, and the run's task has returned.
        self.release_finished_budget(&active.run_id).await;
        self.bill_owed().await;
        // A result can be deposited for a held call while its run is being stopped, too late for
        // the run to take it.
        self.settle_ended_calls();
        let one_shot_ended = active.one_shot
            && completed
            && self
                .session
                .operations()
                .run
                .as_ref()
                .is_some_and(|run| run.run_id == active.run_id.0 && run.finished.is_some());
        // A creating send refused before its run started leaves a session nobody sent anything
        // to; closing now deletes it, so the address reads as having no session at once, not
        // after the idle timeout.
        self.close_when_idle = one_shot_ended || self.created_and_untouched();
        if pause_owes_end || (self.session.poisoned() && active.cancelling_pause.is_some()) {
            self.account_limit_timer = None;
            self.spend_limit_timer = None;
            // If cancellation itself failed, leave recovery to the next open
            // rather than spawning the same failed job in a loop.
            if !self.session.poisoned() && active.cancelling_pause.is_none() {
                self.end_paused().await;
            }
            return;
        }
        self.held_resume_owed = self.parked_with_a_result();
        self.rearm_after_park().await;
        if std::mem::take(&mut self.held_resume_owed) {
            if let Err(error) = self.resume_held().await {
                tracing::error!(target: "broca.store_actor", %error, "could not resume a held run after its task parked");
            }
        }
        if drain {
            self.drain().await;
        }
        self.arm_account_limit().await;
        self.arm_spend_limit(false).await;
        self.arm_idle_warm().await;
    }

    /// Ends the session's latest run `run_id`, whose loop stopped with `message` without writing
    /// an end, as the loop ends a run with an error: a permanent error coded `runner_error`,
    /// since sending the run again would meet the same fault. An end that can't be written leaves
    /// the run as it was, logged.
    async fn end_failed_run(&mut self, run_id: &RunId, message: String) {
        let error = broca_protocol::ProviderError {
            class: broca_protocol::ErrorClass::Permanent,
            message,
            provider_code: Some("runner_error".into()),
            provider_details: None,
            cause: None,
            provider_subcode: None,
            refusal: None,
            status: None,
            retry_after_secs: None,
            resets_at_ms: None,
            resets_at_source: None,
            limit_window: None,
            account_ref: None,
            credential_id: None,
            affordable_max_tokens: None,
            account_continue: None,
            media_failure: None,
        };
        let now = (self.now_ms)();
        // A call a provider still holds is closed with the run, and nobody will collect its late
        // result, so the provider is asked to withdraw it.
        let held = self.executor.provider_held_lifecycle();
        let facts = broca_session_loop::run::open_run_facts(&self.session, &self.parts)
            .await
            .inspect_err(|error| {
                tracing::warn!(run_id = %run_id.0, ?error, "read the failed run's facts");
            })
            .ok();
        if let Err(error) = broca_session_loop::run::end_run_with_error(
            &mut self.durable(),
            facts,
            &run_id.0,
            broca_protocol::RunFinishReason::Error,
            &error,
            now,
            held.as_deref(),
        )
        .await
        {
            tracing::error!(
                target: "broca.store_actor",
                session = %self.key.session,
                run_id = %run_id.0,
                error = ?error,
                "the end of a run whose loop failed could not be written",
            );
        }
    }

    /// Ends a queued send whose run was refused at admission: its retraction carries the
    /// refusal so the sender's status explains why.
    async fn end_refused_drain(
        &mut self,
        submission: &broca_protocol::SubmissionId,
        run_id: &RunId,
        error: broca_core::RunError,
    ) -> Result<(), String> {
        warn_refusal(&self.key, Some(&run_id.0), "admit a queued send", &error);
        let (error, detail) = crate::serve::admission_refusal::queued_admission_error(error);
        self.end_unstarted(submission, run_id, error, detail, None)
            .await
    }

    /// Ends a queued send whose run never started, with that run's `error`. With `ended`, the send
    /// ends undelivered for that reason and its sender can send the words again; without, the
    /// refused run is its answer.
    async fn end_unstarted(
        &mut self,
        submission: &broca_protocol::SubmissionId,
        run_id: &RunId,
        error: broca_protocol::ProviderError,
        detail: Option<serde_json::Value>,
        ended: Option<&broca_records::record::SendEndReason>,
    ) -> Result<(), String> {
        let failure = broca_records::record::QueuedAdmissionFailure {
            run_id: run_id.clone(),
            error,
        };
        // Its sender was answered `pending`, so the refusal reaches it only through the send's
        // status. Logged beside the refusals answered on the send itself (`session.send
        // refused`), so one search finds every send that ran nothing.
        tracing::info!(
            target: "session.send",
            session_ref = %self.key.session,
            submission_id = %submission.0,
            run_id = %run_id.0,
            refusal_code = failure.error.provider_code.as_deref().unwrap_or(""),
            class = ?failure.error.class,
            "queued send ended refused at its run's start"
        );
        // One record says both that the send was never delivered and which error its run ended
        // with, so a restart finds both or neither.
        let withdrawn = broca_records::record::SendEndReason::CatalogWithdrawn;
        let ended = ended.or_else(|| {
            let code = failure.error.provider_code.as_deref();
            (code == Some(cortexkit_role_llm_runner::errors::CATALOG_WITHDRAWN))
                .then_some(&withdrawn)
        });
        let mut failure = serde_json::to_value(failure).map_err(|error| error.to_string())?;
        if let Some(detail) = detail {
            failure["error"]["detail"] = detail;
        }
        let record = Record::Retraction(Retraction {
            submission_id: submission.0.clone(),
            failure: Some(failure),
            ended: match ended {
                Some(reason) => Some(QueueEnd {
                    reason: serde_json::to_value(reason).map_err(|error| error.to_string())?,
                    at_ms: (self.now_ms)(),
                }),
                None => None,
            },
        });
        self.append_own(record).await
    }

    /// Starts the first queued send that starts a run when the session is idle and its latest
    /// run has ended. Queued ordered sends whose expiry has passed end first; an ordered send
    /// whose list does not name `idle_start` is passed over and waits for a run started by
    /// other work. A paused run holds the queue. The run's end returns through `finish_run`,
    /// which drains again.
    async fn drain(&mut self) {
        self.drain_for(None, None, &mut send_preview::SendPhases::default())
            .await;
    }

    /// [`Self::drain`], with the sender of the queued send `waiting` waiting on it: that sender
    /// hears `active` once the run its send starts is durable, and `pending` when the drain
    /// starts no run for it.
    async fn drain_for(
        &mut self,
        mut waiting: Option<(broca_protocol::SubmissionId, oneshot::Sender<SendOutcome>)>,
        mailbox: Option<&mut Commands>,
        phases: &mut send_preview::SendPhases,
    ) {
        Box::pin(self.drain_once(&mut waiting, mailbox, phases)).await;
        if let Some((submission_id, reply)) = waiting {
            let _ = reply.send(SendOutcome::Pending {
                submission_id,
                send_awaits: None,
            });
        }
    }

    async fn drain_once(
        &mut self,
        waiting: &mut Option<(broca_protocol::SubmissionId, oneshot::Sender<SendOutcome>)>,
        mut mailbox: Option<&mut Commands>,
        phases: &mut send_preview::SendPhases,
    ) {
        if self.stopping
            || self.holds_queue()
            || self.run.is_some()
            || self
                .session
                .operations()
                .run
                .as_ref()
                .is_some_and(|run| run.finished.is_none())
        {
            return;
        }
        if let Err(error) = send_phase!(phases, DrainExpire, self.expire_ordered().await) {
            // The sends stay queued, and the queue waits for the next drain.
            tracing::error!(
                target: "broca.store_actor",
                session = %self.key.session,
                error = %error,
                "expired ordered sends could not be ended",
            );
            return;
        }
        if let Err(error) = self.end_vault_waits().await {
            // As above: the queue waits for the next drain.
            tracing::error!(
                target: "broca.store_actor",
                session = %self.key.session,
                %error,
                "a queued send that waited too long for the credential vault could not be ended",
            );
            return;
        }
        let first = match send_phase!(phases, DrainSelect, self.first_to_drain().await) {
            Ok(Some(first)) => first,
            Ok(None) => return,
            Err((first, error)) => {
                return self
                    .end_unreadable_drain(first, error, waiting, mailbox, phases)
                    .await
            }
        };
        if self.queued_send_waits(&first) {
            return;
        }
        // An interrupt is first in the queue (`Operations::queue` keeps interrupts ahead of every
        // plain send), so it drains first.
        let own_admission = waiting.as_ref().is_some_and(|(id, _)| id.0 == first);
        if !own_admission {
            phases.ordered_history = send_preview::OrderedHistory::Off;
        }
        match send_phase!(
            phases,
            DrainLoad,
            self.drained_start(&first, own_admission).await
        ) {
            Ok((mut start, mut drained)) => {
                let admitted = match self.session_class(start.session_class.as_deref()) {
                    Ok(class) => {
                        start.session_class = class;
                        let started = std::time::Instant::now();
                        let result = match self.resolve_queued_tier(&mut start, drained.frozen_tier)
                        {
                            Ok(()) => {
                                self.freeze_plan(&mut start, mailbox.as_deref_mut(), phases)
                                    .await
                            }
                            Err(outcome) => Err(outcome),
                        };
                        phases.ordered_history = send_preview::OrderedHistory::Off;
                        phases.plan += started.elapsed();
                        result
                    }
                    Err(refusal) => Err(refusal),
                };
                match admitted {
                    Ok(()) => {
                        if self.is_accepting_drain() {
                            return;
                        }
                        start.prepared.hooks = crate::actor::pre_user::drained_hooks(
                            drained.hooks.take(),
                            &start.request.input,
                        );
                        let reply = waiting
                            .take_if(|(id, _)| *id == drained.submission)
                            .map(|(_, reply)| reply);
                        // The run's input points at the media the queued record stored.
                        self.held = std::mem::take(&mut drained.media);
                        self.start_run_with_preview(
                            start,
                            Some(drained),
                            reply,
                            StoreRunMode::Fresh,
                            mailbox.as_deref_mut(),
                            phases,
                        )
                        .await;
                        // Preparation can end this send before spawning a run. Keep draining
                        // only when the refusal was durable; a failed write leaves it queued.
                        if self.run.is_none()
                            && !self
                                .session
                                .operations()
                                .queue
                                .iter()
                                .any(|pending| pending.submission_id == first)
                        {
                            Box::pin(self.drain_once(waiting, mailbox, phases)).await;
                        }
                    }
                    Err(outcome) => {
                        // The send can't start under the session's class or plan: it ends with the refusal,
                        // as a drained send refused at admission ends, and the next one is tried.
                        let error = broca_core::RunError::Config(format!("{outcome:?}"));
                        match send_phase!(
                            phases,
                            DrainEnd,
                            self.end_refused_drain(&drained.submission, &start.run_id, error)
                                .await
                        ) {
                            Ok(()) => Box::pin(self.drain_once(waiting, mailbox, phases)).await,
                            Err(error) => tracing::error!(
                                target: "broca.store_actor",
                                session = %self.key.session,
                                submission_id = %drained.submission.0,
                                error = %error,
                                "a queued send refused by the session's plan could not be ended",
                            ),
                        }
                    }
                }
            }
            Err(error) => {
                self.end_unreadable_drain(first, error, waiting, mailbox, phases)
                    .await
            }
        }
    }

    /// The run a queued send drains into is built from its queued entry: the request it was
    /// queued with, under the principal, sender, title and key its record kept. `own_admission`
    /// says the send is drained by its own admission (an ordered send starting its run at
    /// once), while the request is still as sent.
    async fn drained_start(
        &self,
        submission_id: &str,
        own_admission: bool,
    ) -> Result<(Start, Drained), String> {
        let send = self
            .queued(submission_id)
            .await?
            .ok_or_else(|| format!("the queued send {submission_id} has no record"))?;
        let principal = |name: &str| {
            queue::receipt_field(&send, name)
                .map(|value| serde_json::from_value(value.clone()))
                .transpose()
                .map_err(|error| format!("the queued send's {name}: {error}"))
        };
        let frozen_tier = queue::has_frozen_tier(&send);
        let mut request = queue::request_of_for_idle(&send, &self.parts)?;
        request.principal = principal("principal")?;
        // The send's marks, as its queued record kept them.
        let message_marks: Option<broca_protocol::MessageMarks> = send
            .message_marks
            .as_ref()
            .map(|marks| serde_json::from_value(marks.clone()))
            .transpose()
            .map_err(|error| format!("the queued send's marks: {error}"))?;
        // A request's marks are left out of its stored bytes, so a queued request read back
        // from the session store has no marks and a missing digest is computed without them.
        // A send drained by its own admission still has the request as sent, including marks,
        // and its digest is computed over them too.
        if own_admission {
            if let Some(serde_json::Value::Object(marks)) = &send.message_marks {
                request.message_marks = marks.clone();
            }
        }
        let identity = match queue::receipt_field(&send, "request_identity_digest") {
            Some(serde_json::Value::String(digest)) => digest.clone(),
            // A frozen idle selection is admission state, not part of the caller's identity.
            _ if frozen_tier => {
                let mut original = request.clone();
                original.service_tier_level = queue::service_tier_level(&send)?;
                broca_core::submission_identity_digest(&original)
            }
            // A send queued without a digest gets one computed from its request, as today.
            _ => broca_core::submission_identity_digest(&request),
        };
        let submission = broca_protocol::SubmissionId(submission_id.to_owned());
        let start = Start {
            run_id: crate::actor::run_id_of_queued(&submission),
            one_shot: self.one_shot_submissions.contains(&submission),
            conversation_key: queue::receipt_field(&send, "conversation_key")
                .as_ref()
                .and_then(serde_json::Value::as_str)
                .map(str::to_owned),
            title: queue::receipt_field(&send, "title")
                .as_ref()
                .and_then(serde_json::Value::as_str)
                .map(str::to_owned),
            send_id: send.send_id.clone(),
            identity: Some(identity),
            sent_by: principal("sent_by")?,
            request,
            // A drained send is broca's own, so it carries the scope the session already
            // froze (`SendScope::Internal`), or the one its admission froze or reopened, which
            // its queued receipt keeps for ordered sends and sends deferred during a drain.
            scope: match queue::receipt_field(&send, "scope") {
                Some(scope) => Some(
                    serde_json::from_value(scope)
                        .map_err(|error| format!("the queued send's scope: {error}"))?,
                ),
                None => self.ownership()?.scope,
            },
            // The manifest an ordered send was admitted with before any run froze one.
            manifest: match queue::queued_manifest(&send, &self.parts)? {
                Some(manifest) => Some(manifest),
                None => self.frozen_manifest()?,
            },
            session_class: queue::receipt_field(&send, "session_class")
                .as_ref()
                .and_then(serde_json::Value::as_str)
                .map(str::to_owned),
            prepared: Prepared {
                retention: queue::receipt_field(&send, "retention")
                    .as_ref()
                    .and_then(serde_json::Value::as_u64),
                ..Prepared::default()
            },
            // The drained run's start records the queued send's message marks.
            message_marks,
        };
        // The send's transforms ran when it was queued; its record keeps what they did, and
        // their final value is the input the run sends.
        let hooks = queue::receipt_field(&send, "hooks")
            .map(|hooks| serde_json::from_value(hooks.clone()))
            .transpose()
            .map_err(|error| format!("the queued send's hooks: {error}"))?;
        let written_at_ms = send.written_at_ms;
        let mut media = broca_session_loop::HeldInputMedia::default();
        media.hold_stored(&Record::QueuedSend(send));
        Ok((
            start,
            Drained {
                submission,
                frozen_tier,
                written_at_ms,
                hooks,
                media,
            },
        ))
    }

    /// Appends `record`, which this actor decided on its own, durable before it returns, and
    /// tells a running run's copy of the folds about it.
    async fn append_own(&mut self, record: Record) -> Result<(), String> {
        let seq = Writer::append(&mut self.durable(), std::slice::from_ref(&record), true)
            .await
            .map_err(|error| format!("{error:?}"))?;
        if let Some(active) = self.run.as_mut() {
            active.link.note_own(seq, &[record]);
        }
        Ok(())
    }

    /// The plan-change facts the session holds, for a request naming `generation` and
    /// `send_id`.
    async fn change_facts(
        &self,
        generation: Option<u64>,
        send_id: Option<&str>,
    ) -> Result<crate::plan_change::ChangeFacts, String> {
        crate::store_plan_change::facts(&self.session, &self.parts, generation, send_id).await
    }

    /// Accepts a plan refresh fetched by the serve layer, checking it with
    /// `crate::plan_change::accept_refresh`: an identical repeat is answered with its original
    /// flags, and a new refresh is answered once its record, with the fetched manifest's parts,
    /// is durable.
    async fn session_refresh(
        &mut self,
        generation: u64,
        policy: String,
        manifest: Box<broca_records::record::PlanManifest>,
        refetch: Vec<String>,
        system_note: Option<String>,
    ) -> crate::actor::SessionRefreshOutcome {
        use crate::actor::SessionRefreshOutcome;
        use crate::plan_change::RefreshAcceptance;
        let facts = match self.change_facts(Some(generation), None).await {
            Ok(facts) => facts,
            Err(error) => return SessionRefreshOutcome::Error(error),
        };
        let (run_in_progress, applies_from_next_run) = match crate::plan_change::accept_refresh(
            &facts,
            generation,
            &policy,
            &manifest,
            &refetch,
            system_note.as_deref(),
            self.run.is_some(),
        ) {
            RefreshAcceptance::Repeat {
                run_in_progress,
                applies_from_next_run,
            } => {
                return SessionRefreshOutcome::Accepted {
                    run_in_progress,
                    applies_from_next_run,
                }
            }
            RefreshAcceptance::Refused(refusal) => return SessionRefreshOutcome::Refused(refusal),
            RefreshAcceptance::Accept {
                run_in_progress,
                applies_from_next_run,
            } => (run_in_progress, applies_from_next_run),
        };
        // A note sent with system text that didn't change is ignored, as if absent.
        let system_note = system_note.filter(|_| {
            crate::plan_change::system_text_changed(facts.latest_manifest(), &manifest)
        });
        let mut setup = Vec::new();
        let rest =
            match broca_session_loop::run::manifest_parts(&manifest, &mut self.parts, &mut setup) {
                Ok(rest) => rest,
                Err(error) => return SessionRefreshOutcome::Error(format!("{error:?}")),
            };
        let record = Record::SessionRefresh(broca_session_store::record::SessionRefresh {
            generation,
            policy,
            run_in_progress,
            applies_from_next_run,
            setup,
            manifest: rest,
            selection: broca_session_loop::plan::recorded_selection(&manifest),
            refetch,
            system_note,
            accepted_at_ms: Some((self.now_ms)()),
        });
        if service_tier::manifest_has_tier(&manifest) {
            if let Err(error) = self.require_tier_floor().await {
                return SessionRefreshOutcome::Error(error);
            }
        }
        match self.append_own(record).await {
            Ok(()) => {
                // What the new plan takes from a module counts at the running run's next hook call.
                if let Err(error) = self.accepted_plan.set(Some(&manifest)) {
                    return SessionRefreshOutcome::Error(error);
                }
                if manifest
                    .plan
                    .as_json_text()
                    .parse::<serde_json::Value>()
                    .ok()
                    .is_some_and(|plan| plan.get("readers").is_some())
                {
                    if let Some(fanout) = &self.fanout {
                        fanout.recheck_read_access();
                    }
                }
                SessionRefreshOutcome::Accepted {
                    run_in_progress,
                    applies_from_next_run,
                }
            }
            Err(error) => SessionRefreshOutcome::Error(error),
        }
    }

    /// Changes the pending refresh's policy using `crate::plan_change::check_policy`: a repeat
    /// under the same `send_id` is answered as before, and a new change is answered once its
    /// record is durable.
    async fn session_refresh_policy(
        &mut self,
        generation: u64,
        policy: String,
        send_id: String,
    ) -> crate::actor::SessionRefreshPolicyOutcome {
        use crate::actor::SessionRefreshPolicyOutcome;
        let facts = match self.change_facts(Some(generation), Some(&send_id)).await {
            Ok(facts) => facts,
            Err(error) => return SessionRefreshPolicyOutcome::Error(error),
        };
        match crate::plan_change::check_policy(&facts, generation, &policy, &send_id) {
            Ok(true) => return SessionRefreshPolicyOutcome::Changed,
            Err(refusal) => return SessionRefreshPolicyOutcome::Refused(refusal),
            Ok(false) => {}
        }
        let record = Record::RefreshPolicy(broca_session_store::record::RefreshPolicy {
            generation,
            policy,
            send_id,
        });
        match self.append_own(record).await {
            Ok(()) => SessionRefreshPolicyOutcome::Changed,
            Err(error) => SessionRefreshPolicyOutcome::Error(error),
        }
    }

    /// Flushes the session's frozen prefix so the next run applies any pending refresh, using
    /// `crate::plan_change::flush`: a repeat under the same `send_id` is answered with the
    /// pending generation it reported, and a new flush is answered once its record is durable.
    async fn session_flush_prefix(
        &mut self,
        send_id: String,
    ) -> crate::actor::SessionFlushPrefixOutcome {
        use crate::actor::SessionFlushPrefixOutcome;
        let facts = match self.change_facts(None, Some(&send_id)).await {
            Ok(facts) => facts,
            Err(error) => return SessionFlushPrefixOutcome::Error(error),
        };
        let pending_generation = match crate::plan_change::flush(&facts) {
            Err(pending_generation) => {
                return SessionFlushPrefixOutcome::Flushed { pending_generation }
            }
            Ok(pending_generation) => pending_generation,
        };
        let record = Record::PrefixFlush(broca_session_store::record::PrefixFlush {
            send_id,
            pending_generation,
        });
        match self.append_own(record).await {
            Ok(()) => SessionFlushPrefixOutcome::Flushed { pending_generation },
            Err(error) => SessionFlushPrefixOutcome::Error(error),
        }
    }
    /// Stages the attachments named by a send's `content` into its last user message, then
    /// checks every medium in the input against the media supported by the model: `frozen`'s
    /// profile and model for a steer joining a running run, or the profile the executor quotes
    /// for the send's model otherwise. Returns the staged bytes or the refusal returned to
    /// the caller.
    async fn stage_media(
        &self,
        request: &mut SubmissionRequest,
        frozen: Option<(
            Option<Box<broca_provider::media_profile::MediaProfile>>,
            String,
        )>,
    ) -> Result<Vec<crate::person_media::StagedMedia>, SendOutcome> {
        let staged = crate::person_media::stage(self.uploads.as_ref(), &self.key, request)
            .map_err(|error| {
                warn_refusal(
                    &self.key,
                    self.run.as_ref().map(|run| run.run_id.0.as_str()),
                    "read the send's attachments",
                    &error,
                );
                crate::person_media::outcome(error)
            })?;
        let (profile, model) = match frozen {
            Some(frozen) => frozen,
            None => {
                let profile = if broca_provider::person_media::references(&request.input)
                    .next()
                    .is_some()
                {
                    self.executor
                        .media_profile(request)
                        .await
                        .map_err(crate::person_media::outcome)?
                } else {
                    None
                };
                let model = format!(
                    "{}/{}",
                    request.model.provider_module_id, request.model.model_id
                );
                (profile, model)
            }
        };
        crate::person_media::check(profile.as_deref(), &model, &request.input)
            .map_err(crate::person_media::outcome)?;
        Ok(staged)
    }

    /// Cancels the active run `run_id`. The request is durable before the run is told, so a
    /// crash after the reply still leaves the run's cancel in its log.
    async fn cancel(
        &mut self,
        run_id: &RunId,
        at: broca_records::record::RunCancelAt,
    ) -> CancelOutcome {
        // The run's task can still be withdrawing held tool calls after its terminal is durable.
        // If a write failed and poisoned the session, the terminal may be in memory only.
        if !self.session.poisoned() && self.ended(run_id) {
            return CancelOutcome::NotActive;
        }
        if self.run.is_none() {
            let Some(run) = self.session.operations().run.as_ref().filter(|run| {
                run.run_id == run_id.0 && run.finished.is_none() && run.paused.is_some()
            }) else {
                return CancelOutcome::NotActive;
            };
            let start = match self.recovery_start(run) {
                Ok(start) => start,
                Err(error) => return CancelOutcome::Error(error),
            };
            let point = match at {
                broca_records::record::RunCancelAt::Now => CancelPoint::Now,
                broca_records::record::RunCancelAt::StepBoundary => CancelPoint::StepBoundary,
            };
            if let Err(error) = self
                .append_own(Record::CancelRequest(CancelRequest {
                    run_id: run_id.0.clone(),
                    at: point,
                }))
                .await
            {
                return CancelOutcome::Error(error);
            }
            // A parked run has no task to cancel. Resume with cancellation already requested:
            // ordinary pauses end immediately, and a held batch closes its calls and withdraws
            // them after its Cancelled end is durable. Neither cancel point waits for a result.
            self.close_releases_of_closing_run();
            let cancel = CancellationToken::new();
            cancel.cancel();
            self.account_limit_timer = None;
            self.start_run_under(start, None, None, StoreRunMode::Resume, cancel)
                .await;
            return CancelOutcome::Ack;
        }
        let point = match at {
            broca_records::record::RunCancelAt::Now => CancelPoint::Now,
            broca_records::record::RunCancelAt::StepBoundary => CancelPoint::StepBoundary,
        };
        // A stop the run already owes is acknowledged again without writing: one asked for now,
        // or one at the same point. Only a stop now after one at the step boundary moves it.
        let owed = self
            .session
            .operations()
            .run
            .as_ref()
            .filter(|run| run.run_id == run_id.0 && run.finished.is_none())
            .and_then(|run| run.cancel);
        // A job that still owns a durable pause has no step boundary left to wait for.
        let paused = self
            .unfinished_run()
            .is_some_and(|run| run.run_id == run_id.0 && run.paused.is_some());
        let already = owed == Some(CancelPoint::Now) || owed == Some(point);
        let Some(active) = self.run.as_mut().filter(|active| &active.run_id == run_id) else {
            return CancelOutcome::NotActive;
        };
        if already {
            return CancelOutcome::Ack;
        }
        let record = Record::CancelRequest(CancelRequest {
            run_id: run_id.0.clone(),
            at: point,
        });
        // The writer is built from its fields here, not by `durable`, because `active` still
        // borrows the run.
        let mut writer = broca_session_loop::durable::Durable {
            writer: &mut self.session,
            parts: &mut self.parts,
            store: self.storage.as_ref(),
            media: None,
        };
        match Writer::append(&mut writer, std::slice::from_ref(&record), true).await {
            Ok(seq) => active.link.note_own(seq, &[record]),
            Err(error) => return CancelOutcome::Error(format!("{error:?}")),
        }
        if point == CancelPoint::Now || paused {
            active.cancel.cancel();
        }
        self.close_releases_of_closing_run();
        CancelOutcome::Ack
    }
}

/// A retry of a send still queued, compared with its record: the same payload is `pending`,
/// and anything else is refused naming what differs. Its display marks, as admission
/// normalized them, must be the ones the record kept; they are left out of the request's
/// identity digest, so they're compared here. A retry that omits the routing decision or tier
/// its first send fixed takes them from the record, when the two sends' identities are the
/// same.
#[allow(clippy::too_many_arguments)]
fn retry_of_queued(
    existing: &QueuedSend,
    mut request: SubmissionRequest,
    message_marks: Option<&broca_protocol::MessageMarks>,
    identity: Option<&str>,
    conversation_key: Option<&str>,
    delivery: broca_protocol::Delivery,
    parts: &dyn Parts,
    submission_id: broca_protocol::SubmissionId,
) -> SendOutcome {
    let reuse = |differing| SendOutcome::SendIdReuse { differing };
    let kept: Option<broca_protocol::MessageMarks> = match existing
        .message_marks
        .as_ref()
        .map(|marks| serde_json::from_value(marks.clone()))
        .transpose()
    {
        Ok(kept) => kept,
        Err(error) => return SendOutcome::Error(format!("the queued send's marks: {error}")),
    };
    if kept.as_ref().and_then(|marks| marks.speaks_for.as_ref())
        != message_marks.and_then(|marks| marks.speaks_for.as_ref())
    {
        return reuse("speaks_for");
    }
    if kept.as_ref().is_some_and(|marks| marks.notice)
        != message_marks.is_some_and(|marks| marks.notice)
    {
        return reuse("notice");
    }
    if kept.as_ref().is_some_and(|marks| marks.keep)
        != message_marks.is_some_and(|marks| marks.keep)
    {
        return reuse("keep");
    }
    if queue::receipt_field(existing, "conversation_key")
        .as_ref()
        .and_then(serde_json::Value::as_str)
        != conversation_key
    {
        return reuse("conversation_key");
    }
    // A plain send's record names no mode, as `queue` writes it.
    let mode = (delivery != broca_protocol::Delivery::Queue)
        .then(|| serde_json::to_value(delivery).ok())
        .flatten()
        .and_then(|mode| mode.as_str().map(str::to_owned));
    if existing.delivery != mode {
        return reuse("delivery");
    }
    let stored = queue::receipt_field(existing, "request_identity_digest");
    let stored = stored.as_ref().and_then(serde_json::Value::as_str);
    // The queued request doesn't keep the client message id; the digest does.
    if stored.and_then(broca_core::digest_client_message_id) != request.client_message_id {
        return reuse("client_message_id");
    }
    let queued = match queue::request_of(existing, parts) {
        Ok(queued) => queued,
        Err(error) => return SendOutcome::Error(error),
    };
    let same_send = identity.is_some() && stored == identity;
    if same_send && request.route_decision_id.is_none() {
        request
            .route_decision_id
            .clone_from(&queued.route_decision_id);
    }
    if same_send && request.service_tier_level.is_none() {
        request
            .service_tier_level
            .clone_from(&queued.service_tier_level);
    }
    // The record may hold other words than the sender wrote (`SentWords`), so the digest decides.
    let same_input = match same_send {
        true => Some(true),
        false => {
            stored.and_then(|stored| broca_core::admission::digest_has_input(stored, &request))
        }
    };
    if same_input == Some(true) {
        request.input.clone_from(&queued.input);
    }
    match broca_core::submission_difference(&queued, &request) {
        None if same_input == Some(false) => reuse("input"),
        None => SendOutcome::Pending {
            submission_id,
            send_awaits: queue::send_awaits(existing).map(Box::new),
        },
        Some(differing) => reuse(differing),
    }
}

fn finished(run_id: &RunId, reason: broca_protocol::RunFinishReason) -> SendOutcome {
    SendOutcome::Finished {
        run_id: run_id.clone(),
        reason,
        delivered: Some(turn_receipt(run_id)),
    }
}

/// The feature a send to a session compacted under the first compaction protocol is refused
/// for: the session moved to the session store read-only.
pub(crate) const FIRST_PROTOCOL_COMPACTION: &str = "first_protocol_compaction";

/// The message of a send refused because it asks the session store for `feature`, which it
/// doesn't serve: a send continuing a session compacted under the first compaction protocol.
pub(crate) fn unserved_message(feature: &str) -> String {
    if feature == FIRST_PROTOCOL_COMPACTION {
        return "this session was compacted under the first compaction protocol, which the new \
                storage reads but can't continue; start a new session"
            .into();
    }
    format!("{feature} is not served on the new storage")
}

/// The media a run's model takes, as the run's start froze them, and the model's name, which a
/// refusal names: what a send joining that run is checked against.
fn frozen_media(
    frozen: &broca_session_loop::Admission,
) -> (
    Option<Box<broca_provider::media_profile::MediaProfile>>,
    String,
) {
    let profile = serde_json::from_value::<broca_provider::wire::FrozenRenderConfig>(
        serde_json::Value::clone(&frozen.render_config),
    )
    .ok()
    .and_then(|config| config.media.map(Box::new));
    let model = format!(
        "{}/{}",
        frozen.model.provider_module_id, frozen.model.model_id
    );
    (profile, model)
}

/// What a send asks for, where this actor doesn't serve it yet. On a session that never ran (`ran`
/// false), as on a send creating one, a send resuming after sign-in has no paused run to resume:
/// this actor starts its run fresh, as it starts any other send's.
fn unserved_request(kind: RunKind, _retention: bool, ran: bool) -> Option<&'static str> {
    if kind == RunKind::ResumeAfterAuth && ran {
        Some("resuming after sign-in")
    } else {
        None
    }
}

mod account_limit_pause;
mod admission;
mod apply_view;
pub(crate) use apply_view::SealedSummaryCache;
mod adopt;
mod border;
mod builders;
mod cache_policy;
mod collect;
mod expiry;
mod harness_export;
mod harness_freeze;
mod harness_move;
mod held;
mod held_release;
mod hook_plans;
mod idle_warm;
mod import;
mod inline_import;
mod keep_warm;
mod late_hooks;
mod memory;
mod mid_run_apply;
mod move_in;
mod moved_here;
mod ordered;
mod park;
mod pauses;
mod plan_prefix;
pub(crate) mod preview_warm;
mod promote;
mod queued;
pub(crate) mod recorded_warm;
mod recovery_decision;
pub(crate) use recovery_decision::{pause_interrupt_waits, recovery_changes_reads, recovery_mode};
mod queued_send_wait;
mod restart;
pub(crate) mod restart_shapes;
mod retention;
mod retries;
mod run_start;
mod scopes;
mod send_list;
mod send_preview;
mod sent_before;
mod service_tier;
mod shutdown;
#[cfg(test)]
pub(crate) use shutdown::withdraw_stopped_display;
mod spend_limit_pause;
mod steer;
mod timing;
mod unserved;
pub(crate) mod vault_wait;
use unserved::{refuse, reopen};
mod warm;
mod writer_requests;
pub(crate) use warm::run_config as warm_run_config;

#[cfg(test)]
mod account_move_tests;
#[cfg(test)]
mod awaits_tests;
#[cfg(test)]
mod billing_tests;
#[cfg(test)]
mod cancellation_tests;
#[cfg(test)]
mod class_tests;
#[cfg(test)]
mod collect_tests;
#[cfg(test)]
mod differential;
#[cfg(test)]
mod entries_comparison;
#[cfg(test)]
mod harness_freeze_tests;
#[cfg(test)]
mod head_turn_tests;
#[cfg(test)]
mod hold_cost;
#[cfg(test)]
mod import_tests;
#[cfg(test)]
mod key_tests;
#[cfg(test)]
mod loop_error_tests;
#[cfg(test)]
mod media_wait_tests;
#[cfg(test)]
mod memory_tests;
#[cfg(all(test, feature = "test-clock"))]
mod missing_helper_tests;
#[cfg(test)]
pub(crate) mod move_in_tests;
#[cfg(test)]
mod moved_here_tests;
#[cfg(test)]
mod new_heads_tests;
#[cfg(test)]
mod parked_tests;
#[cfg(test)]
mod pauses_tests;
#[cfg(test)]
mod plan_view_tests;
#[cfg(test)]
mod promote_tests;
#[cfg(test)]
mod queued_sign_in_tests;
#[cfg(test)]
mod read_cost;
mod reads;
#[cfg(test)]
mod reads_tests;
#[cfg(test)]
mod run_events_tests;
#[cfg(all(test, feature = "test-clock"))]
mod saved_reset_wait_tests;
#[cfg(test)]
mod send_disabled_tools_tests;
#[cfg(test)]
mod sign_in_probe_tests;
#[cfg(all(test, feature = "test-clock"))]
mod sign_in_schedule_tests;
#[cfg(test)]
mod spend_limit_samples;
#[cfg(test)]
mod status_tests;
#[cfg(test)]
mod subscribe_tests;
#[cfg(test)]
mod subscribed_heads_tests;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod timing_tests;
#[cfg(test)]
mod tool_calls_tests;
#[cfg(test)]
mod tool_changed_tests;
#[cfg(all(test, feature = "test-clock"))]
mod vault_wait_tests;

/// The account route `start`'s run was admitted under, as its config members keep it; `None` for a
/// run admitted without one. A member that doesn't decode reads as no route, which refuses every
/// join naming one rather than letting it through.
fn frozen_account_route(
    start: &broca_session_store::record::RunStart,
) -> Option<cortexkit_role_llm_runner::send::AccountRoute> {
    start
        .run_choices
        .as_ref()?
        .get("config")?
        .get("account_route")
        .and_then(|route| serde_json::from_value(route.clone()).ok())
}

/// A durable `RunStart` is the receipt for the send that started that run, queued or not.
pub(crate) fn turn_receipt(run_id: &RunId) -> cortexkit_role_llm_runner::send::Delivered {
    use cortexkit_role_llm_runner::send::{delivered_as, Delivered};
    Delivered::new(delivered_as::TURN).with_ref(run_id.0.clone())
}

//! Commands and outcomes shared by the session actors.
//!
//! `RetiredForCut` carries the session lease a retired actor hands to a cut.

use std::sync::Arc;
use std::time::Duration;

use broca_core::{payer_observation::PayerObservation, ReconciledRunState};
use broca_protocol::{
    request::SubmissionRequest, BindIdentity, BindPrincipal, BindScope, RunId, SubmissionId,
};
use broca_session_loop::session_payer::AcceptedPayerObservation;
use broca_session_store::codec::Id128;
use cortexkit_role_llm_runner::send::Delivered;
use tokio::sync::{mpsc, oneshot};

use crate::actor::RetiredForCut;
use crate::executor::RunKind;
use crate::send_list::SendListWait;

pub(crate) mod pre_user;

/// Deadline for the Interrupted seal write (log barriers, replay and index update), measured
/// from entry to shutdown sealing. Attempt handover and the aborted run's join spend this
/// time too, but the join itself is not timed out. Child teardown and the writer join retain
/// the session actor's registry slot and session lease until complete; only the registry's total
/// deadline bounds that wait.
pub(crate) const SHUTDOWN_SEAL_BOUND: Duration = Duration::from_secs(5);

/// How a send's run id was chosen. That decides whether a retry can repeat the run id, and what
/// the log records as the send's key.
#[derive(Debug, Clone, PartialEq)]
pub enum SendKey {
    /// The server minted a unique run id. The send can never repeat, so it pays for no identity
    /// digest and no lookup.
    Minted,
    /// An internal caller chose a stable run id. A retry with the same id is deduplicated, but
    /// there is no caller `send_id` to record.
    RunId,
    /// The caller supplied a `send_id`. A retry with the same key is
    /// deduplicated, and the key is written on the log record that carries the message.
    SendId(String),
    /// A keyed replacement whose original wire params are needed to compare exact repeats.
    SelectedTurn(Box<cortexkit_role_llm_runner::selected_turn::Request>),
}

impl SendKey {
    /// Whether a retry can repeat this send's run id, and so must be deduplicated.
    pub fn is_keyed(&self) -> bool {
        !matches!(self, Self::Minted)
    }

    /// The caller's `send_id`, when the run id came from one.
    pub fn send_id(&self) -> Option<&str> {
        match self {
            Self::SendId(send_id) => Some(send_id),
            Self::SelectedTurn(request) => Some(request.send_id()),
            Self::Minted | Self::RunId => None,
        }
    }
}

/// The fetch plan a `session.send` carried, as the serve layer checked it.
#[derive(Debug, Clone)]
pub struct SendPlan {
    /// The plan's identity: SHA-256 of its RFC 8785 bytes.
    pub identity: String,
    /// The manifest admission built from the plan's fetches. Present only when the session had
    /// no episode when the serve layer checked it; the actor freezes it only if the session
    /// still has none when the send is admitted.
    pub manifest: Option<Arc<broca_records::record::PlanManifest>>,
    /// The checked plan for an inherited model or a possible retry of the creating send. The
    /// actor checks model-bearing items after inheritance and distinguishes a changed model
    /// from a different fetch plan when a caller reuses the first key.
    pub model_check: Option<Arc<broca_fetch_plan::Plan>>,
}

/// An actor's answer to [`LineageCmd::CutLock`].
pub struct CutLockReply {
    /// Why the session cannot move now, or `None` when it is idle.
    pub busy: Option<String>,
    /// The actor's run id when it reports `run_active`.
    pub busy_run_id: Option<RunId>,
    /// Dropping or signalling this ends the cut's critical section for the actor.
    pub release: oneshot::Sender<()>,
    /// Set when an idle actor retired for a mutating cut: it closed its writer and will not
    /// resume when released.
    pub retired: Option<RetiredForCut>,
}

/// A send routed to a session actor, without its reply channel. Keeping the fields in one
/// cloneable value lets a route hand every channel attempt the same named fields.
#[derive(Clone)]
pub struct ActorSend {
    pub list_wait: SendListWait,
    pub session_class: Option<String>,
    pub retention: Option<u64>,
    pub stop_sequences_named: bool,
    pub conversation_key: Option<String>,
    /// The caller's informational title, recorded on the record the send writes.
    pub title: Option<String>,
    /// The assigned run ID. When the caller supplies a `send_id` instead, the actor
    /// looks up the original run or assigns a new one.
    pub run_id: Option<RunId>,
    pub request: Box<SubmissionRequest>,
    pub opening_agent_id: Option<broca_session_store::OpeningAgentId>,
    pub kind: RunKind,
    pub key: SendKey,
    pub skip_materialization: bool,
    /// Queue behind an active run (the default), steer into it, or interrupt it.
    pub delivery: broca_protocol::Delivery,
    /// The fetch plan the send carried, if any. Boxed so this value stays small enough to
    /// hand back whole in the registry's `Err` when the actor's channel is closed.
    pub plan: Option<Box<SendPlan>>,
    /// The send's `delivery_order` group, when it uses one (an ordered `delivery` list, a
    /// `dedupe_key` or an expiry). Such a send is always queued; see
    /// `broca_core::delivery_order`.
    pub order: Option<Box<broca_protocol::DeliveryOrder>>,
}

/// A payer observation and scope from the same authenticated owner bind. An actor observation
/// must use the verified handle; a closed observation must use the corresponding closed read.
#[doc(hidden)]
pub struct OwnerPayerObservation {
    pub principal: BindPrincipal,
    pub presented: BindScope,
    pub observation: PayerObservation,
    pub session_id: Id128,
    pub identity: BindIdentity,
}

/// An owner observation accepted at the actor's mailbox boundary.
#[doc(hidden)]
pub struct AcceptedOwnerPayerObservation {
    pub(crate) principal: BindPrincipal,
    pub(crate) presented: BindScope,
    pub(crate) observation: AcceptedPayerObservation,
    pub(crate) session_id: Id128,
    pub(crate) identity: BindIdentity,
}

/// A session-local acknowledgement, never authority to spend.
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use]
pub enum OwnerPayerReply {
    /// The binding is synced. Different ordinary payers can match without changing the owner.
    Matched,
    /// A new or existing lock is synced.
    Locked,
    /// This bind can't change who pays, so nothing was compared or stored. Either no admitted run
    /// has recorded the chat's scope yet, and the first scoped send reads the payer itself, or it
    /// is [`PayerObservationStatus::NothingToCompare`].
    ///
    /// [`PayerObservationStatus::NothingToCompare`]: broca_session_loop::session_payer::PayerObservationStatus::NothingToCompare
    NothingToCompare,
    ParentPending,
    ParentEnded,
    ScopeEnded,
    Uncertain,
    Unverified,
    /// The request was ineligible. No information about the binding is disclosed.
    Refused,
    /// Retention passed its deadline before the closed confirmation could finish.
    Expired {
        expired_at_ms: u64,
    },
    PolicyDeleted,
    /// The target was no longer current, the submission deadline elapsed, or the mailbox was
    /// full. Nothing was enqueued.
    NotAccepted,
    /// The mailbox was closed or the actor did not acknowledge the decision. Never re-routed
    /// or retried; this does not prove that a decision in progress stored nothing.
    Closed,
    /// The durable outcome is not confirmed.
    LocalFailure,
}

/// A command to a session actor. Each carries a reply channel. Commands that can be re-routed
/// get a `Reopen` reply on an idle close; an owner payer observation stays with this actor.
pub enum LineageCmd {
    #[doc(hidden)]
    ObserveOwnerPayer {
        request: Box<AcceptedOwnerPayerObservation>,
        reply: oneshot::Sender<OwnerPayerReply>,
    },
    /// Pause dispatch while the cut holds its actor critical section. The reply
    /// carries a release channel whose drop also unblocks a cancelled operation.
    /// A mutating cut may instead retire an idle actor; see
    /// [`crate::registry::CutLockMode`].
    CutLock {
        reply: oneshot::Sender<CutLockReply>,
        mode: crate::registry::CutLockMode,
    },
    RepairRetention {
        reply: oneshot::Sender<Result<(), String>>,
    },
    /// Boot recovery. A run paused for the restart may still be waiting for the modules it
    /// depends on (its tool providers, routing, the vault) to register again before it continues.
    ResumeRestart {
        reply: oneshot::Sender<Result<RestartRecovery, String>>,
    },
    /// A late result for one of this session's provider-held calls was deposited in its
    /// waiting slot. A run paused on held calls is resumed into its original batch so it can
    /// take it; a live run's batch takes it where it waits. Never re-sends the held call.
    ResumeHeld {
        reply: oneshot::Sender<Result<(), String>>,
    },
    #[doc(hidden)]
    AcceptHeldResult {
        entry: Box<crate::held_slots::HeldIntake>,
        reply: oneshot::Sender<Result<crate::held_slots::HeldIntakeDecision, String>>,
    },
    /// The final result of a call that was handed back, through its post-tool hooks and the cut,
    /// for the notice that brings it into the chat.
    #[doc(hidden)]
    SettleLateResult {
        call_key: String,
        result: broca_core::UncutResult,
        reply: oneshot::Sender<Result<broca_protocol::ToolResult, String>>,
    },
    /// Freeze the session for a move to another harness, or lift such a freeze.
    HarnessMove {
        caller: crate::harness_move::MoveCaller,
        request: Box<crate::harness_move::MoveRequest>,
        reply: oneshot::Sender<crate::harness_move::MoveOutcome>,
    },
    /// Start a run now (idle) or durably queue it (active). The send's payload stays boxed in
    /// [`ActorSend`] because it is much larger than the other command variants.
    Send {
        send: ActorSend,
        reply: oneshot::Sender<SendOutcome>,
    },
    #[doc(hidden)]
    SendWithFirstPayer {
        send: Box<ActorSend>,
        first_payer: crate::billing_owner::LinkedOwnerRoute,
        reply: oneshot::Sender<SendOutcome>,
    },
    /// Durably import a provider-free synthetic episode on the session writer.
    Import {
        request: Box<broca_core::ImportRequest>,
        reply: oneshot::Sender<ImportOutcome>,
    },
    /// A command served only for a session in the session store: a file-source import, or
    /// installing the compaction provider's first view (see `store_import`).
    Store {
        command: crate::store_import::StoreCommand,
        reply: oneshot::Sender<crate::store_import::StoreOutcome>,
    },
    /// A read of a session kept in the session store, which its store actor answers from the
    /// session it holds (see `store_reads`). The legacy actor holds no such session: it answers
    /// `Reopen`, and the reader reads the session as stored.
    StoreRead {
        request: Box<crate::store_reads::StoreReadRequest>,
        reply: oneshot::Sender<crate::store_reads::StoreReadOutcome>,
    },
    /// An owner changing the working folder needs the outcome of an earlier start.
    /// Unlike `StoreRead`, this command must not pass a start still being admitted.
    HeadAfterStart {
        reply: oneshot::Sender<crate::store_reads::StoreReadOutcome>,
    },
    /// Cancel a run by id. A boundary request preserves the in-flight step and tool batch.
    Cancel {
        run_id: RunId,
        at: broca_records::record::RunCancelAt,
        reply: oneshot::Sender<CancelOutcome>,
    },
    CancelFrom {
        run_id: RunId,
        at: broca_records::record::RunCancelAt,
        reason: Option<String>,
        principal: Option<broca_protocol::BindPrincipal>,
        scope: broca_protocol::SendScope,
        reply: oneshot::Sender<CancelOutcome>,
    },
    /// End the active or paused run and start no other until the request is over (see
    /// [`crate::stop_all`]). Answered once the run's end is stored.
    StopAll(Box<crate::stop_all::Ask>),
    /// Retract a still-pending queued submission (durable tombstone). Replies the outcome.
    Retract {
        submission_id: broca_protocol::SubmissionId,
        reply: oneshot::Sender<RetractOutcome>,
    },
    /// Move a queued send into the running turn. A closing actor drops the reply, and the caller asks
    /// the next one.
    Promote {
        ask: Box<crate::promote::Ask>,
        reply: oneshot::Sender<crate::promote::Answer>,
    },
    /// Confirm a plan, or open the first one without starting a turn.
    SessionAdopt {
        request: Box<cortexkit_role_llm_runner::adopt::AdoptRequest>,
        principal: Option<broca_protocol::BindPrincipal>,
        scope: Box<broca_protocol::SendScope>,
        opening: Option<crate::adopt::OpeningPlan>,
        output_refs: bool,
        reply: oneshot::Sender<
            Result<cortexkit_role_llm_runner::adopt::AdoptReply, crate::adopt::AdoptError>,
        >,
    },
    /// Accept a mid-session plan change, durable before its reply. The manifest was fetched
    /// by the serve layer with the same admission code as a first send. Applies at the run
    /// start selected by its policy, or at an eligible later step for `notes_until_rebuild`
    /// on a session declaring `mid_run_apply`.
    SessionRefresh {
        generation: u64,
        policy: String,
        manifest: Box<broca_records::record::PlanManifest>,
        /// The providers the refresh asked to read afresh (llm-runner `refetch`), empty when
        /// it named none; part of what an identical repeat repeats.
        refetch: Vec<String>,
        /// The owner's note on a changed system text, under `notes_until_rebuild` only; part of
        /// what an identical repeat repeats.
        system_note: Option<String>,
        model_change: crate::model_change::RefreshChoice,
        reply: oneshot::Sender<SessionRefreshOutcome>,
    },
    /// Change when the pending plan takes effect, durable before its reply. Idempotent on `send_id`.
    SessionRefreshPolicy {
        generation: u64,
        policy: String,
        send_id: String,
        reply: oneshot::Sender<SessionRefreshPolicyOutcome>,
    },
    /// Drop the frozen prefix and apply any pending change at the next run, durable before
    /// its reply. Idempotent on `send_id`.
    SessionFlushPrefix {
        send_id: String,
        reply: oneshot::Sender<SessionFlushPrefixOutcome>,
    },
    /// `session.release` (llm-runner `session_retention`) from the attested `principal`.
    Release {
        principal: Option<broca_protocol::BindPrincipal>,
        scope: broca_protocol::SendScope,
        expect: Option<cortexkit_role_llm_runner::session_retention::ReleaseExpect>,
        reply: oneshot::Sender<ReleaseOutcome>,
    },
    /// Report the actor's current status.
    Status {
        reply: oneshot::Sender<LineageStatus>,
    },
    /// Estimate what the session holds in memory, by holder, for `memory.report`: the
    /// session-store actor walks the holders now and answers with their sizes.
    MemoryReport {
        reply: oneshot::Sender<crate::memory_report::MemoryAnswer>,
    },
    /// Resolve a SPECIFIC run_id's lifecycle state: live actor → durable index terminal →
    /// log reconciliation when the index still says Active or has no row. `None` means the
    /// run_id is unknown to this session.
    RunState {
        run_id: RunId,
        reply: oneshot::Sender<Result<Option<ReconciledRunState>, String>>,
    },
    /// Attach a control-stream subscriber from `from`. The actor runs the small
    /// registration and durable-head barrier step and spawns the off-actor replay task; `reply`
    /// acks once attached (so the caller knows the barrier was taken).
    Subscribe {
        from: crate::fanout::FromCursor,
        /// Resolve `from` against the attach barrier's durable head instead of replaying history.
        live: bool,
        /// The subscriber opted in to block order, so a block's announcement reaches it before
        /// a control event that names the block or ends its message.
        mode: crate::fanout::SubscribeMode,
        sink: mpsc::Sender<crate::fanout::Delivery>,
        reply: oneshot::Sender<SubscribeOutcome>,
    },
    /// Warm the session's prompt cache by re-sending its most recent model request shaped to
    /// generate nothing. `lineage_id`, when given, must name the session's current lineage.
    Warm {
        lineage_id: Option<String>,
        /// Internal cache maintenance; never set by the public `session.warm` route.
        idle_auto: bool,
        reply: oneshot::Sender<WarmOutcome>,
    },
    /// A durable compaction view/notice or effective model-window change may unblock the
    /// pending head. Refresh its admission snapshot before trying the drain again.
    CompactionChanged {
        reply: oneshot::Sender<Result<(), String>>,
    },
    ApplyCompaction {
        ready: broca_core::compaction_provider::notice::ViewReady,
        reply: oneshot::Sender<Result<bool, String>>,
    },
    CompactionV2 {
        caller: Option<String>,
        method: String,
        params: Box<serde_json::value::RawValue>,
        reply: oneshot::Sender<
            Result<
                Box<serde_json::value::RawValue>,
                broca_core::compaction_v2::protocol::wire::Refusal,
            >,
        >,
    },
    /// Test-only: panic inside the actor task (exercises `ActorExitGuard`).
    #[cfg(test)]
    PanicInActor,
}

/// Whether startup can leave request-shape preparation to a restarted run.
#[derive(Clone, Copy, Debug)]
pub enum RestartRecovery {
    NotResumed,
    PendingRoutes,
    Continued,
}

#[derive(Debug, Clone, PartialEq)]
pub enum ImportOutcome {
    SessionMoving { cut_id: String },
    SessionMoved { holder: Option<String> },
    Imported(broca_core::ImportOutcome),
    Busy,
    Reopen,
    Error(broca_core::ImportError),
}

#[derive(Debug, Clone, PartialEq)]
pub enum SendOutcome {
    /// The send isn't decided yet: it first waits for the model list or for an earlier send that
    /// does (see `send_list`). The registry waits and sends it to the actor again.
    WaitsForList,
    /// A send asks the session store for `feature`, which it doesn't serve: refused
    /// `not_served_on_new_storage`, permanent, with nothing written.
    NotServedOnNewStorage {
        feature: &'static str,
    },
    CredentialsUnavailable,
    CredentialAmbiguous {
        credential: String,
        candidate_ids: Vec<String>,
    },
    RouteDecisionFixed,
    AccountRouteFixed,
    HarnessFrozen,
    SessionMoving {
        cut_id: String,
    },
    SessionMoved {
        holder: Option<String>,
    },
    SessionArchived {
        archive: String,
    },
    RetentionInvalid(crate::retention::InvalidRetention),
    /// Refused for the send's storage policy, or because the session was released.
    RetentionRefused(crate::retention::policy::Refusal),
    SessionClassInvalid(String),
    InputTokenBudgetInvalid(String),
    ServiceTierInvalid {
        reason: &'static str,
        message: String,
    },
    ContextCeiling(broca_protocol::ContextCeilingDetail),
    /// The send's `structured_output` was refused before anything was written; `field` is the
    /// offending member path the role contract names.
    StructuredOutputInvalid {
        field: String,
    },
    VariantUnsupported(broca_core::run::VariantRefusal),
    /// The send's reasoning mode can't run on its model and route, or a prerequisite of the
    /// mode couldn't be read just now; nothing was written.
    ReasoningModeRefused(broca_core::run::ReasoningModeRefusal),
    ProviderUrlUnresolved(broca_core::run::ProviderUrlUnresolved),
    ProviderNotSignedIn(broca_core::run::ProviderNotSignedIn),
    ModelUnknown(broca_core::run::ModelUnknown),
    Upload(broca_core::media_uploads::UploadError),
    MediaTooLarge(cortexkit_role_llm_runner::errors::MediaTooLargeDetail),
    /// The send started or joined an active run.
    Active {
        run_id: RunId,
        /// A `turn` receipt when the send started its own run. For a steer, the receipt is
        /// absent until a model step has rendered its message (see `steer_delivery`).
        delivered: Option<Delivered>,
    },
    /// A retry with the same send identity and payload names a run whose finish reason
    /// is already recorded in the durable run index or the log.
    Finished {
        run_id: RunId,
        reason: broca_protocol::RunFinishReason,
        /// The recorded delivery receipt, as on `Active`.
        delivered: Option<Delivered>,
    },
    /// This prompt was durably queued. Carries the assigned
    /// `submission_id` so the caller can later retract it.
    Pending {
        submission_id: broca_protocol::SubmissionId,
        /// A restart wait when this send would otherwise start its run.
        send_awaits: Option<Box<cortexkit_role_llm_runner::awaits::RunAwaits>>,
    },
    /// The actor is closing — re-route through the registry (re-open).
    Reopen,
    /// A deterministic send identity names a queued submission that was durably retracted.
    Retracted {
        submission_id: broca_protocol::SubmissionId,
    },
    /// The chat was replaced, and the message may have run in the displaced copy.
    ReplacedChatOutcomeUnknown,
    /// A deterministic send identity was reused for a request whose frozen payload differs.
    SendIdReuse {
        differing: &'static str,
    },
    /// A selected turn could not prove that the earlier send reached neither a host nor a model.
    ReplacedSendUnproven {
        send_id: String,
    },
    /// A joining steer named a setting the active run cannot change. Nothing was written.
    SteerSettingsConflict {
        field: &'static str,
    },
    /// Starting/queuing failed durably with a permanent error.
    Error(String),
    /// An admission failure whose typed cause determines the caller's remedy.
    ClassifiedError {
        reason: String,
        class: broca_protocol::ErrorClass,
    },
    /// The send was refused because the module is stopping; it did nothing (see
    /// [`crate::serve::ServeError::ModuleStopping`]).
    ModuleStopping(crate::serve::StoppingAt),
    /// Admission failed before any durable write because a dependency is temporarily unavailable.
    Transient(String),
    /// The model list may not be used; nothing was written, and the caller may send again.
    CatalogWithdrawn(broca_core::run::CatalogWithdrawn),
    BillingOwner(broca_core::payer_observation::PayerFailure),
    PayerUndelivered {
        submission_id: broca_protocol::SubmissionId,
        reason: &'static str,
    },
    /// The routing module refused to choose a provider account; nothing was written.
    AccountSelectionRefused(broca_core::AccountSelectionRefusal),
    /// The routing module gave no usable account decision; nothing was written. Transient.
    RoutingUnavailable(broca_core::RoutingUnavailable),
    /// The owner check refused the send (a different identity, no stamp on a scoped session,
    /// an adoption the session's history does not allow, or a daemon without scopes). Nothing
    /// was written, and the same send meets the same refusal again.
    ScopeRefused(broca_core::ScopeRefusal),
    /// The send would freeze or adopt its stamped scope, but the session is busy: a run is
    /// active or submissions are queued, and a queued send cannot freeze a scope because its
    /// episode starts later. Nothing was written; the caller retries once the session is idle.
    ScopeFreezeBusy {
        reason: ScopeFreezeBusyReason,
        run_id: Option<RunId>,
    },
    /// A new message (not the paused run's own retry, and not an interrupt) arrived while the
    /// session's last run is paused: there is no running turn to join. Nothing was written.
    Paused {
        run_id: RunId,
        reason: broca_protocol::PauseReason,
        /// The recorded delivery receipt, as on `Active`.
        delivered: Option<Delivered>,
    },
    RunPaused {
        run_id: RunId,
        reason: broca_protocol::PauseReason,
    },
    /// The send's fetch plan, or a member it carried beside a frozen plan, was refused. Nothing
    /// was written.
    PlanRefused(broca_fetch_plan::Refusal),
    /// The imported view was sealed for different destination settings.
    MoveModelMismatch(serde_json::Value),
    /// A send using the `delivery_order` group was refused before anything was written: `code`
    /// names why (`sender_not_permitted`, `idle_start_not_granted`, or `invalid_params` for a
    /// list that can never be delivered or an expiry already past, with `field` naming it).
    DeliveryRefused {
        code: &'static str,
        field: &'static str,
        message: String,
    },
    /// A template send whose `part_tag` slot names a part the transcript does not show with a
    /// number, refused `template_part_gone` before anything was written. `slot` names the slot.
    TemplatePartGone {
        slot: String,
    },
    /// A retry of a queued send that ended undelivered: replaced by a newer send under its
    /// dedupe key, expired, or its model list could not be used when its run was due.
    SendEnded {
        submission_id: broca_protocol::SubmissionId,
        reason: broca_records::record::SendEndReason,
    },
    /// Spending refused this send before its run started. The wire outcome is derived from
    /// the paired run error, without a new stored send-end reason.
    SpendingRefusalEnded {
        submission_id: SubmissionId,
        reason: &'static str,
        cause: Option<&'static str>,
        detail: Option<Box<serde_json::Value>>,
    },
    /// An input hook refused a steer or queued send before any durable write or interrupt.
    PreUserUnavailable {
        provider: String,
    },
}

/// Why a send that would freeze or adopt a scope has to wait.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScopeFreezeBusyReason {
    RunActive,
    QueueNonempty,
}

#[derive(Debug, Clone, PartialEq)]
pub enum SubscribeOutcome {
    /// Attached: the barrier was taken and the off-actor replay task started.
    Attached,
    /// The actor is closing — re-route through the registry (re-open).
    Reopen,
    /// Attaching failed (a log barrier error while taking the durable head seq).
    Error(String),
}

/// How a `session.warm` ended.
#[derive(Debug, Clone, PartialEq)]
pub enum WarmOutcome {
    BillingOwner(broca_core::payer_observation::PayerFailure),
    SessionMoving {
        cut_id: String,
    },
    SessionMoved {
        holder: Option<String>,
    },
    /// The provider answered the warm; its record is in the log.
    Warmed(broca_wire::WarmReply),
    /// Refused with a typed body. Every refusal but `warm_failed` sent nothing.
    Refused(broca_wire::WarmRefusal),
    /// The actor is closing — re-route through the registry (re-open).
    Reopen,
    /// Nothing was sent: a dependency failed and a retry may succeed.
    Transient(String),
    /// Nothing was sent: the session's log could not be read or written.
    Error(String),
}

#[derive(Debug, Clone, PartialEq)]
pub enum CancelOutcome {
    ScopeRefused(broca_core::ScopeRefusal),
    Error(String),
    SessionMoving { cut_id: String },
    SessionMoved { holder: Option<String> },
    Ack,
    NotActive,
    Reopen,
}

#[derive(Debug, Clone, Copy)]
pub enum CancelAuthority {
    Owner,
    Sender,
}

#[derive(Debug, Clone, PartialEq)]
pub enum RetractOutcome {
    SessionMoving {
        cut_id: String,
    },
    SessionMoved {
        holder: Option<String>,
    },
    /// The submission was pending and is now retracted (a durable tombstone was written).
    Retracted,
    /// The submission was already consumed into a run — too late to retract.
    AlreadyStarted,
    /// No such pending submission (unknown id, or already retracted).
    NotPending,
    /// The actor is closing — re-route through the registry (re-open).
    Reopen,
    /// Writing the retract tombstone failed durably.
    Error(String),
}

/// The actor accepted a `session.refresh` and made it durable before its reply.
#[derive(Debug, Clone, PartialEq)]
pub enum SessionRefreshOutcome {
    Accepted {
        run_in_progress: bool,
        applies_from_next_run: bool,
        model_from: Option<broca_session_store::record::ModelMoment>,
    },
    Refused(crate::serve::SessionChangeError),
    Reopen,
    Error(String),
}

/// The actor changed when the pending plan takes effect.
#[derive(Debug, Clone, PartialEq)]
pub enum SessionRefreshPolicyOutcome {
    Changed,
    Refused(crate::serve::SessionChangeError),
    Reopen,
    Error(String),
}

/// The actor flushed the frozen prefix.
#[derive(Debug, Clone, PartialEq)]
pub enum SessionFlushPrefixOutcome {
    Flushed { pending_generation: Option<u64> },
    Reopen,
    Error(String),
}

/// How the actor answered a `session.release`.
#[derive(Debug, Clone, PartialEq)]
pub enum ReleaseOutcome {
    /// The release is recorded: `Pending` until the session is deleted, `Deleted` when this call
    /// deleted it before answering.
    Released(cortexkit_role_llm_runner::session_retention::ReleaseState),
    /// The caller isn't the principal that made the session's first send.
    NotOwner(Box<broca_core::OwnerMismatch>),
    /// The session's first send recorded no principal, and the caller presented one: no
    /// caller with an identity owns the session.
    Unowned,
    RevisionChanged(Box<broca_wire::HeadResponse>),
    RunActive(cortexkit_role_llm_runner::session_retention::RunActiveState),
    /// The session was left, and a reference to its messages may be held elsewhere.
    PartInUse,
    Reopen,
    Error(String),
}

#[derive(Debug, Clone, PartialEq)]
pub enum LineageStatus {
    Idle,
    Active {
        run_id: RunId,
        step: u64,
    },
    /// A run paused for sign-in whose probe is still deciding whether to resume it. Callers
    /// outside the actor see it as the paused run it still is (`session.status` answers idle);
    /// the actor tells it apart so a caller that must wait for the decision can.
    Probing,
    Closing,
}

/// How a send with a legacy string `delivery` is admitted.
pub(crate) enum StringSender {
    /// The session's owner, or a caller the plan does not name: admitted as before.
    Owner,
    /// A plan-named sender's `queue` or `steer`, admitted and delivered as the list it stands
    /// for.
    AsOrder(broca_protocol::DeliveryOrder),
    /// A plan-named sender's granted `interrupt`, continuing under this frozen principal.
    Interrupt(broca_protocol::BindPrincipal),
}

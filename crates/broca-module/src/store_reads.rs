//! Reads of a session kept in the session store, answered without reloading the session.
//!
//! A read used to load the session read-only (`Session::view`) on every call: the whole open log
//! read, authenticated and folded again, which on a long open log costs far more than the read.
//! Reads now come from one of three places:
//!
//! - **The open session's actor.** When the registry holds the session's store actor open, the
//!   read is a command to it ([`StoreReadRequest`]), answered from the actor's live session by
//!   borrow between its other commands. A run writes through the actor's client, so a read never
//!   waits on a model step. The actor answers only from durable state: a read that arrives after
//!   a batch appended without a barrier makes the log durable first, once, with a claim frame
//!   (`Session::sync`); a sync that fails refuses the read, transient,
//!   `durability_flush_failed`. The actor answers from memory only (`Session::in_memory`): it
//!   never reads storage for a read.
//! - **History the actor doesn't hold.** A read that needs sealed history, or a run's records
//!   the actor no longer keeps, comes back as the session's position: its head version, its open
//!   log and the log's durable length ([`StoreReadOutcome::Stored`]). The caller reads the
//!   session as it stood there itself (`Session::view_at`). Sealed objects never change and the
//!   durable part of an open log only grows, so what it reads is what the actor would have read.
//! - **A closed session.** Its view, loaded at the session's current position, is kept in a
//!   bounded cache ([`ViewCache`]) and served again until the session moves on.
//!
//! Every path runs the same read ([`execute`]) over the session it got, so a read answers the
//! same wherever it was served from.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use broca_protocol::{BindPrincipal, RunId};
use broca_session_loop::parts::Parts;
use broca_session_store::backend::{LocalBackend, SessionBackend};
use broca_session_store::session::{
    NamedMedium, Position, Session, SessionError, SessionView, StoredEntry,
};

use crate::serve::ServeError;
use crate::store_status::{MediaReadGeneration, SettledRuns};

pub(crate) mod media_index;
#[cfg(test)]
pub(crate) mod media_tests;
pub mod media_timing;
pub(crate) mod query;
pub mod turn;

#[cfg(test)]
pub(crate) mod media_read_pause {
    use std::sync::Arc;
    use tokio::sync::Notify;

    #[derive(Clone, Copy, PartialEq, Eq)]
    pub(crate) enum Phase {
        BeforeLookup,
        LoadingSaved,
        BeforeKeep,
        /// A read holds the copy that an actor handed out and hasn't read from it yet, and again
        /// when reading from it has failed.
        Copy,
    }

    tokio::task_local! {
        pub(crate) static PAUSE: (Phase, Arc<Notify>, Arc<Notify>);
    }

    pub(crate) async fn at(phase: Phase) {
        let resume = PAUSE.try_with(|(at, reached, resume)| {
            (*at == phase).then(|| {
                reached.notify_one();
                Arc::clone(resume)
            })
        });
        if let Ok(Some(resume)) = resume {
            resume.notified().await;
        }
    }
}

/// A read of a session kept in the session store.
#[derive(Debug, Clone)]
pub enum StoreReadRequest {
    /// `run.admission` for one run's frozen start.
    RunAdmission(RunId),
    /// `run.status` for one run.
    RunStatus(RunId),
    /// `run.status` as the wire answers a run id, which may name a queued send.
    RunStatusReply(RunId),
    /// `run.result`.
    RunResult(RunId),
    /// `run.tool_calls`.
    RunToolCalls(cortexkit_role_llm_runner::tool_calls::ToolCallsRequest),
    /// `send.status` and `session.send_status`.
    SendStatus {
        assigned: Option<RunId>,
        send_id: String,
        principal: Option<BindPrincipal>,
        /// Preserve the live read's sender list for a final caller-visible miss only.
        include_replaced: bool,
        /// A live chat found after a provisional absent hit needs its own read admission.
        recheck_access: bool,
    },
    /// `session.head`, as the session alone decides it.
    Head,
    ModelChangeCosts(
        Box<cortexkit_role_llm_runner::head_selection::PlanModel>,
        Option<BindPrincipal>,
    ),
    /// A `session.read` page.
    Page(PageRequest),
    /// A page of entries, as `session.entries` reads them: up to `limit` from ordinal `from`.
    Entries { from: u64, limit: usize },
    /// Internal authorization only: ownership without forcing pending records durable.
    AuthorizationOwnership,
    /// The smaller ownership projection used by authorization checks.
    AuthorizationChecks,
    /// The chat's own scope, only when its recorded payer was linked.
    LinkedScope,
    /// Internal reader-policy admission, without page work or an actor recovery.
    AuthorizationRead(crate::reader_admission::ReadAccess),
    /// Internal authorization only: the immutable sender of a queued submission.
    AuthorizationSubmissionSender(String),
    /// One `compaction-runner/v1` operation (see `store_entries::serve_compaction`), for the
    /// session `key` and the daemon-attested route `caller`.
    Compaction {
        key: broca_protocol::BindIdentity,
        caller: Option<String>,
        method: String,
        params: Box<serde_json::value::RawValue>,
    },
    /// What `session.history` reads about the session besides its pages, resolving the message
    /// `mid` names when it names one (see `store_entries::HistoryHead`).
    HistoryHead { mid: Option<String> },
    /// The medium with digest `sha256` that a record of the session names, with its bytes, as
    /// `session.media_read` serves it.
    Media {
        sha256: String,
        generation: MediaReadGeneration,
    },
    /// An upload link and fresh bytes, from the current chat part only.
    UploadLink(crate::upload_links::UploadTag),
    /// Where part number `tag` sits, for output references (see
    /// `store_output_refs::tag_location`).
    TagLocation(u64),
    /// The compaction view the model step that wrote message `ordinal` (counting from 0) was
    /// rendered under, for output references (see `store_output_refs::writing_view`).
    WritingView { ordinal: u64 },
    /// Whether the request that wrote message `reply` (counting from 0) showed part number `tag`
    /// of an imported message, for output references (see `store_output_refs::request_showed`).
    RequestShowed { reply: u64, tag: u64 },
    /// The plan manifest run `run_id` was admitted under, for output references (see
    /// `store_output_refs::run_manifest`).
    RunManifest(RunId),
    /// The namespace of output references: the source log's lineage after conversion, otherwise
    /// the store incarnation. It is independent of the public history cursor's incarnation.
    OutputRefNamespace,
    /// What a plan-change op's preflight reads about the session, for a request naming
    /// `generation` and `send_id` (see `store_plan_change::change_read`).
    PlanChange {
        generation: Option<u64>,
        send_id: Option<String>,
    },
    /// The plan identities a later send's plan is checked against once the session took a
    /// refresh (see `store_plan_change::identities`).
    PlanIdentities,
    /// What `session.baseline` reports, before its owner check and cache declaration (see
    /// `store_plan_change::baseline`).
    Baseline,
    /// The applied manifest and dated requests under it, without opening an actor.
    PlanView,
    /// The ledger records the late-results intake classifies the provider-held calls named by
    /// `call_keys` by (see `late_results_puller::stored::held_call_records`). Broca reads it for
    /// itself, for no caller.
    HeldCalls { call_keys: Vec<String> },
    /// Where the session stands, for a read that runs its own code over the session as stored
    /// (`StoreRuntime::durable_view`), counted in the memory report under the name it carries.
    /// An actor answers it like any caller read, after making its records durable, so the
    /// position it names is durable.
    DurableView(&'static str),
}

impl StoreReadRequest {
    /// Reads that can reuse immutable run facts once a closed session's position is verified.
    pub(crate) fn parked_run(&self) -> Option<&RunId> {
        match self {
            Self::RunAdmission(run) | Self::RunStatus(run) | Self::RunStatusReply(run) => Some(run),
            _ => None,
        }
    }

    /// Authorization for a closed session uses projected owner, plan and send receipt facts.
    pub(crate) fn keeps_authorization(&self) -> bool {
        matches!(
            self,
            Self::AuthorizationOwnership
                | Self::AuthorizationChecks
                | Self::AuthorizationRead(_)
                | Self::LinkedScope
        )
    }

    pub(crate) fn is_authorization(&self) -> bool {
        matches!(
            self,
            Self::AuthorizationOwnership
                | Self::AuthorizationChecks
                | Self::AuthorizationSubmissionSender(_)
                | Self::AuthorizationRead(_)
                | Self::LinkedScope
        )
    }

    /// Whether a session that was left still answers it: what became of a message sent to it or
    /// of a run in it, and who may ask. Everything else is refused, the chat's messages too.
    pub(crate) fn answers_when_left(&self) -> bool {
        self.is_authorization()
            || matches!(
                self,
                Self::SendStatus { .. }
                    | Self::RunStatus(_)
                    | Self::RunStatusReply(_)
                    | Self::RunResult(_)
            )
    }

    /// Whether an actor that can't answer it from memory hands out a copy of its session for it.
    /// These are the reads that ask for older history, and whose reply says when it failed (see
    /// [`StoreReadReply::failed`]).
    pub(crate) fn takes_copy(&self) -> bool {
        matches!(
            self,
            Self::Page(_)
                | Self::RunStatus(_)
                | Self::RunStatusReply(_)
                | Self::RunResult(_)
                | Self::SendStatus { .. }
                | Self::Media { .. }
                | Self::TagLocation(..)
        )
    }

    /// Whether broca reads it for itself: it needs durable records like a caller's read, but
    /// no subscribe cursor comes with its answer, so it doesn't seed the subscriber projection.
    pub(crate) fn is_internal(&self) -> bool {
        matches!(
            self,
            Self::HeldCalls { .. } | Self::UploadLink(_) | Self::ModelChangeCosts(..)
        )
    }

    pub(crate) fn is_model_costs(&self) -> bool {
        matches!(self, Self::ModelChangeCosts(..))
    }

    /// The read's name, as the memory report counts the closed-session views it loads.
    pub(crate) fn name(&self) -> &'static str {
        match self {
            Self::RunAdmission(_) => "run.admission",
            Self::RunStatus(_) | Self::RunStatusReply(_) => "run.status",
            Self::RunResult(_) => "run.result",
            Self::RunToolCalls(_) => "run.tool_calls",
            Self::SendStatus { .. } => "send_status",
            Self::Head => "session.head",
            Self::ModelChangeCosts(..) => crate::model_change::COSTS_METHOD,
            Self::Page(_) => "session.read",
            Self::Entries { .. } => "session.entries",
            Self::AuthorizationOwnership | Self::AuthorizationChecks => "authorization.ownership",
            Self::AuthorizationRead(_) => "authorization.read",
            Self::LinkedScope => "authorization.linked_scope",
            Self::AuthorizationSubmissionSender(_) => "authorization.sender",
            Self::Compaction { .. } => "compaction",
            Self::HistoryHead { .. } => "session.history",
            Self::Media { .. } => "session.media_read",
            Self::UploadLink(_) => "upload_link",
            Self::TagLocation(_)
            | Self::WritingView { .. }
            | Self::RequestShowed { .. }
            | Self::OutputRefNamespace
            | Self::RunManifest(_) => "output_refs",
            Self::PlanChange { .. } | Self::PlanIdentities => "plan_change",
            Self::Baseline => "session.baseline",
            Self::PlanView => "session.plan_view",
            Self::HeldCalls { .. } => "held_calls",
            Self::DurableView(reason) => reason,
        }
    }
}

/// What a `session.read` page asks of the session itself.
#[derive(Debug, Clone, Default)]
pub struct PageRequest {
    /// Serve the page only while the session's history version is this one.
    pub history_version: Option<u64>,
    /// Start after the message with this id.
    pub after_mid: Option<String>,
    /// Start at this ordinal, counting from 1; the newest page without one.
    pub from_ordinal: Option<u64>,
    pub limit: Option<u64>,
    /// What the read opts into: each message's display facts, the latest run's tools, and each
    /// assistant message's Rich UI stamp, reply method and end-of-turn word.
    pub include_display_facts: bool,
    pub include_tools: bool,
    pub include_rich_ui: bool,
    pub include_reply_method: bool,
    pub include_turn_end_word: bool,
    /// The reader knows pages of closed rows, which another module wrote (see `chat_parts`).
    pub include_sealed: bool,
    /// Leave out what only a row that came with its chat says beside its message. An export adds
    /// that itself, since it names a part by its position and not as a page does.
    pub without_imported_facts: bool,
    /// The first message of the longer page that this one is a step of (see
    /// `SessionReadRequest::page_from`).
    pub page_from: Option<u64>,
}

impl PageRequest {
    /// What `req` asks of the session itself.
    pub fn of(req: &crate::serve::SessionReadRequest) -> Self {
        Self {
            history_version: req.history_version,
            after_mid: req.after_mid.clone(),
            from_ordinal: req.from_ordinal,
            limit: req.limit,
            include_display_facts: req.include_display_facts,
            include_tools: req.include_tools,
            include_rich_ui: req.include_rich_ui,
            include_reply_method: req.include_reply_method,
            include_turn_end_word: req.include_turn_end_word,
            include_sealed: req.include_sealed,
            without_imported_facts: false,
            page_from: req.page_from,
        }
    }
}

/// A `session.read` page and what the reply says about the session beside it.
pub struct PageAnswer {
    /// The reply as far as the session decides it (see `store_read::page`).
    pub response: broca_wire::SessionReadResponse,
    /// Where the page started, counting from 0; `None` for the newest page.
    pub from_ordinal: Option<u64>,
}

/// The answer to a [`StoreReadRequest`] of the same name.
pub enum StoreReadReply {
    RunAdmission(Result<Option<broca_wire::RunAdmissionResponse>, ServeError>),
    RunStatus(Result<broca_wire::RunStatusResponse, ServeError>),
    RunStatusReply(Result<broca_wire::RunStatusReply, ServeError>),
    RunResult(Result<broca_wire::RunResultResponse, ServeError>),
    RunToolCalls(Result<cortexkit_role_llm_runner::tool_calls::ToolCallsPage, ServeError>),
    SendStatus(Result<broca_wire::SendReplyWire, ServeError>),
    /// An ordinary unknown send, with the facts needed if this read is accepted as final.
    SendStatusMiss {
        chat: broca_session_store::head::SessionTriple,
        stored_name: crate::store_status::outgoing::StoredName,
        senders: Vec<cortexkit_role_llm_runner::delivery_order::PlanSender>,
    },
    Head(Result<Box<crate::store_head::StoreHead>, ServeError>),
    ModelChangeCosts(
        Result<Box<cortexkit_role_llm_runner::head_selection::ModelChangeCosts>, ServeError>,
    ),
    Page(Result<PageAnswer, ServeError>),
    Entries(Result<Vec<StoredEntry>, ServeError>),
    AuthorizationOwnership(Result<broca_core::SessionOwnershipV1, String>),
    AuthorizationChecks(Result<Box<crate::store_authorization::OwnershipChecks>, String>),
    LinkedScope(Option<broca_protocol::SessionScope>),
    AuthorizationRead(Result<(), ServeError>),
    AuthorizationSubmissionSender(Result<Option<BindPrincipal>, ServeError>),
    Compaction(
        Result<
            Box<serde_json::value::RawValue>,
            broca_core::compaction_v2::protocol::wire::Refusal,
        >,
    ),
    HistoryHead(Result<crate::store_entries::HistoryHead, ServeError>),
    /// `None` when no record of the session names the digest.
    Media(Result<Option<StoredMedia>, ServeError>),
    UploadLink(Result<crate::upload_links::UploadResolution, SessionError>),
    TagLocation(Result<broca_core::TagLocation, ServeError>),
    WritingView(Result<Option<broca_core::compaction_provider::view::CompactionView>, ServeError>),
    RequestShowed(Result<bool, ServeError>),
    RunManifest(Result<Option<Arc<broca_records::record::PlanManifest>>, ServeError>),
    OutputRefNamespace(String),
    PlanChange(Result<PlanChangeRead, String>),
    PlanIdentities(Result<RefreshedIdentities, String>),
    /// `None` before the session's first run.
    Baseline(Result<Option<Box<crate::store_plan_change::BaselineFacts>>, String>),
    PlanView(Result<broca_wire::plan_view::PlanViewResponse, crate::store_plan_view::Error>),
    HeldCalls(Result<Arc<crate::late_results_puller::HeldCallRecords>, String>),
    /// The position of the session the read ran over.
    Position(Position),
}

/// A medium a record of the session names, and the result of reading its stored bytes, if any.
#[derive(Debug)]
pub struct StoredMedia {
    pub reference: broca_protocol::MediaRef,
    /// `None` only when no record stored the bytes.
    pub bytes: Option<Result<Arc<Vec<u8>>, String>>,
}

/// The plan identities a later send's plan is checked against once the session took a refresh:
/// the applied plan's and the latest accepted one's; `None` before any refresh.
pub type RefreshedIdentities = Option<(Option<String>, Option<String>)>;

/// What a plan-change op's preflight read about a session kept in the session store.
pub struct PlanChangeRead(pub(crate) crate::serve::ChangeRead);

/// How the session's store actor answered a read.
pub enum StoreReadOutcome {
    /// Answered whole from the actor's session.
    Served(Box<StoreReadReply>),
    /// The read needs history the actor doesn't hold: read the session as it stood at this
    /// position. `live_step` is the actor's run's in-flight step, as the actor would have served
    /// it.
    Stored {
        position: Position,
        deletion_generation: u64,
        live_step: Option<Box<LiveStep>>,
        /// The actor's `ReadContext::entry_speaks_for`, which the read keeps.
        entry_speaks_for: crate::store_entries::EntryAttribution,
        /// The cursor of the session's last control unit at `position`, as the actor's live
        /// projection holds it (`ReadContext::stream_head`), so the read needn't project it from
        /// the stored log again.
        stream_head: Option<Option<broca_core::Cursor>>,
        /// The compaction state whose token counts the actor's own reads count with, which a
        /// read of the session as stored counts with too, so they aren't counted afresh per read.
        compaction: Option<Arc<broca_core::compaction_v2::session::Session>>,
        /// What the actor holds at `position`, when it could hand out a copy: loading the same
        /// from the disk folds the whole open log.
        copy: Option<Box<SessionView<LocalBackend>>>,
    },
    /// The read can't be answered now. Transient.
    Refused(ServeError),
    /// The actor is closing: read the session as no actor holds it.
    Reopen,
}

impl StoreReadReply {
    /// Whether the read gave an error, which a session that moved on under the read can cause.
    /// `None` for a read whose answer doesn't say.
    pub(crate) fn failed(&self) -> Option<bool> {
        Some(match self {
            Self::Page(answer) => answer.is_err(),
            Self::RunStatus(answer) => answer.is_err(),
            Self::RunStatusReply(answer) => answer.is_err(),
            Self::RunResult(answer) => answer.is_err(),
            Self::SendStatus(answer) => answer.is_err(),
            Self::Media(answer) => answer.is_err(),
            Self::TagLocation(answer) => answer.is_err(),
            _ => return None,
        })
    }
}

/// The in-flight model step of the run `run_id`, as known by the actor running it; the `step`
/// served for an active run.
#[derive(Debug, Clone)]
pub struct LiveStep {
    pub run_id: String,
    pub step: Option<broca_protocol::provider::InFlightStep>,
}

/// What a read needs besides the session.
pub struct ReadContext<'a> {
    pub labels: crate::store_awaits::Labels,
    pub token_counts: Option<&'a std::sync::Mutex<broca_core::compaction_v2::tokens::Counts>>,
    /// The deployment's setup parts, which a run's start names.
    pub parts: &'a dyn Parts,
    /// The highest expiry marker sequence at this session address, or zero without markers.
    pub deletion_generation: u64,
    /// The registry holds a slot for the session (an actor is open, opening or closing), so an
    /// unfinished run is running rather than cut off by a crash.
    pub held: bool,
    /// The session's actor is open, as `session.head` tells a live run from an interrupted one.
    pub open: bool,
    /// Where finished runs' facts are kept, and the session's address that keys them.
    pub settled: Option<(&'a SettledRuns, &'a str)>,
    pub(crate) heads: Option<&'a crate::store_head::KeptHeads>,
    /// The session's id, which a reply too large to send names.
    pub session_name: &'a str,
    /// The in-flight step of the actor's running run, if any.
    pub live_step: Option<&'a LiveStep>,
    /// The cursor of the session's last control unit, as the actor's live projection holds it
    /// (`Some(None)` for a stream with no unit yet), or `None` when no seeded projection knows
    /// it, so a page projects it from storage.
    pub stream_head: Option<Option<broca_core::Cursor>>,
    /// Whether compaction entries the read serves keep `speaks_for`: whether the session's
    /// compaction provider declared `compaction-entry-speaks-for/v1`.
    pub entry_speaks_for: crate::store_entries::EntryAttribution,
    /// The root the session is stored in, which decides the storage policy broca assigns a
    /// session its starter sent none. `None` where the read serves no head.
    pub class: Option<broca_records::session_storage::StorageClass>,
    /// What finds the chat's earlier parts. `None` where nothing can: the read then answers for
    /// the session's own messages alone.
    pub store: Option<&'a crate::store_open::StoreRuntime>,
    pub(crate) cache: Option<&'a crate::cache::CacheTable>,
}

impl ReadContext<'_> {
    fn reader(&self) -> crate::store_status::Reader<'_> {
        crate::store_status::Reader {
            labels: self.labels.clone(),
            parts: self.parts,
            live: self.held,
            settled: self.settled,
            session_name: self.session_name,
            live_step: self.live_step,
        }
    }
}

/// A reply that doesn't answer the request it was given: a bug, never a session's state.
pub(crate) fn mismatched() -> ServeError {
    ServeError::Open(
        "a store read was answered with another read's reply".into(),
        Some(broca_protocol::ErrorClass::Permanent),
    )
}

/// A read's refusal as the registry's authorization paths report it, keeping its class, and what
/// it says of where the session is.
pub(crate) fn open_error(error: ServeError) -> crate::registry::OpenError {
    use crate::registry::OpenError;
    match error {
        ServeError::Open(reason, Some(class)) => OpenError::Classified { reason, class },
        ServeError::Open(reason, None) => OpenError::Open(reason),
        ServeError::SessionLeft => OpenError::SessionLeft,
        ServeError::SessionMoving { cut_id } => OpenError::SessionMoving { cut_id },
        ServeError::SessionMoved { holder } => OpenError::SessionMoved { holder },
        ServeError::SessionArchived { archive } => OpenError::SessionArchived { archive },
        other => OpenError::Open(format!("{other:?}")),
    }
}

/// Runs `request` over `session`. The actor runs it over its own session, from memory only; a
/// caller runs it over a view. Either way it is the same read.
pub async fn execute<B: SessionBackend>(
    session: &Session<B>,
    ctx: &ReadContext<'_>,
    request: &StoreReadRequest,
) -> StoreReadReply {
    execute_with_actor(session, ctx, request, None, true).await
}

pub(crate) async fn execute_head<B: SessionBackend>(
    session: &Session<B>,
    ctx: &ReadContext<'_>,
    cursor: impl std::future::Future<Output = Result<Option<broca_core::Cursor>, ServeError>>,
) -> StoreReadReply {
    let open_parts = broca_session_loop::parts::OpenReadParts(ctx.parts);
    let parts: &dyn Parts = if ctx.open { &open_parts } else { ctx.parts };
    StoreReadReply::Head(
        async {
            let mut head = crate::store_head::build_with_retry(
                session,
                parts,
                ctx.open,
                ctx.labels.clone(),
                ctx.live_step
                    .and_then(|live| live.step.as_ref())
                    .and_then(|step| step.retry_awaits.as_deref()),
                crate::store_head::Kept {
                    heads: ctx.heads,
                    walks: ctx.settled.map(|(settled, addr)| (&settled.walks, addr)),
                },
            )
            .await
            .map_err(|error| {
                crate::store_head::head_failed(
                    &session.head().triple,
                    session
                        .operations
                        .run
                        .as_ref()
                        .map(|run| run.run_id.as_str()),
                    error,
                )
            })?;
            // This is the cursor a page of the same session carries now, which a subscribe
            // resumes from. A seeding actor can project it without making another session view.
            head.reply.head = cursor.await?.map(broca_wire::CursorWire::from);
            if let Some(class) = ctx.class {
                crate::retention::policy::fill_head(
                    &mut head.reply,
                    &session.operations,
                    class,
                    session.open_log_activity_ms(),
                )
                .map_err(|error| {
                    ServeError::Open(error, Some(broca_protocol::ErrorClass::Permanent))
                })?;
            }
            Ok(Box::new(head))
        }
        .await,
    )
}

async fn execute_with_actor<B: SessionBackend>(
    session: &Session<B>,
    ctx: &ReadContext<'_>,
    request: &StoreReadRequest,
    compaction: Option<&broca_core::compaction_v2::session::Session>,
    from_store: bool,
) -> StoreReadReply {
    let reader = ctx.reader();
    // Both the actor and a page that needs its sealed history use the same setup store.
    let open_parts = broca_session_loop::parts::OpenReadParts(ctx.parts);
    let read_parts: &dyn Parts = if ctx.open { &open_parts } else { ctx.parts };
    match request {
        StoreReadRequest::RunAdmission(run_id) => {
            StoreReadReply::RunAdmission(reader.run_admission(session, run_id).await)
        }
        StoreReadRequest::ModelChangeCosts(model, principal) => StoreReadReply::ModelChangeCosts(
            Box::pin(crate::model_change::read_costs(
                session,
                ctx,
                read_parts,
                model,
                principal.as_ref(),
            ))
            .await
            .map(Box::new),
        ),
        StoreReadRequest::RunStatus(run_id) => {
            StoreReadReply::RunStatus(reader.run_status(session, run_id).await)
        }
        StoreReadRequest::RunStatusReply(run_id) => {
            StoreReadReply::RunStatusReply(reader.run_status_reply(session, run_id).await)
        }
        StoreReadRequest::RunResult(run_id) => {
            StoreReadReply::RunResult(reader.run_result(session, run_id).await)
        }
        StoreReadRequest::RunToolCalls(request) => StoreReadReply::RunToolCalls(
            crate::store_tool_calls::run_tool_calls(session, request).await,
        ),
        StoreReadRequest::SendStatus {
            assigned,
            send_id,
            principal,
            include_replaced,
            recheck_access,
        } => {
            if *recheck_access {
                let access = crate::reader_admission::ReadAccess {
                    principal: principal.clone(),
                    op: "send.status".into(),
                    send: Some((assigned.clone(), send_id.clone())),
                    run: None,
                };
                let admission = Box::pin(crate::reader_admission::admit(
                    session,
                    read_parts,
                    &access,
                    ctx.deletion_generation,
                ))
                .await;
                if let Err(error) = admission {
                    return StoreReadReply::SendStatus(Err(error));
                }
            }
            let source = crate::store_status::StatusSource::session(session)
                .with_deletion_generation(ctx.deletion_generation)
                .with_cache(ctx.cache);
            reader
                .read_send_status_from(
                    &source,
                    assigned.as_ref(),
                    send_id,
                    principal.as_ref(),
                    false,
                    *include_replaced,
                )
                .await
        }
        StoreReadRequest::Head => {
            Box::pin(execute_head(
                session,
                ctx,
                Box::pin(crate::store_read::stream_head(session, ctx.stream_head)),
            ))
            .await
        }
        StoreReadRequest::Page(page) => StoreReadReply::Page(
            crate::store_read::page(session, read_parts, ctx.store, page, ctx.stream_head).await,
        ),
        StoreReadRequest::Entries { from, limit } => StoreReadReply::Entries(
            crate::store_read::served_entries(session, *from, *limit)
                .await
                .map_err(|error| {
                    crate::store_read::read_failed(&session.head().triple, None, error)
                }),
        ),
        StoreReadRequest::AuthorizationOwnership => StoreReadReply::AuthorizationOwnership(
            broca_session_loop::owner::ownership_with_plan(&session.operations, read_parts)
                .map_err(|error| format!("the session's stored owner can't be read: {error}")),
        ),
        StoreReadRequest::AuthorizationChecks => StoreReadReply::AuthorizationChecks(
            broca_session_loop::owner::ownership_with_plan(&session.operations, read_parts)
                .map(|owner| {
                    crate::store_authorization::OwnershipChecks::from_fold(
                        owner,
                        &session.operations,
                    )
                })
                .map(|mut checks| {
                    checks.owner_lost = crate::store_authorization::owner_lost(session);
                    Box::new(checks)
                })
                .map_err(|error| format!("the session's stored owner can't be read: {error}")),
        ),
        StoreReadRequest::LinkedScope => {
            let owner = &session.operations.owner;
            let scope = broca_session_loop::owner::ownership(owner)
                .ok()
                .and_then(|owner| owner.scope);
            StoreReadReply::LinkedScope(crate::registry::linked_scope::linked_scope(
                owner.billing_binding(),
                scope.as_ref(),
            ))
        }
        StoreReadRequest::AuthorizationRead(access) => StoreReadReply::AuthorizationRead(
            crate::reader_admission::admit(session, read_parts, access, ctx.deletion_generation)
                .await,
        ),
        StoreReadRequest::AuthorizationSubmissionSender(id) => {
            StoreReadReply::AuthorizationSubmissionSender(
                crate::store_status::authorization_submission_sender(session, id)
                    .await
                    .map_err(|error| error.serve(&session.head().triple, None)),
            )
        }
        StoreReadRequest::Compaction {
            key,
            caller,
            method,
            params,
        } => StoreReadReply::Compaction(
            crate::store_entries::serve_compaction_with_actor(
                ctx.parts,
                ctx.store,
                Some(session),
                key,
                caller.as_deref(),
                method,
                params,
                &ctx.entry_speaks_for,
                ctx.token_counts,
                compaction,
            )
            .await,
        ),
        StoreReadRequest::HistoryHead { mid } => StoreReadReply::HistoryHead(
            crate::store_entries::history_head_of(session, ctx.store, mid.as_deref()).await,
        ),
        StoreReadRequest::Media { sha256, generation } => StoreReadReply::Media(
            stored_media(
                session,
                ctx.store,
                sha256,
                ctx.settled,
                from_store,
                generation,
            )
            .await,
        ),
        StoreReadRequest::UploadLink(tag) => {
            StoreReadReply::UploadLink(crate::upload_links::resolve(session, &tag.0).await)
        }
        StoreReadRequest::TagLocation(tag) => StoreReadReply::TagLocation(
            crate::store_output_refs::tag_location(session, ctx.parts, ctx.store, *tag).await,
        ),
        StoreReadRequest::OutputRefNamespace => StoreReadReply::OutputRefNamespace(
            session
                .operations
                .source_lineage
                .clone()
                .unwrap_or_else(|| broca_session_store::codec::hex(&session.head().incarnation.0)),
        ),
        StoreReadRequest::WritingView { ordinal } => StoreReadReply::WritingView(
            crate::store_output_refs::writing_view(session, ctx.store, *ordinal).await,
        ),
        StoreReadRequest::RequestShowed { reply, tag } => StoreReadReply::RequestShowed(
            crate::store_output_refs::request_showed(session, ctx.store, *reply, *tag).await,
        ),
        StoreReadRequest::RunManifest(run_id) => StoreReadReply::RunManifest(
            crate::store_output_refs::run_manifest(session, ctx.parts, ctx.store, &run_id.0).await,
        ),
        StoreReadRequest::PlanChange {
            generation,
            send_id,
        } => StoreReadReply::PlanChange(
            crate::store_plan_change::change_read(
                session,
                ctx.parts,
                *generation,
                send_id.as_deref(),
            )
            .await
            .map(PlanChangeRead),
        ),
        StoreReadRequest::PlanIdentities => {
            StoreReadReply::PlanIdentities(crate::store_plan_change::identities(session).await)
        }
        StoreReadRequest::Baseline => StoreReadReply::Baseline(
            crate::store_plan_change::baseline(session, ctx.parts).map(|facts| facts.map(Box::new)),
        ),
        StoreReadRequest::PlanView => {
            StoreReadReply::PlanView(crate::store_plan_view::build(session, ctx.parts).await)
        }
        StoreReadRequest::HeldCalls { call_keys } => StoreReadReply::HeldCalls(
            crate::late_results_puller::held_call_records(session, call_keys)
                .await
                .map(Arc::new)
                .map_err(|error| format!("{error:?}")),
        ),
        StoreReadRequest::DurableView(_) => StoreReadReply::Position(session.position()),
    }
}

/// The medium with digest `sha256` that a record of `session` names, with its bytes. A medium a
/// record stored is kept in `settled`, under the session's address there, once found, with its
/// bytes once read and checked, so the next chunk of it reads neither the session's records nor
/// its object again (see `store_status::SettledRuns::medium`).
///
/// A scan of every record takes seconds in a long session, so what is cheap to ask goes first
/// (see [`unscanned_medium`]). Only the scan can tell that the session names no such medium.
///
/// A medium the session doesn't name can be one that only an earlier part of the chat holds,
/// which `store` finds (see `chat_parts`).
async fn stored_media<B: SessionBackend>(
    session: &Session<B>,
    store: Option<&crate::store_open::StoreRuntime>,
    sha256: &str,
    settled: Option<(&SettledRuns, &str)>,
    from_store: bool,
    generation: &MediaReadGeneration,
) -> Result<Option<StoredMedia>, ServeError> {
    #[cfg(test)]
    media_read_pause::at(media_read_pause::Phase::BeforeLookup).await;
    let lookup = media_timing::Phase::Lookup.start();
    let position = session.position();
    let key = settled.map(|(_, addr)| {
        (
            addr.to_owned(),
            session.head().incarnation.0,
            session.head().history_version,
            sha256.to_owned(),
        )
    });
    let kept = settled.zip(key.as_ref()).and_then(|((settled, _), key)| {
        generation
            .current(|| settled.medium(key, position))
            .flatten()
    });
    // An actor tries its own memory first; only a read delegated to storage reads the saved
    // index, or starts or waits for a shared scan of the stored records.
    let indices = settled
        .filter(|_| from_store)
        .map(|(settled, addr)| (&settled.media_indices, addr));
    let (kept, unscanned) = match kept {
        Some((medium, Some(bytes))) => {
            media_timing::set_index(media_timing::MediaIndexOutcome::Kept);
            return Ok(Some(StoredMedia {
                reference: medium.reference,
                bytes: Some(Ok(bytes)),
            }));
        }
        Some((medium, None)) => {
            media_timing::set_index(media_timing::MediaIndexOutcome::Kept);
            (Some(medium), None)
        }
        None => (
            None,
            unscanned_medium(session, sha256, indices, generation).await,
        ),
    };
    drop(lookup);
    let mut read = None;
    if let Some(medium) = unscanned.filter(NamedMedium::stored) {
        let bytes = medium_bytes(session, &medium).await;
        // Another record may have stored bytes that are missing or damaged here again, and only
        // the scan finds it.
        if !matches!(bytes, Err(SessionError::Media(_))) {
            // Without its bytes the medium isn't kept, so a later read can still reach the scan.
            let keep = bytes.is_ok();
            read = Some((medium, bytes, keep));
        }
    }
    let (medium, bytes, keep) = match read {
        Some(read) => read,
        None => {
            let lookup = media_timing::Phase::Lookup.start();
            let medium = match kept {
                Some(medium) => medium,
                None => {
                    let found = match indices {
                        Some((indices, addr)) => {
                            indices.get(addr, session, sha256, generation).await
                        }
                        None => {
                            media_timing::set_index(media_timing::MediaIndexOutcome::Kept);
                            session.named_media(sha256).await
                        }
                    };
                    match found.map_err(|error| {
                        crate::store_read::read_failed(&session.head().triple, None, error)
                    })? {
                        Some(medium) => medium,
                        None => return earlier_media(session, store, sha256).await,
                    }
                }
            };
            drop(lookup);
            if !medium.stored() {
                return Ok(Some(StoredMedia {
                    reference: medium.reference,
                    bytes: None,
                }));
            }
            let bytes = medium_bytes(session, &medium).await;
            (medium, bytes, true)
        }
    };
    let bytes = bytes.map_err(|error| format!("{error:?}"));
    if let (Some((settled, _)), Some(key), true) = (settled, key, keep) {
        #[cfg(test)]
        media_read_pause::at(media_read_pause::Phase::BeforeKeep).await;
        settled.keep_medium(
            key,
            position,
            medium.clone(),
            bytes.as_ref().ok().cloned(),
            generation,
        );
    }
    Ok(Some(StoredMedia {
        reference: medium.reference,
        bytes: Some(bytes),
    }))
}

/// The medium with digest `sha256` that a message of an earlier part of the chat holds.
async fn earlier_media<B: SessionBackend>(
    session: &Session<B>,
    store: Option<&crate::store_open::StoreRuntime>,
    sha256: &str,
) -> Result<Option<StoredMedia>, ServeError> {
    let earlier = crate::chat_parts::Earlier::of(session, store)
        .map_err(|error| crate::store_read::read_failed(&session.head().triple, None, error))?;
    let Some(earlier) = earlier else {
        return Ok(None);
    };
    let found = crate::chat_parts::ask_parts!(earlier, rows => rows.medium(sha256).await)?;
    // A medium that was gone already when its message was sealed is held by nobody: asking again
    // can't help, so the reader is told so rather than sent to try once more.
    Ok(found.and_then(|medium| {
        Some(StoredMedia {
            reference: medium.reference,
            bytes: Some(Ok(medium.bytes?)),
        })
    }))
}

/// The medium with digest `sha256` without a scan of the session's records: from the open log's
/// records in memory, which name every medium of the newest messages, then from the media index
/// saved with the session's checkpoint, which covers the records before them. Both only repeat
/// what the session's own records name. `None` says nothing about whether the session names it.
async fn unscanned_medium<B: SessionBackend>(
    session: &Session<B>,
    sha256: &str,
    indices: Option<(&media_index::MediaIndices, &str)>,
    generation: &MediaReadGeneration,
) -> Option<NamedMedium> {
    if let Some(medium) = session.open_log_medium(sha256) {
        media_timing::set_index(media_timing::MediaIndexOutcome::Recent);
        return Some(medium);
    }
    let (indices, addr) = indices?;
    indices.saved(addr, session, sha256, generation).await
}

/// The checked bytes of `medium`, with how long reading and checking them took reported to the
/// read's timing.
async fn medium_bytes<B: SessionBackend>(
    session: &Session<B>,
    medium: &NamedMedium,
) -> Result<Arc<Vec<u8>>, SessionError> {
    let (mut io, mut verify) = Default::default();
    let bytes = session
        .named_media_bytes_timed(
            medium,
            media_timing::current()
                .is_some()
                .then_some((&mut io, &mut verify)),
        )
        .await
        .map(Arc::new);
    media_timing::object(io, verify);
    bytes
}

/// A read output references make of the session that failed: a backend failure and damaged
/// facts read alike here, so no class is claimed.
pub(crate) fn output_refs_failed(error: String) -> ServeError {
    ServeError::Open(
        format!("the session's output reference facts can't be read: {error}"),
        None,
    )
}

/// A failed append can leave changes in the writer's memory even when the log never kept them.
/// Check the writer only: a healthy read-only view sets the same flag to disallow appends.
pub(crate) fn refuse_poisoned_writer<B: SessionBackend>(
    writer: &mut Session<B>,
) -> Option<StoreReadOutcome> {
    writer.poisoned().then(|| {
        StoreReadOutcome::Refused(ServeError::Open(
            "session_needs_recovery: a failed append makes the in-memory session unsafe to read"
                .into(),
            Some(broca_protocol::ErrorClass::Transient),
        ))
    })
}

/// Makes `session`'s latest records durable before a read reports them: the read's refusal when
/// they can't be.
pub(crate) async fn durable_for_read<B: SessionBackend>(
    session: &mut Session<B>,
) -> Option<StoreReadOutcome> {
    if let Some(refused) = refuse_poisoned_writer(session) {
        return Some(refused);
    }
    if session.unsynced() {
        // A batch appended without a barrier isn't durable yet; a read must not report it until
        // it is. Making it durable early is harmless.
        if let Err(error) = session.sync().await {
            return Some(StoreReadOutcome::Refused(ServeError::Open(
                format!(
                    "durability_flush_failed: the session's latest records could not be made \
                     durable before reading them: {error:?}"
                ),
                Some(broca_protocol::ErrorClass::Transient),
            )));
        }
    }
    None
}

/// Answers `request` from memory only, flushing first unless the read is authorization-only.
/// `None` from `answer` means the read needed storage. The actor calls this between its commands,
/// with nothing else appending.
pub async fn answer_in_memory<B: SessionBackend>(
    session: &mut Session<B>,
    ctx: &ReadContext<'_>,
    request: &StoreReadRequest,
    compaction: Option<&broca_core::compaction_v2::session::Session>,
) -> StoreReadOutcome {
    use futures::FutureExt as _;
    // Authorization may inspect pending records without flushing them: an admitted operation
    // writes after those records in this single-writer log, so its write cannot become durable
    // without them. A refusal writes nothing. Never use these requests to serve caller data.
    if !request.is_authorization() && !request.is_model_costs() {
        if let Some(refused) = durable_for_read(session).await {
            return refused;
        }
    }
    let session: &Session<B> = session;
    let memory = session.in_memory();
    // From memory only, a read never waits: a read that would have waited on storage refused
    // instead, and is answered from storage by the caller.
    let reply = execute_with_actor(session, ctx, request, compaction, false).now_or_never();
    let needs_storage = memory.refused();
    let refused_at = memory.refused_at();
    drop(memory);
    match reply {
        Some(reply) if !needs_storage => StoreReadOutcome::Served(Box::new(reply)),
        _ => {
            count_stored_read(&stored_read_name(request), refused_at);
            StoreReadOutcome::Stored {
                deletion_generation: ctx.deletion_generation,
                position: session.position(),
                live_step: ctx.live_step.cloned().map(Box::new),
                entry_speaks_for: ctx.entry_speaks_for.clone(),
                stream_head: ctx.stream_head,
                compaction: None,
                copy: None,
            }
        }
    }
}

/// Reads open sessions' actors sent to storage, by `<read> @ <source line>` (see
/// `broca_wire::MemoryCache::stored_reads`). Process-wide, like the other load counts.
static STORED_READS: std::sync::Mutex<std::collections::BTreeMap<String, u64>> =
    std::sync::Mutex::new(std::collections::BTreeMap::new());

/// How the memory report names a read an actor sent to storage: its name, and for a compaction
/// operation also its method and the `select.by` of its parameters, since one name covers every
/// compaction operation and each reads differently.
fn stored_read_name(request: &StoreReadRequest) -> String {
    let StoreReadRequest::Compaction { method, params, .. } = request else {
        return request.name().to_owned();
    };
    #[derive(serde::Deserialize)]
    struct Select {
        by: Option<String>,
    }
    #[derive(serde::Deserialize)]
    struct Params {
        select: Option<Select>,
    }
    let by = serde_json::from_str::<Params>(params.get())
        .ok()
        .and_then(|params| params.select?.by);
    match by {
        Some(by) => format!("compaction {method} by {by}"),
        None => format!("compaction {method}"),
    }
}

/// Counts one read an actor couldn't answer from memory: `at` is where it needed storage, or
/// `None` for a read that would have waited without asking for storage.
fn count_stored_read(read: &str, at: Option<&'static std::panic::Location<'static>>) {
    let site = at.map_or_else(
        || "waited".to_owned(),
        |at| format!("{}:{}", at.file(), at.line()),
    );
    *STORED_READS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .entry(format!("{read} @ {site}"))
        .or_default() += 1;
}

pub(crate) fn stored_reads() -> Option<std::collections::BTreeMap<String, u64>> {
    let counts = STORED_READS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clone();
    (!counts.is_empty()).then_some(counts)
}

/// Views of closed sessions, each loaded at a position and kept while it is the newest position
/// read for its session.
///
/// **Keyed by position.** An append moves a session's open log but not its head version, so a
/// view is keyed by the session's address and its whole position: the head version, which every
/// seal, revert, recovery, writer open and re-creation moves, and the open log with its length,
/// which every append moves. A read probes the position first (the head, and the log's length),
/// so an entry for an older position is never served: it is unreachable, and the next load for
/// its session replaces it.
///
/// **Let go on open.** Once an actor has opened a session, its view is dropped rather than left
/// until others need the room (see [`ViewCache::let_go`]).
///
/// **Shared loads.** Readers of the same session at the same position share one load.
///
/// **Bounded** by [`ViewCache::MAX_ENTRIES`] views and [`ViewCache::MAX_BYTES`] of their walked
/// size (see [`CachedBytes`]) and the token counts kept beside each; the least recently used view
/// goes first.
pub struct ViewCache<V = SessionView<LocalBackend>> {
    inner: Mutex<CacheInner<V>>,
    max_entries: usize,
    max_bytes: u64,
}

struct CacheInner<V> {
    entries: HashMap<String, CacheEntry<V>>,
    bytes: u64,
    clock: u64,
    /// Views loaded and not kept because each alone was larger than the byte cap.
    over_cap: u64,
    /// Views loaded since the cache was made, kept or not (see [`ViewCache::count_unkept`]),
    /// and their walked bytes.
    loads: u64,
    loaded_bytes: u64,
    /// Of those loads, the ones that replaced a view of the same session at an older position:
    /// the session was written since its view loaded.
    reloads: u64,
    /// Reads served a kept view, or a load another read had started, instead of loading one.
    hits: u64,
    /// The same counts per reason a view was loaded for (see [`ViewCache::view`]).
    by_reason: std::collections::BTreeMap<&'static str, broca_wire::ViewLoads>,
    /// The same counts per session, with the reason of its latest load, for at most
    /// [`SESSIONS_COUNTED`] sessions: a new session pushes out the one whose loads read the
    /// fewest bytes, so the sessions that cost the most stay counted.
    by_session: HashMap<String, (broca_wire::ViewLoads, &'static str)>,
}

/// How many sessions the view cache counts loads for (see `CacheInner::by_session`).
const SESSIONS_COUNTED: usize = 512;

/// How many of those the memory report names.
const SESSIONS_REPORTED: usize = 10;

/// Views of closed sessions this process loaded and didn't keep because each alone was larger
/// than its cache's byte cap, over every cache: `health.check` reports it as `views_over_cap`.
static VIEWS_OVER_CAP: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// How many views of closed sessions were loaded and not kept since the process started,
/// because each alone was larger than the view cache's byte cap (see [`ViewCache::MAX_BYTES`]).
pub fn views_over_cap() -> u64 {
    VIEWS_OVER_CAP.load(std::sync::atomic::Ordering::Relaxed)
}

impl<V> Default for CacheInner<V> {
    fn default() -> Self {
        Self {
            entries: HashMap::new(),
            bytes: 0,
            clock: 0,
            over_cap: 0,
            loads: 0,
            loaded_bytes: 0,
            reloads: 0,
            hits: 0,
            by_reason: Default::default(),
            by_session: HashMap::new(),
        }
    }
}

struct CacheEntry<V> {
    token_counts: Arc<Mutex<broca_core::compaction_v2::tokens::Counts>>,
    position: Position,
    /// The view, once it has loaded. `None` for a session whose view was let go because an actor
    /// opened it (see [`ViewCache::let_go`]): only its token counts are still kept.
    cell: Option<Arc<tokio::sync::OnceCell<Arc<V>>>>,
    /// The view's walked size when it loaded, once counted; 0 until then.
    loaded: u64,
    /// What `token_counts` held the last time the entry was counted.
    token_bytes: u64,
    /// What the view counts against the byte cap: its walked size when it loaded, what its reads
    /// have kept since, and its token counts, as of the last time it was served.
    bytes: u64,
    used: u64,
    /// Whether it replaced a view of its session at an older position.
    replaced_older: bool,
    /// Why the view was loaded: the read or check that asked for it first.
    reason: &'static str,
}

/// What a kept view holds, as [`ViewCache`] counts it against its byte cap.
pub trait CachedBytes {
    /// What the view holds when it has just loaded, walked once (see
    /// `broca_session_store::held`).
    fn loaded_bytes(&self) -> u64;
    /// What the view's reads have kept since it loaded, read without walking the view: a view
    /// keeps the sealed entries it reads by id (at most
    /// `broca_session_store::session::SEALED_ENTRIES_MAX_BYTES`), and nothing else grows.
    fn grown_bytes(&self) -> u64;
}

impl<B: broca_session_store::backend::SessionBackend> CachedBytes for SessionView<B> {
    fn loaded_bytes(&self) -> u64 {
        self.held_bytes().total() as u64
    }

    fn grown_bytes(&self) -> u64 {
        self.sealed_entries_bytes() as u64
    }
}

/// A stored view counts as the session view it boxes, with its own few fields (the probed
/// position and the control stream's head) on top.
impl<B: broca_session_store::backend::SessionBackend> CachedBytes
    for crate::store_read::StoredView<B>
{
    fn loaded_bytes(&self) -> u64 {
        self.counted_load_bytes()
    }

    fn grown_bytes(&self) -> u64 {
        SessionView::<B>::grown_bytes(self)
    }
}

impl ViewCache {
    /// How many closed sessions' views are kept. A module serves a few sessions at a time that no
    /// actor holds (heads listed by a UI, a session read after its run ended); a session read
    /// again after this many others were read reloads.
    pub const MAX_ENTRIES: usize = 64;

    /// What all kept views hold together, by their walked size (see [`CachedBytes`]): 96 MiB.
    /// A closed session's view held about 3 MB in production (64 views, 177 MB), so this keeps
    /// about 30 of them, and the entry cap binds only for small sessions. A head read of an
    /// unchanged closed session no longer needs its view (see `store_open`'s kept heads), so the
    /// views kept here serve page reads. A view holds its open log's records and the state built
    /// from them (its runs, queued sends and owed spend, among others). A read of a session
    /// whose view isn't kept loads it from storage again, as every read did before views were
    /// kept, and a session whose view alone passes the bound is never kept. A session that long
    /// and in use is open, and its actor answers its reads.
    pub const MAX_BYTES: u64 = 96 * 1024 * 1024;
}

impl<V: CachedBytes> ViewCache<V> {
    /// How many views are kept, and what the cache holds, estimated: the views and the token
    /// counts kept beside them or left by one that was let go.
    pub fn usage(&self) -> (usize, u64) {
        let inner = self.inner.lock().unwrap();
        (inner.views(), inner.bytes)
    }

    pub fn new(max_entries: usize, max_bytes: u64) -> Self {
        Self {
            inner: Mutex::new(CacheInner::default()),
            max_entries: max_entries.max(1),
            max_bytes,
        }
    }

    /// The view of the session at `addr` at `position`: the kept one, or the one `load` loads,
    /// which is then kept. Concurrent callers for the same position share one load. A failed load
    /// keeps nothing, and the next caller loads again. `reason` names the read or check asking,
    /// which the memory report counts loads by.
    pub async fn view<E>(
        &self,
        addr: &str,
        position: Position,
        reason: &'static str,
        load: impl std::future::Future<Output = Result<V, E>>,
    ) -> Result<Arc<V>, E> {
        let cell = {
            let mut inner = self.inner.lock().unwrap();
            inner.clock += 1;
            let clock = inner.clock;
            let kept = inner
                .entries
                .get_mut(addr)
                .filter(|entry| entry.position == position)
                .and_then(|entry| {
                    entry.used = clock;
                    entry.cell.clone()
                });
            match kept {
                Some(cell) => {
                    inner.count_hit(reason);
                    // A kept view's reads may have kept sealed entries and token counts since it
                    // was last served. A view whose load filled the cell but whose loader hasn't
                    // counted it yet is counted here, in full, and the loader then counts nothing.
                    if let Some(view) = cell.get() {
                        inner.count(addr, view.as_ref());
                    }
                    cell
                }
                None => {
                    let replaced_older = inner
                        .entries
                        .get(addr)
                        .is_some_and(|entry| entry.cell.is_some());
                    let cell = Arc::new(tokio::sync::OnceCell::new());
                    let token_counts = inner
                        .entries
                        .get(addr)
                        .map(|entry| Arc::clone(&entry.token_counts))
                        .unwrap_or_default();
                    let replaced = inner.entries.insert(
                        addr.to_owned(),
                        CacheEntry {
                            token_counts,
                            position,
                            cell: Some(Arc::clone(&cell)),
                            loaded: 0,
                            token_bytes: 0,
                            bytes: 0,
                            used: clock,
                            replaced_older,
                            reason,
                        },
                    );
                    if let Some(replaced) = replaced {
                        inner.bytes -= replaced.bytes;
                    }
                    cell
                }
            }
        };
        let loaded_here = std::sync::atomic::AtomicBool::new(false);
        let view = match cell
            .get_or_try_init(|| async {
                // Only the initializer takes a slot. Joining a cell never waits with a slot held.
                let view = crate::closed_view_load::load(addr, reason, load).await?;
                loaded_here.store(true, std::sync::atomic::Ordering::Relaxed);
                Ok(Arc::new(view))
            })
            .await
        {
            Ok(view) => view.clone(),
            Err(error) => {
                // Eviction runs only after a load, so an entry left for a failed load would stay
                // past the entry cap: reading many sessions that each fail to load would grow
                // the map without bound.
                let mut inner = self.inner.lock().unwrap();
                let unfilled = inner
                    .entries
                    .get(addr)
                    .is_some_and(|entry| entry.keeps(&cell) && cell.get().is_none());
                if unfilled {
                    if let Some(entry) = inner.entries.remove(addr) {
                        inner.bytes -= entry.bytes;
                    }
                }
                return Err(error);
            }
        };
        let mut inner = self.inner.lock().unwrap();
        if inner
            .entries
            .get(addr)
            .is_some_and(|entry| entry.keeps(&cell))
        {
            inner.count(addr, view.as_ref());
        } else if loaded_here.into_inner() {
            // Let go or replaced while it loaded: nothing keeps it, but it was read.
            inner.count_unkept(addr, reason, view.as_ref());
        }
        for (addr, bytes) in inner.evict(self.max_entries, self.max_bytes) {
            inner.over_cap += 1;
            VIEWS_OVER_CAP.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            tracing::info!(
                session = %addr,
                counted_bytes = bytes,
                max_bytes = self.max_bytes,
                "a closed session's view is larger than the view cache's byte cap, so it isn't \
                 kept: each read of the session while it is closed loads it again"
            );
        }
        Ok(view)
    }

    /// What the cache holds, with its caps: the bytes it counts against its byte cap (each view's
    /// walked size when it loaded and what its reads kept since, see [`CachedBytes`]), and the
    /// bytes each loaded view holds as `estimate` walks it now.
    pub fn memory(&self, estimate: impl Fn(&V) -> usize) -> broca_wire::MemoryCache {
        let inner = self.inner.lock().unwrap();
        let estimated = inner
            .entries
            .values()
            .filter_map(|entry| {
                let view = match &entry.cell {
                    Some(cell) => estimate(cell.get()?),
                    None => 0,
                };
                Some(view as u64 + entry.token_bytes)
            })
            .sum::<u64>();
        let admission = crate::closed_view_load::counts();
        broca_wire::MemoryCache {
            entries: inner.views() as u64,
            max_entries: self.max_entries as u64,
            counted_bytes: Some(inner.bytes),
            max_bytes: Some(self.max_bytes),
            estimated_bytes: estimated,
            views_over_cap: Some(inner.over_cap),
            loads: Some(inner.loads),
            loads_in_flight: Some(admission.in_flight),
            loads_waiting: Some(admission.waiting),
            longest_load_wait_ms: Some(admission.longest_wait_ms),
            loaded_bytes: Some(inner.loaded_bytes),
            reloads: Some(inner.reloads),
            hits: Some(inner.hits),
            loads_by_reason: Some(
                inner
                    .by_reason
                    .iter()
                    .map(|(reason, loads)| ((*reason).to_owned(), loads.clone()))
                    .collect(),
            ),
            top_sessions: Some(inner.top_sessions()),
            stored_reads: stored_reads(),
            estimated_by_part: None,
        }
    }

    /// The view kept for the session at `addr` at `position`, if one is, without loading or
    /// keeping one: for a read whose view is of no use to the next one, which still takes a view
    /// loaded at the same position by an earlier read. `reason` names the read, as in
    /// [`view`](Self::view).
    pub fn kept(&self, addr: &str, position: Position, reason: &'static str) -> Option<Arc<V>> {
        let mut inner = self.inner.lock().unwrap();
        inner.clock += 1;
        let clock = inner.clock;
        let entry = inner
            .entries
            .get_mut(addr)
            .filter(|entry| entry.position == position)?;
        let view = Arc::clone(entry.cell.as_ref()?.get()?);
        entry.used = clock;
        inner.count_hit(reason);
        Some(view)
    }

    /// Counts `view` of the session at `addr`, loaded for `reason` and not kept (see
    /// [`kept`](Self::kept)), among the loads the memory report counts, so a load that kept
    /// nothing still shows there.
    pub fn count_unkept(&self, addr: &str, reason: &'static str, view: &V) {
        self.inner.lock().unwrap().count_unkept(addr, reason, view);
    }

    /// Lets go of the view kept for the session at `addr`, or loading for it: an actor opened
    /// the session and answers its reads from now on, and moves it past the view's position. A
    /// read that holds or loads the view finishes with its own reference. The token counts
    /// beside it stay, as they do when a view replaces an older one: they are of parts, not of a
    /// position, and reads of the open session that need its stored history go on using them.
    pub(crate) fn let_go(&self, addr: &str) {
        let mut inner = self.inner.lock().unwrap();
        let Some(entry) = inner.entries.get_mut(addr) else {
            return;
        };
        // Locked while a read counts with them.
        if let Ok(counts) = entry.token_counts.try_lock() {
            entry.token_bytes = counts.held_bytes() as u64;
        }
        let before = entry.bytes;
        let view = entry.cell.take();
        (entry.loaded, entry.bytes) = (0, entry.token_bytes);
        let counted = entry.token_bytes > 0 || Arc::strong_count(&entry.token_counts) > 1;
        inner.bytes = inner.bytes - before + inner.entries[addr].bytes;
        if !counted {
            inner.entries.remove(addr);
        }
        drop(inner);
        // A large view takes a while to free, so not under the lock.
        drop(view);
    }

    pub(crate) fn token_counts(
        &self,
        addr: &str,
    ) -> Arc<Mutex<broca_core::compaction_v2::tokens::Counts>> {
        self.inner
            .lock()
            .unwrap()
            .entries
            .get(addr)
            .map(|entry| Arc::clone(&entry.token_counts))
            .unwrap_or_default()
    }
}

impl Default for ViewCache {
    fn default() -> Self {
        Self::new(Self::MAX_ENTRIES, Self::MAX_BYTES)
    }
}

impl<V: CachedBytes> CacheInner<V> {
    /// Counts `view`, the loaded view of the entry at `addr`, against the byte cap: in full the
    /// first time, as a load (walked once; at least one byte, so a counted entry is never taken
    /// for an uncounted one), and after that only what its reads kept since. Either the loader
    /// or a reader that found the cell filled first may count it, so the load is counted once
    /// whichever of them takes the lock first.
    fn count(&mut self, addr: &str, view: &V) {
        let Some(entry) = self.entries.get_mut(addr) else {
            return;
        };
        let first = entry.loaded == 0;
        if first {
            entry.loaded = view.loaded_bytes().max(1);
        }
        // Token counts are kept beside the view and grow with each part a read counts. A count
        // in progress holds them locked: keep its last size rather than wait for it under the
        // cache's lock.
        if let Ok(counts) = entry.token_counts.try_lock() {
            entry.token_bytes = counts.held_bytes() as u64;
        }
        let bytes = entry.loaded + view.grown_bytes() + entry.token_bytes;
        let before = std::mem::replace(&mut entry.bytes, bytes);
        let (loaded, reload, reason) = (entry.loaded, entry.replaced_older, entry.reason);
        self.bytes = self.bytes - before + bytes;
        if first {
            self.loads += 1;
            self.loaded_bytes += loaded;
            self.reloads += u64::from(reload);
            let by_reason = self.by_reason.entry(reason).or_default();
            by_reason.loads += 1;
            by_reason.loaded_bytes += loaded;
            by_reason.reloads += u64::from(reload);
            self.count_session(addr, loaded, reload, reason);
        }
    }

    fn count_unkept(&mut self, addr: &str, reason: &'static str, view: &V) {
        let loaded = view.loaded_bytes().max(1);
        self.loads += 1;
        self.loaded_bytes += loaded;
        let by_reason = self.by_reason.entry(reason).or_default();
        by_reason.loads += 1;
        by_reason.loaded_bytes += loaded;
        self.count_session(addr, loaded, false, reason);
    }
}

impl<V> CacheEntry<V> {
    /// Whether the entry's view is the one `cell` holds or is loading.
    fn keeps(&self, cell: &Arc<tokio::sync::OnceCell<Arc<V>>>) -> bool {
        self.cell
            .as_ref()
            .is_some_and(|kept| Arc::ptr_eq(kept, cell))
    }
}

impl<V> CacheInner<V> {
    /// How many sessions' views are kept or loading.
    fn views(&self) -> usize {
        let views = |entry: &&CacheEntry<V>| entry.cell.is_some();
        self.entries.values().filter(views).count()
    }

    /// Counts one read for `reason` that a kept view or a started load served.
    fn count_hit(&mut self, reason: &'static str) {
        self.hits += 1;
        self.by_reason.entry(reason).or_default().hits += 1;
    }

    /// Counts one load of the session at `addr` (see `by_session`).
    fn count_session(&mut self, addr: &str, loaded: u64, reload: bool, reason: &'static str) {
        if !self.by_session.contains_key(addr) && self.by_session.len() >= SESSIONS_COUNTED {
            let cheapest = self
                .by_session
                .iter()
                .min_by_key(|(_, (loads, _))| loads.loaded_bytes)
                .map(|(addr, _)| addr.clone());
            if let Some(cheapest) = cheapest {
                self.by_session.remove(&cheapest);
            }
        }
        let (loads, latest) = self.by_session.entry(addr.to_owned()).or_default();
        loads.loads += 1;
        loads.loaded_bytes += loaded;
        loads.reloads += u64::from(reload);
        *latest = reason;
    }

    /// The counted sessions whose loads read the most bytes, most first.
    fn top_sessions(&self) -> Vec<broca_wire::SessionViewLoads> {
        let mut top: Vec<_> = self
            .by_session
            .iter()
            .map(|(address, (loads, reason))| broca_wire::SessionViewLoads {
                address: address.clone(),
                loads: loads.loads,
                loaded_bytes: loads.loaded_bytes,
                reloads: loads.reloads,
                reason: (*reason).to_owned(),
            })
            .collect();
        top.sort_by(|a, b| {
            b.loaded_bytes
                .cmp(&a.loaded_bytes)
                .then_with(|| a.address.cmp(&b.address))
        });
        top.truncate(SESSIONS_REPORTED);
        top
    }
    /// Drops views until the cache fits its caps, and returns the views dropped because each
    /// alone was larger than the byte cap, with their counted bytes. Such a view goes first, so
    /// it never pushes the views that fit out of the cache.
    fn evict(&mut self, max_entries: usize, max_bytes: u64) -> Vec<(String, u64)> {
        let over: Vec<String> = self
            .entries
            .iter()
            .filter(|(_, entry)| entry.bytes > max_bytes)
            .map(|(addr, _)| addr.clone())
            .collect();
        let mut dropped = Vec::new();
        for addr in over {
            if let Some(entry) = self.entries.remove(&addr) {
                self.bytes -= entry.bytes;
                dropped.push((addr, entry.bytes));
            }
        }
        while self.entries.len() > max_entries || self.bytes > max_bytes {
            let Some(oldest) = self
                .entries
                .iter()
                .min_by_key(|(_, entry)| entry.used)
                .map(|(addr, _)| addr.clone())
            else {
                return dropped;
            };
            if let Some(entry) = self.entries.remove(&oldest) {
                self.bytes -= entry.bytes;
            }
        }
        dropped
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    use broca_session_store::codec::Id128;
    use broca_session_store::session::Position;

    use super::{CachedBytes, ViewCache};

    /// A compaction read sent to storage is named with its method and selector; any other read
    /// by its name alone.
    #[test]
    fn a_stored_compaction_read_names_its_method_and_selector() {
        let compaction = |method: &str, params: &str| super::StoreReadRequest::Compaction {
            key: broca_protocol::BindIdentity {
                project_root: "/p".into(),
                harness: "h".into(),
                session: "s".into(),
            },
            caller: None,
            method: method.into(),
            params: serde_json::value::RawValue::from_string(params.into()).unwrap(),
        };
        assert_eq!(
            super::stored_read_name(&compaction(
                "session.entries",
                r#"{"select": {"by": "after", "mid": "g1"}}"#
            )),
            "compaction session.entries by after"
        );
        assert_eq!(
            super::stored_read_name(&compaction("session.view_state", "{}")),
            "compaction session.view_state"
        );
        assert_eq!(
            super::stored_read_name(&super::StoreReadRequest::Head),
            "session.head"
        );
    }

    /// A test view whose number is its size.
    impl CachedBytes for u64 {
        fn loaded_bytes(&self) -> u64 {
            *self
        }

        fn grown_bytes(&self) -> u64 {
            0
        }
    }

    fn at(version: u64, len: u64) -> Position {
        Position {
            version,
            log: Id128([1; 16]),
            len,
        }
    }

    #[tokio::test]
    async fn closed_view_loads_share_two_slots_across_caches() {
        use broca_test_support::wait_for;
        use std::{
            cell::Cell,
            future::{poll_fn, Future},
            task::Poll,
        };

        let _capacity_test = crate::closed_view_load::CAPACITY_TEST.lock().await;
        let first = ViewCache::new(4, u64::MAX);
        let second = ViewCache::new(4, u64::MAX);
        let other_runtime = ViewCache::new(4, u64::MAX);
        let entered = &Cell::new(0);
        let build = |release: tokio::sync::oneshot::Receiver<()>| async move {
            entered.set(entered.get() + 1);
            release.await.unwrap();
            Ok::<_, ()>(7_u64)
        };
        let (release_a, gate_a) = tokio::sync::oneshot::channel();
        let (release_b, gate_b) = tokio::sync::oneshot::channel();
        let (release_c, gate_c) = tokio::sync::oneshot::channel();
        let mut a = std::pin::pin!(first.view("a", at(1, 1), "test", build(gate_a)));
        let mut b = std::pin::pin!(second.view("b", at(1, 1), "test", build(gate_b)));
        let mut c = std::pin::pin!(other_runtime.view("c", at(1, 1), "test", build(gate_c)));
        wait_for(
            "both builders to reach their gates",
            poll_fn(|cx| {
                assert!(a.as_mut().poll(cx).is_pending());
                assert!(b.as_mut().poll(cx).is_pending());
                if entered.get() == 2 {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            }),
            || format!("{} builders entered", entered.get()),
        )
        .await;
        assert!(futures::poll!(&mut c).is_pending());
        assert_eq!(
            entered.get(),
            2,
            "the third load started while two were building"
        );
        let report = other_runtime.memory(|_| 0);
        assert_eq!(report.loads_in_flight, Some(2));
        assert!(report.loads_waiting.unwrap() >= 1);

        // A same-cell reader already has its builder; it must not wait behind c for a slot.
        let never_build = poll_fn(|_| -> Poll<Result<u64, ()>> {
            panic!("a reader of the same cell tried to build its own view");
        });
        let mut joined = std::pin::pin!(first.view("a", at(1, 1), "test", never_build));
        assert!(futures::poll!(&mut joined).is_pending());
        release_a.send(()).unwrap();
        let first_view = a.await.unwrap();
        wait_for(
            "the third builder to reach its gate",
            poll_fn(|cx| {
                assert!(c.as_mut().poll(cx).is_pending());
                if entered.get() == 3 {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            }),
            || format!("{} builders entered", entered.get()),
        )
        .await;
        let Poll::Ready(Ok(joined_view)) = futures::poll!(&mut joined) else {
            panic!("the same-cell reader waited for a load slot");
        };
        assert!(Arc::ptr_eq(&first_view, &joined_view));
        release_b.send(()).unwrap();
        release_c.send(()).unwrap();
        assert_eq!((*b.await.unwrap(), *c.await.unwrap()), (7, 7));
    }

    /// A test view that holds `loaded` bytes when it loads and has kept `grown` since.
    struct Grown {
        loaded: u64,
        grown: u64,
    }

    impl CachedBytes for Grown {
        fn loaded_bytes(&self) -> u64 {
            self.loaded
        }

        fn grown_bytes(&self) -> u64 {
            self.grown
        }
    }

    /// A failed load keeps no entry: reading many sessions that each fail to load leaves the
    /// cache empty, rather than one entry per session past the entry cap.
    #[tokio::test]
    async fn failed_loads_keep_no_entry() {
        let cache: ViewCache<u64> = ViewCache::new(4, u64::MAX);
        for n in 0..16 {
            let failed = cache
                .view(&format!("s{n}"), at(1, 1), "test", async {
                    Err::<u64, ()>(())
                })
                .await;
            assert!(failed.is_err());
        }
        assert_eq!(cache.usage(), (0, 0));
    }

    /// A reader that finds a view loaded before its loader counted it counts the load in full,
    /// once: the view counts its loaded bytes against the cap, not only what it grew since.
    #[tokio::test]
    async fn a_view_found_before_its_loader_counts_it_is_counted_in_full_once() {
        let cache: ViewCache<Grown> = ViewCache::new(4, u64::MAX);
        // The cache as a load leaves it between filling the view's cell and counting the view.
        let first = cache
            .view("s", at(1, 1), "test", async {
                Ok::<_, ()>(Grown {
                    loaded: 100,
                    grown: 5,
                })
            })
            .await
            .unwrap();
        {
            let mut inner = cache.inner.lock().unwrap();
            let entry = inner.entries.get_mut("s").unwrap();
            let bytes = std::mem::take(&mut entry.bytes);
            entry.loaded = 0;
            inner.bytes -= bytes;
            inner.loads = 0;
            inner.loaded_bytes = 0;
            inner.by_reason.clear();
        }
        let found = cache
            .view("s", at(1, 1), "test", async {
                Ok::<_, ()>(Grown {
                    loaded: 1,
                    grown: 1,
                })
            })
            .await
            .unwrap();
        assert!(Arc::ptr_eq(&first, &found));
        assert_eq!(cache.usage(), (1, 105));
        assert_eq!(cache.memory(|_| 0).loads, Some(1));
        assert_eq!(cache.memory(|_| 0).loaded_bytes, Some(100));
        // The loader then takes the lock and counts nothing more.
        cache.inner.lock().unwrap().count("s", &first);
        assert_eq!(cache.usage(), (1, 105));
        assert_eq!(cache.memory(|_| 0).loads, Some(1));
    }

    /// The token counts kept beside a view count against the byte cap, as they grow with the
    /// parts its reads count.
    #[cfg(feature = "test-clock")]
    #[tokio::test]
    async fn a_views_token_counts_count_against_the_byte_cap() {
        let cache: ViewCache<u64> = ViewCache::new(4, u64::MAX);
        let load = |value: u64| async move { Ok::<_, ()>(value) };
        cache.view("s", at(1, 1), "test", load(10)).await.unwrap();
        cache
            .token_counts("s")
            .lock()
            .unwrap()
            .count_parts_for_test(1_000);
        cache.view("s", at(1, 1), "test", load(9)).await.unwrap();
        let (_, bytes) = cache.usage();
        assert!(
            bytes > 10 + 1_000 * 64,
            "a thousand counted parts count against the cap: {bytes} bytes"
        );
        // A view too large with its counts is dropped, counts and all.
        let small: ViewCache<u64> = ViewCache::new(4, 10_000);
        small.view("s", at(1, 1), "test", load(10)).await.unwrap();
        small
            .token_counts("s")
            .lock()
            .unwrap()
            .count_parts_for_test(1_000);
        small.view("s", at(1, 1), "test", load(9)).await.unwrap();
        assert_eq!(small.usage(), (0, 0));
    }

    /// A view let go while it loads still answers the reads that wait for it, is counted as one
    /// load and isn't kept; another session's view stays.
    #[tokio::test]
    async fn a_view_let_go_while_it_loads_answers_its_reads_and_is_not_kept() {
        let cache: ViewCache<u64> = ViewCache::new(4, u64::MAX);
        let load = |value: u64| async move { Ok::<_, ()>(value) };
        cache
            .view("other", at(1, 1), "test", load(5))
            .await
            .unwrap();
        let (release, gate) = tokio::sync::oneshot::channel::<()>();
        let mut first = std::pin::pin!(cache.view("s", at(1, 1), "run.result", async {
            gate.await.unwrap();
            Ok::<_, ()>(7)
        }));
        let mut second = std::pin::pin!(cache.view("s", at(1, 1), "test", load(9)));
        broca_test_support::wait_until("the view is loading", || {
            let loading = futures::FutureExt::now_or_never(&mut first).is_none();
            assert!(loading && futures::FutureExt::now_or_never(&mut second).is_none());
            let views = cache.usage().0;
            async move { (views == 2).then_some(()).ok_or("no load yet".into()) }
        })
        .await;
        cache.let_go("s");
        assert_eq!(cache.usage(), (1, 5));
        release.send(()).unwrap();
        assert_eq!((*first.await.unwrap(), *second.await.unwrap()), (7, 7));
        assert_eq!(cache.usage(), (1, 5));
        let memory = cache.memory(|view| *view as usize);
        assert_eq!((memory.entries, memory.estimated_bytes), (1, 5));
        assert_eq!((memory.loads, memory.loaded_bytes), (Some(2), Some(5 + 7)));
        let reasons = memory.loads_by_reason.unwrap();
        assert_eq!((reasons["run.result"].loads, reasons["test"].loads), (1, 1));
        cache.let_go("never read");
        assert_eq!(cache.usage(), (1, 5));
    }

    /// The token counts beside a view outlive it, and still count against the byte cap: reads of
    /// the session go on using them, and so does its next view, which replaces none.
    #[cfg(feature = "test-clock")]
    #[tokio::test]
    async fn the_token_counts_of_a_view_let_go_are_kept() {
        let cache: ViewCache<u64> = ViewCache::new(4, u64::MAX);
        let load = |value: u64| async move { Ok::<_, ()>(value) };
        cache.view("s", at(1, 1), "test", load(10)).await.unwrap();
        let counts = cache.token_counts("s");
        counts.lock().unwrap().count_parts_for_test(1_000);
        let held = counts.lock().unwrap().held_bytes() as u64;
        cache.let_go("s");
        assert_eq!(cache.usage(), (0, held));
        assert!(cache.kept("s", at(1, 1), "test").is_none());
        assert!(Arc::ptr_eq(&counts, &cache.token_counts("s")));
        let memory = cache.memory(|view| *view as usize);
        assert_eq!((memory.entries, memory.estimated_bytes), (0, held));

        cache.view("s", at(2, 1), "test", load(20)).await.unwrap();
        assert!(Arc::ptr_eq(&counts, &cache.token_counts("s")));
        assert_eq!(cache.usage(), (1, 20 + held));
        assert_eq!(cache.memory(|_| 0).reloads, Some(0));
        // Nothing but its counts is left of a view let go, so the cache can still drop them.
        cache.let_go("s");
        for name in ["a", "b", "c", "d"] {
            cache.view(name, at(1, 1), "test", load(1)).await.unwrap();
        }
        assert_eq!(cache.usage(), (4, 4));
    }

    /// Readers of one session at one position share one load; the next read is served from the
    /// cache without loading.
    #[tokio::test]
    async fn concurrent_readers_share_one_load() {
        let cache: Arc<ViewCache<u64>> = Arc::new(ViewCache::new(4, u64::MAX));
        let loads = Arc::new(AtomicUsize::new(0));
        let release = Arc::new(tokio::sync::Notify::new());
        let readers: Vec<_> = (0..8)
            .map(|_| {
                let (cache, loads, release) =
                    (Arc::clone(&cache), Arc::clone(&loads), Arc::clone(&release));
                tokio::spawn(async move {
                    cache
                        .view("s", at(1, 10), "test", async {
                            loads.fetch_add(1, Ordering::SeqCst);
                            release.notified().await;
                            Ok::<_, ()>(7)
                        })
                        .await
                })
            })
            .collect();
        broca_test_support::wait_until("the first reader is loading", || async {
            match loads.load(Ordering::SeqCst) {
                0 => Err("no load started yet".into()),
                _ => Ok(()),
            }
        })
        .await;
        release.notify_one();
        for reader in readers {
            assert_eq!(*reader.await.unwrap().unwrap(), 7);
        }
        assert_eq!(loads.load(Ordering::SeqCst), 1);
        let again = cache
            .view("s", at(1, 10), "test", async {
                loads.fetch_add(1, Ordering::SeqCst);
                Ok::<_, ()>(8)
            })
            .await
            .unwrap();
        assert_eq!((*again, loads.load(Ordering::SeqCst)), (7, 1));
    }

    /// A session at a new position (another head version, or a longer log) is loaded again, and
    /// its view replaces the older one.
    #[tokio::test]
    async fn a_new_position_loads_again_and_replaces_the_old_view() {
        let cache: ViewCache<u64> = ViewCache::new(4, u64::MAX);
        let load = |value: u64| async move { Ok::<_, ()>(value) };
        assert_eq!(
            *cache.view("s", at(1, 10), "test", load(1)).await.unwrap(),
            1
        );
        assert_eq!(
            *cache
                .view("s", at(2, 10), "run.result", load(2))
                .await
                .unwrap(),
            2
        );
        assert_eq!(
            *cache.view("s", at(2, 11), "test", load(3)).await.unwrap(),
            3
        );
        // A reader served the kept view counts a hit, and no load, under its own reason.
        assert_eq!(
            *cache.view("s", at(2, 11), "expiry", load(9)).await.unwrap(),
            3
        );
        assert_eq!(cache.usage().0, 1);
        // A failed load keeps nothing, not even the view it was to replace, and the next reader
        // loads.
        assert!(cache
            .view("s", at(3, 1), "test", async { Err(()) })
            .await
            .is_err());
        assert_eq!(cache.usage(), (0, 0));
        assert_eq!(
            *cache.view("s", at(3, 1), "test", load(4)).await.unwrap(),
            4
        );
        // The memory report counts each load that succeeded and its bytes, and the two that
        // replaced a view of the session at an older position: the last replaced none, the
        // failed load having dropped the view it was to replace.
        let memory = cache.memory(|view| *view as usize);
        assert_eq!(memory.loads, Some(4));
        assert_eq!(memory.loaded_bytes, Some(1 + 2 + 3 + 4));
        assert_eq!(memory.reloads, Some(2));
        assert_eq!(memory.hits, Some(1));
        // And the same counts by the reason of the reader whose load filled the view, or that the
        // kept view served.
        let by = |loads, loaded_bytes, reloads, hits| broca_wire::ViewLoads {
            loads,
            loaded_bytes,
            reloads,
            hits,
        };
        assert_eq!(
            memory.loads_by_reason,
            Some(
                [
                    ("expiry".to_owned(), by(0, 0, 0, 1)),
                    ("run.result".to_owned(), by(1, 2, 1, 0)),
                    ("test".to_owned(), by(3, 1 + 3 + 4, 1, 0)),
                ]
                .into()
            )
        );
    }

    /// The least recently used view goes first, by count and by estimated bytes.
    #[tokio::test]
    async fn the_cache_stays_within_its_bounds() {
        let load = |value: u64| async move { Ok::<_, ()>(value) };
        let cache: ViewCache<u64> = ViewCache::new(2, u64::MAX);
        cache.view("a", at(1, 1), "test", load(1)).await.unwrap();
        cache.view("b", at(1, 1), "test", load(2)).await.unwrap();
        cache.view("a", at(1, 1), "test", load(9)).await.unwrap();
        cache.view("c", at(1, 1), "test", load(3)).await.unwrap();
        assert_eq!(cache.usage().0, 2);
        // `b` was the least recently used, so it is loaded again.
        assert_eq!(
            *cache.view("b", at(1, 1), "test", load(4)).await.unwrap(),
            4
        );
        assert_eq!(
            *cache.view("c", at(1, 1), "test", load(9)).await.unwrap(),
            3
        );

        let per_view = 500;
        let cache: ViewCache<u64> = ViewCache::new(10, 2 * per_view);
        for name in ["a", "b", "c"] {
            cache
                .view(name, at(1, 100), "test", load(per_view))
                .await
                .unwrap();
        }
        assert_eq!(cache.usage(), (2, 2 * per_view));
    }

    /// A view larger than the byte cap alone isn't kept, never pushes out the views that fit, and
    /// is counted, by the cache and over the process.
    #[tokio::test]
    async fn a_view_over_the_byte_cap_is_counted_and_never_kept() {
        let load = |value: u64| async move { Ok::<_, ()>(value) };
        let cache: ViewCache<u64> = ViewCache::new(10, 1_000);
        cache.view("a", at(1, 1), "test", load(400)).await.unwrap();
        cache.view("b", at(1, 1), "test", load(400)).await.unwrap();
        let before = super::views_over_cap();
        assert_eq!(
            *cache
                .view("big", at(1, 1), "test", load(1_001))
                .await
                .unwrap(),
            1_001
        );
        assert_eq!(cache.usage(), (2, 800));
        assert_eq!(cache.memory(|_| 0).views_over_cap, Some(1));
        assert!(super::views_over_cap() > before);
        // The views that fit are still served without loading.
        assert_eq!(
            *cache.view("a", at(1, 1), "test", load(9)).await.unwrap(),
            400
        );
        assert_eq!(
            *cache.view("b", at(1, 1), "test", load(9)).await.unwrap(),
            400
        );
    }
}

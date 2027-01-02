//! The run's writer when the session belongs to an actor.
//!
//! A session actor owns its `Session` for its whole life, and appends to it while a run is
//! active: a steer or a queued send is durable before its sender hears back, and that can't
//! wait for a model step to end. So a run doesn't hold the session. It writes through an
//! [`ActorWriter`], which sends each call to the actor and keeps its own copy of the two folds.
//!
//! **The copy.** It's cloned from the actor's folds when the run starts. Every reply the actor
//! sends carries the records the actor appended on its own since the copy was last brought up
//! to date, in seq order, and the copy folds them before anything else. So after each writer
//! call the copy equals the session's folds. Between calls it may lag them, as a snapshot would.
//! The actor tells the link which records were its own through [`RunLink::note_own`].
//!
//! **`append_with`.** Its batch is built from the folds as they stand, and must not miss a
//! record another appender added just before it. So the writer first asks the actor to hold:
//! the actor sends the records the copy lacks and then waits for the batch, appending nothing
//! else meanwhile. The writer brings its copy up to date, builds the batch and sends it. The
//! hold lasts only for that synchronous build.
//!
//! **Seals** run in the actor on the session itself, and replace the copy, since the window
//! changes at a cut. Reads that go past the folds are requests to the actor.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};

use broca_core::tool_media::MediaCapture;
use broca_session_store::fold::conversation::Conversation;
use broca_session_store::fold::operations::{Operations, Pending};
use broca_session_store::record::{Record, RunStart};
use broca_session_store::session::{Carry, OpenCallRecords, SessionError, StoredEntry};
use tokio::sync::{mpsc, oneshot};

use crate::answer_evidence::{Query, Row};
use crate::payer_confirmation::{PayerConfirmation, WriterSnapshot};
use crate::writer::{AttemptRequests, QueueBoundary, QueueBoundaryState, SendRecords, Writer};

mod payer_lane;
pub use payer_lane::{PayerClaim, PayerHandle, PayerRefusal};

/// Records the actor appended on its own, with their seqs, oldest first: what a run's copy of
/// the folds hasn't folded yet.
pub type Missed = Vec<(u64, Record)>;

/// The folds and next seq as a seal left them, whether it succeeded or not.
pub struct Snapshot {
    pub conversation: Conversation,
    pub operations: Operations,
    pub next_seq: u64,
    pub message_id_prefix: String,
    names_selected_turn: bool,
    names_refusal_mode: bool,
}

type Reply<T> = oneshot::Sender<Result<T, SessionError>>;

/// The records the run's copy lacks and the private sender for its batch.
pub struct HoldReply {
    missed: Missed,
    names_selected_turn: bool,
    names_refusal_mode: bool,
    batch: oneshot::Sender<HeldBatch>,
}

struct HeldBatch {
    records: Vec<Record>,
    barrier: bool,
    reply: Reply<(u64, Vec<Record>)>,
}

/// Authorization for one queued start batch, subject to the actor's queue and time checks.
pub enum QueuedStartDecision {
    Refused,
    Granted {
        valid_until_ms: u64,
    },
    /// The batch only places the send and records a pre-model pause or end.
    Blocked,
}

/// Routing evidence travels with the one start write it can authorize. The
/// actor checks it against its own queue after storing the run's setup parts.
pub trait QueuedStartCheck: Send + Sync {
    /// Return the exclusive deadline only for the approved start. The actor
    /// samples its clock once, after all checks that can read parts.
    fn valid_until_ms(
        &self,
        bind: &broca_protocol::BindIdentity,
        pending: &Pending,
        start: &RunStart,
        parts: &dyn crate::Parts,
    ) -> Option<u64>;

    /// Check the entire write, including the close of a blocked start. The
    /// default checks only the start record and can authorize only a grant.
    fn check_batch(
        &self,
        bind: &broca_protocol::BindIdentity,
        pending: &Pending,
        start: &RunStart,
        _records: &[Record],
        parts: &dyn crate::Parts,
    ) -> QueuedStartDecision {
        match self.valid_until_ms(bind, pending, start, parts) {
            Some(valid_until_ms) => QueuedStartDecision::Granted { valid_until_ms },
            None => QueuedStartDecision::Refused,
        }
    }
}

/// Window messages with all their content, by ordinal.
pub type WholeMessages = std::collections::HashMap<u64, Arc<broca_protocol::Message>>;

/// One call a run's writer makes to the actor that owns the session.
pub enum Request {
    RequireCycleGuidance {
        reply: Reply<()>,
    },
    RequirePersistentReasoning {
        reply: Reply<()>,
    },
    RequireChatArrivalOrder {
        reply: Reply<()>,
    },
    Append {
        records: Vec<Record>,
        barrier: bool,
        queued_start: Option<Arc<dyn QueuedStartCheck>>,
        reply: Reply<(Missed, u64)>,
    },
    /// Starts a hold: the actor sends a private continuation and waits for the batch or for the
    /// run to drop the continuation. Other requests stay queued until the hold ends.
    Hold {
        queued_start: Option<Arc<dyn QueuedStartCheck>>,
        reply: Reply<HoldReply>,
    },
    /// Reads the actual session, optionally keeping it unchanged until `held` closes.
    WriterSnapshot {
        reply: Reply<WriterSnapshot>,
        held: Option<oneshot::Receiver<()>>,
    },
    ArmPayer {
        reply: Reply<Box<payer_lane::WriterLane>>,
    },
    PayerDecision(payer_lane::Decision),
    /// Asks for the records the run's copy lacks, appending nothing.
    CaughtUp {
        reply: Reply<(Missed, bool, bool)>,
    },
    ModelSending {
        sending: Box<crate::model_change::Sending>,
        reply: Reply<(Missed, Option<(u64, Record)>)>,
    },
    ModelBudget {
        budget: Arc<crate::spend_limit::RunBudget>,
        reply: Reply<()>,
    },
    SendRecords {
        submission_id: String,
        reply: Reply<(Missed, SendRecords)>,
    },
    AnswerEvidence {
        query: Query,
        reply: Reply<Row>,
    },
    OpenLogRecords {
        include_sealed_calls: bool,
        reply: Reply<OpenCallRecords>,
    },
    ResponsesReasoningRemovals {
        run_id: String,
        from_ordinal: u64,
        before_seq: Option<u64>,
        reply: Reply<crate::responses_reasoning::ResponsesReasoningRemovals>,
    },
    CutRecords {
        reply: Reply<Vec<Record>>,
    },
    NewestAnsweredStep {
        reply: Reply<Vec<(u64, Record)>>,
    },
    KeySearchRows {
        run_id: String,
        reply: Reply<Vec<(u64, Record)>>,
    },
    ApplyMayEraseNotes {
        generation: u64,
        reply: Reply<bool>,
    },
    RunHasAttempt {
        run_id: String,
        reply: Reply<bool>,
    },
    SigningConfig {
        run_id: String,
        reply: Reply<Option<crate::writer::SigningConfig>>,
    },
    LogBefore {
        seq: u64,
        reply: Reply<broca_session_store::session::LogFrom>,
    },
    OpenRunTail {
        run_id: String,
        first: u64,
        reply: Reply<Vec<(u64, Record)>>,
    },
    NewestPause {
        run_id: String,
        reply: Reply<Option<(u64, Arc<broca_session_store::record::Pause>)>>,
    },
    AcceptedSend {
        account: String,
        since_ms: u64,
        reply: Reply<broca_core::provider::AcceptedSendEvidence>,
    },
    RidingRefresh {
        candidate: crate::writer::RidingCandidate,
        reply: Reply<Option<crate::writer::RidingRefresh>>,
    },
    CommitRidingRefresh {
        refresh: crate::writer::RidingRefresh,
        reply: Reply<(Missed, Option<u64>)>,
    },
    RunStart {
        run_id: String,
        reply: Reply<Option<RunStart>>,
    },
    RunStarts {
        run_ids: Vec<String>,
        reply: Reply<Vec<Option<RunStart>>>,
    },
    MidRunApplies {
        run_id: String,
        through_step: u64,
        reply: Reply<Vec<crate::writer::StepPlanApply>>,
    },
    ToolIntent {
        call_key: String,
        reply: Reply<Option<broca_session_store::record::ToolIntent>>,
    },
    EntryByMid {
        mid: String,
        reply: Reply<Option<StoredEntry>>,
    },
    EntryAt {
        ordinal: u64,
        reply: Reply<Option<StoredEntry>>,
    },
    MovedThrough {
        reply: Reply<Option<broca_session_store::session::MovedThrough>>,
    },
    InEarlierPart {
        mid: String,
        reply: Reply<bool>,
    },
    EntriesByMid {
        mids: Vec<String>,
        reply: Reply<Vec<StoredEntry>>,
    },
    EntriesBetween {
        from: u64,
        through: u64,
        reply: Reply<Vec<StoredEntry>>,
    },
    SealedDerived {
        reply: Reply<Option<Arc<dyn std::any::Any + Send + Sync>>>,
    },
    KeepSealedDerived {
        value: Arc<dyn std::any::Any + Send + Sync>,
        reply: Reply<()>,
    },
    Enrollment {
        reply: Reply<Option<broca_session_store::session::EnrollmentOverlay>>,
    },
    PutEnrollment {
        entries: broca_session_store::record::EnrolledEntries,
        reply: Reply<broca_session_store::record::EnrollmentOverlayRef>,
    },
    WindowMessageWhole {
        ordinal: u64,
        reply: Reply<Arc<broca_protocol::Message>>,
    },
    WindowMessagesWhole {
        ordinals: Vec<u64>,
        reply: Reply<WholeMessages>,
    },
    Release {
        blocks: Vec<(u64, Vec<usize>)>,
        reply: Reply<()>,
    },
    Seal {
        /// `Some` for a cut before the entry with this ordinal, `None` for a ledger seal.
        ordinal: Option<u64>,
        carry: Vec<Record>,
        window_repetition: Option<serde_json::Value>,
        now_ms: u64,
        reply: Reply<(Snapshot, Result<(), SessionError>)>,
    },
}

/// The run's writer: a client of the actor that owns the session.
pub struct ActorWriter {
    queued_start: Option<Arc<dyn QueuedStartCheck>>,
    payer: Option<Box<payer_lane::WriterLane>>,
    payer_fence: Option<crate::payer_fence::PayerFence>,
    cache_evidence: Option<broca_core::provider::CacheEvidenceSource>,
    attempt_evidence: Option<Arc<std::sync::atomic::AtomicBool>>,
    message_ids: Option<crate::entries::MessageIds>,
    attempt_requests: Option<AttemptRequests>,
    request_shapes: Option<broca_core::request_shape::RequestShapes>,
    marks_spend_resumes: bool,
    admit_mid_run_apply: bool,
    model_follow: Option<broca_session_store::record::ModelFollow>,
    records_model_request_facts: bool,
    /// Whether the session was free of a freeze when its owner made this writer
    /// ([`Writer::started_unfrozen`]).
    started_unfrozen: bool,
    names_selected_turn: bool,
    names_refusal_mode: bool,
    queue_boundary: Mutex<Weak<Mutex<QueueBoundaryState>>>,
    requests: mpsc::Sender<Request>,
    conversation: Conversation,
    operations: Operations,
    retired_tag_floor: u64,
    session_id: String,
    account_history: broca_session_store::codec::Id128,
    next_seq: u64,
    message_id_prefix: String,
    media: Option<Arc<dyn MediaCapture>>,
    /// The seq of the session's last record known durable, for reporters that must name only
    /// durable records.
    durable_head: Arc<AtomicU64>,
    /// Where the run's transcript handle goes for the actor's memory report, when it asks for one
    /// (see [`ActorWriter::sharing_window`]).
    window: Option<RunWindow>,
}

/// Where a run leaves its owner a weak handle on the transcript it keeps (see
/// [`Writer::share_window`]). The owner reads it for its memory report and clears it when the run
/// ends.
pub type RunWindow = Arc<std::sync::Mutex<Option<crate::compaction::WeakWindow>>>;

/// The actor's end of a run's writer.
pub struct RunLink {
    payer: Option<Box<payer_lane::LinkLane>>,
    requests: mpsc::Receiver<Request>,
    /// What the actor appended on its own since the run's copy last caught up.
    missed: Missed,
    /// The run's display output, for a session whose display is published: flushed before each
    /// append that ends a message or the run (see [`RunLink::flush_display`]).
    display: Option<mpsc::Sender<broca_core::output_events::OutputEvent>>,
}

impl ActorWriter {
    pub fn with_payer_fence(mut self, fence: Option<crate::payer_fence::PayerFence>) -> Self {
        self.payer_fence = fence;
        self
    }

    pub fn payer_fence(&self) -> Option<&crate::payer_fence::PayerFence> {
        self.payer_fence.as_ref()
    }

    /// Only a new executor attempt can supply another check. An append of the
    /// question itself doesn't consume the check intended for the run start.
    pub fn guard_queued_start(
        &mut self,
        check: Arc<dyn QueuedStartCheck>,
    ) -> Result<(), SessionError> {
        if self.queued_start.is_some() {
            return Err(SessionError::StartedTooLate);
        }
        self.queued_start = Some(check);
        Ok(())
    }

    pub fn with_spend_resume_marks(mut self, enabled: bool) -> Self {
        self.marks_spend_resumes = enabled;
        self
    }

    pub fn with_attempt_evidence(
        mut self,
        evidence: Option<Arc<std::sync::atomic::AtomicBool>>,
    ) -> Self {
        self.attempt_evidence = evidence;
        self
    }

    pub fn with_cache_evidence(
        mut self,
        source: Option<broca_core::provider::CacheEvidenceSource>,
    ) -> Self {
        self.cache_evidence = source;
        self
    }

    pub fn cache_evidence_source(&self) -> Option<broca_core::provider::CacheEvidenceSource> {
        self.cache_evidence.clone()
    }
    /// Shares final entry ids with the actor's live-event observer, without writing records.
    pub fn with_message_ids(mut self, ids: Option<crate::entries::MessageIds>) -> Self {
        self.message_ids = ids;
        self
    }

    pub fn with_attempt_requests(mut self, requests: Option<AttemptRequests>) -> Self {
        self.attempt_requests = requests;
        self
    }

    pub fn with_request_shapes(mut self, shapes: broca_core::request_shape::RequestShapes) -> Self {
        self.request_shapes = Some(shapes);
        self
    }

    pub fn with_mid_run_apply(mut self, admit: bool) -> Self {
        self.admit_mid_run_apply = admit;
        self
    }

    pub fn with_model_follow(
        mut self,
        follow: Option<broca_session_store::record::ModelFollow>,
    ) -> Self {
        self.model_follow = follow;
        self
    }

    pub fn with_model_request_facts(mut self, enabled: bool) -> Self {
        self.records_model_request_facts = enabled;
        self
    }

    /// A writer for a run, starting from the session's folds as they stand, and the actor's end
    /// of it. `media` is where a tool result's media is captured while its call runs; the actor
    /// stores those bytes when it appends the result's record.
    pub fn new<W: Writer>(session: &W, media: Option<Arc<dyn MediaCapture>>) -> (Self, RunLink) {
        // One request at a time: the writer waits for each reply before sending the next.
        let (sender, receiver) = mpsc::channel(1);
        (
            Self {
                queued_start: None,
                payer: None,
                payer_fence: None,
                cache_evidence: None,
                attempt_evidence: None,
                message_ids: None,
                attempt_requests: None,
                request_shapes: None,
                marks_spend_resumes: false,
                admit_mid_run_apply: false,
                model_follow: None,
                records_model_request_facts: false,
                started_unfrozen: session.operations().harness_freeze.is_none(),
                names_selected_turn: session.names_selected_turn(),
                names_refusal_mode: session.names_refusal_mode(),
                queue_boundary: Mutex::default(),
                requests: sender,
                conversation: session.conversation().clone(),
                operations: session.operations().clone(),
                retired_tag_floor: session.retired_tag_floor(),
                session_id: session.session_id(),
                account_history: session.account_history(),
                next_seq: session.next_seq(),
                message_id_prefix: session.message_id_prefix(),
                media,
                // A run starts after a barrier: the writer's open, a run's end or the actor's
                // own append, each synced. So every record the session holds is durable.
                durable_head: Arc::new(AtomicU64::new(session.next_seq().saturating_sub(1))),
                window: None,
            },
            RunLink {
                payer: None,
                requests: receiver,
                missed: Vec::new(),
                display: None,
            },
        )
    }

    /// This writer leaves the run's transcript handle in `window` (see [`RunWindow`]).
    pub fn sharing_window(mut self, window: RunWindow) -> Self {
        self.window = Some(window);
        self
    }

    async fn ask<T>(&self, make: impl FnOnce(Reply<T>) -> Request) -> Result<T, SessionError> {
        let (reply, answer) = oneshot::channel();
        self.requests
            .send(make(reply))
            .await
            .map_err(|_| SessionError::OwnerGone)?;
        answer.await.map_err(|_| SessionError::OwnerGone)?
    }

    pub(crate) async fn ask_writer_snapshot(
        &self,
        held: Option<oneshot::Receiver<()>>,
    ) -> Result<WriterSnapshot, SessionError> {
        self.ask(|reply| Request::WriterSnapshot { reply, held })
            .await
    }

    /// The seq of the session's last record known durable. It moves on each barrier the run
    /// appends and each record the actor appends, which it syncs before anyone hears of it.
    pub fn durable_head(&self) -> Arc<AtomicU64> {
        Arc::clone(&self.durable_head)
    }

    fn durable_through(&self, seq: u64) {
        self.durable_head.fetch_max(seq, Ordering::AcqRel);
    }

    /// Folds what the actor appended since the copy last caught up.
    fn catch_up(&mut self, missed: Missed) -> Result<(), SessionError> {
        for (seq, record) in &missed {
            self.fold(*seq, record)?;
            self.durable_through(*seq);
        }
        Ok(())
    }

    fn fold(&mut self, seq: u64, record: &Record) -> Result<(), SessionError> {
        broca_session_store::session::apply(
            &mut self.conversation,
            &mut self.operations,
            seq,
            record,
        )
        .map_err(SessionError::Fold)?;
        let changed_occurrence = match record {
            Record::RunStart(start) => start.submission_id.as_deref(),
            Record::Delivery(delivery) => Some(delivery.submission_id.as_str()),
            Record::Retraction(retraction) => Some(retraction.submission_id.as_str()),
            Record::SendEnded(ended) => Some(ended.submission_id.as_str()),
            // A removal would consume every row with this id, including the uncollected append.
            Record::QueuedSend(send) => Some(send.submission_id.as_str()),
            _ => None,
        };
        if let Some(id) = changed_occurrence {
            if let Some(boundary) = self.watched_queue_boundary() {
                boundary.state().live.remove(id);
            }
        }
        self.next_seq = seq + 1;
        Ok(())
    }

    /// Folds the run's own batch, appended at `first`.
    fn fold_own(&mut self, first: u64, records: &[Record]) -> Result<(), SessionError> {
        for (position, record) in records.iter().enumerate() {
            self.fold(first + position as u64, record)?;
        }
        Ok(())
    }

    fn replace(&mut self, snapshot: Snapshot) {
        self.observe_reader_floor(snapshot.names_selected_turn, snapshot.names_refusal_mode);
        if let Some(boundary) = self.watched_queue_boundary() {
            // A replacement may include removals the run did not fold individually.
            boundary.state().live.clear();
        }
        self.conversation = snapshot.conversation;
        self.operations = snapshot.operations;
        self.next_seq = snapshot.next_seq;
        self.message_id_prefix = snapshot.message_id_prefix;
    }

    fn observe_reader_floor(&mut self, names_selected_turn: bool, names_refusal_mode: bool) {
        if names_selected_turn && !self.names_selected_turn {
            self.names_selected_turn = true;
            if let Some(boundary) = self.watched_queue_boundary() {
                boundary.state().selected = true;
            }
        }
        if names_refusal_mode && !self.names_refusal_mode {
            self.names_refusal_mode = true;
            if let Some(boundary) = self.watched_queue_boundary() {
                boundary.state().refusal_mode = true;
            }
        }
    }

    fn watched_queue_boundary(&mut self) -> Option<QueueBoundary> {
        self.queue_boundary
            .get_mut()
            .expect("queue boundary watch")
            .upgrade()
            .map(QueueBoundary)
    }

    async fn seal(
        &mut self,
        ordinal: Option<u64>,
        carry: &Carry<'_>,
        now_ms: u64,
    ) -> Result<(), SessionError> {
        let (snapshot, sealed) = self
            .ask(|reply| Request::Seal {
                ordinal,
                carry: carry.records.to_vec(),
                window_repetition: carry.window_repetition.clone(),
                now_ms,
                reply,
            })
            .await?;
        self.replace(snapshot);
        sealed?;
        // A seal commits the session's new log, synced, before it answers.
        self.durable_through(self.next_seq.saturating_sub(1));
        Ok(())
    }
}

impl Writer for ActorWriter {
    fn marks_spend_resumes(&self) -> bool {
        self.marks_spend_resumes
    }

    async fn answer_evidence(&self, query: Query) -> Result<Row, SessionError> {
        self.ask(|reply| Request::AnswerEvidence { query, reply })
            .await
    }

    fn record_tool_outcome_watermarks(&self, _: &mut [Record]) -> Result<(), SessionError> {
        // The run's copy does not own the writer or its current log activity. RunLink stamps
        // held batches on the writer that will append them, after the run sends the batch.
        Err(SessionError::OwnerGone)
    }

    async fn require_cycle_guidance(&mut self) -> Result<(), SessionError> {
        self.ask(|reply| Request::RequireCycleGuidance { reply })
            .await
    }

    async fn require_persistent_reasoning(&mut self) -> Result<(), SessionError> {
        self.ask(|reply| Request::RequirePersistentReasoning { reply })
            .await
    }

    async fn require_chat_arrival_order(&mut self) -> Result<(), SessionError> {
        self.ask(|reply| Request::RequireChatArrivalOrder { reply })
            .await
    }

    fn set_attempt_evidence(&self, reports: bool) {
        if let Some(evidence) = &self.attempt_evidence {
            evidence.store(reports, Ordering::Release);
        }
    }

    async fn mid_run_applies(
        &self,
        run_id: &str,
        through_step: u64,
    ) -> Result<Vec<crate::writer::StepPlanApply>, SessionError> {
        self.ask(|reply| Request::MidRunApplies {
            run_id: run_id.into(),
            through_step,
            reply,
        })
        .await
    }

    async fn cut_records(&self) -> Result<Vec<Record>, SessionError> {
        self.ask(|reply| Request::CutRecords { reply }).await
    }

    async fn newest_answered_step(&self) -> Result<Vec<(u64, Record)>, SessionError> {
        self.ask(|reply| Request::NewestAnsweredStep { reply })
            .await
    }

    async fn key_search_rows(&self, run_id: &str) -> Result<Vec<(u64, Record)>, SessionError> {
        self.ask(|reply| Request::KeySearchRows {
            run_id: run_id.to_owned(),
            reply,
        })
        .await
    }

    async fn apply_may_erase_notes(&self, generation: u64) -> Result<bool, SessionError> {
        self.ask(|reply| Request::ApplyMayEraseNotes { generation, reply })
            .await
    }

    async fn run_has_attempt(&self, run_id: &str) -> Result<bool, SessionError> {
        self.ask(|reply| Request::RunHasAttempt {
            run_id: run_id.into(),
            reply,
        })
        .await
    }

    async fn signing_config(
        &self,
        run_id: &str,
    ) -> Result<Option<crate::writer::SigningConfig>, SessionError> {
        self.ask(|reply| Request::SigningConfig {
            run_id: run_id.into(),
            reply,
        })
        .await
    }
    async fn responses_reasoning_removals(
        &self,
        run_id: &str,
        from_ordinal: u64,
        before_seq: Option<u64>,
    ) -> Result<crate::responses_reasoning::ResponsesReasoningRemovals, SessionError> {
        self.ask(|reply| Request::ResponsesReasoningRemovals {
            run_id: run_id.into(),
            from_ordinal,
            before_seq,
            reply,
        })
        .await
    }

    async fn accepted_send(
        &self,
        account: &str,
        since_ms: u64,
    ) -> Result<broca_core::provider::AcceptedSendEvidence, SessionError> {
        self.ask(|reply| Request::AcceptedSend {
            account: account.to_owned(),
            since_ms,
            reply,
        })
        .await
    }

    async fn append(&mut self, records: &[Record], barrier: bool) -> Result<u64, SessionError> {
        let barrier = barrier || crate::writer::must_be_durable(records);
        let queued_start = if self.queued_start.is_some()
            && records.iter().any(|r| matches!(r, Record::RunStart(_)))
        {
            self.queued_start.take()
        } else {
            None
        };
        let (missed, first) = self
            .ask(|reply| Request::Append {
                records: records.to_vec(),
                barrier,
                queued_start,
                reply,
            })
            .await?;
        self.catch_up(missed)?;
        self.fold_own(first, records)?;
        if barrier && !records.is_empty() {
            self.durable_through(first + records.len() as u64 - 1);
        }
        Ok(first)
    }

    async fn caught_up(&mut self) -> Result<(), SessionError> {
        let (missed, names_selected_turn, names_refusal_mode) =
            self.ask(|reply| Request::CaughtUp { reply }).await?;
        self.observe_reader_floor(names_selected_turn, names_refusal_mode);
        self.catch_up(missed)
    }

    async fn commit_model_sending(
        &mut self,
        sending: crate::model_change::Sending,
    ) -> Result<Option<(u64, Record)>, SessionError> {
        let (missed, saved) = self
            .ask(|reply| Request::ModelSending {
                sending: Box::new(sending),
                reply,
            })
            .await?;
        self.catch_up(missed)?;
        if let Some((seq, record)) = &saved {
            self.fold_own(*seq, std::slice::from_ref(record))?;
            self.durable_through(*seq);
        }
        Ok(saved)
    }

    async fn adopt_model_budget(
        &mut self,
        budget: Arc<crate::spend_limit::RunBudget>,
    ) -> Result<(), SessionError> {
        self.ask(|reply| Request::ModelBudget { budget, reply })
            .await
    }

    async fn writer_snapshot(&self) -> Result<WriterSnapshot, SessionError> {
        self.ask_writer_snapshot(None).await
    }

    fn payer_confirmation(&self) -> Option<&dyn PayerConfirmation> {
        Some(self)
    }

    fn names_selected_turn(&self) -> bool {
        self.names_selected_turn
    }

    fn names_refusal_mode(&self) -> bool {
        self.names_refusal_mode
    }

    fn watch_queue_boundary(&self, submission_ids: &[&str]) -> QueueBoundary {
        let boundary = QueueBoundary::new(
            self.names_selected_turn,
            self.names_refusal_mode,
            submission_ids,
        );
        *self.queue_boundary.lock().expect("queue boundary watch") = Arc::downgrade(&boundary.0);
        boundary
    }

    async fn send_records(&mut self, submission_id: &str) -> Result<SendRecords, SessionError> {
        let (missed, answer) = self
            .ask(|reply| Request::SendRecords {
                submission_id: submission_id.to_owned(),
                reply,
            })
            .await?;
        self.observe_reader_floor(answer.names_selected_turn, answer.names_refusal_mode);
        self.catch_up(missed)?;
        Ok(answer)
    }

    async fn append_with(
        &mut self,
        build: &mut (dyn for<'s> FnMut(&'s Conversation, &'s Operations, u64) -> Vec<Record>
                  + Send),
        barrier: bool,
    ) -> Result<Vec<Record>, SessionError> {
        // The run holds the writer while numbering its first messages. Pass
        // the start check to the actor before that hold: only the finished
        // batch tells us whether this write starts the run.
        let HoldReply {
            missed,
            names_selected_turn,
            names_refusal_mode,
            batch,
        } = self
            .ask(|reply| Request::Hold {
                queued_start: self.queued_start.clone(),
                reply,
            })
            .await?;
        self.observe_reader_floor(names_selected_turn, names_refusal_mode);
        self.catch_up(missed)?;
        let records = build(&self.conversation, &self.operations, self.next_seq);
        if self.queued_start.is_some() && records.iter().any(|r| matches!(r, Record::RunStart(_))) {
            self.queued_start = None;
        }
        let barrier = barrier || crate::writer::must_be_durable(&records);
        let (reply, receive) = oneshot::channel();
        batch
            .send(HeldBatch {
                records,
                barrier,
                reply,
            })
            .map_err(|_| SessionError::OwnerGone)?;
        let (first, records) = receive.await.map_err(|_| SessionError::OwnerGone)??;
        self.fold_own(first, &records)?;
        if barrier && !records.is_empty() {
            self.durable_through(first + records.len() as u64 - 1);
        }
        Ok(records)
    }

    fn conversation(&self) -> &Conversation {
        &self.conversation
    }

    fn operations(&self) -> &Operations {
        &self.operations
    }

    fn session_id(&self) -> String {
        self.session_id.clone()
    }

    fn account_history(&self) -> broca_session_store::codec::Id128 {
        self.account_history
    }

    fn next_seq(&self) -> u64 {
        self.next_seq
    }

    fn retired_tag_floor(&self) -> u64 {
        self.retired_tag_floor
    }

    fn message_id_prefix(&self) -> String {
        self.message_id_prefix.clone()
    }

    fn message_ids(&self) -> Option<crate::entries::MessageIds> {
        self.message_ids.clone()
    }

    fn attempt_requests(&self) -> Option<&AttemptRequests> {
        self.attempt_requests.as_ref()
    }

    fn request_shapes(&self) -> Option<&broca_core::request_shape::RequestShapes> {
        self.request_shapes.as_ref()
    }

    fn admit_mid_run_apply(&self) -> bool {
        self.admit_mid_run_apply
    }

    fn model_follow(&self) -> Option<&broca_session_store::record::ModelFollow> {
        self.model_follow.as_ref()
    }

    fn records_model_request_facts(&self) -> bool {
        self.records_model_request_facts
    }

    fn started_unfrozen(&self) -> bool {
        self.started_unfrozen
    }

    async fn riding_refresh(
        &self,
        candidate: crate::writer::RidingCandidate,
    ) -> Result<Option<crate::writer::RidingRefresh>, SessionError> {
        self.ask(|reply| Request::RidingRefresh { candidate, reply })
            .await
    }

    async fn commit_riding_refresh(
        &mut self,
        refresh: crate::writer::RidingRefresh,
    ) -> Result<Option<u64>, SessionError> {
        let record = Record::RefreshApplied(refresh.applied.clone());
        let (missed, first) = self
            .ask(|reply| Request::CommitRidingRefresh { refresh, reply })
            .await?;
        self.catch_up(missed)?;
        if let Some(first) = first {
            self.fold_own(first, &[record])?;
            self.durable_through(first);
        }
        Ok(first)
    }

    async fn open_log_records(&self) -> Result<Vec<(u64, Record)>, SessionError> {
        self.ask(|reply| Request::OpenLogRecords {
            include_sealed_calls: false,
            reply,
        })
        .await
        .map(|read| read.records)
    }

    async fn open_call_records(&self) -> Result<OpenCallRecords, SessionError> {
        self.ask(|reply| Request::OpenLogRecords {
            include_sealed_calls: true,
            reply,
        })
        .await
    }

    async fn log_before(
        &self,
        seq: u64,
    ) -> Result<broca_session_store::session::LogFrom, SessionError> {
        self.ask(|reply| Request::LogBefore { seq, reply }).await
    }

    async fn open_run_tail(
        &self,
        run_id: &str,
        first: u64,
    ) -> Result<Vec<(u64, Record)>, SessionError> {
        self.ask(|reply| Request::OpenRunTail {
            run_id: run_id.to_owned(),
            first,
            reply,
        })
        .await
    }

    async fn newest_pause(
        &self,
        run_id: &str,
    ) -> Result<Option<(u64, Arc<broca_session_store::record::Pause>)>, SessionError> {
        self.ask(|reply| Request::NewestPause {
            run_id: run_id.to_owned(),
            reply,
        })
        .await
    }

    async fn run_starts(&self, run_ids: &[String]) -> Result<Vec<Option<RunStart>>, SessionError> {
        self.ask(|reply| Request::RunStarts {
            run_ids: run_ids.to_vec(),
            reply,
        })
        .await
    }

    async fn run_start(&self, run_id: &str) -> Result<Option<RunStart>, SessionError> {
        self.ask(|reply| Request::RunStart {
            run_id: run_id.to_owned(),
            reply,
        })
        .await
    }

    async fn window_message_whole(
        &self,
        ordinal: u64,
    ) -> Result<Arc<broca_protocol::Message>, SessionError> {
        if let Some(held) = self
            .conversation
            .window_message(ordinal)
            .and_then(|message| message.held())
        {
            return Ok(Arc::clone(held));
        }
        self.ask(|reply| Request::WindowMessageWhole { ordinal, reply })
            .await
    }

    async fn window_messages_whole(&self, ordinals: &[u64]) -> Result<WholeMessages, SessionError> {
        /// How many messages the session's owner reads for one request, so that a long window
        /// doesn't keep it from its other work.
        const TOGETHER: usize = 64;
        let mut whole = WholeMessages::with_capacity(ordinals.len());
        let mut released = Vec::new();
        for &ordinal in ordinals {
            let message = self.conversation.window_message(ordinal);
            match message.and_then(|message| message.held()) {
                Some(held) => {
                    whole.insert(ordinal, Arc::clone(held));
                }
                None => released.push(ordinal),
            }
        }
        for ordinals in released.chunks(TOGETHER) {
            let ordinals = ordinals.to_vec();
            let read = self.ask(|reply| Request::WindowMessagesWhole { ordinals, reply });
            whole.extend(read.await?);
        }
        Ok(whole)
    }

    /// Releases the blocks in the run's copy of the window and in the session's, which share
    /// their content: either alone frees nothing.
    async fn release(&mut self, blocks: &[(u64, Vec<usize>)]) -> Result<(), SessionError> {
        for (ordinal, indexes) in blocks {
            self.conversation.release(*ordinal, indexes);
        }
        self.ask(|reply| Request::Release {
            blocks: blocks.to_vec(),
            reply,
        })
        .await
    }

    async fn enrollment(
        &self,
    ) -> Result<Option<broca_session_store::session::EnrollmentOverlay>, SessionError> {
        self.ask(|reply| Request::Enrollment { reply }).await
    }

    async fn put_enrollment(
        &mut self,
        entries: &broca_session_store::record::EnrolledEntries,
    ) -> Result<broca_session_store::record::EnrollmentOverlayRef, SessionError> {
        self.ask(|reply| Request::PutEnrollment {
            entries: entries.clone(),
            reply,
        })
        .await
    }

    async fn tool_intent(
        &self,
        call_key: &str,
    ) -> Result<Option<broca_session_store::record::ToolIntent>, SessionError> {
        self.ask(|reply| Request::ToolIntent {
            call_key: call_key.to_owned(),
            reply,
        })
        .await
    }

    async fn seal_at_entry(
        &mut self,
        ordinal: u64,
        carry: &Carry<'_>,
        now_ms: u64,
    ) -> Result<(), SessionError> {
        self.seal(Some(ordinal), carry, now_ms).await
    }

    async fn seal_ledger(&mut self, carry: &Carry<'_>, now_ms: u64) -> Result<(), SessionError> {
        self.seal(None, carry, now_ms).await
    }

    async fn entry_by_mid(&self, mid: &str) -> Result<Option<StoredEntry>, SessionError> {
        self.ask(|reply| Request::EntryByMid {
            mid: mid.to_owned(),
            reply,
        })
        .await
    }

    async fn entry_at(&self, ordinal: u64) -> Result<Option<StoredEntry>, SessionError> {
        self.ask(|reply| Request::EntryAt { ordinal, reply }).await
    }

    async fn moved_through(
        &self,
    ) -> Result<Option<broca_session_store::session::MovedThrough>, SessionError> {
        self.ask(|reply| Request::MovedThrough { reply }).await
    }

    async fn in_earlier_part(&self, mid: &str) -> Result<bool, SessionError> {
        self.ask(|reply| Request::InEarlierPart {
            mid: mid.to_owned(),
            reply,
        })
        .await
    }

    async fn entries_by_mid(&self, mids: &[String]) -> Result<Vec<StoredEntry>, SessionError> {
        self.ask(|reply| Request::EntriesByMid {
            mids: mids.to_vec(),
            reply,
        })
        .await
    }

    async fn entries_between(
        &self,
        from: u64,
        through: u64,
    ) -> Result<Vec<StoredEntry>, SessionError> {
        self.ask(|reply| Request::EntriesBetween {
            from,
            through,
            reply,
        })
        .await
    }

    async fn sealed_derived(
        &self,
    ) -> Result<Option<Arc<dyn std::any::Any + Send + Sync>>, SessionError> {
        self.ask(|reply| Request::SealedDerived { reply }).await
    }

    async fn keep_sealed_derived(
        &self,
        value: Arc<dyn std::any::Any + Send + Sync>,
    ) -> Result<(), SessionError> {
        self.ask(|reply| Request::KeepSealedDerived { value, reply })
            .await
    }

    fn media(&self) -> Option<Arc<dyn MediaCapture>> {
        self.media.clone()
    }

    fn share_window(&self, window: crate::compaction::WeakWindow) {
        if let Some(slot) = &self.window {
            if let Ok(mut slot) = slot.lock() {
                *slot = Some(window);
            }
        }
    }
}

impl RunLink {
    /// Flushes the run's display output, `display`, before each append that ends a message or
    /// the run (see [`RunLink::flush_display`]).
    pub fn flushing_display(
        &mut self,
        display: mpsc::Sender<broca_core::output_events::OutputEvent>,
    ) {
        self.display = Some(display);
    }

    /// Waits until every display event the run sent before now is published, when `records`
    /// end a message or the run: the message's words then reach subscribers before its end does.
    /// The run sends its display events before it asks for the append, so all of them are in
    /// the channel ahead of the flush request.
    /// The publisher acknowledges the flush; no control event waits for a subscriber's words.
    pub async fn flush_display(&self, records: &[Record]) {
        if records.iter().any(ends_message) {
            self.flush_all_display().await;
        }
    }

    /// Waits until every display event the run sent before now is published: for the session to
    /// withdraw or close what a run showed once the run has stopped, after anything it left in
    /// the channel.
    pub async fn flush_all_display(&self) {
        let Some(display) = &self.display else {
            return;
        };
        let (ack, acked) = broca_core::output_events::FlushAck::new();
        if display
            .send(broca_core::output_events::OutputEvent::Flush(ack))
            .await
            .is_ok()
        {
            let _ = acked.await;
        }
    }

    /// Records that the actor appended `records` on its own, starting at `first`, so the run's
    /// copy folds them at its next call.
    pub fn note_own(&mut self, first: u64, records: &[Record]) {
        self.missed.extend(
            records
                .iter()
                .enumerate()
                .map(|(position, record)| (first + position as u64, record.clone())),
        );
    }

    /// The run's next request, or `None` once its writer is gone.
    pub async fn next(&mut self) -> Option<Request> {
        if self.payer.is_none() {
            self.requests.recv().await
        } else {
            self.next_with_payer().await
        }
    }

    /// Answers one request against `session`, the actor's own writer. A hold is answered whole
    /// here: this waits until it ends, so nothing else is appended meanwhile.
    pub async fn serve<W: Writer>(&mut self, session: &mut W, request: Request) {
        match request {
            Request::RequireCycleGuidance { reply } => {
                let _ = reply.send(session.require_cycle_guidance().await);
            }
            Request::RequirePersistentReasoning { reply } => {
                let _ = reply.send(session.require_persistent_reasoning().await);
            }
            Request::RequireChatArrivalOrder { reply } => {
                let _ = reply.send(session.require_chat_arrival_order().await);
            }
            Request::Append {
                records,
                barrier,
                queued_start,
                reply,
            } => {
                // The actor takes the evidence out of the request and checks it at the
                // final write. If the evidence is still here, that check would be skipped.
                if queued_start.is_some() {
                    let _ = reply.send(Err(SessionError::StartedTooLate));
                    return;
                }
                self.flush_display(&records).await;
                let result = session.append(&records, barrier).await;
                let _ = reply.send(result.map(|first| (std::mem::take(&mut self.missed), first)));
            }
            Request::Hold {
                queued_start,
                reply,
            } => {
                if queued_start.is_some() {
                    let _ = reply.send(Err(SessionError::StartedTooLate));
                    return;
                }
                let (batch, receive) = oneshot::channel();
                let _ = reply.send(Ok(HoldReply {
                    missed: std::mem::take(&mut self.missed),
                    names_selected_turn: session.names_selected_turn(),
                    names_refusal_mode: session.names_refusal_mode(),
                    batch,
                }));
                if let Ok(HeldBatch {
                    mut records,
                    barrier,
                    reply,
                }) = receive.await
                {
                    let result = if records.is_empty() {
                        Ok((session.next_seq(), records))
                    } else if let Err(error) = session.record_tool_outcome_watermarks(&mut records)
                    {
                        Err(session
                            .rejected_before_append(&records, barrier, error)
                            .await)
                    } else {
                        self.flush_display(&records).await;
                        // The normal append stores any held input media named by the batch.
                        session
                            .append(&records, barrier)
                            .await
                            .map(|first| (first, records))
                    };
                    let _ = reply.send(result);
                }
            }
            Request::WriterSnapshot { reply, held } => {
                crate::payer_confirmation::serve_snapshot(session, reply, held).await;
            }
            Request::ArmPayer { reply } => self.serve_payer_arm(session, reply).await,
            Request::PayerDecision(decision) => {
                if self.serve_payer_decision(session, decision, false).await {
                    self.drain_payer_lane(session).await;
                }
            }
            Request::CaughtUp { reply } => {
                let _ = reply.send(Ok((
                    std::mem::take(&mut self.missed),
                    session.names_selected_turn(),
                    session.names_refusal_mode(),
                )));
            }
            Request::ModelSending { sending, reply } => {
                let result = session.commit_model_sending(*sending).await;
                let _ = reply.send(result.map(|saved| (std::mem::take(&mut self.missed), saved)));
            }
            Request::ModelBudget { reply, .. } => {
                let _ = reply.send(Ok(()));
            }
            Request::SendRecords {
                submission_id,
                reply,
            } => {
                let result = session.send_records(&submission_id).await;
                let _ = reply.send(result.map(|answer| {
                    // Legacy lookups left the run's copy alone on error. Selected-turn failures
                    // can keep the run going, so it must still see the actor's appends.
                    let missed = if answer.names_selected_turn
                        || answer.names_refusal_mode
                        || answer.records.is_ok()
                    {
                        std::mem::take(&mut self.missed)
                    } else {
                        Vec::new()
                    };
                    (missed, answer)
                }));
            }
            Request::AnswerEvidence { query, reply } => {
                if !reply.is_closed() {
                    let _ = reply.send(session.answer_evidence(query).await);
                }
            }
            Request::OpenLogRecords {
                include_sealed_calls,
                reply,
            } => {
                let result = if include_sealed_calls {
                    session.open_call_records().await
                } else {
                    session.open_log_records().await.map(OpenCallRecords::open)
                };
                let _ = reply.send(result);
            }
            Request::ResponsesReasoningRemovals {
                run_id,
                from_ordinal,
                before_seq,
                reply,
            } => {
                let _ = reply.send(
                    session
                        .responses_reasoning_removals(&run_id, from_ordinal, before_seq)
                        .await,
                );
            }
            Request::CutRecords { reply } => {
                let _ = reply.send(crate::writer::Writer::cut_records(session).await);
            }
            Request::NewestAnsweredStep { reply } => {
                let _ = reply.send(session.newest_answered_step().await);
            }
            Request::KeySearchRows { run_id, reply } => {
                let _ = reply.send(session.key_search_rows(&run_id).await);
            }
            Request::ApplyMayEraseNotes { generation, reply } => {
                let _ = reply
                    .send(crate::writer::Writer::apply_may_erase_notes(session, generation).await);
            }
            Request::MidRunApplies {
                run_id,
                through_step,
                reply,
            } => {
                let _ = reply.send(session.mid_run_applies(&run_id, through_step).await);
            }
            Request::RunHasAttempt { run_id, reply } => {
                let _ = reply.send(crate::writer::Writer::run_has_attempt(session, &run_id).await);
            }
            Request::SigningConfig { run_id, reply } => {
                let _ = reply.send(crate::writer::Writer::signing_config(session, &run_id).await);
            }
            Request::LogBefore { seq, reply } => {
                let _ = reply.send(session.log_before(seq).await);
            }
            Request::OpenRunTail {
                run_id,
                first,
                reply,
            } => {
                let _ = reply.send(session.open_run_tail(&run_id, first).await);
            }
            Request::NewestPause { run_id, reply } => {
                let _ = reply.send(session.newest_pause(&run_id).await);
            }
            Request::AcceptedSend {
                account,
                since_ms,
                reply,
            } => {
                let _ = reply.send(session.accepted_send(&account, since_ms).await);
            }
            Request::RidingRefresh { reply, .. } => {
                let _ = reply.send(Ok(None));
            }
            Request::CommitRidingRefresh { refresh, reply } => {
                let result = refresh.commit(session).await;
                let _ = reply.send(result.map(|seq| (std::mem::take(&mut self.missed), seq)));
            }
            Request::WindowMessageWhole { ordinal, reply } => {
                let _ = reply.send(session.window_message_whole(ordinal).await);
            }
            Request::WindowMessagesWhole { ordinals, reply } => {
                let _ = reply.send(session.window_messages_whole(&ordinals).await);
            }
            Request::Release { blocks, reply } => {
                let _ = reply.send(session.release(&blocks).await);
            }
            Request::RunStart { run_id, reply } => {
                let _ = reply.send(session.run_start(&run_id).await);
            }
            Request::RunStarts { run_ids, reply } => {
                let _ = reply.send(session.run_starts(&run_ids).await);
            }
            Request::ToolIntent { call_key, reply } => {
                let _ = reply.send(session.tool_intent(&call_key).await);
            }
            Request::EntryByMid { mid, reply } => {
                let _ = reply.send(session.entry_by_mid(&mid).await);
            }
            Request::EntryAt { ordinal, reply } => {
                let _ = reply.send(session.entry_at(ordinal).await);
            }
            Request::MovedThrough { reply } => {
                let _ = reply.send(session.moved_through().await);
            }
            Request::InEarlierPart { mid, reply } => {
                let _ = reply.send(session.in_earlier_part(&mid).await);
            }
            Request::EntriesByMid { mids, reply } => {
                let _ = reply.send(session.entries_by_mid(&mids).await);
            }
            Request::EntriesBetween {
                from,
                through,
                reply,
            } => {
                let _ = reply.send(session.entries_between(from, through).await);
            }
            Request::SealedDerived { reply } => {
                let _ = reply.send(session.sealed_derived().await);
            }
            Request::KeepSealedDerived { value, reply } => {
                let _ = reply.send(session.keep_sealed_derived(value).await);
            }
            Request::Enrollment { reply } => {
                let _ = reply.send(session.enrollment().await);
            }
            Request::PutEnrollment { entries, reply } => {
                let _ = reply.send(session.put_enrollment(&entries).await);
            }
            Request::Seal {
                ordinal,
                carry,
                window_repetition,
                now_ms,
                reply,
            } => {
                let carry = Carry {
                    records: &carry,
                    window_repetition,
                };
                let sealed = match ordinal {
                    Some(ordinal) => session.seal_at_entry(ordinal, &carry, now_ms).await,
                    None => session.seal_ledger(&carry, now_ms).await,
                };
                // The copy is replaced whole, so what it missed is in the snapshot. A seal that
                // failed moved the session too: it wrote that it began, and that it was undone.
                self.missed.clear();
                let snapshot = Snapshot {
                    conversation: session.conversation().clone(),
                    operations: session.operations().clone(),
                    next_seq: session.next_seq(),
                    message_id_prefix: session.message_id_prefix(),
                    names_selected_turn: session.names_selected_turn(),
                    names_refusal_mode: session.names_refusal_mode(),
                };
                let _ = reply.send(Ok((snapshot, sealed)));
            }
        }
    }
}

/// Whether `record` ends a message or the run: a stored answer, a step's end, a refusal that
/// stands, a pause or the run's end.
fn ends_message(record: &Record) -> bool {
    matches!(
        record,
        Record::Assistant(_)
            | Record::StepEnd(_)
            | Record::StepRefused(_)
            | Record::Pause(_)
            | Record::RunEnd(_)
    )
}

#[cfg(test)]
mod tests {
    use std::future::{poll_fn, Future};
    use std::pin::{pin, Pin};
    use std::task::Poll;

    use broca_protocol::content::{ContentBlock, Message, Role};
    use broca_session_store::backend::{MemoryBackend, SessionAddr};
    use broca_session_store::codec::Message as _;
    use broca_session_store::head::SessionTriple;
    use broca_session_store::keys::DeploymentKey;
    use broca_session_store::record::{Event, Input, Placement, Record};
    use broca_session_store::session::Session;

    use super::{ActorWriter, Conversation, Operations, Request, RunLink};
    use crate::writer::Writer;

    fn input(text: &str) -> Record {
        Record::Input(Input {
            media: Vec::new(),
            run_id: "r".into(),
            placement: Placement::RunInput,
            message: std::sync::Arc::new(Message::new(
                Role::User,
                vec![ContentBlock::Text { text: text.into() }],
            )),
            written_at_ms: None,
            submission_id: None,
            notice: None,
            tags_v1: None,
            receipt_seq: None,
            pruned: Vec::new(),
        })
    }

    fn texts(writer: &impl Writer) -> Vec<String> {
        writer
            .conversation()
            .held_messages()
            .unwrap()
            .iter()
            .flat_map(|message| &message.content)
            .filter_map(|block| match block {
                ContentBlock::Text { text } => Some(text.to_string()),
                _ => None,
            })
            .collect()
    }

    async fn poll_once<F: Future>(mut future: Pin<&mut F>) -> Poll<F::Output> {
        poll_fn(|cx| Poll::Ready(future.as_mut().poll(cx))).await
    }

    async fn session(backend: &MemoryBackend) -> Session<&MemoryBackend> {
        Session::create(
            backend,
            SessionAddr("0123456789abcdef".into()),
            SessionTriple {
                project_root: "/project".into(),
                harness: "broca".into(),
                session: "s".into(),
            },
            &DeploymentKey::new(1, &[5; 32]),
            false,
        )
        .await
        .unwrap()
    }

    /// Serves the run's requests. Before each request it appends `own(request number)` as the
    /// actor's own records, the way a steer arrives while the run is waiting on its model or
    /// its tools.
    async fn actor(
        session: &mut Session<&MemoryBackend>,
        link: &mut RunLink,
        own: impl Fn(usize) -> Vec<Record>,
    ) {
        let mut served = 0;
        while let Some(request) = link.next().await {
            let records = own(served);
            if !records.is_empty() {
                let first = session.append(&records, true).await.unwrap();
                link.note_own(first, &records);
            }
            link.serve(&mut *session, request).await;
            served += 1;
        }
    }

    /// A plain append catches the run's copy up on what the actor appended first, so after the
    /// call the copy equals the session's folds and the next seq follows both.
    #[tokio::test]
    async fn an_append_folds_the_actors_records_first() {
        let backend = MemoryBackend::default();
        let mut session = session(&backend).await;
        let (mut writer, mut link) = ActorWriter::new(&session, None);
        let run = async {
            writer.append(&[input("run")], true).await.unwrap();
            assert_eq!(texts(&writer), ["steer", "run"]);
            writer.next_seq()
        };
        let next = tokio::select! {
            biased;
            next = run => next,
            () = actor(&mut session, &mut link, |n| if n == 0 { vec![input("steer")] } else { Vec::new() }) => unreachable!(),
        };
        assert_eq!(texts(&session), ["steer", "run"]);
        assert_eq!(next, session.next_seq());
        assert_eq!(
            writer.conversation().encode(),
            session.conversation().encode()
        );
        assert_eq!(writer.operations().encode(), session.operations().encode());
    }

    /// The session's owner reads a long window back in portions, and takes other requests between
    /// them. The messages that the run still holds are not asked for.
    #[tokio::test]
    async fn released_messages_are_read_back_in_portions() {
        let backend = MemoryBackend::default();
        let mut session = session(&backend).await;
        let records: Vec<_> = (0..151)
            .map(|nth| input(&format!("message {nth}")))
            .collect();
        session.append(&records, true).await.unwrap();
        let held = session.conversation().held_messages().unwrap();
        // The newest message stays in memory.
        let blocks: Vec<_> = (1..=150).map(|ordinal| (ordinal, vec![0])).collect();
        session.release(&blocks);
        let (writer, mut link) = ActorWriter::new(&session, None);
        let mut portions = Vec::new();
        let owner = async {
            while let Some(request) = link.next().await {
                if let Request::WindowMessagesWhole { ordinals, .. } = &request {
                    portions.push(ordinals.len());
                }
                link.serve(&mut session, request).await;
            }
        };
        let all: Vec<u64> = (1..=151).collect();
        let whole = tokio::select! {
            biased;
            whole = writer.window_messages_whole(&all) => whole.unwrap(),
            () = owner => unreachable!(),
        };
        assert_eq!(whole.len(), held.len());
        for (ordinal, message) in all.iter().zip(&held) {
            assert_eq!(&whole[ordinal], message);
        }
        assert_eq!(portions, [64, 64, 22]);
    }

    /// A batch that pauses or ends the run is a barrier even when its caller didn't ask for one,
    /// so the actor syncs it before the run reports it durable.
    #[tokio::test]
    async fn an_append_that_pauses_the_run_is_always_a_barrier() {
        let backend = MemoryBackend::default();
        let session = session(&backend).await;
        let (mut writer, mut link) = ActorWriter::new(&session, None);
        let pause = Record::Pause(broca_session_store::record::Pause {
            run_id: "r".into(),
            reason: broca_protocol::caller::PauseReason::Restart,
            ts_ms: None,
            error: None,
            account_limit: None,
            spend_limit: None,
            unsettled: None,
            routing_admission: None,
        });
        let records = [pause];
        let request = tokio::select! {
            _ = writer.append(&records, false) => unreachable!("the actor never answers"),
            request = link.next() => request,
        };
        let asked = match request {
            Some(super::Request::Append { barrier, .. }) => barrier,
            _ => panic!("the run asked for an append"),
        };
        assert!(asked, "the pause was appended without a barrier");
    }

    /// A batch built during a hold sees what the actor appended just before it: the property
    /// that makes `append_with` safe when another appender shares the session.
    #[tokio::test]
    async fn a_batch_built_during_a_hold_sees_the_actors_records() {
        let backend = MemoryBackend::default();
        let mut session = session(&backend).await;
        let (mut writer, mut link) = ActorWriter::new(&session, None);
        let run = async {
            let mut seen = Vec::new();
            let mut next = 0;
            writer
                .append_with(
                    &mut |conversation, _, first_seq| {
                        seen = conversation
                            .held_messages()
                            .unwrap()
                            .iter()
                            .flat_map(|message| &message.content)
                            .filter_map(|block| match block {
                                ContentBlock::Text { text } => Some(text.clone()),
                                _ => None,
                            })
                            .collect::<Vec<_>>();
                        next = first_seq;
                        vec![input("built")]
                    },
                    false,
                )
                .await
                .unwrap();
            (seen, next)
        };
        let ((seen, next), after) = {
            let before = session.next_seq();
            let result = tokio::select! {
                biased;
                result = run => result,
                () = actor(&mut session, &mut link, |n| if n == 0 { vec![input("steer")] } else { Vec::new() }) => unreachable!(),
            };
            (result, before)
        };
        assert_eq!(
            seen,
            ["steer"],
            "the batch was built without the actor's record"
        );
        assert_eq!(next, after + 1, "the batch was built for the wrong seq");
        assert_eq!(texts(&session), ["steer", "built"]);
        assert_eq!(
            writer.conversation().encode(),
            session.conversation().encode()
        );
    }

    #[tokio::test]
    async fn dropping_the_append_before_its_batch_releases_the_hold() {
        let backend = MemoryBackend::default();
        let mut session = session(&backend).await;
        let (mut writer, mut link) = ActorWriter::new(&session, None);
        let mut serve = {
            let mut build = |_: &Conversation, _: &Operations, _| {
                panic!("the dropped append must not build a batch")
            };
            let mut append = pin!(writer.append_with(&mut build, true));
            assert!(poll_once(append.as_mut()).await.is_pending());
            let hold = link.next().await.unwrap();
            assert!(matches!(hold, Request::Hold { .. }));
            let mut serve = Box::pin(link.serve(&mut session, hold));
            assert!(poll_once(serve.as_mut()).await.is_pending());
            serve
        };
        assert!(
            poll_once(serve.as_mut()).await.is_ready(),
            "dropping the append must release the hold without another request or writer drop"
        );
        drop(serve);

        let records = [input("after the hold")];
        let (result, ()) = tokio::join!(writer.append(&records, true), async {
            let request = link.next().await.unwrap();
            link.serve(&mut session, request).await;
        });
        result.unwrap();
        assert_eq!(texts(&session), ["after the hold"]);
    }

    /// Catching up folds what the actor appended since the run's last call and appends nothing,
    /// so a read of the run's copy between appends (the queue a boundary delivers from) sees
    /// the session's records.
    #[tokio::test]
    async fn catching_up_folds_the_actors_records_without_appending() {
        let backend = MemoryBackend::default();
        let mut session = session(&backend).await;
        let (mut writer, mut link) = ActorWriter::new(&session, None);
        let before = session.next_seq();
        let run = async {
            assert!(texts(&writer).is_empty());
            writer.caught_up().await.unwrap();
            texts(&writer)
        };
        let seen = tokio::select! {
            biased;
            seen = run => seen,
            () = actor(&mut session, &mut link, |n| if n == 0 { vec![input("queued")] } else { Vec::new() }) => unreachable!(),
        };
        assert_eq!(seen, ["queued"], "the copy missed the actor's record");
        assert_eq!(
            session.next_seq(),
            before + 1,
            "catching up appended a record"
        );
        assert_eq!(writer.next_seq(), session.next_seq());
        assert_eq!(writer.operations().encode(), session.operations().encode());
    }

    /// A seal runs on the session itself and replaces the run's copy, so the window the run sees
    /// after a cut is the session's.
    #[tokio::test]
    async fn a_seal_replaces_the_runs_copy() {
        let backend = MemoryBackend::default();
        let mut session = session(&backend).await;
        let (mut writer, mut link) = ActorWriter::new(&session, None);
        let run = async {
            writer.append(&[input("one")], true).await.unwrap();
            let carry = broca_session_store::session::Carry {
                records: &[],
                window_repetition: None,
            };
            writer.seal_ledger(&carry, 0).await.unwrap();
        };
        tokio::select! {
            biased;
            () = run => {}
            () = actor(&mut session, &mut link, |n| if n == 1 { vec![input("steer")] } else { Vec::new() }) => unreachable!(),
        }
        assert_eq!(
            writer.conversation().encode(),
            session.conversation().encode()
        );
        assert_eq!(writer.operations().encode(), session.operations().encode());
        assert_eq!(writer.next_seq(), session.next_seq());
        assert_eq!(texts(&writer), ["one", "steer"]);
    }

    /// A seal that fails before it commits undoes itself in records of its own, which move the
    /// session. The run goes on with a copy that knows them, and the actor's records before them:
    /// a batch it builds next is built for the seq it takes.
    #[tokio::test]
    async fn a_failed_seal_leaves_the_runs_copy_with_the_session() {
        let backend = MemoryBackend::default();
        let mut session = session(&backend).await;
        let (mut writer, mut link) = ActorWriter::new(&session, None);
        let carry = broca_session_store::session::Carry {
            records: &[],
            window_repetition: None,
        };
        let run = async {
            writer.append(&[input("one")], true).await.unwrap();
            // The actor's steer and the seal's intent are written, and the first object the seal
            // creates is not.
            backend.fail_once(2);
            assert!(writer.seal_ledger(&carry, 0).await.is_err());
            assert_eq!(texts(&writer), ["one", "steer"]);
            let mut built_for = 0;
            writer
                .append_with(
                    &mut |_, _, first_seq| {
                        built_for = first_seq;
                        vec![input("two")]
                    },
                    true,
                )
                .await
                .unwrap();
            let took = writer.next_seq() - 1;
            writer.seal_ledger(&carry, 0).await.unwrap();
            (built_for, took)
        };
        let (built_for, took) = tokio::select! {
            biased;
            seqs = run => seqs,
            () = actor(&mut session, &mut link, |n| if n == 1 { vec![input("steer")] } else { Vec::new() }) => unreachable!(),
        };
        assert_eq!(built_for, took, "the batch was built for the wrong seq");
        assert_eq!(writer.next_seq(), session.next_seq());
        assert_eq!(
            writer.conversation().encode(),
            session.conversation().encode()
        );
        assert_eq!(writer.operations().encode(), session.operations().encode());
        assert_eq!(texts(&writer), ["one", "steer", "two"]);
    }

    /// The newest answered step reads the same after a seal moved it out of the open log, and the
    /// read reaches no further back than that step.
    #[tokio::test]
    async fn the_newest_answered_step_is_read_across_a_seal() {
        use broca_session_store::synthetic;
        let backend = MemoryBackend::default();
        let mut session = session(&backend).await;
        let shape = synthetic::Shape {
            runs: 2,
            ..synthetic::Shape::production(12)
        };
        synthetic::write(&mut session, &shape).await.unwrap();
        let open = Writer::newest_answered_step(&session).await.unwrap();
        let ended = open.iter().rev().find_map(|(_, record)| match record {
            Record::StepEnd(end) => Some((end.run_id.clone(), end.step_id)),
            _ => None,
        });
        assert!(ended.is_some(), "the session answered a step");
        assert!(
            open.iter()
                .filter(|(_, record)| matches!(record, Record::StepEnd(_)))
                .count()
                == 1
        );
        session.seal(None, 0).await.unwrap();
        let (writer, mut link) = ActorWriter::new(&session, None);
        let sealed = tokio::select! {
            biased;
            read = writer.newest_answered_step() => read.unwrap(),
            () = actor(&mut session, &mut link, |_| Vec::new()) => unreachable!(),
        };
        let same: Vec<_> = sealed
            .into_iter()
            .filter(|(_, record)| !matches!(record, Record::ChangeIntent(_)))
            .collect();
        assert_eq!(same, open);
    }

    /// A batch that places a message mints the message's id from the seq its entry facts take.
    /// When the actor appended one of its own records since the run's copy last caught up (a
    /// send queued while a model step was in flight, say), the id must still name that record,
    /// so the message is found by it again.
    #[tokio::test]
    async fn a_placed_messages_id_finds_it_after_the_actors_own_append() {
        let backend = MemoryBackend::default();
        let mut session = session(&backend).await;
        let (mut writer, mut link) = ActorWriter::new(&session, None);
        let run = async {
            let mut placed = crate::entries::Placed {
                inner: &mut writer,
                facts: crate::entries::Tags::default(),
                calls: Default::default(),
                rich_ui: None,
                reply: Default::default(),
                runner: None,
                floor_mid: Default::default(),
            };
            placed.append(&[input("placed")], true).await.unwrap();
        };
        let queued = || {
            vec![Record::Event(Event {
                name: "queued_while_the_model_answers".into(),
                run_id: None,
                body: None,
            })]
        };
        tokio::select! {
            biased;
            () = run => {}
            () = actor(&mut session, &mut link, |n| if n == 0 { queued() } else { Vec::new() }) => unreachable!(),
        }
        let entries = session.entries(1, usize::MAX).await.unwrap();
        assert_eq!(entries.len(), 1);
        for entry in entries {
            let mid = entry
                .state
                .facts
                .expect("placed with its facts")
                .mid
                .clone();
            assert_eq!(
                session.find_message(&mid).await.unwrap(),
                Some(entry.ordinal),
                "message {} is stored as {mid}",
                entry.ordinal
            );
        }
    }

    /// Once the actor is gone, the run's writer refuses by name instead of hanging.
    #[tokio::test]
    async fn a_run_whose_actor_stopped_gets_owner_gone() {
        let backend = MemoryBackend::default();
        let session = session(&backend).await;
        let (mut writer, link) = ActorWriter::new(&session, None);
        drop(link);
        match writer.append(&[input("late")], true).await {
            Err(broca_session_store::session::SessionError::OwnerGone) => {}
            other => panic!("expected OwnerGone: {other:?}"),
        }
    }
}

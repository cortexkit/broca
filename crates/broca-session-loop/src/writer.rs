//! The one place a run's records are appended.
//!
//! A session has a single writer. While a run is active the session actor also appends to it
//! (steers, queued sends, cancel requests), so the loop never holds the session alone: it asks
//! the writer to append, and reads fold state back from it. A record is in the folds only once
//! appended, so the loop and the actor always see one state.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

mod refresh_commit;
pub use refresh_commit::RidingRefresh;
mod queue_boundary;
pub use queue_boundary::QueueBoundary;
pub(crate) use queue_boundary::QueueBoundaryState;

use broca_core::cache_warm::SentRequestFacts;
use broca_protocol::tags::ReplyCleaning;
use broca_session_store::backend::SessionBackend;
use broca_session_store::fold::conversation::Conversation;
use broca_session_store::fold::operations::Operations;
use broca_session_store::idindex::IdKind;
use broca_session_store::record::{MediaObject, Placement, Record};
use broca_session_store::session::{
    is_cut_boundary, is_floor_anchor, MediaError, NewInputMedia, Session, SessionError,
};

use crate::payer_confirmation::{PayerConfirmation, WriterSnapshot};

use crate::answer_evidence::{Query, Row};

/// A run appends one model attempt at a time. Its live observer takes the matching request
/// facts during the append, without writing them to the session log.
#[derive(Clone, Default)]
pub struct AttemptRequests(Arc<Mutex<Option<PendingRequest>>>);

/// A request ready to send under the current plan, before any pending refresh is applied.
pub struct RidingCandidate {
    pub run_id: String,
    pub step: u64,
    pub model: broca_protocol::ModelHandle,
    pub view_version: u64,
    pub shape: Option<Arc<broca_core::request_shape::RequestShape>>,
}

/// A queued send lookup and the session head's reader requirement at the time of the lookup.
#[derive(Debug)]
pub struct SendRecords {
    pub names_selected_turn: bool,
    pub names_refusal_mode: bool,
    /// Only errors from the indexed read go here, not errors reaching the session or catching up.
    pub records: Result<Vec<Record>, SessionError>,
}

struct PendingRequest {
    attempt_id: String,
    facts: Arc<SentRequestFacts>,
}

impl AttemptRequests {
    pub(crate) fn stage(&self, id: &str, request: &Arc<SentRequestFacts>) {
        if let Ok(mut pending) = self.0.lock() {
            *pending = Some(PendingRequest {
                attempt_id: id.into(),
                facts: Arc::clone(request),
            });
        }
    }

    pub fn take(&self, id: &str) -> Option<Arc<SentRequestFacts>> {
        self.0
            .lock()
            .ok()?
            .take_if(|pending| pending.attempt_id == id)
            .map(|pending| pending.facts)
    }
}

/// How many entries one [`Writer::entries_between`] call of a long read asks for. A read of this
/// many sealed messages fetches its blocks from storage together.
#[cfg(not(test))]
pub const SEALED_BATCH: u64 = 1024;
/// Few enough that the short chats of this crate's tests are read over several batches, whose
/// borders fall anywhere in a tool turn.
#[cfg(test)]
pub const SEALED_BATCH: u64 = 5;

/// Declared with native async methods, so whether a run's future is `Send` follows from the
/// concrete writer: a run over [`crate::shared::ActorWriter`] can be spawned on a multi-threaded
/// runtime, while a session's own backend may keep futures on one thread (WebAssembly).
#[allow(async_fn_in_trait)]
pub trait Writer {
    /// Whether to record if a spending pause's resume and end share an append.
    fn marks_spend_resumes(&self) -> bool {
        false
    }

    /// Before publishing a run that uses cycle guidance, require its reader feature in the
    /// state-root floor and the authenticated session head.
    async fn require_cycle_guidance(&mut self) -> Result<(), SessionError>;

    /// Before publishing a persistent-reasoning run, require its reader feature
    /// (`record-fields/v8`) in the state-root floor and the authenticated session head.
    async fn require_persistent_reasoning(&mut self) -> Result<(), SessionError>;

    /// Require the reader floor before storing a marked Chat run's render config.
    async fn require_chat_arrival_order(&mut self) -> Result<(), SessionError>;

    /// Stamp new display-bearing terminal records under exclusive access to the actual writer.
    /// The caller must keep that access until it appends this batch. Do not use for copied history.
    fn record_tool_outcome_watermarks(&self, records: &mut [Record]) -> Result<(), SessionError>;

    /// A complete batch failed a prerequisite before reaching this writer's append. The owner
    /// can still need its terminal records to distinguish a refused end from an ordinary loop
    /// error. Never report this after calling the inner append: its outcome may be uncertain.
    async fn rejected_before_append(
        &mut self,
        _records: &[Record],
        _barrier: bool,
        error: SessionError,
    ) -> SessionError {
        error
    }

    /// Appends `records` as one all-or-nothing batch and returns the first record's seq. With
    /// `barrier`, it returns only once the batch is durable.
    async fn append(&mut self, records: &[Record], barrier: bool) -> Result<u64, SessionError>;

    /// Appends `records` as [`Writer::append`] does, after storing the bytes of each medium
    /// `media` lists, durable before the batch, and recording in each record naming one where
    /// its bytes are (see `Session::append_input_media`). Returns the seq of the first record and
    /// the records as appended. A writer that keeps no media objects refuses a batch naming any,
    /// appending nothing.
    async fn append_input_media(
        &mut self,
        records: &[Record],
        media: Vec<NewInputMedia>,
        barrier: bool,
    ) -> Result<(u64, Vec<Record>), SessionError> {
        if media.is_empty() {
            let first = self.append(records, barrier).await?;
            return Ok((first, records.to_vec()));
        }
        Err(SessionError::Media(MediaError::NoStore))
    }

    /// Like [`Writer::append_input_media`], with a restriction on which existing object may
    /// be reused for each verified digest. Writers that cannot honor it refuse the append.
    async fn append_input_media_with_verified(
        &mut self,
        _records: &[Record],
        _media: Vec<NewInputMedia>,
        _verified: &HashMap<String, MediaObject>,
        _barrier: bool,
    ) -> Result<(u64, Vec<Record>), SessionError> {
        Err(SessionError::Media(MediaError::NoStore))
    }

    /// Brings [`Writer::operations`] and [`Writer::conversation`] up to date with records
    /// another appender added since this writer's last call, appending nothing. A writer that
    /// is the session itself is always up to date.
    async fn caught_up(&mut self) -> Result<(), SessionError>;

    /// Reads the actual session's address, stored scope and billing binding. Unlike an empty
    /// append, this must fail on a poisoned writer. It neither appends nor syncs records.
    async fn writer_snapshot(&self) -> Result<WriterSnapshot, SessionError> {
        Err(SessionError::OwnerGone)
    }

    /// A witness from the actual open writer, not a copy of its folds or a send authorization.
    fn issue_payer_validity_token(
        &mut self,
    ) -> Option<broca_session_store::session::PayerValidityToken> {
        None
    }

    /// A borrowed confirmation that can keep the session unchanged through transport handoff.
    fn payer_confirmation(&self) -> Option<&dyn PayerConfirmation> {
        None
    }

    /// Whether the last observed head required the selected-turn reader. A shared writer learns
    /// this at construction and refreshes it when catching up or reading a queued send.
    fn names_selected_turn(&self) -> bool;

    /// Whether the last observed head names the feature that requires checking original queued
    /// sends for spending-refusal mode. A shared writer learns this at construction and refreshes
    /// it when catching up or reading a queued send.
    fn names_refusal_mode(&self) -> bool;

    /// Begin watching the entries collected for one boundary. A shared writer invalidates an
    /// ID's evidence if it folds a removal or another queued send for that ID before building
    /// the batch, even if the head first requires the selected-turn reader during that boundary.
    fn watch_queue_boundary(&self, submission_ids: &[&str]) -> QueueBoundary;

    /// Ledger records naming the send, oldest first, from the open log or sealed history. A head
    /// requiring the selected-turn reader limits the answer to the current use of `submission_id`.
    /// The outer error means the writer failed, not that the send's indexed evidence is unreadable.
    async fn send_records(&mut self, submission_id: &str) -> Result<SendRecords, SessionError>;

    /// Fetches a piece of the recorded evidence for a natural end decision.
    async fn answer_evidence(&self, _query: Query) -> Result<Row, SessionError> {
        Err(SessionError::NotInMemory)
    }

    /// Load only the account's newest accepted send, stopping at the cache lifetime boundary.
    /// `account` is what `broca_records::account_identity::evidence_account` names.
    /// Writers without a readable ledger leave the evidence unknown rather than claiming none.
    async fn accepted_send(
        &self,
        _account: &str,
        _since_ms: u64,
    ) -> Result<broca_core::provider::AcceptedSendEvidence, SessionError> {
        Ok(broca_core::provider::AcceptedSendEvidence::NotLoaded)
    }

    /// Appends the batch `build` makes from the folds as they stand at that moment, and returns
    /// it. A writer shared with other appenders (the session actor appends steers and queued
    /// sends during a run) calls `build` and appends its batch with nothing in between, so the
    /// batch can't miss a record another appender added. `build` also gets the seq the batch's
    /// first record will take, so a record in it can name another. An empty batch appends nothing.
    /// Some batches are appended with a barrier whatever `barrier` says (see [`must_be_durable`]).
    async fn append_with(
        &mut self,
        build: &mut (dyn for<'s> FnMut(&'s Conversation, &'s Operations, u64) -> Vec<Record>
                  + Send),
        barrier: bool,
    ) -> Result<Vec<Record>, SessionError>;

    /// The conversation as the folds hold it after every appended record.
    fn conversation(&self) -> &Conversation;

    /// Whether the active provider records attempts before it reports a step's usage.
    fn set_attempt_evidence(&self, _reports: bool) {}

    /// The run state as the folds hold it after every appended record.
    fn operations(&self) -> &Operations;

    /// The first part number available after earlier sessions at this address were deleted.
    /// Supplied by the expiry markers, not by this session's records or projection numbering.
    fn retired_tag_floor(&self) -> u64;

    /// The session's id, which names the call keys of this session's tool calls.
    fn session_id(&self) -> String;

    /// The history that owns newly recorded account observations. A replacement changes
    /// this without renaming the session or any reports already waiting in the outbox.
    fn account_history(&self) -> broca_session_store::codec::Id128;

    fn account_report_prefix(&self) -> String {
        broca_session_store::codec::hex(&self.account_history().0)
    }

    /// The seq the next appended record will take.
    fn next_seq(&self) -> u64;

    /// What every new message id starts with under this writer: the id of a message whose
    /// `EntryFacts` record takes seq `s` is `<prefix>.<s>`.
    fn message_id_prefix(&self) -> String;

    /// Optional live-event handoff for the final ids assigned by entry placement.
    fn message_ids(&self) -> Option<crate::entries::MessageIds> {
        None
    }

    /// Optional live-event handoff for a sent model attempt's request facts.
    fn attempt_requests(&self) -> Option<&AttemptRequests> {
        None
    }

    fn request_shapes(&self) -> Option<&broca_core::request_shape::RequestShapes> {
        None
    }

    fn admit_mid_run_apply(&self) -> bool {
        false
    }

    /// Origin captured by the sender before the session's defaults were resolved.
    fn model_follow(&self) -> Option<&broca_session_store::record::ModelFollow> {
        None
    }

    fn records_model_request_facts(&self) -> bool {
        false
    }

    /// Syncs a model transition with its renderer part under writer ordering.
    async fn commit_model_sending(
        &mut self,
        _sending: crate::model_change::Sending,
    ) -> Result<Option<(u64, Record)>, SessionError> {
        Ok(None)
    }

    async fn adopt_model_budget(
        &mut self,
        _budget: std::sync::Arc<crate::spend_limit::RunBudget>,
    ) -> Result<(), SessionError> {
        Ok(())
    }

    /// Whether the session's owner started this run while the session wasn't frozen for a move
    /// to another harness. Such a run is a running turn: a freeze that lands before its first
    /// record does lets it finish, saved late results included. A writer whose owner decided
    /// nothing of the kind says no, and the saved results of a run the freeze keeps
    /// ([`crate::freeze::keeps_run`]) then stay where they are.
    fn started_unfrozen(&self) -> bool {
        false
    }

    /// The rule by which reads clean part numbers out of the assistant messages placed through
    /// this writer (`EntryFacts::reply_cleaning`), so their live words are cleaned the same way.
    /// `None` when they aren't cleaned, as for a writer that adds no entry facts.
    fn reply_cleaning(&self) -> Option<ReplyCleaning> {
        None
    }

    fn set_step_plan_display(&mut self, _plan: Option<&broca_records::record::PlanManifest>) {}

    async fn riding_refresh(
        &self,
        _candidate: RidingCandidate,
    ) -> Result<Option<RidingRefresh>, SessionError> {
        Ok(None)
    }

    /// Append the refresh with a barrier so the step cannot send under an undurable plan.
    async fn commit_riding_refresh(
        &mut self,
        refresh: RidingRefresh,
    ) -> Result<Option<u64>, SessionError> {
        refresh.commit(self).await
    }

    /// Every record of the open log after its checkpoint, with its seq: what a reader needs
    /// whole when the folds keep only a summary of it, such as the compaction views.
    async fn open_log_records(&self) -> Result<Vec<(u64, Record)>, SessionError>;

    /// The ledger from the last attempt of the newest answered step on, oldest first, even if a
    /// seal moved that step out of the open log.
    async fn newest_answered_step(&self) -> Result<Vec<(u64, Record)>, SessionError> {
        self.open_log_records().await
    }

    /// Ledger evidence for the run's active and earlier spending placements, including seals.
    async fn key_search_rows(&self, run_id: &str) -> Result<Vec<(u64, Record)>, SessionError> {
        self.open_run_tail(run_id, 0).await
    }

    /// The open batch's original replies and ledger records, even if a seal split them.
    async fn open_call_records(
        &self,
    ) -> Result<broca_session_store::session::OpenCallRecords, SessionError> {
        self.open_log_records()
            .await
            .map(broca_session_store::session::OpenCallRecords::open)
    }

    /// The checkpoint and records needed to fold the session as it stood just before `seq`.
    async fn log_before(
        &self,
        _seq: u64,
    ) -> Result<broca_session_store::session::LogFrom, SessionError> {
        Err(SessionError::NotInMemory)
    }

    /// Derive the Responses reasoning removals of the message with ordinal `from_ordinal` and the
    /// later ones, as reported before `before_seq` (exclusive), or through the current head when
    /// it is absent. A live session also reads attempts that a seal moved from the open log into
    /// older, immutable ledger segments, but none from before that message, which can't name it.
    async fn responses_reasoning_removals(
        &self,
        run_id: &str,
        _from_ordinal: u64,
        before_seq: Option<u64>,
    ) -> Result<crate::responses_reasoning::ResponsesReasoningRemovals, SessionError> {
        let mut removals = crate::responses_reasoning::ResponsesReasoningRemovals::default();
        for (seq, record) in self.open_log_records().await? {
            if before_seq.is_none_or(|before| seq < before) {
                removals.observe_record(run_id, &record);
            }
        }
        Ok(removals)
    }
    /// The newest attempt with render evidence and the run/config/apply/revert boundaries
    /// after it, oldest first. An older renderer also bounds the walk.
    async fn cut_records(&self) -> Result<Vec<Record>, SessionError> {
        Err(SessionError::NotInMemory)
    }

    /// Prove that the run has no model attempt without reading before its own start.
    async fn run_has_attempt(&self, _run_id: &str) -> Result<bool, SessionError> {
        Err(SessionError::NotInMemory)
    }

    /// A historical attempt owner's original start and last refreeze before its first step.
    async fn signing_config(&self, _run_id: &str) -> Result<Option<SigningConfig>, SessionError> {
        Err(SessionError::NotInMemory)
    }

    /// Whether a full apply might erase a previously delivered note. Missing evidence is
    /// an error: only a known unchanged prefix can keep its earlier signed thinking.
    async fn apply_may_erase_notes(&self, _generation: u64) -> Result<bool, SessionError> {
        Err(SessionError::NotInMemory)
    }

    /// The plan changes applied within a run, in order, and the inputs each one froze.
    async fn mid_run_applies(
        &self,
        _run_id: &str,
        _through_step: u64,
    ) -> Result<Vec<StepPlanApply>, SessionError> {
        Ok(Vec::new())
    }

    /// The exact attempt a historical request is rebuilt from, even if its run start is sealed.
    fn replay_attempt(&self) -> Option<&broca_session_store::record::Attempt> {
        None
    }

    async fn cut_ordinal(&self, mid: &str) -> Result<Option<u64>, SessionError> {
        Ok(self.entry_by_mid(mid).await?.map(|entry| entry.ordinal))
    }

    /// The current run's open-log tail, bounded by both its start and `first`. Message bodies
    /// may be released: this read is for ledger facts, not transcript reconstruction.
    async fn open_run_tail(
        &self,
        run_id: &str,
        first: u64,
    ) -> Result<Vec<(u64, Record)>, SessionError> {
        if self
            .operations()
            .run
            .as_ref()
            .is_none_or(|run| run.run_id != run_id)
        {
            return Ok(Vec::new());
        }
        Ok(self
            .open_log_records()
            .await?
            .into_iter()
            .skip_while(
                |(_, record)| !matches!(record, Record::RunStart(start) if start.run_id == run_id),
            )
            .filter(|(seq, _)| *seq >= first)
            .collect())
    }

    /// The newest pause of the session's latest run `run_id`, with its seq. `None` when the run
    /// never paused.
    async fn newest_pause(
        &self,
        run_id: &str,
    ) -> Result<Option<(u64, Arc<broca_session_store::record::Pause>)>, SessionError> {
        Ok(self.open_log_records().await?.into_iter().rev().find_map(
            |(seq, record)| match record {
                Record::Pause(pause) if pause.run_id == run_id => Some((seq, Arc::new(pause))),
                _ => None,
            },
        ))
    }

    /// The start record of the session's run `run_id`, sealed or in the open log, found through
    /// the session's id lookup. `None` when the session has no such run.
    async fn run_start(
        &self,
        run_id: &str,
    ) -> Result<Option<broca_session_store::record::RunStart>, SessionError>;

    /// [`Writer::run_start`] for each of `run_ids`, in their order, by one lookup for all.
    async fn run_starts(
        &self,
        run_ids: &[String],
    ) -> Result<Vec<Option<broca_session_store::record::RunStart>>, SessionError>;

    /// The dispatch intent that recorded the call key `call_key`, sealed or in the open log,
    /// found through the session's id lookup. `None` when no intent of the session has it.
    async fn tool_intent(
        &self,
        call_key: &str,
    ) -> Result<Option<broca_session_store::record::ToolIntent>, SessionError>;

    /// Whether a terminal of the open batch records structured proof that no request was sent.
    fn tool_proved_unsent(&self, _batch: &str, _id: &broca_protocol::ToolCallId) -> bool {
        false
    }

    /// What the session's enrollment in the current compaction contract decided about the
    /// messages placed before it, or `None` for a session that never enrolled (see
    /// `Session::enrollment`). Damage when the session names decisions it can't read.
    async fn enrollment(
        &self,
    ) -> Result<Option<broca_session_store::session::EnrollmentOverlay>, SessionError>;

    /// Stores an enrollment's decisions, durable before this returns, for the batch about to be
    /// appended to name in its `CompactionEnrolled` record (see `Session::put_enrollment`).
    async fn put_enrollment(
        &mut self,
        entries: &broca_session_store::record::EnrolledEntries,
    ) -> Result<broca_session_store::record::EnrollmentOverlayRef, SessionError>;

    /// Seals the session's history before the entry with ordinal `ordinal`, starting the new
    /// open log with `carry` (see `Session::seal_at_entry`).
    async fn seal_at_entry(
        &mut self,
        ordinal: u64,
        carry: &broca_session_store::session::Carry<'_>,
        now_ms: u64,
    ) -> Result<(), SessionError>;

    /// Seals the open log's ledger with no cut, starting the new log with what `carry` names
    /// (see `Session::seal_carrying`).
    async fn seal_ledger(
        &mut self,
        carry: &broca_session_store::session::Carry<'_>,
        now_ms: u64,
    ) -> Result<(), SessionError>;

    /// The entry whose message id is `mid`, read back from sealed history when it's no longer in
    /// the window. `None` when no entry of the session has that id.
    async fn entry_by_mid(
        &self,
        mid: &str,
    ) -> Result<Option<broca_session_store::session::StoredEntry>, SessionError>;

    /// The entry at `ordinal` (counting from 1 over the whole conversation), read back from
    /// sealed history when it's no longer in the window. `None` when the conversation has
    /// placed no message there.
    async fn entry_at(
        &self,
        ordinal: u64,
    ) -> Result<Option<broca_session_store::session::StoredEntry>, SessionError>;

    /// The message id of the entry at `ordinal`, as [`Writer::entry_at`] reads it; `None` when
    /// the conversation has placed no message there.
    async fn entry_mid_at(&self, ordinal: u64) -> Result<Option<String>, SessionError> {
        Ok(self
            .entry_at(ordinal)
            .await?
            .and_then(|entry| entry.state.facts.as_ref().map(|facts| facts.mid.clone())))
    }

    /// For a session moved in by an import, the entry no view may cut before
    /// (`Session::moved_through`); `None` for any other session.
    async fn moved_through(
        &self,
    ) -> Result<Option<broca_session_store::session::MovedThrough>, SessionError>;

    /// Whether message `mid`, which the session doesn't hold, is one of the chat's messages before
    /// the session's first. Those are in the chat's earlier parts (`Session::earlier`), which only
    /// the session's owner can open. Also true when a part that may hold it can't be read now, so
    /// that a message is never called unknown because of that.
    async fn in_earlier_part(&self, mid: &str) -> Result<bool, SessionError>;

    /// The entries whose message ids `mids` lists, in ordinal order, each once; an id no entry
    /// has is left out. A session reads named entries close to each other in one pass.
    async fn entries_by_mid(
        &self,
        mids: &[String],
    ) -> Result<Vec<broca_session_store::session::StoredEntry>, SessionError> {
        let mut out = Vec::new();
        for mid in mids {
            if let Some(entry) = self.entry_by_mid(mid).await? {
                out.push(entry);
            }
        }
        out.sort_by_key(|entry| entry.ordinal);
        out.dedup_by_key(|entry| entry.ordinal);
        Ok(out)
    }

    /// The entries with ordinals `from` to `through`, in order, as compaction reads them (see
    /// `Session::compaction_entries`): what a compaction view that cuts earlier than the view
    /// before it brings back from sealed history. A caller asks for a long range a batch at a
    /// time ([`SEALED_BATCH`]), so none is held whole while it is read.
    async fn entries_between(
        &self,
        from: u64,
        through: u64,
    ) -> Result<Vec<broca_session_store::session::StoredEntry>, SessionError>;

    /// What a reader derived from the session's sealed history and asked it to keep (see
    /// `Session::keep_sealed_derived`); `None` when nothing is kept, or the history version
    /// moved since. A writer that keeps nothing always answers `None`.
    async fn sealed_derived(
        &self,
    ) -> Result<Option<std::sync::Arc<dyn std::any::Any + Send + Sync>>, SessionError> {
        Ok(None)
    }

    /// Asks the session to keep `value`, derived from its sealed history, while it's open and
    /// its history version stays.
    async fn keep_sealed_derived(
        &self,
        _value: std::sync::Arc<dyn std::any::Any + Send + Sync>,
    ) -> Result<(), SessionError> {
        Ok(())
    }

    /// Where the tool plane captures a result's media. A writer that offers one stores, when it
    /// appends a call's result, the bytes of every media part captured for that call, durable
    /// before the record. Without one nothing is captured, so every media part of a result
    /// becomes a provenance marker and no bytes are lost.
    fn media(&self) -> Option<std::sync::Arc<dyn broca_core::tool_media::MediaCapture>> {
        None
    }

    /// The window message at `ordinal` with all its content: the message itself while it is held,
    /// or else read back from the session's open log (see `Session::window_message_whole`).
    async fn window_message_whole(
        &self,
        ordinal: u64,
    ) -> Result<std::sync::Arc<broca_protocol::Message>, SessionError>;

    /// As [`window_message_whole`](Self::window_message_whole) for the messages at `ordinals`,
    /// ascending, by ordinal. A writer over a session reads those that lie together at once, so a
    /// reader of many messages asks for them here.
    async fn window_messages_whole(
        &self,
        ordinals: &[u64],
    ) -> Result<std::collections::HashMap<u64, std::sync::Arc<broca_protocol::Message>>, SessionError>
    {
        let mut whole = std::collections::HashMap::with_capacity(ordinals.len());
        for &ordinal in ordinals {
            whole.insert(ordinal, self.window_message_whole(ordinal).await?);
        }
        Ok(whole)
    }

    /// Releases from memory the content of the blocks `blocks` names, each by its message's
    /// window ordinal and its block indexes, in every copy of the window this writer reaches (see
    /// `Conversation::release`). A block that can't be released stays held: the window's newest
    /// message, or one whose records aren't known.
    async fn release(&mut self, blocks: &[(u64, Vec<usize>)]) -> Result<(), SessionError>;

    /// Hands the session's owner a weak handle on the transcript a run keeps, once, when the run
    /// starts, so the owner's memory report can size it while the run holds it. A writer whose
    /// owner reports nothing ignores it.
    fn share_window(&self, _window: crate::compaction::WeakWindow) {}
}

impl<B: SessionBackend> Writer for Session<B> {
    async fn answer_evidence(&self, query: Query) -> Result<Row, SessionError> {
        Ok(match query {
            Query::Page { first, last } => {
                Row::Records(self.records_between_released(first, last).await?)
            }
            Query::Indexed { kind, id } => Row::Records(self.find_id(kind, &id).await?),
            Query::Ledger(seq) => Row::Record(self.ledger_record(seq).await?.map(Box::new)),
            Query::Entry(ordinal) => Row::Entry(self.entries(ordinal, 1).await?.pop()),
            Query::Ordinal(mid) => Row::Number(self.find_message(&mid).await?),
            Query::AppliedViewSeq => {
                Row::Number(self.applied_request_view().map(|at| at.seq.get()))
            }
        })
    }

    fn record_tool_outcome_watermarks(&self, records: &mut [Record]) -> Result<(), SessionError> {
        Session::record_tool_outcome_watermarks(self, records)
    }

    async fn require_cycle_guidance(&mut self) -> Result<(), SessionError> {
        Session::require_cycle_guidance(self).await
    }

    async fn require_persistent_reasoning(&mut self) -> Result<(), SessionError> {
        Session::require_persistent_reasoning(self).await
    }

    async fn require_chat_arrival_order(&mut self) -> Result<(), SessionError> {
        Session::require_chat_arrival_order(self).await
    }

    async fn mid_run_applies(
        &self,
        run_id: &str,
        through_step: u64,
    ) -> Result<Vec<StepPlanApply>, SessionError> {
        let ledger = self
            .ledger_tail_until(
                |record| matches!(record, Record::RunStart(start) if start.run_id == run_id),
            )
            .await?;
        let Some((first, Record::RunStart(start))) = ledger.last() else {
            return Err(SessionError::Missing);
        };
        if start.run_id != run_id {
            return Err(SessionError::Missing);
        }
        let applies = step_applies(ledger.iter().rev(), run_id, through_step)?;
        let Some(last) = applies.iter().map(|apply| apply.boundary_seq).max() else {
            return Ok(Vec::new());
        };
        // Only a mid-run apply needs transcript evidence, and only the entries placed within
        // this run before its last apply can be a boundary. The message bodies are not used.
        let entries = self.records_between_released(*first, last).await?;
        let sent_steps: std::collections::BTreeSet<_> = ledger
            .iter()
            .filter_map(|(_, record)| match record {
                Record::Attempt(attempt)
                    if attempt.run_id == run_id
                        && attempt.sent_at_ms.is_some()
                        && is_cut_attempt(record) =>
                {
                    Some(attempt.step_id)
                }
                _ => None,
            })
            .collect();
        let mut plans = Vec::with_capacity(applies.len());
        for ApplyAt {
            boundary_seq,
            apply_seq,
            step,
            generation,
            started_at_ms,
            account_ref,
        } in applies
        {
            // A refresh can arrive during step preparation. Look up its acceptance through
            // the apply record, while keeping the signed floor at the StepStart boundary.
            let accepted = self
                .find_id(IdKind::RefreshGeneration, &generation.to_string())
                .await?;
            let manifest = accepted
                .iter()
                .rev()
                .find_map(|(at, record)| match record {
                    Record::SessionRefresh(refresh)
                        if *at < apply_seq && refresh.generation == generation =>
                    {
                        Some(
                            broca_session_store::fold::operations::ManifestRef::of_refresh(refresh),
                        )
                    }
                    _ => None,
                })
                .ok_or(SessionError::Missing)?;
            plans.push(StepPlanApply {
                step,
                apply_seq,
                was_sent: sent_steps.contains(&step),
                started_at_ms,
                account_ref,
                manifest,
                boundary: step_boundary(&entries, boundary_seq)?,
            });
        }
        Ok(plans)
    }

    async fn apply_may_erase_notes(&self, generation: u64) -> Result<bool, SessionError> {
        let (seq, _) = self.find_id(IdKind::AppliedGeneration, &generation.to_string()).await?
            .into_iter().find(|(_, record)| matches!(record, Record::RefreshApplied(apply) if apply.generation == generation))
            .ok_or(SessionError::Missing)?;
        let prefix = self.from_log_holding(seq, seq - 1).await?;
        let first_sent =
            crate::compaction::first_sent_ordinal(&self.conversation, &self.operations);
        let held = |delivery: &broca_session_store::record::PlanNotes| {
            !delivery.notes.is_empty() && delivery.anchor >= first_sent
        };
        for (seq, record) in prefix.records.iter().rev() {
            if *seq <= prefix.checkpoint.covers_through {
                break;
            }
            match record {
                Record::PlanNotes(delivery) if held(delivery) => return Ok(true),
                Record::RefreshApplied(_) => return Ok(false),
                _ => {}
            }
        }
        Ok(prefix
            .checkpoint
            .operational
            .plan
            .as_ref()
            .is_some_and(|plan| plan.notes.iter().any(held)))
    }

    async fn cut_records(&self) -> Result<Vec<Record>, SessionError> {
        let stops = |record: &Record| {
            is_floor_anchor(record)
                || matches!(record, Record::RunStart(start) if start.renderer_version < 4 && self.operations.run.as_ref().is_none_or(|run| run.run_id != start.run_id))
        };
        if let Some(tail) = self.cut_tail() {
            let from = tail
                .iter()
                .rposition(|(_, record)| stops(record))
                .unwrap_or_default();
            return Ok(tail[from..]
                .iter()
                .map(|(_, record)| record.clone())
                .collect());
        }
        let records = self.ledger_tail_until(stops).await?;
        Ok(records
            .into_iter()
            .rev()
            .map(|(_, record)| record)
            .filter(is_cut_record)
            .collect())
    }

    async fn newest_answered_step(&self) -> Result<Vec<(u64, Record)>, SessionError> {
        let mut answered: Option<(String, u64)> = None;
        let mut records = self
            .ledger_tail_until(|record| match (record, &answered) {
                (Record::StepEnd(end), None) if end.stopped != Some(true) => {
                    answered = Some((end.run_id.clone(), end.step_id));
                    false
                }
                (Record::Attempt(attempt), Some((run_id, step_id))) => {
                    attempt.run_id == *run_id && attempt.step_id == *step_id
                }
                // The step's start bounds the read when no attempt of it was recorded.
                (Record::StepStart(start), Some((run_id, step_id))) => {
                    start.run_id == *run_id && start.step_id == *step_id
                }
                _ => false,
            })
            .await?;
        records.reverse();
        Ok(records)
    }

    async fn run_has_attempt(&self, run_id: &str) -> Result<bool, SessionError> {
        let tail = self
            .ledger_tail_until(|record| match record {
                Record::RunStart(start) => start.run_id == run_id,
                Record::Attempt(attempt) => attempt.run_id == run_id && is_cut_attempt(record),
                _ => false,
            })
            .await?;
        match tail.last().map(|(_, record)| record) {
            Some(Record::RunStart(start)) if start.run_id == run_id => Ok(false),
            Some(Record::Attempt(attempt)) if attempt.run_id == run_id => Ok(true),
            _ => Err(SessionError::Missing),
        }
    }

    async fn key_search_rows(&self, run_id: &str) -> Result<Vec<(u64, Record)>, SessionError> {
        let rows = self
            .ledger_tail_until(
                |record| matches!(record, Record::RunStart(start) if start.run_id == run_id),
            )
            .await?;
        Ok(rows
            .into_iter()
            .rev()
            .filter(|(_, row)| match row {
                Record::StepSpendQuestion(row) => row.run_id() == run_id,
                Record::KeySearch(row) => row.run_id == run_id,
                Record::AuthRefrozen(row) => row.run_id == run_id,
                Record::StepStart(row) => row.run_id == run_id,
                Record::Attempt(row) => row.run_id == run_id,
                Record::Pause(row) => row.run_id == run_id,
                _ => false,
            })
            .collect())
    }

    async fn signing_config(&self, run_id: &str) -> Result<Option<SigningConfig>, SessionError> {
        let Some((seq, start)) = self
            .find_id(IdKind::RunId, run_id)
            .await?
            .into_iter()
            .find_map(|(seq, record)| match record {
                Record::RunStart(start) => Some((seq, start)),
                _ => None,
            })
        else {
            return Ok(None);
        };
        let mut refrozen = None;
        // Refreezes that alter the renderer are only admitted before the first StepStart.
        // Bound the read to that prefix, rather than walking back across a long tool loop.
        let last = self.next_seq().saturating_sub(1);
        let mut first = seq + 1;
        while first <= last {
            let through = first.saturating_add(15).min(last);
            for (_, record) in self.records_between_released(first, through).await? {
                match record {
                    Record::ConfigRefrozen(config) if config.run_id == run_id => {
                        refrozen = Some(config)
                    }
                    Record::StepStart(step) if step.run_id == run_id => {
                        return Ok(Some(SigningConfig { start, refrozen }))
                    }
                    Record::RunStart(_) => return Ok(None),
                    _ => {}
                }
            }
            first = through + 1;
        }
        Ok(None)
    }
    async fn caught_up(&mut self) -> Result<(), SessionError> {
        Ok(())
    }

    async fn responses_reasoning_removals(
        &self,
        run_id: &str,
        from_ordinal: u64,
        before_seq: Option<u64>,
    ) -> Result<crate::responses_reasoning::ResponsesReasoningRemovals, SessionError> {
        let reports = self
            .input_reports(from_ordinal, before_seq.unwrap_or(u64::MAX))
            .await?;
        Ok(
            crate::responses_reasoning::ResponsesReasoningRemovals::from_reports(
                run_id,
                from_ordinal,
                &reports,
            ),
        )
    }

    async fn accepted_send(
        &self,
        account: &str,
        since_ms: u64,
    ) -> Result<broca_core::provider::AcceptedSendEvidence, SessionError> {
        use broca_core::provider::AcceptedSendEvidence;
        use broca_records::account_identity::is_unnamed_credential;
        if self
            .head()
            .names(broca_records::floor::MODEL_CHANGE_FEATURE)
        {
            return accepted_send_with_model_changes(self, account, since_ms).await;
        }
        let mut evidence = AcceptedSendEvidence::None;
        // An attempt on an API key names no account, and only a run's start and its later
        // selections say which key it was. Reading backwards, that is known at once for the
        // newest selection, and for older ones only at the record that made it.
        let mut on_this_key = self.operations.run.as_ref().and_then(|run| {
            let started = || run.start.as_ref()?.auth_selection.as_ref();
            Some(is_unnamed_credential(
                run.refrozen_auth.as_ref().or_else(started)?,
                account,
            ))
        });
        let mut unnamed = None;
        self.ledger_tail_until(|record| {
            let selected = match record {
                Record::RunStart(start) => Some(start.auth_selection.as_ref()),
                Record::AuthRefrozen(refrozen) => Some(Some(&refrozen.auth_selection)),
                _ => None,
            };
            if let Some(selected) = selected {
                on_this_key = None;
                let sent: Option<u64> = unnamed.take();
                if let Some(sent) = sent.filter(|_| {
                    selected.is_some_and(|selected| is_unnamed_credential(selected, account))
                }) {
                    evidence = AcceptedSendEvidence::At(sent);
                    return true;
                }
            }
            let Record::Attempt(attempt) = record else {
                return false;
            };
            let sent = attempt.sent_at_ms.unwrap_or(attempt.ts_ms);
            if sent < since_ms {
                evidence = AcceptedSendEvidence::NoneWithinWindow;
                return true;
            }
            let accepted = attempt
                .http_status
                .is_some_and(|status| (200..300).contains(&status));
            let Some(sent) = attempt.sent_at_ms.filter(|_| accepted) else {
                return false;
            };
            let by_account = match attempt.served_account_ref.as_deref() {
                Some(served) => broca_records::account_identity::same_account(served, account),
                None => on_this_key.unwrap_or_else(|| {
                    unnamed.get_or_insert(sent);
                    false
                }),
            };
            if by_account {
                evidence = AcceptedSendEvidence::At(sent);
            }
            by_account
        })
        .await?;
        Ok(evidence)
    }

    async fn append(&mut self, records: &[Record], barrier: bool) -> Result<u64, SessionError> {
        Session::append(self, records, barrier || must_be_durable(records)).await
    }

    async fn append_input_media(
        &mut self,
        records: &[Record],
        media: Vec<NewInputMedia>,
        barrier: bool,
    ) -> Result<(u64, Vec<Record>), SessionError> {
        Session::append_input_media(self, records, media, barrier || must_be_durable(records)).await
    }

    async fn writer_snapshot(&self) -> Result<WriterSnapshot, SessionError> {
        if self.poisoned() {
            return Err(SessionError::Poisoned);
        }
        Ok(WriterSnapshot {
            triple: self.head().triple.clone(),
            session_id: self.head().session_id,
            recorded_scope: self.operations.owner.scope.clone(),
            binding: self.operations.owner.billing_binding().cloned(),
        })
    }

    fn issue_payer_validity_token(
        &mut self,
    ) -> Option<broca_session_store::session::PayerValidityToken> {
        Session::issue_payer_validity_token(self)
    }

    async fn append_input_media_with_verified(
        &mut self,
        records: &[Record],
        media: Vec<NewInputMedia>,
        verified: &HashMap<String, MediaObject>,
        barrier: bool,
    ) -> Result<(u64, Vec<Record>), SessionError> {
        Session::append_input_media_with_verified(self, records, media, verified, barrier).await
    }

    fn names_selected_turn(&self) -> bool {
        self.head()
            .features
            .iter()
            .any(|name| name == broca_records::floor::SELECTED_TURN_FEATURE)
    }

    fn watch_queue_boundary(&self, submission_ids: &[&str]) -> QueueBoundary {
        // The direct writer has exclusive access from collection through append.
        QueueBoundary::new(
            self.names_selected_turn(),
            self.names_refusal_mode(),
            submission_ids,
        )
    }

    fn names_refusal_mode(&self) -> bool {
        self.head()
            .features
            .iter()
            .any(|name| name == broca_records::floor::PREPAID_REFUSAL_FEATURE)
    }

    async fn send_records(&mut self, submission_id: &str) -> Result<SendRecords, SessionError> {
        let names_selected_turn = self.names_selected_turn();
        let records = self
            .find_id(IdKind::SubmissionId, submission_id)
            .await
            .map(|mut records| {
                if names_selected_turn {
                    let current_len = Record::current_queued_records(&records, submission_id).len();
                    records.drain(..records.len() - current_len);
                }
                records.into_iter().map(|(_, record)| record).collect()
            });
        Ok(SendRecords {
            names_selected_turn,
            names_refusal_mode: self.names_refusal_mode(),
            records,
        })
    }

    async fn append_with(
        &mut self,
        build: &mut (dyn for<'s> FnMut(&'s Conversation, &'s Operations, u64) -> Vec<Record>
                  + Send),
        barrier: bool,
    ) -> Result<Vec<Record>, SessionError> {
        let mut records = build(&self.conversation, &self.operations, self.next_seq());
        if !records.is_empty() {
            let barrier = barrier || must_be_durable(&records);
            self.record_tool_outcome_watermarks(&mut records)?;
            Session::append(self, &records, barrier).await?;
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
        broca_session_store::codec::hex(&self.head().session_id.0)
    }

    fn account_history(&self) -> broca_session_store::codec::Id128 {
        self.head().account_history()
    }

    fn next_seq(&self) -> u64 {
        Session::next_seq(self)
    }

    fn retired_tag_floor(&self) -> u64 {
        Session::retired_tag_floor(self)
    }

    fn message_id_prefix(&self) -> String {
        Session::message_id_prefix(self)
    }

    async fn open_log_records(&self) -> Result<Vec<(u64, Record)>, SessionError> {
        Session::open_log_records(self).await
    }

    async fn open_call_records(
        &self,
    ) -> Result<broca_session_store::session::OpenCallRecords, SessionError> {
        Session::open_call_records(self).await
    }

    async fn log_before(
        &self,
        seq: u64,
    ) -> Result<broca_session_store::session::LogFrom, SessionError> {
        // Select the checkpoint of the log holding `seq`; the caller needs the state just
        // before that record, not the state after it.
        let mut log = self.from_log_holding(seq, seq).await?;
        log.records.retain(|(at, _)| *at < seq);
        Ok(log)
    }

    async fn open_run_tail(
        &self,
        run_id: &str,
        first: u64,
    ) -> Result<Vec<(u64, Record)>, SessionError> {
        Ok(self.kept_run_tail(run_id, first))
    }

    async fn newest_pause(
        &self,
        run_id: &str,
    ) -> Result<Option<(u64, Arc<broca_session_store::record::Pause>)>, SessionError> {
        Session::newest_pause(self, run_id).await
    }

    async fn enrollment(
        &self,
    ) -> Result<Option<broca_session_store::session::EnrollmentOverlay>, SessionError> {
        Session::enrollment(self).await
    }

    async fn put_enrollment(
        &mut self,
        entries: &broca_session_store::record::EnrolledEntries,
    ) -> Result<broca_session_store::record::EnrollmentOverlayRef, SessionError> {
        Session::put_enrollment(self, entries).await
    }

    async fn seal_at_entry(
        &mut self,
        ordinal: u64,
        carry: &broca_session_store::session::Carry<'_>,
        now_ms: u64,
    ) -> Result<(), SessionError> {
        Session::seal_at_entry(self, ordinal, carry, now_ms)
            .await
            .map(|_| ())
    }

    async fn seal_ledger(
        &mut self,
        carry: &broca_session_store::session::Carry<'_>,
        now_ms: u64,
    ) -> Result<(), SessionError> {
        Session::seal_carrying(self, None, carry, now_ms)
            .await
            .map(|_| ())
    }

    async fn entry_by_mid(
        &self,
        mid: &str,
    ) -> Result<Option<broca_session_store::session::StoredEntry>, SessionError> {
        Session::entry_by_mid(self, mid).await
    }

    async fn moved_through(
        &self,
    ) -> Result<Option<broca_session_store::session::MovedThrough>, SessionError> {
        Session::moved_through(self).await
    }

    /// The store alone opens no other store's parts, so with any it answers that they may hold
    /// the message.
    async fn in_earlier_part(&self, _: &str) -> Result<bool, SessionError> {
        Ok(!self.earlier().is_empty())
    }

    async fn entry_at(
        &self,
        ordinal: u64,
    ) -> Result<Option<broca_session_store::session::StoredEntry>, SessionError> {
        Ok(Session::entries(self, ordinal, 1)
            .await?
            .into_iter()
            .find(|entry| entry.ordinal == ordinal))
    }

    async fn entries_by_mid(
        &self,
        mids: &[String],
    ) -> Result<Vec<broca_session_store::session::StoredEntry>, SessionError> {
        Session::entries_by_mid(self, mids).await
    }

    async fn entries_between(
        &self,
        from: u64,
        through: u64,
    ) -> Result<Vec<broca_session_store::session::StoredEntry>, SessionError> {
        let mut out = Vec::new();
        let mut next = from;
        while next <= through {
            let limit = usize::try_from(through - next + 1)
                .unwrap_or(usize::MAX)
                .min(broca_session_store::session::SEALED_ENTRIES_IN_MEMORY);
            let read = self.compaction_entries(next, limit).await?;
            let Some(last) = read.last() else {
                break;
            };
            next = last.ordinal + 1;
            out.extend(read);
        }
        Ok(out)
    }

    async fn sealed_derived(
        &self,
    ) -> Result<Option<std::sync::Arc<dyn std::any::Any + Send + Sync>>, SessionError> {
        Ok(Session::sealed_derived(self))
    }

    async fn keep_sealed_derived(
        &self,
        value: std::sync::Arc<dyn std::any::Any + Send + Sync>,
    ) -> Result<(), SessionError> {
        Session::keep_sealed_derived(self, value);
        Ok(())
    }

    async fn run_starts(
        &self,
        run_ids: &[String],
    ) -> Result<Vec<Option<broca_session_store::record::RunStart>>, SessionError> {
        self.find_run_starts(run_ids).await
    }

    async fn run_start(
        &self,
        run_id: &str,
    ) -> Result<Option<broca_session_store::record::RunStart>, SessionError> {
        self.find_run_start(run_id).await
    }

    async fn window_message_whole(
        &self,
        ordinal: u64,
    ) -> Result<std::sync::Arc<broca_protocol::Message>, SessionError> {
        Session::window_message_whole(self, ordinal).await
    }

    async fn window_messages_whole(
        &self,
        ordinals: &[u64],
    ) -> Result<std::collections::HashMap<u64, std::sync::Arc<broca_protocol::Message>>, SessionError>
    {
        Session::window_messages_whole(self, ordinals).await
    }

    async fn release(&mut self, blocks: &[(u64, Vec<usize>)]) -> Result<(), SessionError> {
        Session::release(self, blocks);
        Ok(())
    }

    async fn tool_intent(
        &self,
        call_key: &str,
    ) -> Result<Option<broca_session_store::record::ToolIntent>, SessionError> {
        Ok(self
            .find_id(broca_session_store::idindex::IdKind::CallKey, call_key)
            .await?
            .into_iter()
            .find_map(|(_, record)| match record {
                Record::ToolIntent(intent) => Some(intent),
                _ => None,
            }))
    }
}

/// A recent unnamed request may have used a different key from the latest
/// settings of its run. Follow the saved order to attribute it, even after a seal.
async fn accepted_send_with_model_changes<B: SessionBackend>(
    session: &Session<B>,
    account: &str,
    since_ms: u64,
) -> Result<broca_core::provider::AcceptedSendEvidence, SessionError> {
    use broca_core::provider::AcceptedSendEvidence;
    use broca_records::account_identity::{is_unnamed_credential, same_account};
    use broca_session_store::fold::operations::RecordedSettings;
    let older = |record: &Record| matches!(record, Record::Attempt(attempt) if attempt.sent_at_ms.unwrap_or(attempt.ts_ms) < since_ms);
    let tail = session.ledger_tail_until(older).await?;
    let Some((first, record)) = tail.last() else {
        return Ok(AcceptedSendEvidence::None);
    };
    let before_window = older(record);
    let last = tail.first().expect("nonempty tail").0;
    let history = session.from_log_holding(*first, last).await?;
    let through = history.checkpoint.covers_through;
    let mut settings = history
        .checkpoint
        .operational
        .run
        .as_ref()
        .and_then(|run| RecordedSettings::from_run(through, run));
    let mut accepted = if before_window {
        AcceptedSendEvidence::NoneWithinWindow
    } else {
        AcceptedSendEvidence::None
    };
    for (seq, record) in history.records.iter().filter(|(seq, _)| *seq > through) {
        if let Record::RunStart(start) = record {
            settings = Some(RecordedSettings::new(*seq, start));
        } else if let Some(settings) = &mut settings {
            settings.observe(*seq, record);
        }
        let Record::Attempt(attempt) = record else {
            continue;
        };
        let Some(sent) = attempt
            .sent_at_ms
            .filter(|at| *at >= since_ms && *seq >= *first)
        else {
            continue;
        };
        if !attempt
            .http_status
            .is_some_and(|status| (200..300).contains(&status))
        {
            continue;
        }
        let owned = match attempt.served_account_ref.as_deref() {
            Some(served) => same_account(served, account),
            None => settings
                .as_ref()
                .and_then(|settings| settings.at(*seq))
                .filter(|entry| entry.start.run_id == attempt.run_id)
                .and_then(|entry| {
                    entry
                        .refrozen_auth
                        .as_ref()
                        .or(entry.start.auth_selection.as_ref())
                })
                .is_some_and(|selected| is_unnamed_credential(selected, account)),
        };
        if owned {
            accepted = AcceptedSendEvidence::At(sent);
        }
    }
    Ok(accepted)
}

/// A copy of `writer`'s conversation with every window message held whole: each one whose
/// content was released from memory is read back (`Writer::window_message_whole`). For a reader
/// that renders the whole window offline, such as a rebuild of a recorded request; it holds the
/// window's full content only while the copy lives.
pub async fn whole_conversation<W: Writer>(writer: &W) -> Result<Conversation, SessionError> {
    let released = writer.conversation().released_ordinals();
    conversation_restoring(writer, released).await
}

/// A copy of `writer`'s conversation with the released window messages at `ordinals` read back
/// and held whole, for a reader of only part of the window. Every other message stays as the
/// writer keeps it.
pub(crate) async fn conversation_restoring<W: Writer>(
    writer: &W,
    ordinals: Vec<u64>,
) -> Result<Conversation, SessionError> {
    let mut whole = writer.window_messages_whole(&ordinals).await?;
    let mut conversation = writer.conversation().clone();
    for ordinal in ordinals {
        let restored = whole
            .remove(&ordinal)
            .is_some_and(|message| conversation.restore(ordinal, message));
        if !restored {
            return Err(SessionError::Fold(format!(
                "window message {ordinal} didn't read back as the message the window keeps"
            )));
        }
    }
    Ok(conversation)
}

/// Whether the batch `records` must be durable when appended, whatever its writer asked: it ends
/// or pauses the run, or it places a message that waited into the running turn. Listeners hear of
/// a record only once it is durable. Without this they would hear of a person's message only when
/// the step ends, after the words of the reply to it.
/// A billing binding must also be durable before a reader can rely on it. The payer decision
/// is the only production caller that appends a new binding or lock through `Writer`.
pub fn must_be_durable(records: &[Record]) -> bool {
    records.iter().any(|record| match record {
        Record::RunEnd(_) | Record::Pause(_) | Record::BillingBinding(_) => true,
        Record::Input(input) => matches!(
            input.placement,
            Placement::Steer | Placement::Delivered | Placement::DeliveredTurnSystem
        ),
        _ => false,
    })
}

pub struct SigningConfig {
    pub start: Box<broca_session_store::record::RunStart>,
    pub refrozen: Option<broca_session_store::record::ConfigRefrozen>,
}

pub struct StepPlanApply {
    pub(crate) step: u64,
    pub(crate) apply_seq: u64,
    pub(crate) was_sent: bool,
    pub(crate) started_at_ms: Option<u64>,
    pub(crate) account_ref: Option<String>,
    pub(crate) manifest: broca_session_store::fold::operations::ManifestRef,
    pub(crate) boundary: StepBoundary,
}

impl StepPlanApply {
    /// The stored refresh manifest that this step made effective.
    pub fn manifest(&self) -> &broca_session_store::fold::operations::ManifestRef {
        &self.manifest
    }

    /// The ledger sequence of the `RefreshApplied` record that made this manifest effective.
    pub fn apply_seq(&self) -> u64 {
        self.apply_seq
    }
}

/// A reasoning cutoff through the last entry placed before a step began.
#[derive(Debug, Clone)]
pub(crate) struct StepBoundary {
    pub(crate) ordinal: u64,
    pub(crate) mid: String,
}

struct ApplyAt {
    boundary_seq: u64,
    apply_seq: u64,
    step: u64,
    generation: u64,
    started_at_ms: Option<u64>,
    account_ref: Option<String>,
}

fn step_applies<'a>(
    records: impl Iterator<Item = &'a (u64, Record)>,
    run_id: &str,
    through_step: u64,
) -> Result<Vec<ApplyAt>, SessionError> {
    let mut applies = Vec::new();
    let mut steps = std::collections::BTreeMap::new();
    for (seq, record) in records {
        match record {
            Record::RunStart(start) if start.run_id != run_id => break,
            Record::StepStart(start) if start.run_id == run_id => {
                // Account-limit replay may write another start for the same step. The first
                // start places its input and is the boundary that applied the change.
                steps.entry(start.step_id).or_insert((*seq, start));
            }
            Record::RefreshApplied(apply) => {
                if let Some(step) = apply.at_step.filter(|step| *step <= through_step) {
                    applies.push((*seq, step, apply.generation));
                }
            }
            _ => {}
        }
    }
    applies
        .into_iter()
        .map(|(apply_seq, step, generation)| {
            let (boundary_seq, start) = steps.get(&step).copied().ok_or(SessionError::Missing)?;
            Ok(ApplyAt {
                boundary_seq,
                apply_seq,
                step,
                generation,
                started_at_ms: start.started_at_ms,
                account_ref: start.account_ref.clone(),
            })
        })
        .collect()
}

fn step_boundary(records: &[(u64, Record)], step_seq: u64) -> Result<StepBoundary, SessionError> {
    let before = records.partition_point(|(seq, _)| *seq < step_seq);
    records[..before]
        .iter()
        .rev()
        .find_map(|(_, record)| match record {
            Record::EntryFacts(facts) => Some(StepBoundary {
                ordinal: facts.ordinal,
                mid: facts.mid.clone(),
            }),
            _ => None,
        })
        .ok_or(SessionError::Missing)
}

/// A recorded model attempt, excluding reservations for cache warming.
pub fn is_cut_attempt(record: &Record) -> bool {
    matches!(record, Record::Attempt(attempt) if attempt.is_cut())
}

fn is_cut_record(record: &Record) -> bool {
    is_floor_anchor(record) || is_cut_boundary(record)
}

#[cfg(test)]
mod cut_tests;

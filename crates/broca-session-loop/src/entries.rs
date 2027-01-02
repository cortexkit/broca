//! Entry facts: what `session.entries` serves about each message, decided once when the message
//! is placed.
//!
//! The run loop writes an `EntryFacts` transcript record right after the records that place (or
//! reserve) a message. Sessions converted from the old log format got the same facts from the
//! conversion, so both kinds of session read the same way. The rules are:
//! - **Part numbers:** a message's numbered parts take the numbers after the highest one before
//!   it (`tag_base`). A tool-results message has none of its own.
//! - **Notice:** a user message names the module that sent it, when one did.
//! - **Usage and view:** a model-written message carries its step's usage and the compaction
//!   view the step rendered with.
//! - **Time:** the message's own time, else the nearest earlier entry's.

mod answer_check;
#[cfg(test)]
mod answer_check_prompt_tests;
#[cfg(test)]
mod answer_check_tests;
pub(crate) use answer_check::{durable_system, project_answer_check};
pub use answer_check::{is_answer_check, ANSWER_CHECK_HOST_CODE};

#[path = "entries/delivered.rs"]
mod delivered;
#[cfg(test)]
#[path = "entries/message_ids_tests.rs"]
mod message_ids_tests;
#[path = "entries/queued_start.rs"]
mod queued_start;
pub(crate) use queued_start::pending_account_send;
#[path = "entries/split_turns.rs"]
mod split_turns;
pub use split_turns::{join_read_turns, join_split_turns, join_window_turns};
#[cfg(test)]
#[path = "entries/reader_turn_tests.rs"]
mod reader_turn_tests;

use std::collections::HashMap;

use broca_core::compaction_v2::metadata::{numbered_parts, step_usage};
use broca_protocol::content::{ContentBlock, Message, Role};
use broca_protocol::tags::ReplyCleaning;
use broca_protocol::turn_end_stamp::PlanReply;
use broca_protocol::ToolCallId;
use broca_session_store::fold::conversation::{Conversation, Delivered};
use broca_session_store::fold::operations::{CallState, OpenBatch, Operations};
use broca_session_store::placement::entry_facts;
pub use broca_session_store::placement::{lifetime_tag_high, native};
use broca_session_store::record::{
    CallDisplayFact, CallFacts, CallOutcome, EntryFacts, Notice, OutcomeDisplayFact, Placement,
    ReasoningSummary, Record, ResultAppend, RichUi, RideForm, RideNotice, StepUsage, ToolIntent,
    ToolOutcome, ToolReply, TurnFacts, Unanswered, ViewRef,
};
use broca_session_store::session::{SessionError, StoredEntry};
use cortexkit_role_compaction::read::Entry;

use crate::writer::{SendRecords, Writer};

/// A writer that adds entry facts to every batch it appends, so no place in the loop that
/// writes a message can forget them. Every session records them: `session.read` serves each
/// message from them. Only a session on the current compaction contract records the facts
/// `session.entries` serves (see [`Tags::entries`]). The batch that places a tool turn's results
/// also records the turn's facts ([`turn_facts`]).
pub struct Placed<'w, W> {
    pub inner: &'w mut W,
    /// The run's tag rules.
    pub facts: Tags,
    /// What this writer knows of the open batch's calls.
    pub calls: OpenCalls,
    /// The Rich UI stamp the run's plan froze, which the run's assistant messages record.
    pub rich_ui: Option<RichUi>,
    /// What the plan of the current step says about replies, which each assistant message it
    /// writes is stamped with. Empty without a plan.
    pub reply: PlanReply,
    /// The run's own part numbering, which each message's `runner_tag_base` records.
    pub runner: Option<RunnerTags>,
    /// The ordinal, history version and message id of the last entry whose id was looked up by
    /// its place ([`Writer::entry_mid_at`]): the entry the session's signed floor goes through,
    /// which every step states. A placed message keeps its id until a rewrite of the history
    /// moves the version, so the run reads it from the session once, not at every step, even
    /// once it is sealed.
    pub floor_mid: std::sync::Mutex<Option<(u64, u64, String)>>,
}

/// A run's own part numbering (llm-runner's computed tags, `broca_core::tags::computed_rules`):
/// the rules its config froze, and its checkpoint, the highest number the session had shown
/// when the run started, which the numbering of its messages continues after, in order.
#[derive(Debug, Clone, PartialEq)]
pub struct RunnerTags {
    pub run_id: String,
    pub rules: broca_protocol::tags::ComputedRules,
    pub checkpoint: u64,
}

/// The highest part number the runner's numbering shows once `message` is numbered after
/// `high` under `rules`.
fn runner_high_after(
    message: &Message,
    rules: broca_protocol::tags::ComputedRules,
    reply_cleaning: ReplyCleaning,
    high: u64,
) -> u64 {
    let mut numbered = message.clone();
    let mut high = high;
    // Numbering past the protocol's range is refused when a request is numbered; the base
    // recorded here then stays where it was.
    let _ = broca_protocol::tags::number_message_with_rule(
        &mut numbered,
        rules,
        reply_cleaning,
        &mut high,
    );
    high
}

/// What a tool turn's facts name about its calls that the operational fold doesn't keep, as far
/// as this writer has seen it appended or looked it up: each dispatch intent, by the call key it
/// recorded, with its seq where known, and each call's terminal in the open batch, in recorded
/// order. These records supply details the fold does not keep, such as the reply's old time.
#[derive(Debug, Default)]
pub struct OpenCalls {
    intents: HashMap<String, (ToolIntent, Option<u64>)>,
    /// The batch the terminals were recorded in, and the terminals.
    terminals: Option<(String, Vec<Terminal>)>,
    /// The batch and scheduler terminal count covered by the most recent storage read.
    loaded_terminals: Option<(String, usize)>,
}

/// What a tool call's terminal says about it, as reads serve it.
#[derive(Debug, Clone, PartialEq)]
pub struct Terminal {
    tool_call_id: ToolCallId,
    /// The tool answered: reads serve the answer's time (`finished_at_ms`) as the call's finish.
    answered: bool,
    finished_at_ms: Option<u64>,
    unanswered: Option<Unanswered>,
    /// The call never left: it took no dispatch intent.
    refused: bool,
    /// The seq of the outcome record, which orders it among the turn's other call records.
    seq: u64,
    /// The key the outcome recorded for a call answered without a dispatch intent
    /// (`ToolOutcome::call_key`).
    call_key: Option<String>,
    unsent_intent_key: Option<String>,
    nothing_sent: bool,
    display_fact: Option<Box<OutcomeDisplayFact>>,
    /// Sealed outcomes are read back for closure only, not for the run's resume decisions.
    open_proof: bool,
}

impl Terminal {
    /// The terminal facts for reply `reply` and outcome `outcome` at `seq`.
    /// A call answered by its tool has its answer's time; otherwise, the record states why it has
    /// no answer: a refusal or policy block is `denied`, a call that was never sent or failed
    /// validation is `not_executed`, one abandoned or sent without an answer is `interrupted`, and
    /// one stopped by a step limit is `cancelled`.
    pub fn of(reply: &ToolReply, outcome: &ToolOutcome, seq: u64) -> Self {
        Self::recorded(Some(reply), outcome, seq)
    }

    fn recorded(reply: Option<&ToolReply>, outcome: &ToolOutcome, seq: u64) -> Self {
        use broca_protocol::content::ToolOutput;
        let unanswered = match outcome.outcome {
            CallOutcome::Completed => match reply.map(|reply| &reply.result.output) {
                Some(ToolOutput::Denied { .. }) => Some(Unanswered::Denied),
                Some(ToolOutput::Error {
                    nothing_sent: Some(true),
                    ..
                }) => Some(Unanswered::NotExecuted),
                _ => None,
            },
            CallOutcome::Unknown | CallOutcome::Interrupted => Some(Unanswered::Interrupted),
            CallOutcome::MaxSteps => Some(Unanswered::Cancelled),
            CallOutcome::NotDispatched => match outcome
                .detail
                .as_ref()
                .map(broca_protocol::json::Json::parse)
                .as_ref()
                .and_then(|detail| detail.get("kind"))
                .and_then(serde_json::Value::as_str)
            {
                Some("denied" | "policy_blocked") => Some(Unanswered::Denied),
                Some("validation_failed" | "unavailable") => Some(Unanswered::NotExecuted),
                _ => None,
            },
        };
        Self {
            tool_call_id: outcome.tool_call_id.clone(),
            answered: reply.is_some()
                && outcome.outcome == CallOutcome::Completed
                && unanswered.is_none(),
            // A display-only finish must never become visible through the old time field.
            finished_at_ms: reply
                .and_then(|reply| reply.finished_at_ms)
                .filter(|_| outcome.display_fact.is_none() || outcome.finished_at_ms.is_some()),
            unanswered,
            refused: outcome.outcome == CallOutcome::NotDispatched,
            seq,
            call_key: outcome.call_key.clone(),
            unsent_intent_key: outcome.unsent_intent_key.clone(),
            nothing_sent: matches!(
                reply.map(|reply| &reply.result.output),
                Some(ToolOutput::Error {
                    nothing_sent: Some(true),
                    ..
                })
            ),
            display_fact: outcome.display_fact.clone().map(Box::new),
            open_proof: reply.is_some(),
        }
    }
}

/// The terminals of batch `batch` among `records`, each a reply followed by its outcome, in order.
fn terminals_in<'r>(
    records: impl IntoIterator<Item = (u64, &'r Record)>,
    run: &str,
    batch: &str,
    sealed_before: u64,
) -> Vec<Terminal> {
    let mut reply = None;
    let mut terminals = Vec::new();
    for (seq, record) in records {
        match record {
            Record::ToolReply(next) => reply = Some(next),
            Record::ToolOutcome(outcome)
                if outcome.run_id == run
                    && (outcome.batch_id == batch
                        || outcome.batch_id.is_empty()
                            && outcome.display_fact.is_some()
                            && outcome.call_key.is_none()
                            && outcome.unsent_intent_key.is_none()) =>
            {
                let reply = reply
                    .take()
                    .filter(|reply| reply.result.tool_call_id == outcome.tool_call_id);
                if reply.is_some() || outcome.display_fact.is_some() {
                    let mut terminal = Terminal::recorded(reply, outcome, seq);
                    terminal.open_proof &= seq >= sealed_before && outcome.batch_id == batch;
                    terminals.push(terminal);
                }
            }
            _ => {}
        }
    }
    terminals
}

impl OpenCalls {
    /// Notes what `records`, the first at `first_seq`, record about the open batch's calls.
    /// Intents are kept only for the batch still open: a batch's start or end forgets those
    /// noted before it, so a long run doesn't hold every call it ever made. (A batch an end
    /// leaves open, its calls not all answered, has its intents looked up again by
    /// `learn_open_calls`.)
    fn note(&mut self, records: &[Record], first_seq: u64) {
        for (seq, record) in (first_seq..).zip(records) {
            match record {
                Record::ToolIntent(intent) => {
                    if let Some(key) = &intent.call_key {
                        self.intents
                            .insert(key.clone(), (intent.clone(), Some(seq)));
                    }
                }
                Record::BatchStart(_) | Record::BatchEnd(_) => self.intents.clear(),
                _ => {}
            }
        }
        let Some((run, batch)) = records.iter().rev().find_map(|record| match record {
            Record::ToolOutcome(outcome) => Some((&outcome.run_id, &outcome.batch_id)),
            _ => None,
        }) else {
            return;
        };
        let terminals = terminals_in((first_seq..).zip(records), run, batch, 0);
        match &mut self.terminals {
            Some((known, noted)) if known == batch => noted.extend(terminals),
            _ => self.terminals = Some((batch.clone(), terminals)),
        }
    }

    /// The terminals recorded in batch `batch`.
    fn terminals_of(&self, batch: &str) -> &[Terminal] {
        match &self.terminals {
            Some((known, terminals)) if known == batch => terminals,
            _ => &[],
        }
    }
}

impl<W: Writer> Placed<'_, W> {
    /// Learns what the open batch's calls recorded before this writer was made (by a run a
    /// resume continues, say): the intent of every call that has one, found through the
    /// session's id lookup since it may already be sealed, and any terminals this writer has not
    /// seen. A seal can move those outcomes out of the open log while leaving the batch open.
    async fn learn_open_calls(&mut self) -> Result<(), SessionError> {
        let Some((run, batch)) = self
            .inner
            .operations()
            .run
            .as_ref()
            .and_then(|run| Some((run, run.open_batch.as_ref()?)))
        else {
            return Ok(());
        };
        // A call answered without an intent has its outcome's key, and no intent.
        let missing: Vec<String> = batch
            .calls
            .iter()
            .filter(|call| call.intent)
            .filter_map(|call| call.key.as_deref())
            .filter(|key| !self.calls.intents.contains_key(*key))
            .map(str::to_owned)
            .collect();
        let answered = (0..batch.calls.len())
            .filter(|position| batch.state(*position) == CallState::Terminated)
            .count();
        let batch_id = batch.batch_id.clone();
        let run_id = run.run_id.clone();
        let session = self.inner.session_id();
        for key in missing {
            let intent = self.inner.tool_intent(&key).await?.ok_or_else(|| {
                SessionError::Fold(format!("no dispatch intent records the call key {key}"))
            })?;
            let seq = crate::call_key::intent_seq(&key, &session);
            self.calls.intents.insert(key, (intent, seq));
        }
        if self.calls.terminals_of(&batch_id).len() < answered
            && !self
                .calls
                .loaded_terminals
                .as_ref()
                .is_some_and(|(batch, count)| batch == &batch_id && *count == answered)
        {
            let read = self.inner.open_call_records().await?;
            let terminals = terminals_in(
                read.records.iter().map(|(seq, record)| (*seq, record)),
                &run_id,
                &batch_id,
                read.sealed_before,
            );
            self.calls.terminals = Some((batch_id.clone(), terminals));
            self.calls.loaded_terminals = Some((batch_id, answered));
        }
        Ok(())
    }
}

/// What a writer gives the messages of one run, read from the run's frozen admission: the facts
/// its plan and frozen render config give them and the run's own part numbering. Built once, it
/// wraps any writer of that run's session in a [`Placed`] ([`RunFacts::placed`]), so a writer
/// that ends the run outside its loop places a closed tool turn with its facts too.
#[derive(Debug, Clone)]
pub struct RunFacts {
    facts: Tags,
    rich_ui: Option<RichUi>,
    reply: PlanReply,
    runner: Option<RunnerTags>,
}

impl RunFacts {
    /// The facts of the run `admission` admitted, numbered under `runner`. `contract` is whether
    /// the session is on the current compaction contract.
    pub(crate) fn of(
        admission: &crate::Admission,
        contract: bool,
        runner: Option<RunnerTags>,
    ) -> Self {
        Self {
            facts: Tags::for_session(
                contract,
                admission.manifest.as_deref(),
                &admission.render_config,
            )
            .with_plan_version(admission.compaction_plan_version),
            rich_ui: admission
                .manifest
                .as_ref()
                .and_then(|manifest| manifest.rich_ui.as_ref())
                .and_then(rich_ui),
            reply: admission
                .manifest
                .as_ref()
                .map(|plan| plan.reply())
                .unwrap_or_default(),
            runner,
        }
    }

    /// `inner`, adding these facts to every message a batch appended through it places.
    pub fn placed<W>(self, inner: &mut W) -> Placed<'_, W> {
        Placed {
            inner,
            facts: self.facts,
            calls: Default::default(),
            rich_ui: self.rich_ui,
            reply: self.reply,
            runner: self.runner,
            floor_mid: Default::default(),
        }
    }
}

impl<'w, W> Placed<'w, W> {
    /// A writer for the run `admission` admitted (see [`RunFacts::of`]).
    pub(crate) fn for_run(
        inner: &'w mut W,
        admission: &crate::Admission,
        contract: bool,
        runner: Option<RunnerTags>,
    ) -> Self {
        RunFacts::of(admission, contract, runner).placed(inner)
    }
}

/// The view under which a model-written message was written: the newest view applied by the
/// step that writes the message, whether that step applied or kept it.
fn written_under(operations: &Operations) -> Option<ViewRef> {
    operations.view_applied.as_ref().map(|applied| ViewRef {
        version: applied.view.version,
        checksum: applied.view.checksum.clone(),
    })
}

impl<W: Writer> Writer for Placed<'_, W> {
    async fn commit_model_sending(
        &mut self,
        sending: crate::model_change::Sending,
    ) -> Result<Option<(u64, Record)>, SessionError> {
        self.inner.commit_model_sending(sending).await
    }

    async fn adopt_model_budget(
        &mut self,
        budget: std::sync::Arc<crate::spend_limit::RunBudget>,
    ) -> Result<(), SessionError> {
        self.inner.adopt_model_budget(budget).await
    }

    fn marks_spend_resumes(&self) -> bool {
        self.inner.marks_spend_resumes()
    }

    async fn answer_evidence(
        &self,
        query: crate::answer_evidence::Query,
    ) -> Result<crate::answer_evidence::Row, SessionError> {
        self.inner.answer_evidence(query).await
    }

    fn record_tool_outcome_watermarks(&self, records: &mut [Record]) -> Result<(), SessionError> {
        self.inner.record_tool_outcome_watermarks(records)
    }

    async fn rejected_before_append(
        &mut self,
        records: &[Record],
        barrier: bool,
        error: SessionError,
    ) -> SessionError {
        self.inner
            .rejected_before_append(records, barrier, error)
            .await
    }

    async fn require_cycle_guidance(&mut self) -> Result<(), SessionError> {
        self.inner.require_cycle_guidance().await
    }

    async fn require_persistent_reasoning(&mut self) -> Result<(), SessionError> {
        self.inner.require_persistent_reasoning().await
    }

    async fn require_chat_arrival_order(&mut self) -> Result<(), SessionError> {
        self.inner.require_chat_arrival_order().await
    }

    async fn log_before(
        &self,
        seq: u64,
    ) -> Result<broca_session_store::session::LogFrom, SessionError> {
        self.inner.log_before(seq).await
    }

    async fn mid_run_applies(
        &self,
        run_id: &str,
        through_step: u64,
    ) -> Result<Vec<crate::writer::StepPlanApply>, SessionError> {
        self.inner.mid_run_applies(run_id, through_step).await
    }

    async fn run_has_attempt(&self, run_id: &str) -> Result<bool, SessionError> {
        crate::writer::Writer::run_has_attempt(&*self.inner, run_id).await
    }

    async fn signing_config(
        &self,
        run_id: &str,
    ) -> Result<Option<crate::writer::SigningConfig>, SessionError> {
        crate::writer::Writer::signing_config(&*self.inner, run_id).await
    }

    async fn apply_may_erase_notes(&self, generation: u64) -> Result<bool, SessionError> {
        self.inner.apply_may_erase_notes(generation).await
    }

    async fn cut_records(&self) -> Result<Vec<Record>, SessionError> {
        self.inner.cut_records().await
    }

    async fn newest_answered_step(&self) -> Result<Vec<(u64, Record)>, SessionError> {
        self.inner.newest_answered_step().await
    }
    async fn key_search_rows(&self, run_id: &str) -> Result<Vec<(u64, Record)>, SessionError> {
        self.inner.key_search_rows(run_id).await
    }
    async fn responses_reasoning_removals(
        &self,
        run_id: &str,
        from_ordinal: u64,
        before_seq: Option<u64>,
    ) -> Result<crate::responses_reasoning::ResponsesReasoningRemovals, SessionError> {
        self.inner
            .responses_reasoning_removals(run_id, from_ordinal, before_seq)
            .await
    }

    async fn accepted_send(
        &self,
        account: &str,
        since_ms: u64,
    ) -> Result<broca_core::provider::AcceptedSendEvidence, SessionError> {
        self.inner.accepted_send(account, since_ms).await
    }

    async fn append(&mut self, records: &[Record], barrier: bool) -> Result<u64, SessionError> {
        if records.is_empty() {
            return self.inner.append(records, barrier).await;
        }
        // The facts name the seq of their own record (a message's id) and the ordinals the
        // batch places, so they are decided under the writer's hold, from the folds and the
        // first seq as they stand when the batch goes in. A writer the session actor shares
        // (`ActorWriter`) may otherwise lag the records the actor appended since the run last
        // saw the folds, such as a send queued while a model step was in flight, and every id
        // in the batch would name the wrong record.
        let batch = records.to_vec();
        let mut first = None;
        self.append_with(
            &mut |_, _, first_seq| {
                first = Some(first_seq);
                batch.clone()
            },
            barrier,
        )
        .await?;
        first.ok_or_else(|| SessionError::Fold("a placed batch was never built".into()))
    }

    async fn caught_up(&mut self) -> Result<(), SessionError> {
        self.inner.caught_up().await
    }

    async fn writer_snapshot(
        &self,
    ) -> Result<crate::payer_confirmation::WriterSnapshot, SessionError> {
        self.inner.writer_snapshot().await
    }

    fn payer_confirmation(&self) -> Option<&dyn crate::payer_confirmation::PayerConfirmation> {
        self.inner.payer_confirmation()
    }

    fn names_selected_turn(&self) -> bool {
        self.inner.names_selected_turn()
    }

    fn names_refusal_mode(&self) -> bool {
        self.inner.names_refusal_mode()
    }

    fn watch_queue_boundary(&self, submission_ids: &[&str]) -> crate::writer::QueueBoundary {
        self.inner.watch_queue_boundary(submission_ids)
    }

    async fn send_records(&mut self, submission_id: &str) -> Result<SendRecords, SessionError> {
        self.inner.send_records(submission_id).await
    }

    async fn append_with(
        &mut self,
        build: &mut (dyn for<'s> FnMut(&'s Conversation, &'s Operations, u64) -> Vec<Record>
                  + Send),
        barrier: bool,
    ) -> Result<Vec<Record>, SessionError> {
        self.learn_open_calls().await?;
        let tags = self.facts;
        let prefix = self.inner.message_id_prefix();
        let message_ids = self.inner.message_ids();
        let session = self.inner.session_id();
        let mut failure = None;
        let mut first = 0;
        let calls = &self.calls;
        let rich_ui = self.rich_ui.as_ref();
        let reply = &self.reply;
        let runner = self.runner.as_ref();
        let records = self
            .inner
            .append_with(
                &mut |conversation, operations, first_seq| {
                    first = first_seq;
                    let mut batch = build(conversation, operations, first_seq);
                    if let Err(error) = record_display_facts(&mut batch, operations) {
                        failure = Some(error);
                        return Vec::new();
                    }
                    let placing = Placing {
                        conversation,
                        first_seq,
                        prefix: &prefix,
                        session: &session,
                        tags,
                        view: written_under(operations),
                        operations,
                        calls,
                        rich_ui,
                        reply,
                        runner,
                    };
                    match with_facts_and_messages(batch, &placing) {
                        Ok((batch, messages)) => {
                            if let Some(ids) = &message_ids {
                                ids.note(messages);
                            }
                            batch
                        }
                        Err(error) => {
                            failure = Some(error);
                            Vec::new()
                        }
                    }
                },
                barrier,
            )
            .await?;
        match failure {
            Some(error) => Err(SessionError::Fold(error)),
            None => {
                self.calls.note(&records, first);
                Ok(records)
            }
        }
    }

    fn conversation(&self) -> &Conversation {
        self.inner.conversation()
    }

    fn operations(&self) -> &Operations {
        self.inner.operations()
    }

    fn session_id(&self) -> String {
        self.inner.session_id()
    }

    fn account_history(&self) -> broca_session_store::codec::Id128 {
        self.inner.account_history()
    }

    fn next_seq(&self) -> u64 {
        self.inner.next_seq()
    }

    fn retired_tag_floor(&self) -> u64 {
        self.inner.retired_tag_floor()
    }

    fn message_id_prefix(&self) -> String {
        self.inner.message_id_prefix()
    }

    fn message_ids(&self) -> Option<MessageIds> {
        self.inner.message_ids()
    }

    fn attempt_requests(&self) -> Option<&crate::writer::AttemptRequests> {
        self.inner.attempt_requests()
    }

    fn request_shapes(&self) -> Option<&broca_core::request_shape::RequestShapes> {
        self.inner.request_shapes()
    }

    fn admit_mid_run_apply(&self) -> bool {
        self.inner.admit_mid_run_apply()
    }

    fn model_follow(&self) -> Option<&broca_session_store::record::ModelFollow> {
        self.inner.model_follow()
    }

    fn records_model_request_facts(&self) -> bool {
        self.inner.records_model_request_facts()
    }

    fn started_unfrozen(&self) -> bool {
        self.inner.started_unfrozen()
    }

    fn reply_cleaning(&self) -> Option<ReplyCleaning> {
        self.facts
            .clean_replies
            .then_some(self.facts.reply_cleaning)
    }

    fn set_step_plan_display(&mut self, plan: Option<&broca_records::record::PlanManifest>) {
        self.rich_ui = plan
            .and_then(|plan| plan.rich_ui.as_ref())
            .and_then(rich_ui);
        self.reply = plan.map(|plan| plan.reply()).unwrap_or_default();
    }

    async fn riding_refresh(
        &self,
        candidate: crate::writer::RidingCandidate,
    ) -> Result<Option<crate::writer::RidingRefresh>, SessionError> {
        self.inner.riding_refresh(candidate).await
    }

    async fn commit_riding_refresh(
        &mut self,
        refresh: crate::writer::RidingRefresh,
    ) -> Result<Option<u64>, SessionError> {
        self.inner.commit_riding_refresh(refresh).await
    }

    async fn open_log_records(&self) -> Result<Vec<(u64, Record)>, SessionError> {
        self.inner.open_log_records().await
    }

    async fn open_run_tail(
        &self,
        run_id: &str,
        first: u64,
    ) -> Result<Vec<(u64, Record)>, SessionError> {
        self.inner.open_run_tail(run_id, first).await
    }

    async fn newest_pause(
        &self,
        run_id: &str,
    ) -> Result<Option<(u64, std::sync::Arc<broca_session_store::record::Pause>)>, SessionError>
    {
        self.inner.newest_pause(run_id).await
    }

    async fn enrollment(
        &self,
    ) -> Result<Option<broca_session_store::session::EnrollmentOverlay>, SessionError> {
        self.inner.enrollment().await
    }

    async fn put_enrollment(
        &mut self,
        entries: &broca_session_store::record::EnrolledEntries,
    ) -> Result<broca_session_store::record::EnrollmentOverlayRef, SessionError> {
        self.inner.put_enrollment(entries).await
    }

    async fn run_starts(
        &self,
        run_ids: &[String],
    ) -> Result<Vec<Option<broca_session_store::record::RunStart>>, SessionError> {
        self.inner.run_starts(run_ids).await
    }

    async fn run_start(
        &self,
        run_id: &str,
    ) -> Result<Option<broca_session_store::record::RunStart>, SessionError> {
        self.inner.run_start(run_id).await
    }

    async fn window_message_whole(
        &self,
        ordinal: u64,
    ) -> Result<std::sync::Arc<broca_protocol::Message>, SessionError> {
        self.inner.window_message_whole(ordinal).await
    }

    async fn window_messages_whole(
        &self,
        ordinals: &[u64],
    ) -> Result<std::collections::HashMap<u64, std::sync::Arc<broca_protocol::Message>>, SessionError>
    {
        self.inner.window_messages_whole(ordinals).await
    }

    async fn release(&mut self, blocks: &[(u64, Vec<usize>)]) -> Result<(), SessionError> {
        self.inner.release(blocks).await
    }

    async fn tool_intent(&self, call_key: &str) -> Result<Option<ToolIntent>, SessionError> {
        if let Some((intent, _)) = self.calls.intents.get(call_key) {
            return Ok(Some(intent.clone()));
        }
        self.inner.tool_intent(call_key).await
    }

    fn tool_proved_unsent(&self, batch: &str, id: &ToolCallId) -> bool {
        self.calls
            .terminals_of(batch)
            .iter()
            .find(|terminal| terminal.open_proof && &terminal.tool_call_id == id)
            .is_some_and(|terminal| terminal.nothing_sent || terminal.unsent_intent_key.is_some())
    }

    async fn seal_at_entry(
        &mut self,
        ordinal: u64,
        carry: &broca_session_store::session::Carry<'_>,
        now_ms: u64,
    ) -> Result<(), SessionError> {
        self.inner.seal_at_entry(ordinal, carry, now_ms).await
    }

    async fn seal_ledger(
        &mut self,
        carry: &broca_session_store::session::Carry<'_>,
        now_ms: u64,
    ) -> Result<(), SessionError> {
        self.inner.seal_ledger(carry, now_ms).await
    }

    async fn entry_by_mid(
        &self,
        mid: &str,
    ) -> Result<Option<broca_session_store::session::StoredEntry>, SessionError> {
        self.inner.entry_by_mid(mid).await
    }

    async fn entry_at(
        &self,
        ordinal: u64,
    ) -> Result<Option<broca_session_store::session::StoredEntry>, SessionError> {
        self.inner.entry_at(ordinal).await
    }

    async fn entry_mid_at(&self, ordinal: u64) -> Result<Option<String>, SessionError> {
        let version = self.inner.operations().history_version;
        let kept = self.floor_mid.lock().expect("floor mid").clone();
        if let Some((at, kept_version, mid)) = kept {
            if at == ordinal && kept_version == version {
                return Ok(Some(mid));
            }
        }
        let mid = self.inner.entry_mid_at(ordinal).await?;
        if let Some(mid) = &mid {
            *self.floor_mid.lock().expect("floor mid") = Some((ordinal, version, mid.clone()));
        }
        Ok(mid)
    }

    async fn moved_through(
        &self,
    ) -> Result<Option<broca_session_store::session::MovedThrough>, SessionError> {
        self.inner.moved_through().await
    }

    async fn in_earlier_part(&self, mid: &str) -> Result<bool, SessionError> {
        self.inner.in_earlier_part(mid).await
    }

    async fn entries_by_mid(
        &self,
        mids: &[String],
    ) -> Result<Vec<broca_session_store::session::StoredEntry>, SessionError> {
        self.inner.entries_by_mid(mids).await
    }

    async fn entries_between(
        &self,
        from: u64,
        through: u64,
    ) -> Result<Vec<broca_session_store::session::StoredEntry>, SessionError> {
        self.inner.entries_between(from, through).await
    }

    async fn sealed_derived(
        &self,
    ) -> Result<Option<std::sync::Arc<dyn std::any::Any + Send + Sync>>, SessionError> {
        self.inner.sealed_derived().await
    }

    async fn keep_sealed_derived(
        &self,
        value: std::sync::Arc<dyn std::any::Any + Send + Sync>,
    ) -> Result<(), SessionError> {
        self.inner.keep_sealed_derived(value).await
    }

    fn media(&self) -> Option<std::sync::Arc<dyn broca_core::tool_media::MediaCapture>> {
        self.inner.media()
    }

    fn share_window(&self, window: crate::compaction::WeakWindow) {
        self.inner.share_window(window)
    }
}

/// The run's frozen tag rules, which every message it places records.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Tags {
    /// Whether the run's requests render part numbers.
    pub render: bool,
    /// Whether the run cleans part numbers out of the model's replies.
    pub clean_replies: bool,
    /// Which rule a new reply uses if it is cleaned.
    pub reply_cleaning: ReplyCleaning,
    /// Whether the session is on the current compaction contract, so it serves
    /// `session.entries` and records what that serves: part numbers, notices, usage and the view
    /// in force. Off the contract those facts take fixed values (part numbers from 0, none of
    /// the rest), since nothing reads them there.
    pub entries: bool,
}

impl Tags {
    /// The rules for a run of a session that is (`contract`) or isn't on the current compaction
    /// contract.
    pub fn for_session(
        contract: bool,
        manifest: Option<&broca_records::record::PlanManifest>,
        render_config: &serde_json::Value,
    ) -> Self {
        if contract {
            Self::for_run(manifest, render_config)
        } else {
            Self {
                render: false,
                clean_replies: false,
                reply_cleaning: ReplyCleaning::LEGACY,
                entries: false,
            }
        }
    }

    /// For runs on the current compaction contract, numbers render when the plan asks for them
    /// or names a compaction item, and replies are cleaned when they render, except for a
    /// structured-output run's final text.
    pub fn for_run(
        manifest: Option<&broca_records::record::PlanManifest>,
        render_config: &serde_json::Value,
    ) -> Self {
        let render = manifest.is_some_and(|manifest| {
            broca_core::tags::plan_renders_tags(manifest)
                || broca_core::compaction::has_compaction(manifest)
        });
        Self {
            render,
            clean_replies: broca_core::compaction_v2::metadata::clean_replies(
                render,
                render_config,
            ),
            reply_cleaning: ReplyCleaning::LEGACY,
            entries: true,
        }
    }

    pub(crate) fn with_plan_version(mut self, plan_version: Option<u32>) -> Self {
        self.reply_cleaning = ReplyCleaning::for_run(plan_version);
        self
    }
}

/// What a batch's messages are placed under besides their own records.
pub struct Placing<'a> {
    pub conversation: &'a Conversation,
    /// The seq the batch's first record will take.
    pub first_seq: u64,
    /// The writer's message id prefix (`Writer::message_id_prefix`).
    pub prefix: &'a str,
    /// The session's id, which a call key names (`Writer::session_id`).
    pub session: &'a str,
    pub tags: Tags,
    /// The compaction view the current step rendered with.
    pub view: Option<ViewRef>,
    /// The operational state before the batch: the step's request, the pending steers and the
    /// queue the batch's messages come from.
    pub operations: &'a Operations,
    /// What the writer knows of the open batch's calls.
    pub calls: &'a OpenCalls,
    /// The run's Rich UI stamp (`Placed::rich_ui`).
    pub rich_ui: Option<&'a RichUi>,
    /// What the plan under which this step is sent says about replies.
    pub reply: &'a PlanReply,
    /// The run's own part numbering (`Placed::runner`).
    pub runner: Option<&'a RunnerTags>,
}

/// `batch` with an `EntryFacts` record after the records that place or reserve each message:
/// after an assistant message and its step's end, after a tool result and its outcome, and after
/// a run of input messages together with the step start or run end that places them, as the
/// converter places them for a converted session. The batch that places a tool turn's results
/// also gets the turn's facts after them ([`turn_facts`]); a run's end as cancelled restates its
/// last turn's facts with the calls it abandoned as cancelled.
pub fn with_facts(batch: Vec<Record>, at: &Placing<'_>) -> Result<Vec<Record>, String> {
    with_facts_and_messages(batch, at).map(|(records, _)| records)
}

/// New loop terminals put their reply immediately before the outcome. Classify them only
/// after the builder has set the final reason and detail, while append ordering is protected
/// against concurrent cancellation. Historical records bypass this step.
fn record_display_facts(records: &mut [Record], operations: &Operations) -> Result<(), String> {
    let mut cancelled = operations
        .run
        .as_ref()
        .filter(|run| run.finished.is_none() && run.cancel.is_some())
        .map(|run| run.run_id.as_str());
    let mut reply = None;
    for record in records {
        match record {
            Record::ToolReply(record) => reply = Some(&*record),
            Record::ToolOutcome(outcome) if outcome.display_fact.is_none() => {
                let reply = reply.take().filter(|reply| {
                    reply.run_id == outcome.run_id
                        && reply.batch_id.as_deref() == Some(outcome.batch_id.as_str())
                        && reply.result.tool_call_id == outcome.tool_call_id
                });
                let closed_at = outcome
                    .finished_at_ms
                    .or_else(|| reply.and_then(|reply| reply.finished_at_ms))
                    .ok_or_else(|| {
                        format!(
                            "new tool outcome for {} has no closure time",
                            outcome.tool_call_id.0
                        )
                    })?;
                outcome.display_fact = Some(OutcomeDisplayFact::for_terminal(
                    outcome,
                    reply,
                    closed_at,
                    cancelled == Some(outcome.run_id.as_str()),
                ));
            }
            Record::CancelRequest(cancel) => cancelled = Some(&cancel.run_id),
            Record::RunStart(_) | Record::RunEnd(_) => cancelled = None,
            _ => reply = None,
        }
    }
    Ok(())
}

/// The final stored id of a step's assistant message, not the provider's message id.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PlacedMessage {
    pub run_id: String,
    pub step_id: u64,
    pub mid: String,
}

/// A writer-to-observer handoff of placement facts. These facts are not durable evidence:
/// the observer may publish them only after the corresponding records are synced.
#[derive(Clone, Default)]
pub struct MessageIds(
    std::sync::Arc<std::sync::Mutex<std::collections::BTreeMap<(String, u64), String>>>,
);

impl MessageIds {
    pub fn note(&self, messages: Vec<PlacedMessage>) {
        let mut ids = self.0.lock().unwrap_or_else(|error| error.into_inner());
        for message in messages {
            ids.insert((message.run_id, message.step_id), message.mid);
        }
    }

    pub fn take(&self, run_id: &str, step_id: u64) -> Option<String> {
        self.0
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .remove(&(run_id.to_owned(), step_id))
    }

    pub fn forget_run(&self, run_id: &str) {
        self.0
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .retain(|(run, _), _| run != run_id);
    }

    pub fn clear(&self) {
        self.0
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clear();
    }
}

/// Builds exactly the same records as [`with_facts`], also reporting the assistant-to-facts
/// pairing made while placing messages. Ids are copied after `flush` has finalized them.
pub fn with_facts_and_messages(
    batch: Vec<Record>,
    at: &Placing<'_>,
) -> Result<(Vec<Record>, Vec<PlacedMessage>), String> {
    let cancelled_queued_start = queued_start::cancelled_before_work(&batch, at.operations);
    let mut counts = at.conversation.without_window();
    let mut known = known_of(&counts);
    let mut inserted = false;
    let entries = at.tags.entries;
    // A batch that moves the session onto the current compaction contract (its run's start
    // batch, which records the enrollment) numbers its messages after the last number the
    // enrollment gave the earlier ones, which the folds don't hold until the batch is in.
    let enrolling = batch.iter().find_map(|record| match record {
        Record::CompactionEnrolled(enrolled) => Some(enrolled.tag_high),
        _ => None,
    });
    // An archive session holds messages that already have numbers, and a chat goes on in it with
    // or without a compaction provider. A message without a base there would hide them all: a
    // lookup selects the last message that starts below a number.
    let numbered = entries || at.conversation.session.archive;
    let mut high = match (numbered, enrolling) {
        (false, _) => 0,
        (true, Some(tag_high)) => tag_high.max(at.operations.tag_high_water),
        (true, None) => lifetime_tag_high(at.conversation, at.operations)?,
    };
    let mut time = last_time(at.conversation);
    // The run's own numbering continues from the newest message it placed, or from its
    // checkpoint when it has placed none (a run's start in this batch resets it there). Finding
    // where it stands walks the window, so it is done only for a batch that places a message
    // before any run start of its own: the numbering is read only when a message is placed.
    let walks = batch
        .iter()
        .find(|record| {
            matches!(record, Record::RunStart(_))
                || record.stream() == broca_session_store::record::Stream::Transcript
        })
        .is_some_and(|record| !matches!(record, Record::RunStart(_)));
    let mut runner_high = at
        .runner
        .filter(|_| walks)
        .map(|runner| runner_high_water(at.conversation, runner));
    let mut out = Vec::with_capacity(batch.len() + 2);
    let mut pending: Vec<EntryFacts> = Vec::new();
    let mut assistants = Vec::new();
    // The ids the current step and batch announced for the messages they write, which those
    // messages' facts carry: from earlier batches, then from this batch's own starts.
    let run = at.operations.run.as_ref();
    let mut step_mid = run.and_then(|run| run.step_mid.clone());
    // Whether this batch placed or held the message `step_mid` names.
    let mut step_placed = false;
    let mut results_mid = run
        .and_then(|run| run.open_batch.as_ref())
        .and_then(|batch| batch.results_mid.clone());
    // Who sent the input of a run started in this batch, read from its start, and the send
    // display facts of that input.
    let mut run_sender = None;
    let mut run_send = SendFacts::default();
    // Whether a run started in this batch takes its input from a queued send delivered by its
    // `idle_start` mode.
    let mut run_idle_start = false;
    // Text delivered on a tool result without an envelope is attributed to the results message.
    // A ride with an envelope belongs to its call, never to the message.
    let riding: Option<ToolCallId> = batch.iter().rev().find_map(|record| match record {
        Record::ResultAppend(append) if append.ride.is_none() => Some(append.tool_call_id.clone()),
        _ => None,
    });
    let mut records = batch.into_iter().peekable();
    // The tool turn this batch places, written after the records that place it: the ordinal of
    // its assistant message, and the message. Its facts are written once the closing reply's
    // outcome (which may carry the key of a call answered without an intent) is in.
    let mut placed_turn: Option<(u64, Message)> = None;
    // The facts of the last tool turn this batch wrote.
    let mut latest_turn: Option<TurnFacts> = None;
    // What the open turn's calls recorded, in the order recorded: the open batch's, then this
    // batch's own.
    let open_batch = at
        .operations
        .run
        .as_ref()
        .and_then(|run| run.open_batch.as_ref());
    // The fold marks every copy of a call id with the intent that anchored its first copy, so
    // each intent is its first copy's: the open batch's intents, each once, by that copy.
    let anchored: Vec<&broca_session_store::fold::operations::Call> = open_batch
        .map(|batch| {
            let mut seen = std::collections::HashSet::new();
            batch
                .calls
                .iter()
                .filter(|call| call.intent)
                .filter(|call| call.key.as_ref().is_none_or(|key| seen.insert(key)))
                .collect()
        })
        .unwrap_or_default();
    // The calls a dispatch intent anchored whose outcome isn't recorded yet, one entry per
    // intent: each outcome for one of them answers it, and any other outcome answers a call
    // that took no intent.
    let mut dispatched: Vec<ToolCallId> = anchored
        .iter()
        .filter(|call| call.terminal.is_none())
        .map(|call| call.id.clone())
        .collect();
    let mut events: Vec<CallEvent> = Vec::new();
    if let Some(batch) = open_batch {
        for call in &anchored {
            // A call answered without an intent has its outcome's key, which its terminal
            // carries.
            let Some(key) = call.key.as_deref() else {
                continue;
            };
            let (intent, seq) =
                at.calls.intents.get(key).ok_or_else(|| {
                    format!("turn facts: the intent of call key {key} is unknown")
                })?;
            events.push(CallEvent::Intent(Box::new(intent.clone()), *seq));
        }
        events.extend(
            at.calls
                .terminals_of(&batch.batch_id)
                .iter()
                .cloned()
                .map(CallEvent::Terminal),
        );
    }
    // The key of each call of the open turn, by call id, which a ride names its carrier by: the
    // open batch's calls, then this batch's intents and the outcomes of calls answered without
    // one. A call id's first key is the call's.
    let mut key_of: std::collections::HashMap<ToolCallId, String> = Default::default();
    for call in open_batch.iter().flat_map(|batch| &batch.calls) {
        if let Some(key) = &call.key {
            key_of.entry(call.id.clone()).or_insert_with(|| key.clone());
        }
    }
    let mut reply: Option<ToolReply> = None;
    // A run's end restating its last turn's facts after itself, as it places no message.
    let mut restated: Option<TurnFacts> = None;
    // The ids of the calls of the tool turn this batch placed, once it has: a ride's notice
    // names its result by its call's place among them.
    let mut turn_calls: Option<Vec<ToolCallId>> = None;
    // The results message's facts restated after a ride, with the ride's notice.
    let mut ride_facts: Option<EntryFacts> = None;
    // How many user messages of each send this batch placed so far, by the seq that names the send.
    // A run's own input has none.
    let mut user_messages: std::collections::HashMap<Option<u64>, usize> = Default::default();
    let mut delivering = delivered::Delivering::new();
    while let Some(mut record) = records.next() {
        // The seq the record takes.
        let seq = at.first_seq + out.len() as u64;
        match &mut record {
            Record::RunStart(start) => {
                run_sender = input_sender(start);
                run_send = run_send_facts(start, at.operations);
                run_idle_start = start.submission_id.as_ref().is_some_and(|id| {
                    at.operations
                        .queue
                        .iter()
                        .any(|pending| pending.ordered && &pending.submission_id == id)
                });
                runner_high = at.runner.map(|runner| runner.checkpoint);
                step_mid = None;
                results_mid = None;
            }
            // A ride names its carrier by the call's key, which only now is known for a call
            // answered in this batch: the intent's key, else the outcome's. Its notice is served
            // with the results message that carries it, which is the newest message placed, so
            // that message's facts are restated right after the ride with the notice added.
            Record::ResultAppend(append) => {
                if let Some(ride) = append.ride.as_mut().filter(|ride| ride.call_key.is_empty()) {
                    ride.call_key = key_of.get(&append.tool_call_id).cloned().ok_or_else(|| {
                        format!(
                            "entry facts: the call {} a send rides on has no key",
                            append.tool_call_id.0
                        )
                    })?;
                }
                ride_facts = restate_for_ride(
                    append,
                    counts.placed,
                    &out,
                    turn_calls.as_deref(),
                    at.conversation,
                )?;
            }
            // A step or batch start announces the id of the message it will write, minted from
            // the writer generation and the seq this record takes.
            Record::StepStart(start) => {
                // A step restarted after an attempt that wrote no message (a pause, a refusal, or
                // a crash) writes the message that attempt announced.
                // A minted id names the record that announced it, so the retried step reuses it
                // wherever its message lands. A position id (a converted `m<position>`, or
                // `m<lineage>.<position>` on the compaction contract) is a function of the
                // message's ordinal, so it is derived again from the ordinal the message takes
                // now: a delivery placed at the retried step's boundary moves the message on.
                let retried = step_mid
                    .take()
                    .filter(|mid| {
                        start.answer_check != Some(true)
                            && !step_placed
                            && !newest_assistant_is(at.conversation, mid)
                    })
                    .map(|mid| positioned(&mid, known_of(&counts)).unwrap_or(mid));
                step_mid = Some(
                    start
                        .mid
                        .get_or_insert_with(|| retried.unwrap_or(format!("{}.{seq}", at.prefix)))
                        .clone(),
                );
                step_placed = false;
                results_mid = None;
            }
            Record::Assistant(_) => step_placed = true,
            Record::BatchStart(batch) => {
                results_mid = Some(
                    batch
                        .mid
                        .get_or_insert(format!("{}.{seq}", at.prefix))
                        .clone(),
                );
                dispatched.clear();
            }
            Record::ToolIntent(intent) => {
                dispatched.push(intent.tool_call_id.clone());
                if let Some(key) = &intent.call_key {
                    key_of
                        .entry(intent.tool_call_id.clone())
                        .or_insert_with(|| key.clone());
                }
                events.push(CallEvent::Intent(Box::new(intent.clone()), Some(seq)));
            }
            Record::ToolReply(next) => reply = Some(next.clone()),
            Record::ToolOutcome(outcome) => {
                // The outcome answers a call an intent anchored, or else a call answered
                // without a dispatch intent, which takes a key minted from the writer
                // generation and the seq its outcome takes, in the form of the store's ids.
                match dispatched.iter().position(|id| *id == outcome.tool_call_id) {
                    Some(position) => {
                        dispatched.remove(position);
                    }
                    None if outcome.call_key.is_none() => {
                        outcome.call_key = Some(format!("{}.{seq}", at.prefix));
                    }
                    None => {}
                }
                if let Some(key) = &outcome.call_key {
                    key_of
                        .entry(outcome.tool_call_id.clone())
                        .or_insert_with(|| key.clone());
                }
                let reply = reply
                    .take()
                    .filter(|reply| reply.result.tool_call_id == outcome.tool_call_id);
                if reply.is_some() || outcome.display_fact.is_some() {
                    events.push(CallEvent::Terminal(Terminal::recorded(
                        reply.as_ref(),
                        outcome,
                        seq,
                    )));
                }
            }
            Record::RunEnd(end)
                if end.reason == broca_protocol::RunFinishReason::Cancelled
                    && !cancelled_queued_start =>
            {
                let latest = latest_turn.clone().or_else(|| newest_turn(at.conversation));
                if let Some(turn) = latest.and_then(cancelled) {
                    // Ahead of the messages the run's end places, so the facts share a sealed
                    // block with their turn; right after the run's end when it places none.
                    let placed_here = out
                        .iter()
                        .rev()
                        .take_while(|record| matches!(record, Record::Input(_)))
                        .count();
                    if placed_here > 0 {
                        out.insert(
                            out.len() - placed_here,
                            Record::TurnFacts(turn.clone().into()),
                        );
                    } else {
                        restated = Some(turn.clone());
                    }
                    latest_turn = Some(turn);
                    inserted = true;
                }
            }
            _ => {}
        }
        if record.stream() == broca_session_store::record::Stream::Transcript {
            let open_turn = counts.open_tool_turn().cloned();
            counts
                .apply(&record)
                .map_err(|error| format!("entry facts: conversation {error:?}"))?;
            counts.clear_window();
            if let (Some(assistant), Record::ToolReply(_), None) =
                (open_turn, &record, counts.open_tool_turn())
            {
                // The reply completed the turn, which placed the assistant message and then its
                // results' message.
                turn_calls = Some(call_ids(&assistant));
                placed_turn = Some((counts.placed - 1, assistant));
            }
            let now_known = known_of(&counts);
            for ordinal in known + 1..=now_known {
                if let Record::Assistant(assistant) = &record {
                    assistants.push((ordinal, assistant.run_id.clone(), assistant.step_id));
                }
                delivering.message(&record, ordinal);
                let (message, facts) = describe(&record, at, run_sender.as_ref(), &run_send)?;
                // The message a step or batch announced takes the id it announced: a step's
                // assistant message, and the tool-results message a batch's last reply places.
                // A position id a step announced but hasn't placed names an ordinal, not a
                // message: any message that lands there takes it.
                let announced = match &record {
                    Record::Assistant(_) => step_mid.clone(),
                    Record::ToolReply(_) if ordinal == now_known => results_mid.clone(),
                    Record::Input(input) if input.placement != Placement::AnswerCheck => {
                        step_mid.clone().filter(|mid| {
                            !step_placed && positioned(mid, ordinal - 1).as_deref() == Some(mid)
                        })
                    }
                    _ => None,
                };
                // All messages of one send are placed in one batch, in their order.
                let changed_by = match &record {
                    Record::Input(input) if input.message.role == Role::User => {
                        let of_send = user_messages.entry(input.receipt_seq).or_default();
                        let at = std::mem::replace(of_send, *of_send + 1);
                        facts.send.changed_by.get(at).cloned().unwrap_or_default()
                    }
                    _ => Vec::new(),
                };
                let own = facts.written_at_ms;
                // On the contract a message without its own time takes the newest earlier
                // entry's, as `session.entries` serves it. Off it, only its own, as
                // `session.read` serves it there, where a zero stamp means none
                // (`broca_core::message_times::fold`).
                let written_at_ms = if entries {
                    let written = own.or(time).unwrap_or(0);
                    time = Some(written);
                    Some(written)
                } else {
                    own.filter(|at| *at != 0)
                };
                // Text delivered on a tool result without an envelope is attributed to the
                // results message, and the input of a run an `idle_start` delivery started is
                // named as delivered that way.
                let (delivery_mode, delivery_tool_call_id) = match (&record, &riding) {
                    (Record::ToolReply(_), Some(call)) => {
                        (Some("tool_result".to_owned()), Some(call.0.as_str().into()))
                    }
                    (Record::Input(input), _)
                        if run_idle_start && input.placement == Placement::RunInput =>
                    {
                        (Some("idle_start".to_owned()), None)
                    }
                    _ => (facts.delivery_mode.map(str::to_owned), None),
                };
                // A run's assistant messages carry its Rich UI stamp, as reads serve it.
                let stamped = message
                    .filter(|message| message.role == Role::Assistant && facts.run_id.is_some())
                    .and(at.rich_ui.cloned());
                // Only what a model step writes was written under a plan.
                let plan = matches!(record, Record::Assistant(_)).then_some(at.reply);
                // Compaction projects assistant text even when the runner display leaves it raw.
                let reply_cleaning = plan.and(message).and_then(|message| {
                    at.tags
                        .reply_cleaning
                        .when_text_differs_from_legacy(message)
                });
                pending.push(EntryFacts {
                    send_id: facts.send.send_id,
                    client_message_id: facts.send.client_message_id,
                    sender: facts.send.sender.map(Into::into),
                    named_speaker: broca_session_store::record::marks_name_speaker(
                        facts.send.marks.as_ref(),
                    ),
                    kept_notice: broca_session_store::record::marks_kept_notice(
                        facts.send.marks.as_ref(),
                    ),
                    marks: facts.send.marks.map(Into::into),
                    changed_by,
                    reasoning_summaries: message.map(reasoning_summaries).unwrap_or_default(),
                    rich_ui: stamped.map(Into::into),
                    reply_method: plan
                        .and_then(|plan| plan.reply_method)
                        .and_then(broca_protocol::reply_method::name)
                        .map(Into::into),
                    turn_end_word: plan
                        .and_then(|plan| plan.turn_end_word.as_ref())
                        .map(|stamp| broca_protocol::turn_end_stamp::stored(stamp).into()),
                    runner_tag_base: runner_high,
                    notice: facts
                        .notice
                        .filter(|notice| entries || is_answer_check(notice))
                        .map(Into::into),
                    usage: facts.usage.filter(|_| entries),
                    generated_under: facts.generated_under.filter(|_| entries).map(Into::into),
                    clean_reply: facts.clean_reply,
                    reply_cleaning,
                    run_id: facts.run_id.map(Into::into),
                    created_at_ms: facts.created_at_ms,
                    delivery_mode: delivery_mode.map(Into::into),
                    delivery_tool_call_id,
                    ..entry_facts(
                        &record,
                        ordinal,
                        // If no id was announced, `flush` mints one from the facts' seq.
                        announced.unwrap_or_default(),
                        written_at_ms,
                        high,
                        at.tags.render,
                    )
                });
                high = high
                    .checked_add(if numbered {
                        message.map_or(0, numbered_parts)
                    } else {
                        0
                    })
                    .filter(|high| *high <= 9_007_199_254_740_991)
                    .ok_or("compaction tag numbers exceed the protocol integer range")?;
                if let (Some(runner), Some(base), Some(message)) = (at.runner, runner_high, message)
                {
                    runner_high = Some(runner_high_after(
                        message,
                        runner.rules,
                        reply_cleaning.unwrap_or_default(),
                        base,
                    ));
                }
            }
            known = now_known;
        }
        // A budget reminder's firing placed it, just before, so its facts follow it at once.
        let reminder =
            matches!(&record, Record::Input(input) if input.placement == Placement::BudgetNudge);
        // A refusal before work, or cancellation of a blocked start, closes in the start batch.
        // The end doesn't place its input: publish the input facts before the end.
        let refused_input = matches!(
            (&record, records.peek()),
            (Record::Input(input), Some(Record::RunEnd(end)))
                if input.placement == Placement::RunInput
                    && (end.reason == broca_protocol::RunFinishReason::Error || cancelled_queued_start)
        );
        let continues = !reminder
            && !refused_input
            && matches!(
                (&record, records.peek()),
                (Record::Assistant(_), Some(Record::StepEnd(_)))
                    | (Record::ToolReply(_), Some(Record::ToolOutcome(_)))
                    // Messages placed at a boundary enter with the record that places them: the
                    // step's start, or the run's end.
                    | (
                        Record::Input(_),
                        Some(Record::Input(_) | Record::StepStart(_) | Record::RunEnd(_))
                    )
            );
        // A builder may name a later record of its own batch by its place in the batch (a call
        // key names its intent's seq), so no record that can be named may follow inserted facts.
        if inserted && matches!(record, Record::ToolIntent(_)) {
            return Err("entry facts: a tool intent follows a placed message in one batch".into());
        }
        delivering.ride(&record, out.len(), &counts);
        out.push(record);
        if let Some(turn) = restated.take() {
            out.push(Record::TurnFacts(turn.into()));
        }
        if let Some(facts) = ride_facts.take() {
            out.push(Record::EntryFacts(facts.into()));
            inserted = true;
        }
        if !continues && !pending.is_empty() {
            flush(&mut out, &mut pending, at);
            inserted = true;
        }
        if !continues {
            if let Some((ordinal, assistant)) = placed_turn.take() {
                let turn =
                    turn_facts_with_open(ordinal, &assistant, &events, open_batch, at.first_seq);
                out.push(Record::TurnFacts(turn.clone().into()));
                latest_turn = Some(turn);
                inserted = true;
            }
        }
    }
    flush(&mut out, &mut pending, at);
    if let Some((ordinal, assistant)) = placed_turn.take() {
        out.push(Record::TurnFacts(
            turn_facts_with_open(ordinal, &assistant, &events, open_batch, at.first_seq).into(),
        ));
    }
    delivering.fill(&mut out, at.operations);
    let messages = assistants
        .into_iter()
        .filter_map(|(ordinal, run_id, step_id)| {
            out.iter().rev().find_map(|record| match record {
                Record::EntryFacts(facts)
                    if facts.ordinal == ordinal && facts.run_id.as_deref() == Some(&run_id) =>
                {
                    Some(PlacedMessage {
                        run_id: run_id.clone(),
                        step_id,
                        mid: facts.mid.clone(),
                    })
                }
                _ => None,
            })
        })
        .collect();
    Ok((out, messages))
}

/// One thing recorded about a call of the open turn: its dispatch intent, with the intent's seq
/// where known, or its terminal.
#[derive(Debug, Clone)]
pub enum CallEvent {
    Intent(Box<ToolIntent>, Option<u64>),
    Terminal(Terminal),
}

impl CallEvent {
    fn seq(&self) -> Option<u64> {
        match self {
            CallEvent::Intent(_, seq) => *seq,
            CallEvent::Terminal(terminal) => Some(terminal.seq),
        }
    }
}

/// The facts of the tool turn whose assistant message, at `ordinal`, made the calls in
/// `assistant`, from what its calls recorded (`events`). A copy without a key has no closed facts.
pub fn turn_facts(ordinal: u64, assistant: &Message, events: &[CallEvent]) -> TurnFacts {
    turn_facts_with_open(ordinal, assistant, events, None, 0)
}

fn turn_facts_with_open(
    ordinal: u64,
    assistant: &Message,
    events: &[CallEvent],
    open_batch: Option<&OpenBatch>,
    first_seq: u64,
) -> TurnFacts {
    struct Slot<'a> {
        id: &'a ToolCallId,
        tool_name: &'a str,
        key: Option<String>,
        schema_pin: Option<String>,
        dispatched_to: Option<String>,
        tool_route: Option<broca_protocol::json::Json>,
        dispatched: bool,
        closed: bool,
        started: Option<u64>,
        finished: Option<u64>,
        unanswered: Option<Unanswered>,
        display_fact: Option<Box<CallDisplayFact>>,
    }
    impl Slot<'_> {
        fn carry(&mut self, fact: &OutcomeDisplayFact) {
            self.unanswered = fact.unanswered;
            self.display_fact = Some(Box::new(CallDisplayFact {
                finished_at_ms: fact.finished_at_ms,
                outcome: fact.outcome.clone(),
                output_bytes: fact.output_bytes,
            }));
        }

        fn legacy_times(&mut self, terminal: &Terminal) {
            if terminal.answered {
                self.finished = terminal.finished_at_ms;
            } else if terminal.unanswered.is_some() {
                self.unanswered = terminal.unanswered;
            }
        }
    }
    let mut slots: Vec<Slot<'_>> = assistant
        .content
        .iter()
        .filter_map(|block| match block {
            ContentBlock::ToolCall(call) => Some(Slot {
                id: &call.tool_call_id,
                tool_name: &call.tool_name,
                key: None,
                schema_pin: None,
                dispatched_to: None,
                tool_route: None,
                dispatched: false,
                closed: false,
                started: None,
                finished: None,
                unanswered: None,
                display_fact: None,
            }),
            _ => None,
        })
        .collect();
    let per_copy = events.iter().any(|event| {
        matches!(event,
            CallEvent::Terminal(terminal) if terminal.display_fact.is_some()
        )
    }) || open_batch.is_some_and(|batch| {
        batch
            .calls
            .iter()
            .any(|call| call.display_fact.is_some() || call.legacy_answered.is_some())
    });
    // The fold owns placement of committed facts, including when a checkpoint is all that
    // remains of an outcome. Original records supply legacy times, not a second placement.
    let mut folded = open_batch.filter(|_| per_copy);
    let carry_folded = |slots: &mut [Slot<'_>], batch: &OpenBatch| {
        for (slot, call) in slots.iter_mut().zip(&batch.calls) {
            if slot.id != &call.id {
                continue;
            }
            slot.closed = call.display_answered();
            if let Some(key) = &call.outcome_call_key {
                slot.key = Some(key.clone());
            }
            if let Some(fact) = &call.display_fact {
                slot.carry(fact);
            }
        }
    };
    // Intents whose seq isn't known were recorded when their batch started, before anything the
    // writer saw after.
    let mut ordered: Vec<&CallEvent> = events.iter().collect();
    ordered.sort_by_key(|event| event.seq().map_or((0, 0), |seq| (1, seq)));
    for event in ordered {
        let fresh = event.seq().is_some_and(|seq| seq >= first_seq);
        if fresh {
            if let Some(batch) = folded.take() {
                carry_folded(&mut slots, batch);
            }
        }
        match event {
            CallEvent::Intent(intent, _) => {
                let id = &intent.tool_call_id;
                if let Some(slot) = slots
                    .iter_mut()
                    .find(|slot| slot.id == id && (per_copy || !slot.dispatched && !slot.closed))
                {
                    slot.dispatched = true;
                    if intent.call_key.is_some() {
                        slot.key.clone_from(&intent.call_key);
                    }
                    slot.dispatched_to.clone_from(&intent.module_id);
                    slot.tool_route.clone_from(&intent.tool_route);
                    slot.schema_pin = intent.schema_pin.as_ref().and_then(|pin| {
                        served_schema_pin(
                            intent.tool_name.as_deref().unwrap_or(slot.tool_name),
                            &(*pin).parse(),
                        )
                    });
                    if per_copy {
                        slot.started = intent.dispatched_at_ms;
                    }
                }
                if let Some(first) = slots.iter_mut().find(|slot| !per_copy && slot.id == id) {
                    first.started = intent.dispatched_at_ms;
                }
            }
            CallEvent::Terminal(terminal) => {
                let id = &terminal.tool_call_id;
                let open = |slot: &Slot<'_>| slot.id == id && !slot.closed;
                let recorded = folded.zip(terminal.display_fact.as_deref());
                let position = if let Some((batch, fact)) = recorded {
                    // The original answer supplies only the old fields. If the fold could
                    // not place its fact, this outcome does not answer any of the slots.
                    slots.iter().zip(&batch.calls).position(|(slot, call)| {
                        open(slot)
                            && &call.id == id
                            && call.display_fact.as_ref() == Some(fact)
                            && if let Some(key) = &terminal.unsent_intent_key {
                                slot.dispatched && call.key.as_ref() == Some(key)
                            } else if let Some(key) = &terminal.call_key {
                                !slot.dispatched && call.outcome_call_key.as_ref() == Some(key)
                            } else {
                                slot.dispatched
                            }
                    })
                } else if per_copy {
                    // A keyed intentless answer never belongs to the dispatched copy, even
                    // when the scheduler's first-open assignment marked that copy closed.
                    if let Some(key) = terminal.unsent_intent_key.as_deref() {
                        slots.iter().position(|slot| {
                            open(slot) && slot.dispatched && slot.key.as_deref() == Some(key)
                        })
                    } else if let Some(key) = terminal.call_key.as_deref() {
                        if slots.iter().any(|slot| {
                            slot.id == id && !slot.dispatched && slot.key.as_deref() == Some(key)
                        }) {
                            None
                        } else {
                            slots.iter().enumerate().position(|(position, slot)| {
                                open(slot)
                                    && !slot.dispatched
                                    && folded.is_none_or(|batch| {
                                        batch.calls.get(position).is_none_or(|call| {
                                            call.id != *id || call.display_fact.is_none()
                                        })
                                    })
                            })
                        }
                    } else {
                        slots.iter().position(|slot| open(slot) && slot.dispatched)
                    }
                } else if let Some(key) = terminal.unsent_intent_key.as_deref() {
                    slots
                        .iter()
                        .position(|slot| open(slot) && slot.key.as_deref() == Some(key))
                } else if terminal.refused {
                    slots
                        .iter()
                        .position(|slot| open(slot) && slot.key.is_none())
                        .or_else(|| slots.iter().position(open))
                } else {
                    slots.iter().position(open)
                };
                if let Some(slot) = position.map(|position| &mut slots[position]) {
                    if slot.key.is_none() {
                        slot.key.clone_from(&terminal.call_key);
                    }
                    slot.closed = true;
                    if (terminal.refused || terminal.unsent_intent_key.is_some())
                        && slot.tool_route.take().is_some()
                    {
                        slot.dispatched_to = None;
                    }
                    if per_copy {
                        slot.legacy_times(terminal);
                        if fresh || open_batch.is_none() {
                            if let Some(fact) = &terminal.display_fact {
                                slot.carry(fact);
                            }
                        }
                    }
                }
                // Old turns shared times and unanswered by id, with later records overwriting
                // earlier ones. Keep that assignment for turns with no display facts.
                if let Some(first) = slots.iter_mut().find(|slot| !per_copy && slot.id == id) {
                    first.legacy_times(terminal);
                }
            }
        }
    }
    if let Some(batch) = folded {
        carry_folded(&mut slots, batch);
    }
    let calls = slots
        .into_iter()
        .filter_map(|slot| {
            Some(CallFacts {
                tool_call_id: slot.id.clone(),
                call_key: slot.key?,
                schema_pin: slot
                    .schema_pin
                    .map(|pin| serde_json::Value::String(pin).into()),
                carrier: None,
                dispatched_to: slot.dispatched_to.map(Into::into),
                dispatched_at_ms: slot.started,
                finished_at_ms: slot.finished,
                unanswered: slot.unanswered,
                tool_route: slot.tool_route,
                display_fact: slot.display_fact,
            })
        })
        .collect();
    TurnFacts { ordinal, calls }
}

/// The summaries `message`'s reasoning blocks carry, as `session.read` serves them with display
/// facts (llm-runner's `display::reasoning_summary`): one per block that has one, with the
/// block's position among the message's content blocks. Only an assistant message has any.
pub fn reasoning_summaries(message: &Message) -> Vec<ReasoningSummary> {
    if message.role != Role::Assistant {
        return Vec::new();
    }
    message
        .content
        .iter()
        .enumerate()
        .filter_map(|(part, block)| {
            let stored = serde_json::to_value(block).ok()?;
            let text = cortexkit_role_llm_runner::display::reasoning_summary(&stored)?;
            Some(ReasoningSummary {
                part: u32::try_from(part).ok()?,
                text,
            })
        })
        .collect()
}

/// A run's Rich UI stamp as its messages' entry facts record it.
pub fn rich_ui(stamp: &broca_protocol::RichUiStamp) -> Option<RichUi> {
    let stamp = serde_json::to_value(stamp).ok()?;
    Some(RichUi {
        dialect: stamp.get("dialect")?.as_str()?.to_owned(),
        catalog_digest: stamp.get("catalog_digest")?.as_str()?.to_owned(),
    })
}

/// A dispatch intent's schema pin (`ToolIntent::schema_pin`, the pin its tool provider declared)
/// as reads serve it: the encoded `tp1` or `tp2` pin for the tool `tool_name`
/// ([`broca_core::projection::schema_pin_text`]).
pub fn served_schema_pin(tool_name: &str, pin: &serde_json::Value) -> Option<String> {
    let pin: broca_records::record::DispatchSchemaPin = serde_json::from_value(pin.clone()).ok()?;
    broca_core::projection::schema_pin_text(tool_name, &pin)
}

/// The facts of the conversation's newest assistant message, when it made tool calls that have
/// all been answered: the turn to restate if its run ends cancelled.
fn newest_turn(conversation: &Conversation) -> Option<TurnFacts> {
    if conversation.open_tool_turn().is_some() {
        return None;
    }
    conversation
        .messages
        .iter()
        .zip(&conversation.entries)
        .rev()
        .find(|(message, _)| message.role() == Role::Assistant)
        .and_then(|(_, entry)| entry.turn.as_deref().cloned())
}

/// Restates `turn`, changing each call abandoned as interrupted to cancelled; returns `None` if
/// no call was changed.
fn cancelled(mut turn: TurnFacts) -> Option<TurnFacts> {
    let mut changed = false;
    for call in &mut turn.calls {
        if call.unanswered == Some(Unanswered::Interrupted) {
            call.unanswered = Some(Unanswered::Cancelled);
            changed = true;
        }
    }
    changed.then_some(turn)
}

/// The sender of the send that placed a message, the `client_message_id` it carried, and its
/// display marks, for a message of a run's input, a steer, or a delivered send.
#[derive(Debug, Clone, Default)]
struct SendFacts {
    send_id: Option<String>,
    sender: Option<String>,
    client_message_id: Option<String>,
    /// llm-runner's `MessageMarks` JSON.
    marks: Option<serde_json::Value>,
    /// Which modules changed the send's messages before they were stored: one list for each user
    /// message, in their order.
    changed_by: Vec<Vec<String>>,
}

/// `Hooks::changed_by` as a send's record or the fold keeps it.
fn changed_by(stored: Option<&serde_json::Value>) -> Vec<Vec<String>> {
    stored
        .and_then(|stored| serde::Deserialize::deserialize(stored).ok())
        .unwrap_or_default()
}

/// The send facts of the input of the run `start` starts: for a fresh run, the queued send it
/// consumes provides them (`operations` holds it in its queue until the run starts); otherwise,
/// the run's own start provides its sender's module (whoever sent on the owner's behalf, or the
/// run's principal) and the `client_message_id` carried by its request identity. The marks come
/// from the run's start, or from the queued send. A run that isn't fresh has none.
fn run_send_facts(
    start: &broca_session_store::record::RunStart,
    operations: &Operations,
) -> SendFacts {
    let fresh = start
        .origin
        .as_ref()
        .and_then(|origin| origin.get("kind"))
        .and_then(serde_json::Value::as_str)
        == Some("fresh");
    if !fresh {
        return SendFacts::default();
    }
    let queued = start.submission_id.as_ref().and_then(|submission| {
        operations
            .queue
            .iter()
            .find(|pending| &pending.submission_id == submission)
    });
    let decode = |value: Option<&serde_json::Value>| {
        value.and_then(|value| {
            serde_json::from_value::<broca_protocol::BindPrincipal>(value.clone()).ok()
        })
    };
    let principal = decode(
        start
            .run_choices
            .as_ref()
            .and_then(|choices| choices.get("record"))
            .and_then(|record| record.get("sent_by")),
    )
    .or_else(|| decode(start.principal.as_ref()));
    let module = match principal {
        Some(broca_protocol::BindPrincipal::Reserved { module_id }) => Some(module_id),
        _ => None,
    };
    SendFacts {
        send_id: start
            .send_id
            .clone()
            .or_else(|| queued.and_then(|send| send.send_id.clone())),
        sender: queued.and_then(|send| send.sender.clone()).or(module),
        client_message_id: queued
            .and_then(|send| send.request_identity_digest.as_deref())
            .and_then(broca_core::digest_client_message_id)
            .or_else(|| {
                start
                    .request_identity_digest
                    .as_deref()
                    .and_then(broca_core::digest_client_message_id)
            }),
        marks: start
            .message_marks
            .clone()
            .or_else(|| queued.and_then(|send| send.message_marks.clone())),
        changed_by: changed_by(
            start
                .hooks
                .as_ref()
                .and_then(|hooks| hooks.get("changed_by")),
        ),
    }
}

/// The send facts of a steer or delivered send's message placed by `input`, from the pending
/// input it was accepted as (`receipt_seq`). A send delivered in the batch placing its messages
/// isn't pending yet when the batch is built, so its facts come from its queued send, which the
/// delivery takes them from (`Operations::apply_at`).
fn held_send_facts(input: &broca_session_store::record::Input, at: &Placing<'_>) -> SendFacts {
    let pending = at.operations.run.as_ref().and_then(|run| {
        run.pending_steers
            .iter()
            .find(|pending| pending.seq.is_some() && pending.seq == input.receipt_seq)
    });
    let (sender, digest, marks, send_id, by) = match pending {
        Some(pending) => (
            pending.sender.clone(),
            pending.request_identity_digest.as_deref(),
            pending.message_marks.clone(),
            pending.send_id.clone(),
            pending.changed_by.as_ref(),
        ),
        None => match at
            .operations
            .queue
            .iter()
            .find(|queued| Some(&queued.submission_id) == input.submission_id.as_ref())
        {
            Some(queued) => (
                queued.sender.clone(),
                queued.request_identity_digest.as_deref(),
                queued.message_marks.clone(),
                queued.send_id.clone(),
                queued.changed_by.as_ref(),
            ),
            None => return SendFacts::default(),
        },
    };
    SendFacts {
        send_id,
        sender,
        client_message_id: digest.and_then(broca_core::digest_client_message_id),
        marks,
        changed_by: changed_by(by),
    }
}

/// When an input message was accepted: a steer's or delivered send's acceptance, kept across
/// its wait for a boundary, else the message's own time. A runner notice or imported message
/// has none, as `broca_core::creation_times` rules.
fn accepted_at(input: &broca_session_store::record::Input, at: &Placing<'_>) -> Option<u64> {
    match input.placement {
        Placement::BudgetNudge
        | Placement::Imported
        | Placement::DamageNotice
        | Placement::AnswerCheck => None,
        Placement::RunInput => input.written_at_ms,
        Placement::Steer | Placement::Delivered | Placement::DeliveredTurnSystem => at
            .operations
            .run
            .as_ref()
            .and_then(|run| {
                run.pending_steers
                    .iter()
                    .find(|pending| pending.seq.is_some() && pending.seq == input.receipt_seq)
            })
            .and_then(|pending| pending.written_at_ms)
            .or(input.written_at_ms),
    }
}

/// The ids of the tool calls `message` makes, in content order.
pub fn call_ids(message: &Message) -> Vec<ToolCallId> {
    message
        .content
        .iter()
        .filter_map(|block| match block {
            ContentBlock::ToolCall(call) => Some(call.tool_call_id.clone()),
            _ => None,
        })
        .collect()
}

/// The notice `session.read` serves for send `append`, delivered as a ride on a tool-results
/// message whose assistant message made calls `calls`. Using `broca_core::display_facts`, the
/// result's place is its call's last place among `calls`. Only a ride delivered with its envelope
/// has a notice, and only text set apart from the result by a blank line is included; the blank
/// line belongs to rendering and is not part of the notice.
pub fn ride_notice(append: &ResultAppend, calls: &[ToolCallId]) -> Option<RideNotice> {
    let ride = append.ride.as_ref()?;
    let text = append.text.strip_prefix("\n\n")?;
    let part = calls.iter().rposition(|id| *id == append.tool_call_id)?;
    Some(RideNotice {
        part: u32::try_from(part).ok()?,
        send_id: append.send_id.clone()?,
        sender: ride.sender.clone(),
        call_key: ride.call_key.clone(),
        text: text.to_owned(),
        speaks_for: ride.speaks_for.clone(),
        named_speaker: broca_session_store::record::named_speaker(ride.speaks_for.as_ref()),
    })
}

/// `facts`, the facts of the tool results message a ride landed on, restated with the ride's
/// `notice` added. The message keeps its own delivery attribution: a ride with an envelope belongs
/// to its call, not to the message, so the message has no delivery attribution for the ride. The
/// run loop writes one right after each ride, as the conversion of old sessions did, so every
/// session reads the same notice.
pub fn with_ride(facts: &EntryFacts, notice: RideNotice) -> EntryFacts {
    let mut facts = facts.clone();
    facts.notices.push(notice);
    facts
}

/// The facts of the tool results message at `ordinal` that `append` rides on, restated with the
/// ride's notice ([`with_ride`]), or `None` for text without a notice: the latest facts this
/// batch wrote for the message (`written`; a message's facts are always written by the time a
/// later record of the batch is), else those the session holds.
/// `calls` are the ids of the calls of the turn this batch placed, when it placed one; else
/// they are read from the assistant message before the results.
fn restate_for_ride(
    append: &ResultAppend,
    ordinal: u64,
    written: &[Record],
    calls: Option<&[ToolCallId]>,
    conversation: &Conversation,
) -> Result<Option<EntryFacts>, String> {
    if append.ride.is_none() {
        return Ok(None);
    }
    let calls = match calls {
        Some(calls) => calls.to_vec(),
        None => conversation
            .window_message(ordinal.saturating_sub(1))
            .map(crate::window_shape::call_ids)
            .unwrap_or_default(),
    };
    let Some(notice) = ride_notice(append, &calls) else {
        return Ok(None);
    };
    let facts = written
        .iter()
        .rev()
        .find_map(|record| match record {
            Record::EntryFacts(facts) if facts.ordinal == ordinal => Some(facts),
            _ => None,
        })
        .or_else(|| {
            conversation
                .window_entry(ordinal)
                .and_then(|(_, state)| state.facts.as_ref())
        })
        .ok_or_else(|| {
            format!("entry facts: the results message {ordinal} a send rides on has no facts")
        })?;
    Ok(Some(with_ride(facts, notice)))
}

/// The id a message converted from the old log format takes at position `position` (its ordinal
/// less one), in the form of `announced`: `m<position>`, or `m<lineage>.<position>` on the
/// compaction contract, as `broca_core::message_mid` writes them and `Session::find_message`
/// reads them. `None` when `announced` is no position id: a minted id, or an imported one.
fn positioned(announced: &str, position: u64) -> Option<String> {
    let digits = |text: &str| !text.is_empty() && text.bytes().all(|byte| byte.is_ascii_digit());
    let rest = announced.strip_prefix('m')?;
    match rest.split_once('.') {
        Some((lineage, number)) if digits(number) => Some(format!("m{lineage}.{position}")),
        None if digits(rest) => Some(format!("m{position}")),
        _ => None,
    }
}

/// Whether the newest assistant message `conversation` holds, held for its tool results or
/// placed, has the id `mid`.
fn newest_assistant_is(conversation: &Conversation, mid: &str) -> bool {
    let named = |facts: Option<&EntryFacts>| facts.is_some_and(|facts| facts.mid == mid);
    if let Some((_, _, state)) = conversation.open_entry() {
        return named(state.facts.as_deref());
    }
    (conversation.window_start()..=conversation.placed)
        .rev()
        .filter_map(|ordinal| conversation.window_entry(ordinal))
        .find(|(message, _)| message.role() == Role::Assistant)
        .is_some_and(|(_, state)| named(state.facts.as_deref()))
}

fn flush(out: &mut Vec<Record>, pending: &mut Vec<EntryFacts>, at: &Placing<'_>) {
    for mut facts in pending.drain(..) {
        if facts.mid.is_empty() {
            facts.mid = format!("{}.{}", at.prefix, at.first_seq + out.len() as u64);
        }
        out.push(Record::EntryFacts(facts.into()));
    }
}

/// The sender of a run's user input: for a fresh run, the module that sent on the owner's behalf,
/// or the run's principal when that is a module (`delivery_sender`). A person's input has none.
/// A run that consumes a queued send takes that send's origin instead; that needs the queued
/// send's records, which are not built yet, so such a run's input names no sender.
pub(crate) fn input_sender(start: &broca_session_store::record::RunStart) -> Option<Notice> {
    let fresh = start
        .origin
        .as_ref()
        .and_then(|origin| origin.get("kind"))
        .and_then(serde_json::Value::as_str)
        == Some("fresh");
    if !fresh || start.submission_id.is_some() {
        return None;
    }
    let decode = |value: Option<&serde_json::Value>| {
        value.and_then(|value| {
            serde_json::from_value::<broca_protocol::BindPrincipal>(value.clone()).ok()
        })
    };
    let sent_by = decode(
        start
            .run_choices
            .as_ref()
            .and_then(|choices| choices.get("record"))
            .and_then(|record| record.get("sent_by")),
    );
    let principal = sent_by.or_else(|| decode(start.principal.as_ref()));
    let sender = broca_core::compaction_v2::entries::delivery_sender(
        principal.as_ref(),
        broca_protocol::DeliveryMode::Steer,
    )?;
    Some(Notice {
        sender,
        template: None,
        answer_check: None,
    })
}

struct Described {
    written_at_ms: Option<u64>,
    /// The run that placed the message, when one owns it.
    run_id: Option<String>,
    /// When the message was accepted (`EntryFacts::created_at_ms`).
    created_at_ms: Option<u64>,
    /// How a delivered send placed the message: `steer`, `turn_system` or `idle_start`.
    delivery_mode: Option<&'static str>,
    notice: Option<Notice>,
    usage: Option<StepUsage>,
    generated_under: Option<ViewRef>,
    clean_reply: bool,
    /// Who sent the send that placed the message, and its `client_message_id`.
    send: SendFacts,
}

/// Interpret recorded marks when writing facts and when reading facts from older writers.
/// Without marks, retain the stored origin rather than changing an existing entry's digest.
fn stored_notice_origin(
    legacy: Option<&Notice>,
    sender: Option<&str>,
    marks: Option<&serde_json::Value>,
) -> Result<Option<cortexkit_role_compaction::read::NoticeOrigin>, String> {
    let marks = marks
        .map(|marks| serde_json::from_value::<broca_protocol::MessageMarks>(marks.clone()))
        .transpose()
        .map_err(|error| format!("entry notice marks: {error}"))?;
    let sender = if marks.is_some() {
        sender.or_else(|| legacy.map(|notice| notice.sender.as_str()))
    } else {
        legacy.map(|notice| notice.sender.as_str())
    };
    Ok(broca_core::compaction_v2::entries::recorded_notice_origin(
        sender,
        legacy.and_then(|notice| notice.template.as_deref()),
        marks.as_ref(),
    ))
}

/// The agent a message's stored marks (llm-runner's `MessageMarks` JSON) say it carries the
/// words of.
fn stored_speaks_for(
    marks: Option<&serde_json::Value>,
) -> Result<Option<broca_protocol::SpeaksFor>, String> {
    let marks = marks
        .map(|marks| serde_json::from_value::<broca_protocol::MessageMarks>(marks.clone()))
        .transpose()
        .map_err(|error| format!("entry speaker marks: {error}"))?;
    Ok(broca_core::compaction_v2::entries::recorded_speaks_for(
        marks.as_ref(),
    ))
}

/// The message `record` placed or reserved, and its facts besides number and time. A tool result
/// that completes its turn places the tool-results message, which has no numbered parts.
fn describe<'r>(
    record: &'r Record,
    at: &Placing<'_>,
    run_sender: Option<&Notice>,
    run_send: &SendFacts,
) -> Result<(Option<&'r Message>, Described), String> {
    Ok(match record {
        // Reminders and damage notices are the runner's own messages.
        Record::Input(input)
            if matches!(
                input.placement,
                Placement::BudgetNudge | Placement::DamageNotice | Placement::AnswerCheck
            ) =>
        {
            (
                Some(&input.message),
                Described {
                    written_at_ms: input.written_at_ms,
                    run_id: Some(input.run_id.clone()),
                    created_at_ms: None,
                    delivery_mode: None,
                    notice: Some(answer_check::runner_notice_for(input.placement)),
                    usage: None,
                    generated_under: None,
                    clean_reply: false,
                    send: SendFacts::default(),
                },
            )
        }
        Record::Input(input) => {
            let send = match input.placement {
                Placement::RunInput => run_send.clone(),
                Placement::Steer | Placement::Delivered | Placement::DeliveredTurnSystem => {
                    held_send_facts(input, at)
                }
                Placement::BudgetNudge
                | Placement::Imported
                | Placement::DamageNotice
                | Placement::AnswerCheck => SendFacts::default(),
            };
            let legacy_notice = match input.placement {
                Placement::RunInput => run_sender.cloned(),
                _ => input.notice.clone(),
            };
            let notice = stored_notice_origin(
                legacy_notice.as_ref(),
                send.sender.as_deref(),
                send.marks.as_ref(),
            )?
            .map(|origin| Notice {
                sender: origin.sender,
                template: origin.template,
                answer_check: None,
            });
            (
                Some(&input.message),
                Described {
                    written_at_ms: input.written_at_ms,
                    // An imported seed belongs to no run.
                    run_id: (input.placement != Placement::Imported).then(|| input.run_id.clone()),
                    created_at_ms: accepted_at(input, at),
                    // A run started by a queued send's `idle_start` delivery and text delivered on a
                    // tool result without an envelope aren't named here: `with_facts` names them,
                    // from the run's start and the batch's deliveries.
                    delivery_mode: match input.placement {
                        Placement::Delivered => Some("steer"),
                        Placement::DeliveredTurnSystem => Some("turn_system"),
                        _ => None,
                    },
                    notice: notice.filter(|_| input.message.role == Role::User),
                    usage: None,
                    generated_under: None,
                    clean_reply: at.tags.clean_replies && input.message.role == Role::Assistant,
                    send,
                },
            )
        }
        Record::Assistant(assistant) => (
            Some(&assistant.message),
            Described {
                // A step that recorded no written time takes its completing attempt's finish,
                // as `broca_core::message_times` rules.
                written_at_ms: assistant.written_at_ms.or_else(|| {
                    at.operations
                        .run
                        .as_ref()
                        .and_then(|run| run.step_attempt.as_ref())
                        .filter(|attempt| attempt.step_id == assistant.step_id)
                        .map(|attempt| attempt.ts_ms)
                }),
                run_id: Some(assistant.run_id.clone()),
                created_at_ms: at
                    .operations
                    .run
                    .as_ref()
                    .and_then(|run| run.step_request.as_ref())
                    .filter(|request| request.step_id == assistant.step_id)
                    .and_then(|request| request.sent_at_ms),
                delivery_mode: None,
                notice: None,
                usage: assistant.usage.and_then(step_usage).map(|usage| {
                    // `StepUsage` from the contract crate can't be read field by field outside
                    // it; its JSON form is its contract.
                    let value = serde_json::to_value(usage).expect("usage serializes");
                    let count = |key: &str| value.get(key).and_then(serde_json::Value::as_u64);
                    StepUsage {
                        prompt_tokens: count("prompt_tokens"),
                        cache_read_tokens: count("cache_read_tokens"),
                        cache_write_tokens: count("cache_write_tokens"),
                        output_tokens: count("output_tokens"),
                        reasoning_tokens: count("reasoning_tokens"),
                    }
                }),
                generated_under: at.view.clone(),
                clean_reply: at.tags.clean_replies,
                send: SendFacts::default(),
            },
        ),
        Record::ToolReply(reply) => (
            None,
            Described {
                written_at_ms: reply.finished_at_ms,
                run_id: Some(reply.run_id.clone()),
                // A tool-results message has no creation time of its own.
                created_at_ms: None,
                delivery_mode: None,
                notice: None,
                usage: None,
                generated_under: None,
                clean_reply: false,
                send: SendFacts::default(),
            },
        ),
        other => return Err(format!("entry facts: {} places no message", other.name())),
    })
}

/// The ordinals the conversation knows: those it placed and the one it reserved for an
/// assistant message still waiting for its tool results.
fn known_of(conversation: &Conversation) -> u64 {
    conversation.placed + u64::from(conversation.open_tool_turn().is_some())
}

/// Where the run `runner`'s numbering stands before the next message it places: numbered on
/// from the newest of the run's messages that records its base, through every message after
/// it, or, when none does, from the run's checkpoint through the run's messages. A message
/// that names no run (one held for its tool results, which reads don't attribute until its
/// calls are under way) counts as the run's once a message of the run precedes it.
fn runner_high_water(conversation: &Conversation, runner: &RunnerTags) -> u64 {
    use broca_session_store::fold::conversation::EntryState;
    let held = conversation
        .open_entry
        .as_ref()
        .zip(conversation.open_tool_turn())
        .map(|(entry, message)| (message, entry));
    let walk = || {
        conversation
            .messages
            .iter()
            .map(Walked::Window)
            .zip(conversation.entries.iter())
            .chain(held.map(|(message, entry)| (Walked::Open(message), entry)))
    };
    let len =
        conversation.messages.len().min(conversation.entries.len()) + usize::from(held.is_some());
    fn facts(entry: &EntryState) -> Option<&EntryFacts> {
        entry.facts.as_deref()
    }
    let ours = |entry: &EntryState| {
        facts(entry).and_then(|facts| facts.run_id.as_deref()) == Some(runner.run_id.as_str())
    };
    // Searched from the newest message back, where the anchor usually is, so a long window
    // isn't walked (or gathered) on every batch the run appends.
    let anchor = walk().rev().enumerate().find_map(|(back, (_, entry))| {
        facts(entry)
            .and_then(|facts| facts.runner_tag_base)
            .filter(|_| ours(entry))
            .map(|base| (len - 1 - back, base))
    });
    let (mut high, from) = match anchor {
        Some((at, base)) => (base, at),
        None => match walk().position(|(_, entry)| ours(entry)) {
            Some(first) => (runner.checkpoint, first),
            None => (runner.checkpoint, len),
        },
    };
    for (message, entry) in walk().skip(from) {
        let cleaning = facts(entry)
            .and_then(|facts| facts.reply_cleaning)
            .unwrap_or_default();
        high = match message {
            Walked::Window(message) => {
                crate::window_shape::runner_high(message, runner.rules, cleaning, high)
                    .unwrap_or(high)
            }
            Walked::Open(message) => runner_high_after(message, runner.rules, cleaning, high),
        };
    }
    high
}

/// A message the numbering walks: a window message, which may hold only its shape, or the
/// assistant message held for its tool results, which is always whole.
#[derive(Clone, Copy)]
enum Walked<'a> {
    Window(&'a broca_session_store::fold::conversation::WindowMessage),
    Open(&'a Message),
}

/// The newest entry's time, which a message without its own time takes.
fn last_time(conversation: &Conversation) -> Option<u64> {
    conversation
        .open_entry
        .as_ref()
        .filter(|_| conversation.open_tool_turn().is_some())
        .or(conversation.entries.last())
        .and_then(|entry| entry.facts.as_ref())
        .and_then(|facts| facts.written_at_ms)
}

/// The compaction entry for a message stored by the session store, built only from stored data:
/// the message, the message after it, its entry facts, and the text delivered with its calls,
/// projected by `broca_core::compaction_v2::entries::project`.
pub fn project(stored: &StoredEntry) -> Result<Entry, String> {
    use broca_core::compaction_v2::entries::{project, Deliveries, EntryFacts as Facts};
    let facts = stored
        .state
        .facts
        .as_ref()
        .ok_or_else(|| format!("message {} has no entry facts", stored.ordinal))?;
    let mid = facts.mid.as_str();
    // Only a session on the compaction contract serves entries, and its facts always carry a
    // time.
    let written_at = facts
        .written_at_ms
        .ok_or_else(|| format!("message {} has entry facts with no time", stored.ordinal))?;
    let usage = facts.usage.map(|usage| {
        let mut out = cortexkit_role_compaction::read::StepUsage::default();
        out.prompt_tokens = usage.prompt_tokens;
        out.cache_read_tokens = usage.cache_read_tokens;
        out.cache_write_tokens = usage.cache_write_tokens;
        out.output_tokens = usage.output_tokens;
        out.reasoning_tokens = usage.reasoning_tokens;
        out
    });
    let generated_under = facts
        .generated_under
        .as_ref()
        .map(|view| {
            serde_json::from_value(serde_json::json!({
                "version": view.version,
                "checksum": view.checksum,
            }))
        })
        .transpose()
        .map_err(|e| e.to_string())?;
    let notice = stored_notice_origin(
        facts.notice.as_deref(),
        facts.sender.as_deref(),
        facts.marks.as_deref(),
    )?;
    // The projection attributes them to user messages of a marked send by reading the marks
    // stored with each message, so entries placed before attribution was projected carry it too.
    let speaks_for = if stored.message.role == Role::User {
        stored_speaks_for(facts.marks.as_deref())?
    } else {
        None
    };
    let first = Facts {
        mid: mid.to_owned(),
        ordinal: stored.ordinal,
        tag_base: Some(facts.tag_base),
        written_at,
        completed_at: (stored.message.role == Role::Assistant && facts.native)
            .then_some(written_at),
        notice,
        speaks_for,
        usage,
        generated_under,
        reply_cleaning: facts.reply_cleaning.unwrap_or_default(),
    };
    // The projection reads the message and the tool message after it side by side, so an entry
    // with a tool message takes a copy of both; one without is read where it is held.
    let pair: Vec<Message>;
    let messages: &[Message] = match &stored.next {
        Some(next) => {
            pair = vec![Message::clone(&stored.message), Message::clone(next)];
            &pair
        }
        None => std::slice::from_ref(&*stored.message),
    };
    let mut all = vec![first];
    if stored.next.is_some() {
        all.push(Facts {
            mid: format!("{mid}:next"),
            ordinal: stored.ordinal + 1,
            tag_base: Some(facts.tag_base),
            written_at,
            ..Facts::default()
        });
    }
    let mut deliveries = Deliveries::new();
    for delivered in &stored.state.delivered {
        let notice = delivered
            .notice
            .as_ref()
            .ok_or("delivered text has no sender")?;
        let text = delivered
            .text
            .strip_prefix("\n\n")
            .unwrap_or(&delivered.text);
        let mut out = cortexkit_role_compaction::part::Delivered::new(&notice.sender, text);
        // A ride's part carries its envelope, attached from the ride's record; the template comes
        // from the send's order either way.
        broca_core::compaction_v2::entries::attach_ride_envelope(
            &mut out,
            ride_metadata(delivered).as_ref(),
        );
        out.template = notice.template.clone();
        deliveries
            .entry((mid.to_owned(), delivered.part.to_string()))
            .or_default()
            .push(out);
    }
    let mut entry = project(messages, &all, &deliveries, true)
        .into_iter()
        .next()
        .ok_or("empty projection")?;
    if facts.notice.as_deref().is_some_and(is_answer_check) {
        answer_check::mark_compaction_part(&mut entry);
    }
    Ok(entry)
}

/// The envelope in the `SendDelivered` record for a ride, or `None` for text delivered before
/// envelopes existed.
pub fn ride_metadata(delivered: &Delivered) -> Option<broca_records::record::RideMetadata> {
    let ride = delivered.ride.as_ref()?;
    Some(broca_records::record::RideMetadata {
        call_key: ride.call_key.clone(),
        send_id: delivered.send_id.clone().unwrap_or_default(),
        sender: ride.sender.clone(),
        forms: ride.forms.clone(),
        form: match ride.form {
            RideForm::Append => broca_records::record::RideForm::Append,
        },
        // The envelope keeps the agent the sending module spoke for.
        speaks_for: ride
            .speaks_for
            .as_ref()
            .and_then(|stored| serde_json::from_value(stored.clone()).ok()),
    })
}

/// The envelopes of the window's delivered texts, keyed as `project` keys the deliveries of each
/// message's parts, for a request on the compaction contract to render each ride by the
/// runner's ride rules.
pub fn ride_envelopes(
    conversation: &Conversation,
) -> broca_core::compaction_v2::entries::RideEnvelopes {
    let mut rides = broca_core::compaction_v2::entries::RideEnvelopes::default();
    for entry in &conversation.entries {
        if let Some(facts) = &entry.facts {
            push_rides(&mut rides, &facts.mid, &entry.delivered);
        }
    }
    rides
}

/// Adds the envelopes of message `mid`'s delivered texts to `rides`, in the order `project`
/// lists the deliveries of each of its parts.
pub fn push_rides(
    rides: &mut broca_core::compaction_v2::entries::RideEnvelopes,
    mid: &str,
    delivered: &[Delivered],
) {
    for delivered in delivered {
        rides.push(mid, &delivered.part.to_string(), ride_metadata(delivered));
    }
}

/// Takes out of `rides` what [`push_rides`] added for message `mid`'s delivered texts.
pub fn forget_rides(
    rides: &mut broca_core::compaction_v2::entries::RideEnvelopes,
    mid: &str,
    delivered: &[Delivered],
) {
    for delivered in delivered {
        rides.forget(mid, &delivered.part.to_string());
    }
}

/// Renders each ride of the window after the result that carries it through the runner's own ride
/// rules (`broca_core::delivery_order::append_ride`), never joined here. `prompt` holds the
/// window's messages in order. Text delivered without an envelope is joined into its result when
/// recorded and is left alone.
///
/// With `after_results` (a probe placement, see `crate::run::rides_after_results`), each ride's
/// text is held beside its tool message instead, for the renderer to show as its own text block
/// after the turn's results, and the results keep only the tools' own output.
pub fn render_rides(prompt: &mut [Message], conversation: &Conversation, after_results: bool) {
    for (index, entry) in conversation.entries.iter().enumerate() {
        let mut held = Vec::new();
        for delivered in &entry.delivered {
            let Some(ride) = ride_metadata(delivered) else {
                continue;
            };
            let Some(call_id) = conversation
                .messages
                .get(index)
                .and_then(|message| crate::window_shape::call_at(message, delivered.part as usize))
            else {
                continue;
            };
            let Some(results) = prompt
                .get_mut(index + 1)
                .filter(|message| message.role == Role::Tool)
            else {
                continue;
            };
            // A ride selects the last result for its call.
            let carrier = results
                .content
                .iter_mut()
                .enumerate()
                .rev()
                .find_map(|(at, block)| match block {
                    ContentBlock::ToolResult(result) if &result.tool_call_id == call_id => {
                        Some((at, result))
                    }
                    _ => None,
                });
            match carrier {
                Some((at, _)) if after_results => held.push((
                    at,
                    delivered
                        .text
                        .strip_prefix("\n\n")
                        .unwrap_or(&delivered.text)
                        .to_owned(),
                )),
                Some((_, result)) => {
                    broca_core::delivery_order::append_ride(result, &ride, &delivered.text)
                }
                None => {}
            }
        }
        if !held.is_empty() {
            // In the order of the results that carry them, each result's rides in delivery
            // order, as the compacted render orders them.
            held.sort_by_key(|(at, _)| *at);
            prompt[index + 1]
                .tags
                .set_rides_after_results(held.into_iter().map(|(_, text)| text).collect());
        }
    }
}

#[cfg(test)]
mod lifetime_tag_high_tests {
    use broca_protocol::content::{ContentBlock, Message, Role};
    use broca_session_store::codec::Id128;
    use broca_session_store::fold::conversation::{Conversation, EntryState};
    use broca_session_store::fold::operations::{Enrollment, Operations};
    use broca_session_store::record::{EnrollmentOverlayRef, EntryFacts};

    use super::lifetime_tag_high;

    /// A session holding two messages, the newest numbered from `tag_base`.
    fn two_messages(tag_base: u64) -> Conversation {
        let mut conversation = Conversation::new(false);
        for (ordinal, text) in [(1, "first"), (2, "second")] {
            conversation.messages.push(
                broca_session_store::fold::conversation::WindowMessage::new(std::sync::Arc::new(
                    Message::new(Role::User, vec![ContentBlock::Text { text: text.into() }]),
                )),
            );
            conversation.entries.push(EntryState {
                facts: Some(std::sync::Arc::new(EntryFacts {
                    send_id: None,
                    named_speaker: None,
                    kept_notice: None,
                    ordinal,
                    written_at_ms: None,
                    tag_base: if ordinal == 2 { tag_base } else { 0 },
                    notice: None,
                    usage: None,
                    generated_under: None,
                    native: false,
                    render_tags: false,
                    clean_reply: false,
                    mid: format!("g0.{ordinal}"),
                    run_id: None,
                    created_at_ms: None,
                    delivery_mode: None,
                    delivery_tool_call_id: None,
                    client_message_id: None,
                    sender: None,
                    marks: None,
                    no_display_facts: None,
                    reasoning_summaries: Vec::new(),
                    rich_ui: None,
                    reply_method: None,
                    imported_display: None,
                    changed_by: Vec::new(),
                    reply_cleaning: None,
                    turn_end_word: None,
                    runner_tag_base: None,
                    legacy_view_seq: None,
                    notices: Vec::new(),
                })),
                ..EntryState::default()
            });
        }
        conversation.placed = 2;
        conversation
    }

    /// The highest number the session ever gave: its newest message's last one, unless a revert
    /// dropped higher ones (the fold's high-water), and while the newest message was placed
    /// before the session enrolled, the enrollment's last number, which its own facts (recorded
    /// off the contract) don't hold.
    #[test]
    fn the_next_number_follows_the_highest_one_the_session_ever_gave() {
        let conversation = two_messages(5);
        let newest = 5 + crate::window_shape::numbered_parts(conversation.messages.last().unwrap());
        assert_eq!(newest, 6);
        let mut operations = Operations::default();
        assert_eq!(lifetime_tag_high(&conversation, &operations), Ok(6));
        // A revert dropped messages numbered up to 20: the next numbers follow 20.
        operations.tag_high_water = 20;
        assert_eq!(lifetime_tag_high(&conversation, &operations), Ok(20));
        // Off-contract facts carry no projection numbers; the enrollment's last number stands
        // for the messages placed before it.
        operations.tag_high_water = 9;
        operations.enrolled = Some(Enrollment {
            through_ordinal: 2,
            tag_floor: 3,
            tag_high: 9,
            overlay: EnrollmentOverlayRef {
                log: Id128([1; 16]),
                generation: Id128([2; 16]),
                seq: 3,
            },
            run_id: "r".into(),
        });
        assert_eq!(lifetime_tag_high(&two_messages(0), &operations), Ok(9));
        // A message placed since numbers from its own facts.
        operations.enrolled.as_mut().unwrap().through_ordinal = 1;
        assert_eq!(lifetime_tag_high(&two_messages(12), &operations), Ok(13));
    }
}

#[cfg(test)]
mod open_calls_tests {
    use super::*;
    use broca_session_store::record::{BatchEnd, BatchStart};

    fn start(batch: &str) -> Record {
        Record::BatchStart(BatchStart {
            run_id: "r".into(),
            batch_id: batch.into(),
            step_id: 1,
            planned: vec![ToolCallId(format!("{batch}-call"))],
            mid: None,
            shown_tags: Vec::new(),
        })
    }

    fn intent(batch: &str, key: &str) -> Record {
        Record::ToolIntent(ToolIntent {
            run_id: "r".into(),
            batch_id: batch.into(),
            tool_call_id: ToolCallId(format!("{batch}-call")),
            tool_name: Some("read".into()),
            module_id: None,
            args_digest: broca_session_store::codec::Digest([0; 32]),
            args: None,
            call_key: Some(key.into()),
            approval_digest: None,
            dispatched_at_ms: None,
            schema_pin: None,
            hooks: None,
            key_derived: None,
            tool_route: None,
            wake_at_ms: None,
        })
    }

    fn end(batch: &str) -> Record {
        Record::BatchEnd(BatchEnd {
            run_id: "r".into(),
            batch_id: batch.into(),
        })
    }

    fn keys(calls: &OpenCalls) -> Vec<&str> {
        let mut keys: Vec<&str> = calls.intents.keys().map(String::as_str).collect();
        keys.sort_unstable();
        keys
    }

    /// The writer keeps the intents of the open batch only: a batch's end, or the next batch's
    /// start, forgets the intents of the batches before, so a run of many tool steps holds one
    /// batch's intents at a time.
    #[test]
    fn only_the_open_batch_keeps_its_intents() {
        let mut calls = OpenCalls::default();
        calls.note(&[start("b1"), intent("b1", "s:2")], 1);
        assert_eq!(keys(&calls), ["s:2"]);
        calls.note(&[end("b1")], 3);
        assert_eq!(keys(&calls), Vec::<&str>::new(), "a batch's end");
        // A batch whose end was never noted (a run resumed elsewhere, say) is forgotten when
        // the next starts.
        calls.note(&[start("b2"), intent("b2", "s:5")], 4);
        calls.note(&[start("b3"), intent("b3", "s:7")], 6);
        assert_eq!(keys(&calls), ["s:7"], "the next batch's start");
        // An intent noted after the end in the same batch of records stays.
        calls.note(&[end("b3"), start("b4"), intent("b4", "s:10")], 8);
        assert_eq!(keys(&calls), ["s:10"]);
    }
}
#[cfg(test)]
mod send_id_tests {
    use super::*;
    use broca_session_store::fold::operations::Pending;
    use broca_session_store::record::{Input, Placement};

    #[test]
    fn ordered_inputs_keep_their_own_send_id_in_every_placement() {
        for placement in [Placement::Delivered, Placement::DeliveredTurnSystem] {
            for id in ["caller-send", "sub-native"] {
                let mut operations = Operations::default();
                operations.queue.push(Pending {
                    submission_id: "sub-native".into(),
                    interrupt: false,
                    ordered: true,
                    sender: Some("sample-sender".into()),
                    request_identity_digest: None,
                    message_marks: None,
                    named_speaker: None,
                    kept_notice: None,
                    send_id: Some(id.into()),
                    waits_for_run: None,
                    promoted_into: None,
                    first_refused_ms: None,
                    waits_for_vault: None,
                    first_spend_check_ms: None,
                    waits_for_spend_check: None,
                    spend_retry: None,
                    selected_turn: None,
                    refuse_spend_limit: None,
                    wait_for_account: None,
                    account_wait: None,
                    account_question: None,
                    changed_by: None,
                    expires_at_ms: None,
                });
                let mut message = Message::new(
                    if placement == Placement::DeliveredTurnSystem {
                        Role::System
                    } else {
                        Role::User
                    },
                    vec![ContentBlock::Text {
                        text: "synthetic delivery".into(),
                    }],
                );
                message.turn_system = placement == Placement::DeliveredTurnSystem;
                let batch = vec![Record::Input(Input {
                    run_id: "native-run".into(),
                    placement,
                    message: std::sync::Arc::new(message),
                    written_at_ms: Some(10),
                    submission_id: Some("sub-native".into()),
                    notice: None,
                    tags_v1: None,
                    receipt_seq: Some(3),
                    media: Vec::new(),
                    pruned: Vec::new(),
                })];
                let conversation = Conversation::new(false);
                let calls = OpenCalls::default();
                let out = with_facts(
                    batch,
                    &Placing {
                        conversation: &conversation,
                        operations: &operations,
                        calls: &calls,
                        first_seq: 10,
                        prefix: "gnative",
                        session: "synthetic",
                        tags: Tags::default(),
                        view: None,
                        rich_ui: None,
                        reply: &PlanReply::default(),
                        runner: None,
                    },
                )
                .unwrap();
                let facts = out
                    .iter()
                    .find_map(|record| match record {
                        Record::EntryFacts(facts) => Some(facts),
                        _ => None,
                    })
                    .unwrap();
                assert_eq!(facts.send_id.as_deref(), Some(id));
                assert_eq!(facts.sender.as_deref(), Some("sample-sender"));
                assert_eq!(facts.mid, "gnative.11");
            }
        }
    }
}

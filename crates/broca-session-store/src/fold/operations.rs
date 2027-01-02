//! The operational fold: the state of a session's latest run, rebuilt from ledger records alone.
//!
//! It answers what a resume needs to decide what to do next: whether the run ended, paused or
//! is still open; which of its tool calls may have run without a recorded result; how far its
//! step and tool-call budgets have gone; and which steered messages still wait for a step
//! boundary.
//!
//! The ledger records every decision the run loop made, so the fold never re-derives one. A
//! budget firing names the nudge that fired, and a step records whether it met a stop
//! condition. The fold only follows the records.
//!
//! This covers the run, step, tool and budget records. Approvals, recovery after damage,
//! refused steps and the input-token budget aren't folded yet: a log holding one of their
//! records is refused by name, never folded as if the record weren't there.

use broca_protocol::caller::{PauseReason, RunFinishReason};
use broca_protocol::content::FinishReason;
use broca_protocol::ids::ToolCallId;
use broca_protocol::usage::Usage;
use std::sync::Arc;

use crate::fold::Bound;
use crate::record::{
    AccountQuestion, BillingBinding, BudgetFiring, CallOutcome, CancelPoint, HarnessHeldResult,
    OpeningAgentId, OutcomeDisplayFact, QueuedSpendRetry, Record, Stream, ToolOutcome,
};
use broca_protocol::session_change::{
    model_key, Applying, Pending as PendingTransition, ToolRemoval, Transitions,
};

mod account_wait;
mod answer_check;
mod harness_freeze;
mod held_result;
mod model_change;
mod model_wait;
mod prepaid_refusal;
pub use prepaid_refusal::PrepaidEvidence;
mod queued_admission;
mod queued_spend_retry;
mod refuse_spend_limit;
pub(crate) use queued_admission::scope_continues;
mod selected_turn;
mod service_waits;
mod session_hold;
mod step_spend;
pub use account_wait::AccountWaitState;
pub use harness_freeze::{HarnessExport, HarnessFreeze};
use model_change::{ModelTransition, Placement as ModelPlacement};
pub use model_change::{ModelTrialFrom, RecordedSettings, SettingsAt};
pub use model_wait::ModelWait;
pub use service_waits::ServiceWaits;
pub use session_hold::SessionHoldState;

/// Why the ledger can't be folded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FoldError {
    /// A transcript record was handed to the operational fold.
    TranscriptRecord(&'static str),
    /// A record this fold doesn't fold yet, named by its old type.
    NotFolded(String),
    /// A tool batch started over another batch that still holds evidence of a call.
    OverlappingBatch,
    /// A record arrived after a change's intent closed the log, other than that change's abort;
    /// or an abort with no open change.
    LogClosed(&'static str),
    /// A second `CompactionEnrolled`, or one that follows no run start: a session enrolls once,
    /// in its enrolling run's start batch.
    Enrollment(&'static str),
    /// An adoption's opening facts contradict the ledger.
    SessionOpening(&'static str),
    /// A named writer opening didn't come from the first record of an unopened session.
    OpeningAgentId(&'static str),
    /// A freeze was recorded while a freeze was already active.
    HarnessAlreadyFrozen,
    /// A thaw was recorded with no active freeze.
    HarnessNotFrozen,
    /// A thaw named a different move from the active freeze.
    HarnessThawMoveMismatch,
    /// A thaw used the same request key as the active freeze.
    HarnessThawReusedFreezeKey,
    /// A second package was exported under a request key or a package id that is taken.
    HarnessExportRepeated,
    /// An in-memory record did not carry bounded move keys.
    InvalidHarnessMove(crate::codec::DecodeError),
    /// A saved late result could not be attached to its held call or kept until its terminal.
    HarnessHeldResult(&'static str),
    /// A restore boundary arrived while the latest run was unfinished or sends were queued.
    RestoreBoundary(&'static str),
    /// A saved question or its predecessor does not fit the pending send.
    QueuedAdmission(&'static str),
    /// The saved question or predecessor cannot belong to this submission.
    InvalidQueuedAdmission,
    /// Binding the retry would lose or contradict evidence about the pending send.
    QueuedSpendRetry(&'static str),
    /// An in-memory record has a spending refusal mode that cannot be encoded on disk.
    InvalidRefuseSpendLimit(crate::codec::DecodeError),
    /// The record changes the spending refusal mode of an existing pending submission.
    RefuseSpendLimitMismatch(&'static str),
    /// A record would change or obscure a selected turn's place in the queue.
    SelectedTurnQueue(&'static str),
    /// An in-memory selected turn did not carry valid selection evidence.
    InvalidSelectedTurn(crate::codec::DecodeError),
    /// A marked attempt contradicts the current run or its frozen selection.
    PrepaidRefusal(&'static str),
    /// A run transition contradicts its spending refusal mode or pending prepaid evidence.
    PrepaidRefusalTransition(&'static str),
    /// A billing binding is invalid or does not fit the session's recorded identity.
    BillingBinding(&'static str),
    /// An answer-check start did not follow an eligible end of its run.
    InvalidAnswerCheckStart(&'static str),
    /// A step spending question or a transition that would invalidate it contradicts the run.
    StepSpendQuestion(&'static str),
}

/// The ledger events that change a run's state but aren't folded yet.
const NOT_FOLDED: &[&str] = &[
    "approval_recorded",
    "awaiting_approval",
    "input_token_budget_exhausted",
    "recovery_call_closed",
    "recovery_cut",
    "tool_call_deferred",
];

crate::message! {
    /// One planned call of an open tool batch, with what the ledger recorded about it.
    #[derive(Debug, Clone, PartialEq)]
    pub struct Call {
        1 req id: ToolCallId,
        /// A dispatch intent was recorded: the call may have left.
        2 req intent: bool,
        /// A provider took the call to answer later; `Some(true)` when later calls wait for it.
        3 opt held: bool,
        4 opt terminal: CallOutcome,
        /// The key its intent recorded, which a resume sends it again with. A call answered
        /// without an intent takes the key its outcome recorded instead; it is bounded with the
        /// batch's calls.
        5 opt key: String,
        /// The provider's held reply, which a resume rejoins the call's wait with.
        6 opt held_reply: crate::record::ToolHeld,
        /// The input its intent recorded when it differs from the model's message (an approval
        /// policy narrowed it); a resume that sends the call again sends this.
        7 opt args: broca_protocol::json::Json,
        /// The intent selected a different provider through the plan's routing argument.
        8 req routed: bool,
        /// For a runner-owned `clock.sleep` call: when its intent says it wakes, in milliseconds
        /// since the Unix epoch. A resume sleeps only the time left instead of settling it as an
        /// unknown outcome, so a reader that doesn't know it must refuse the state.
        9 opt [must] wake_at_ms: u64,
        /// When the sleep started: its intent's dispatch time.
        10 opt [must] slept_from_ms: u64,
        11 opt display_fact: OutcomeDisplayFact,
        /// The terminal's own key, even if a repeated ID inherited the intent's key in `key`.
        12 opt outcome_call_key: String,
        /// Identifies the exact tool schema at dispatch, so replay can show the same version
        /// as the live event. Kept in the dispatch intent's recorded form.
        13 opt schema_pin: broca_protocol::json::Json,
        /// Whether this copy owns an outcome without a display fact. Absent while the
        /// scheduler's terminal marker alone identifies the copy that received the answer.
        14 opt legacy_answered: bool,
        /// One saved late result, shared with the ledger record until the call's terminal.
        15 opt [must] saved_held_result: Arc<HarnessHeldResult>,
    }
}

/// What a resume may do with one call of an open batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CallState {
    /// Its outcome is recorded.
    Terminated,
    /// It may have run: an intent and no outcome.
    Dispatched,
    /// A runner-owned sleep that started and has no outcome: a pure wait with no side effect,
    /// so a resume finishes it rather than settling it as unknown.
    Sleeping,
    /// A provider holds it and will answer later.
    ProviderHeld,
    /// It waits behind a sequential held call and was never sent.
    HeldSuccessor,
    /// No intent and no outcome: it never left.
    NotSent,
}

state! {
    /// A tool batch whose calls don't all have outcomes yet.
    #[derive(Debug, Clone, PartialEq)]
    pub struct OpenBatch {
        1 req pub batch_id: String => { owner: "tool router", reset: "batch_start", bound: Bound::Fixed },
        2 req pub step_id: u64 => { owner: "tool router", reset: "batch_start", bound: Bound::Fixed },
        3 rep pub calls: Call => {
            owner: "tool router",
            reset: "batch_start",
            bound: Bound::OpenWork("one step's tool calls"),
        },
        /// The id the batch's `BatchStart` decided for the tool-results message its replies
        /// make (`BatchStart::mid`).
        4 opt pub results_mid: String => { owner: "run loop", reset: "batch_start", bound: Bound::Fixed },
    }
}

impl OpenBatch {
    fn holds_call_evidence(&self) -> bool {
        self.calls
            .iter()
            .any(|call| call.intent || call.terminal.is_some())
    }

    /// The first planned copy of `id` that has no outcome yet. A call id can repeat within a
    /// batch; outcomes are recorded in plan order, and only the first copy is ever dispatched.
    fn first_open(&mut self, id: &ToolCallId) -> Option<&mut Call> {
        self.calls
            .iter_mut()
            .find(|call| &call.id == id && call.terminal.is_none())
    }

    fn first_copy(&self, position: usize) -> bool {
        !self.calls[..position]
            .iter()
            .any(|call| call.id == self.calls[position].id)
    }

    /// Correlates display facts without changing which copy the scheduler considers closed.
    fn record_display_outcome(&mut self, same_run: bool, outcome: &ToolOutcome) {
        let id = &outcome.tool_call_id;
        let fact = outcome.display_fact.as_ref();
        if fact.is_some() {
            // The scheduler can now close a different copy. Remember which copies already
            // had an answer, even if this fact cannot be placed in this batch.
            for call in self.calls.iter_mut().filter(|call| &call.id == id) {
                call.legacy_answered.get_or_insert(call.terminal.is_some());
            }
        } else if !self
            .calls
            .iter()
            .any(|call| &call.id == id && call.legacy_answered.is_some())
        {
            return;
        }

        let keyless = outcome.unsent_intent_key.is_none() && outcome.call_key.is_none();
        if !(same_run
            && (outcome.batch_id == self.batch_id || keyless && outcome.batch_id.is_empty()))
        {
            return;
        }
        // An unrouted intent marks every copy as dispatched for scheduling purposes,
        // but only the first copy owns the dispatch.
        let dispatched = self
            .calls
            .iter()
            .position(|call| &call.id == id)
            .filter(|&at| self.calls[at].intent);
        let position = if let Some(key) = &outcome.unsent_intent_key {
            dispatched.filter(|&at| self.calls[at].key.as_ref() == Some(key))
        } else if let Some(key) = &outcome.call_key {
            if self
                .calls
                .iter()
                .any(|call| &call.id == id && call.outcome_call_key.as_ref() == Some(key))
            {
                return;
            }
            self.calls.iter().enumerate().position(|(at, call)| {
                &call.id == id && Some(at) != dispatched && !call.display_answered()
            })
        } else {
            dispatched
        };

        if let Some(call) = position.map(|at| &mut self.calls[at]) {
            if call.display_answered() {
                return;
            }
            if let Some(fact) = fact {
                call.display_fact = Some(fact.clone());
                if outcome.unsent_intent_key.is_none() {
                    call.outcome_call_key.clone_from(&outcome.call_key);
                }
            } else {
                call.legacy_answered = Some(true);
            }
        }
    }

    /// The id of the planned call at `position`.
    pub fn id(&self, position: usize) -> &ToolCallId {
        &self.calls[position].id
    }

    /// The key the intent of the planned call at `position` recorded, or for a call answered
    /// without an intent the key its outcome recorded, if it has one.
    pub fn key(&self, position: usize) -> Option<&str> {
        self.calls[position].key.as_deref()
    }

    /// The input the intent of the planned call at `position` recorded, when it differs from the
    /// model's message.
    pub fn args(&self, position: usize) -> Option<&broca_protocol::json::Json> {
        self.calls[position].args.as_ref()
    }

    /// The provider's held reply for the planned call at `position`, if a provider holds it.
    pub fn held_reply(&self, position: usize) -> Option<&crate::record::ToolHeld> {
        self.calls[position].held_reply.as_ref()
    }

    /// The late result saved for the planned call at `position`, if any. This is not a terminal:
    /// the call remains held, even after thaw, until its ordinary outcome is recorded.
    pub fn saved_held_result(&self, position: usize) -> Option<&HarnessHeldResult> {
        self.calls[position].saved_held_result.as_deref()
    }

    /// The state of the planned call `id`, if the batch plans it.
    pub fn state_of(&self, id: &ToolCallId) -> Option<CallState> {
        let position = self.calls.iter().position(|call| &call.id == id)?;
        Some(self.state(position))
    }

    pub fn state(&self, position: usize) -> CallState {
        let call = &self.calls[position];
        if call.terminal.is_some() {
            return CallState::Terminated;
        }
        if !(call.intent && self.first_copy(position)) {
            return CallState::NotSent;
        }
        if call.held.is_some() {
            return CallState::ProviderHeld;
        }
        let behind_held = self.calls[..position]
            .iter()
            .enumerate()
            .any(|(at, earlier)| {
                earlier.held == Some(true)
                    && (!call.routed || self.first_copy(at))
                    && matches!(
                        earlier.terminal,
                        None | Some(CallOutcome::Interrupted | CallOutcome::MaxSteps)
                    )
            });
        if behind_held {
            CallState::HeldSuccessor
        } else if call.wake_at_ms.is_some() {
            CallState::Sleeping
        } else {
            CallState::Dispatched
        }
    }

    /// When the sleeping call at `position` started and wakes, if it is a runner-owned sleep.
    pub fn sleep(&self, position: usize) -> Option<(u64, u64)> {
        let call = &self.calls[position];
        Some((call.slept_from_ms?, call.wake_at_ms?))
    }

    /// Whether nothing outside the runner still owes this batch a result, so that a resume can
    /// finish it without sending any of its calls a second time: every call has its outcome, or
    /// the runner's own sleeps are what is left. The runner starts a sleep only once every call it
    /// sent has a result, so beside a started sleep a call without an outcome is another clock
    /// call, or a refusal that is still to be written; neither ever left the runner.
    pub fn runner_can_finish(&self) -> bool {
        let sleep_started = self.calls.iter().any(|call| call.wake_at_ms.is_some());
        (0..self.calls.len()).all(|position| match self.state(position) {
            CallState::Terminated => true,
            CallState::Sleeping | CallState::NotSent => sleep_started,
            CallState::ProviderHeld | CallState::HeldSuccessor | CallState::Dispatched => false,
        })
    }

    /// Calls that may have run without a recorded result.
    fn indeterminate(&self) -> impl Iterator<Item = &ToolCallId> {
        (0..self.calls.len())
            .filter(|position| self.state(*position) == CallState::Dispatched)
            .map(|position| &self.calls[position].id)
    }

    /// When every call ended with a stop limit's synthetic outcome, the run hit that limit
    /// before dispatching: the reason it ended with.
    fn hard_stop(&self) -> Option<RunFinishReason> {
        let mut max_steps = false;
        for call in &self.calls {
            match call.terminal {
                Some(CallOutcome::MaxSteps) => max_steps = true,
                Some(CallOutcome::Interrupted) => {}
                _ => return None,
            }
        }
        (!self.calls.is_empty()).then_some(if max_steps {
            RunFinishReason::MaxSteps
        } else {
            RunFinishReason::Completed
        })
    }
}

impl Call {
    pub fn display_answered(&self) -> bool {
        self.display_fact.is_some()
            || self.outcome_call_key.is_some()
            || self.legacy_answered.unwrap_or(self.terminal.is_some())
    }
}

crate::message! {
    /// Messages accepted into the running run that wait for its next step boundary: a steer's,
    /// or a queued send's delivered as user or turn-scoped system messages. The record that
    /// accepted them keeps them; the boundary places copies in the transcript.
    #[derive(Debug, Clone, PartialEq)]
    pub struct PendingInput {
        /// The seq of the record that accepted the messages; absent when folded without seqs.
        1 opt seq: u64,
        2 req placement: crate::record::Placement,
        3 rep messages: broca_protocol::content::Message,
        4 opt written_at_ms: u64,
        /// The v1 part numbers, one entry per message.
        5 opt tags_v1: serde_json::Value,
        /// The queued send a delivery came from.
        6 opt submission_id: String,
        /// The attested module id of the send's sender, when a module sent it: a steer's
        /// `sent_by`, or a delivered send's (see [`Pending::sender`]).
        7 opt sender: String,
        /// The send's request identity digest, as its record kept it, which names the
        /// `client_message_id` the caller gave it.
        8 opt request_identity_digest: String,
        /// Where the bytes of the messages' media are stored, as the accepting record named
        /// them, so each placed copy points at the same objects.
        9 rep [must] media: crate::record::SendMedia,
        /// The send's display marks, as its record kept them (llm-runner's `MessageMarks`
        /// JSON), which the placed messages' facts carry.
        10 opt [must] message_marks: serde_json::Value,
        /// True, and present, exactly when `message_marks` names its speaker (llm-runner's
        /// `SpeaksFor.name`, a display name). It carries nothing a reader uses: the name is in
        /// `message_marks`. Its must-understand bit makes a reader that predates speaker names refuse the
        /// record rather than serve the speaker without its name. Absent otherwise, so a record
        /// without a name keeps the bytes it had before names existed.
        11 opt [must] named_speaker: bool,
        /// The caller-visible id of the send whose messages wait here. Unknown on older checkpoints.
        12 opt send_id: String,
        /// True, and present, exactly when `message_marks` keeps the notice, as
        /// `EntryFacts::kept_notice` says.
        13 opt [must] kept_notice: bool,
        /// Which modules changed the messages before they were stored, as the accepting record's
        /// hooks say it (`Hooks::changed_by`): one list for each user message, which the message's
        /// facts carry once it is placed.
        14 opt changed_by: serde_json::Value,
    }
}

impl PendingInput {
    /// Where the media of the `index`th message are stored, as its transcript copy names them.
    pub fn media_at(&self, index: usize) -> Vec<crate::record::InputMedia> {
        self.media
            .iter()
            .filter(|medium| medium.message as usize == index)
            .map(|medium| crate::record::InputMedia {
                block: medium.block,
                part: medium.part,
                log: medium.log,
                generation: medium.generation,
                seq: medium.seq,
            })
            .collect()
    }

    /// The v1 part numbers of the `index`th message, when the record lists one entry per
    /// message.
    pub fn tags_at(&self, index: usize) -> Option<serde_json::Value> {
        match &self.tags_v1 {
            Some(serde_json::Value::Array(list)) if list.len() == self.messages.len() => {
                list.get(index).cloned()
            }
            _ => None,
        }
    }
}

crate::message! {
    /// A step that made no tool call, which ends the run unless a steer extends it. A steer is a
    /// message a caller sent into the running run; it reaches the conversation at the next step
    /// boundary.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub struct NaturalEnd {
        /// `Completed` when one of the run's stop conditions was met.
        1 opt stop: RunFinishReason,
        /// Whether a steered message that arrived during the step makes the run take one more
        /// step.
        2 req extendable: bool,
    }
}

state! {
    /// The tool-call budget of the run, as far as it has gone.
    #[derive(Debug, Clone, Default, PartialEq, Eq)]
    pub struct Budget {
        /// The nudges that fired, by their index in the run's frozen budget.
        1 rep pub nudges_fired: u64 => {
            owner: "run loop",
            reset: "run_start",
            bound: Bound::Config("the frozen budget's nudge list"),
        },
        2 req pub finalize_fired: bool => { owner: "run loop", reset: "run_start", bound: Bound::Fixed },
        /// The finalize firing asked for one last step, and it hasn't happened yet.
        3 req pub finalize_pending: bool => { owner: "run loop", reset: "run_start", bound: Bound::Fixed },
    }
}

crate::message! {
    /// Checkpoint evidence naming the refused attempt and its original admission and decision ids.
    #[derive(Clone, PartialEq)]
    pub(crate) struct PendingPrepaidRefusal {
        1 present step_id: u64,
        2 present attempt_seq: u64,
        3 req refusal: crate::record::PrepaidRefusal,
        4 present refused_admission_id: String,
        5 present refused_decision_id: String,
    }
}

state! {
    /// The latest run.
    #[derive(Clone, PartialEq)]
    pub struct Run {
        1 req pub run_id: String => { owner: "admission", reset: "run_start", bound: Bound::Fixed },
        2 opt pub finished: RunFinishReason => {
            owner: "run loop",
            reset: "run_start",
            bound: Bound::Fixed,
        },
        3 opt pub paused: PauseReason => {
            owner: "run loop",
            reset: "run_start",
            bound: Bound::Fixed,
        },
        /// Seeded from an import or fork: it never calls a provider.
        4 req pub seeded: bool => { owner: "admission", reset: "run_start", bound: Bound::Fixed },
        5 req pub completed_steps: u64 => { owner: "run loop", reset: "run_start", bound: Bound::Fixed },
        6 req pub tool_call_count: u64 => { owner: "run loop", reset: "run_start", bound: Bound::Fixed },
        7 req pub usage: Usage => { owner: "run loop", reset: "run_start", bound: Bound::Fixed },
        8 req pub retries_used: u32 => { owner: "run loop", reset: "run_start", bound: Bound::Fixed },
        9 opt pub last_finish_reason: FinishReason => {
            owner: "run loop",
            reset: "run_start",
            bound: Bound::Fixed,
        },
        10 opt pub natural_end: NaturalEnd => {
            owner: "run loop",
            reset: "step_start",
            bound: Bound::Fixed,
        },
        11 opt pub open_batch: OpenBatch => {
            owner: "tool router",
            reset: "batch_end",
            bound: Bound::OpenWork("one step's tool calls"),
        },
        /// Unknown outcomes from a run close-out or from older runs that stopped on unknowns.
        12 rep pub unknown: ToolCallId => {
            owner: "tool router",
            reset: "run_start",
            bound: Bound::PerRun("one step's tool calls"),
        },
        /// Set when a closed batch was all stop-limit outcomes.
        13 opt pub hard_stopped: RunFinishReason => {
            owner: "run loop",
            reset: "run_start",
            bound: Bound::Fixed,
        },
        /// Steered or delivered messages waiting for a step boundary, in the order accepted.
        14 rep pub pending_steers: PendingInput => {
            owner: "queue",
            reset: "step_start",
            bound: Bound::OpenWork("messages accepted since the last step boundary"),
        },
        15 opt pub cancel: CancelPoint => {
            owner: "admission",
            reset: "run_start",
            bound: Bound::Fixed,
        },
        16 req pub budget: Budget => { owner: "run loop", reset: "run_start", bound: Bound::Declared },
        /// The whole usage of the latest completed step.
        17 opt pub last_step_usage: Usage => {
            owner: "run loop",
            reset: "run_start",
            bound: Bound::Fixed,
        },
        /// A step started, so a provider was attempted even if no step finished.
        18 req pub provider_call_started: bool => {
            owner: "run loop",
            reset: "run_start",
            bound: Bound::Fixed,
        },
        /// Owned by the run loop: why and until when a pause for an account limit waits. Cleared
        /// when the run continues or ends.
        19 opt pub account_limit_pause: serde_json::Value => {
            owner: "run loop",
            reset: "step_start",
            bound: Bound::Fixed,
        },
        /// Owned by admission: the run's keep-warm and restart policies, as frozen.
        20 opt pub keep_warm: serde_json::Value => {
            owner: "admission",
            reset: "run_start",
            bound: Bound::Fixed,
        },
        21 opt pub on_restart: serde_json::Value => {
            owner: "admission",
            reset: "run_start",
            bound: Bound::Fixed,
        },
        /// The run's settings in force, which a resume continues under. The original start
        /// remains in the ledger for readers checking what first admitted the run.
        22 opt pub start: crate::record::RunStart => {
            owner: "admission",
            reset: "run_start",
            bound: Bound::Config("the run's frozen start: its choices, render config and setup parts"),
        },
        /// The context-ceiling detail the run ended on, which `run.status` reports.
        23 opt pub context_ceiling: serde_json::Value => {
            owner: "run loop",
            reset: "run_start",
            bound: Bound::Fixed,
        },
        /// The lowered output cap a step of this run recorded, until that step ends: a resume
        /// that sends the step again sends it with this cap.
        24 opt pub output_cap: OutputCap => {
            owner: "run loop",
            reset: "a step's end",
            bound: Bound::Fixed,
        },
        /// The run's strict structured-output schema was downgraded after the provider refused
        /// its grammar: every later request renders it without the strict flag.
        25 req pub structured_downgraded: bool => {
            owner: "run loop",
            reset: "run_start",
            bound: Bound::Fixed,
        },
        /// The warms the run's own keep-warm sent during the tool wait after its newest step,
        /// which that wait's spending cap counts after a restart. Bounded by the cap: a wait
        /// stops warming before it spends what one cache rewrite costs.
        26 rep pub warms: WarmSpend => {
            owner: "run loop",
            reset: "a step's start",
            bound: Bound::OpenWork("the warms of one tool wait"),
        },
        /// The render config the run renders with in place of its start's:
        /// `{renderer_version, render_config}`. Refrozen by a paused run's resume before any
        /// provider call, or with an account move at a quota wall when the config names the
        /// account.
        27 opt pub refrozen_render: serde_json::Value => {
            owner: "provider layer",
            reset: "run_start",
            bound: Bound::Config("one render config"),
        },
        /// The provider account the run uses in place of its start's: refrozen by a paused
        /// run's resume, or by a move to another account at a quota wall.
        28 opt pub refrozen_auth: serde_json::Value => {
            owner: "admission",
            reset: "run_start",
            bound: Bound::Fixed,
        },
        /// The step the run's own model refused, now being re-sent to the refusal-fallback
        /// model: a resume sends it there again, and it is never refused a second time. Only the
        /// step in progress can be one; cleared when a step ends.
        29 opt pub refused_step: u64 => {
            owner: "run loop",
            reset: "a step's end",
            bound: Bound::Fixed,
        },
        /// When the request that produced the current step's response was sent: the newest
        /// attempt that completed the step and wasn't a warm. An assistant message's creation
        /// time is this. A warm for the step clears it, and an attempt with no send time leaves
        /// it unknown, as `broca_core::creation_times` rules.
        30 opt pub step_request: StepRequest => {
            owner: "run loop",
            reset: "step_start",
            bound: Bound::Fixed,
        },
        /// When the newest attempt that completed the current step finished, warm or not. An
        /// assistant message without its own written time takes this, as
        /// `broca_core::message_times` rules.
        31 opt pub step_attempt: StepAttempt => {
            owner: "run loop",
            reset: "step_start",
            bound: Bound::Fixed,
        },
        /// Owned by the provider layer: the typed error the run's end or pause recorded, so a
        /// read names it without reading the log back.
        32 opt pub end_error: serde_json::Value => {
            owner: "run loop",
            reset: "run_start",
            bound: Bound::Fixed,
        },
        /// The usage the run's end recorded.
        33 opt pub end_usage: Usage => {
            owner: "run loop",
            reset: "run_start",
            bound: Bound::Fixed,
        },
        /// The id the current step's `StepStart` decided for the assistant message it writes
        /// (`StepStart::mid`), kept until the next step starts so the message's `EntryFacts` can
        /// be checked against it.
        34 opt pub step_mid: String => {
            owner: "run loop",
            reset: "step_start",
            bound: Bound::Fixed,
        },
        /// Set when the current step's `StepStart` carries the client-mode stamp
        /// (`StepStart::started_at_ms`, written only by an episode with a client fallback plan):
        /// then the run's source warms (`source_keep_warm`) count toward its keep-warm cap and
        /// spend like its other warms. Every other run counts only `keep_warm` warms.
        35 opt pub client_step: bool => {
            owner: "run loop",
            reset: "step_start",
            bound: Bound::Fixed,
        },
        /// The latest full apply's removal decisions, with the original routing facts.
        36 rep pub [must] removals: ToolRemoval => {
            owner: "run loop",
            reset: "run_start or refresh_applied",
            bound: Bound::PerRun("tools removed by plan applies"),
        },
        /// A refusal still pending on the run, with the original admission and decision ids.
        /// Stored in the checkpoint, not exposed in diagnostics.
        37 opt pub(crate) [must] pending_prepaid_refusal: Box<PendingPrepaidRefusal> => {
            owner: "run loop",
            reset: "run_end or a matching auth_refrozen",
            bound: Bound::OpenWork("one prepaid refusal per run"),
        },
        /// The step started with this run's one answer-check reminder, even if retried later.
        41 opt pub [must] answer_check_step: u64 => {
            owner: "run loop",
            reset: "run_start",
            bound: Bound::Fixed,
        },
        42 opt pub(crate) [must] step_spend_question: Box<crate::record::StepSpendQuestion> => {
            owner: "provider step spending check",
            reset: "completed step_end, run_end or run_start",
            bound: Bound::OpenWork("one provider step's latest spending question"),
        },
        43 opt pub cancel_reason: String => {
            owner: "admission",
            reset: "run_start",
            bound: Bound::PerRun("one cancel reason"),
        },
        44 opt pub model_wait: ModelWait => {
            owner: "session refresh",
            reset: "choice withdrawn or taken by the run, or run_end",
            bound: Bound::Fixed,
        },
        45 opt pub(crate) [must] model_transition: Box<ModelTransition> => {
            owner: "model admission",
            reset: "run_end",
            bound: Bound::OpenWork("one attempted model change"),
        },
        46 opt pub(crate) [must] model_placement: ModelPlacement => {
            owner: "model admission",
            reset: "run_start",
            bound: Bound::Fixed,
        },
        47 opt pub(crate) [must] key_search: Box<crate::record::KeySearch> => {
            owner: "provider step spending check",
            reset: "matching auth_refrozen, pause, attempt or run_end, or run_start",
            bound: Bound::OpenWork("one provider step's latest key search"),
        },
    }
    runtime {
        /// The run's last step asked for calls and met a stop condition: none of the calls is
        /// sent, and the run ends there. The results of its calls and the run's end are written
        /// before the log can be sealed, so a checkpoint never has to carry this.
        pub stop_met: bool => {
            owner: "run loop",
            reset: "the next step's start or the run's end",
            bound: Bound::Fixed,
        },
        /// The run gave up its scope in its last tool batch, as the outcome of a call that was not
        /// sent for it says. The run then only ends. A log isn't sealed while a batch is open, so a
        /// checkpoint never has to carry this.
        pub scope_given_up: bool => {
            owner: "tool router",
            reset: "the next step's start or end, or the run's end",
            bound: Bound::Fixed,
        },
    } => validate_run
}

impl std::fmt::Debug for Run {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Run")
            .field("run_id", &self.run_id)
            .field("finished", &self.finished)
            .field("paused", &self.paused)
            .field("seeded", &self.seeded)
            .field("completed_steps", &self.completed_steps)
            .field("tool_call_count", &self.tool_call_count)
            .field("usage", &self.usage)
            .field("retries_used", &self.retries_used)
            .field("last_finish_reason", &self.last_finish_reason)
            .field("natural_end", &self.natural_end)
            .field("open_batch", &self.open_batch)
            .field("unknown", &self.unknown)
            .field("hard_stopped", &self.hard_stopped)
            .field("pending_steers", &self.pending_steers)
            .field("cancel", &self.cancel)
            .field("budget", &self.budget)
            .field("last_step_usage", &self.last_step_usage)
            .field("provider_call_started", &self.provider_call_started)
            .field("account_limit_pause", &self.account_limit_pause)
            .field("keep_warm", &self.keep_warm)
            .field("on_restart", &self.on_restart)
            .field("start", &self.start)
            .field("context_ceiling", &self.context_ceiling)
            .field("output_cap", &self.output_cap)
            .field("structured_downgraded", &self.structured_downgraded)
            .field("warms", &self.warms)
            .field("refrozen_render", &self.refrozen_render)
            .field("refrozen_auth", &self.refrozen_auth)
            .field("refused_step", &self.refused_step)
            .field("step_request", &self.step_request)
            .field("step_attempt", &self.step_attempt)
            .field("end_error", &self.end_error)
            .field("end_usage", &self.end_usage)
            .field("step_mid", &self.step_mid)
            .field("client_step", &self.client_step)
            .field("removals", &self.removals)
            .field("stop_met", &self.stop_met)
            .field("scope_given_up", &self.scope_given_up)
            .finish()
    }
}

fn validate_run(run: &mut Run) -> Result<(), crate::codec::DecodeError> {
    crate::record::validate_removals(&run.removals, "Run.removals")?;
    run.validate_prepaid_refusal_state()?;
    answer_check::validate_checkpoint(run)?;
    run.validate_step_spend_checkpoint()?;
    if run
        .key_search()
        .is_some_and(|search| search.run_id != run.run_id)
    {
        return Err(crate::codec::DecodeError::new(
            "Run.key_search",
            crate::codec::DecodeErrorKind::BadValue("the key search belongs to another run"),
        ));
    }
    run.validate_saved_held_results()
}

crate::message! {
    /// The request that produced a step's response (`Run::step_request`).
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct StepRequest {
        1 req step_id: u64,
        2 opt sent_at_ms: u64,
    }
}

crate::message! {
    /// When the newest attempt that completed a step finished (`Run::step_attempt`).
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct StepAttempt {
        1 req step_id: u64,
        2 req ts_ms: u64,
    }
}

crate::message! {
    /// One warm a tool wait sent, with what its price is read from.
    #[derive(Debug, Clone, PartialEq)]
    pub struct WarmSpend {
        1 req step_id: u64,
        2 req reached_cache: bool,
        3 req usage: broca_protocol::usage::Usage,
        /// Owned by billing: the warm's reservation and envelope, when it carries them.
        4 opt billing: serde_json::Value,
        5 opt ttl_ms: u64,
    }
}

crate::message! {
    /// A step's lowered output cap.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct OutputCap {
        1 req step_id: u64,
        2 req max_output_tokens: u32,
    }
}

crate::message! {
    /// A step's measured input: what the provider reported as its full input, the body length of
    /// the attempt that produced it, and the model that measured it.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct OutputMeasure {
        1 req input_tokens: u64,
        2 req request_bytes: u64,
        3 req model: broca_protocol::request::ModelHandle,
    }
}

/// What a resume of the latest run must do.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Resolution {
    /// The run is over; the session takes a new run.
    Idle(RunFinishReason),
    /// Calls may have run without a recorded result. The run stops for review and never
    /// sends them again.
    Interrupted(Vec<ToolCallId>),
    /// A provider holds calls and answers later; the run waits for those answers.
    ProviderHeld(Vec<ToolCallId>),
    /// The run paused and resumes as the same run.
    Paused(PauseReason),
    /// The run continues from its last durable boundary.
    Resume,
}

impl Run {
    /// The latest window accepted on a route move, if any move lowered it.
    pub fn refrozen_context_limit(&self) -> Option<u64> {
        self.refrozen_render
            .as_ref()?
            .get("context_limit")?
            .as_u64()
    }

    fn new(start: &crate::record::RunStart) -> Self {
        Self {
            run_id: start.run_id.clone(),
            finished: None,
            paused: None,
            seeded: start.seeded == Some(true),
            completed_steps: 0,
            tool_call_count: 0,
            usage: Usage::default(),
            retries_used: 0,
            last_finish_reason: None,
            natural_end: None,
            open_batch: None,
            unknown: Vec::new(),
            hard_stopped: None,
            pending_steers: Vec::new(),
            cancel: None,
            cancel_reason: None,
            model_wait: None,
            model_transition: None,
            model_placement: None,
            budget: Budget::default(),
            last_step_usage: None,
            provider_call_started: false,
            account_limit_pause: None,
            context_ceiling: None,
            output_cap: None,
            structured_downgraded: false,
            refrozen_render: None,
            refrozen_auth: None,
            refused_step: None,
            step_request: None,
            step_attempt: None,
            end_error: None,
            end_usage: None,
            step_mid: None,
            client_step: None,
            removals: Vec::new(),
            pending_prepaid_refusal: None,
            answer_check_step: None,
            step_spend_question: None,
            key_search: None,
            warms: Vec::new(),
            keep_warm: start.keep_warm.clone(),
            on_restart: start.on_restart.clone(),
            start: Some(start.clone()),
            stop_met: false,
            scope_given_up: false,
        }
    }

    /// Every call that may have run without a recorded result.
    pub fn indeterminate(&self) -> Vec<ToolCallId> {
        let mut calls = self.unknown.clone();
        if let Some(batch) = &self.open_batch {
            for id in batch.indeterminate() {
                if !calls.contains(id) {
                    calls.push(id.clone());
                }
            }
        }
        calls
    }

    /// How many steered or delivered messages wait for the next step boundary.
    pub fn pending_messages(&self) -> usize {
        self.pending_steers
            .iter()
            .map(|input| input.messages.len())
            .sum()
    }

    /// Whether the messages in `pending_steers` stay there when the next `StepStart` is applied.
    /// They do while the newest pause is for an account limit, or for a spending check or limit
    /// after a step started. Every other start clears them, so whoever writes it has to place
    /// them in the same batch, or they are lost; and whoever writes a start that keeps them must
    /// not place them, or they are placed twice.
    pub fn next_start_keeps_waiting(&self) -> bool {
        self.account_limit_pause.is_some()
            || (matches!(
                self.paused,
                Some(
                    PauseReason::SpendLimit
                        | PauseReason::SpendCheck
                        | PauseReason::SpendingUnsettled
                )
            ) && self.provider_call_started)
    }

    /// What a resume must do. The order matters: the first rule that applies decides.
    pub fn resolution(&self) -> Resolution {
        let indeterminate = self.indeterminate();
        let open = self.finished.is_none();
        if let Some(batch) = self.open_batch.as_ref().filter(|_| open) {
            // A held call that a cancel or limit cut off leaves the run with nothing to wait
            // for: it stops.
            let cut_off = batch.calls.iter().any(|call| {
                call.held.is_some()
                    && matches!(
                        call.terminal,
                        Some(CallOutcome::Interrupted | CallOutcome::MaxSteps)
                    )
            });
            if cut_off {
                return Resolution::Interrupted(indeterminate);
            }
            let any_held = batch.calls.iter().any(|call| call.held.is_some());
            let waiting: Vec<ToolCallId> = (0..batch.calls.len())
                .filter(|position| batch.state(*position) == CallState::ProviderHeld)
                .map(|position| batch.calls[position].id.clone())
                .collect();
            let all_ended = batch.calls.iter().all(|call| call.terminal.is_some());
            if any_held
                && indeterminate.is_empty()
                && self.cancel.is_none()
                && (all_ended || !waiting.is_empty())
            {
                return Resolution::ProviderHeld(waiting);
            }
        }
        if let Some(reason) = self
            .paused
            .filter(|reason| *reason != PauseReason::ToolHeld)
        {
            if indeterminate.is_empty() {
                return Resolution::Paused(reason);
            }
        }
        if let Some(reason) = self.finished {
            return Resolution::Idle(reason);
        }
        if !indeterminate.is_empty() {
            return Resolution::Interrupted(indeterminate);
        }
        if let Some(reason) = self.hard_stopped {
            return Resolution::Idle(reason);
        }
        if let Some(end) = self.natural_end {
            if !(end.extendable && self.pending_messages() > 0) {
                return Resolution::Idle(end.stop.unwrap_or(RunFinishReason::Completed));
            }
        }
        if self.seeded && self.completed_steps == 0 {
            return Resolution::Interrupted(Vec::new());
        }
        Resolution::Resume
    }
}

crate::message! {
    /// A compaction view, by its version and checksum.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct ViewSlot {
        1 req version: u64,
        2 req checksum: String,
    }
}

crate::message! {
    /// The view a step rendered with.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct AppliedView {
        1 req step_id: u64,
        2 req view: ViewSlot,
    }
}

crate::message! {
    /// One send waiting in the queue.
    #[derive(Clone, PartialEq, Eq)]
    pub struct Pending {
        1 req submission_id: String,
        /// Queued by an interrupting send: it drains ahead of every plain send.
        2 req interrupt: bool,
        /// Queued with a delivery order (its `DeliveryOrdered` record): a running run may
        /// deliver it at a boundary, by the first mode in its order possible there.
        3 req ordered: bool,
        /// The attested module id of the send's sender, when a module sent it: the principal
        /// its receipt names as sender, else as owner.
        4 opt sender: String,
        /// The send's request identity digest, as its receipt kept it.
        5 opt request_identity_digest: String,
        /// The send's display marks, as its record kept them (llm-runner's `MessageMarks`
        /// JSON), which the messages it places carry.
        6 opt [must] message_marks: serde_json::Value,
        /// True, and present, exactly when `message_marks` names its speaker (llm-runner's
        /// `SpeaksFor.name`, a display name). It carries nothing a reader uses: the name is in
        /// `message_marks`. Its must-understand bit makes a reader that predates speaker names refuse the
        /// record rather than serve the speaker without its name. Absent otherwise, so a record
        /// without a name keeps the bytes it had before names existed.
        7 opt [must] named_speaker: bool,
        /// The id the send's caller knows it by, which reads serve on the messages it places: its
        /// send id, else the submission id it was answered with. An unkeyed send that started its
        /// run at once was answered without one, and has none.
        8 opt send_id: String,
        /// True, and present, when the send can't start a run: an ordered send whose list doesn't
        /// name `idle_start`, which waits for a running run's boundary. Opening an idle session
        /// does nothing for it until it expires. Absent for every other send, and on an entry an
        /// earlier build wrote, which is read as a send that may start a run.
        9 opt waits_for_run: bool,
        /// When an ordered send's list stops being deliverable (its `expires_at_ms`).
        10 opt expires_at_ms: u64,
        /// True, and present, exactly when `message_marks` keeps the notice, as
        /// `EntryFacts::kept_notice` says.
        11 opt [must] kept_notice: bool,
        /// The run the send was last moved into while it waited (`SendPromoted`). That run takes it
        /// at its next step as a steer, whatever list it was queued with. Once that run has ended,
        /// the send waits as a plain one does and starts a turn of its own. A reader that skipped
        /// this would hold the send back until the run ends, so it is must-understand.
        12 opt [must] promoted_into: String,
        /// When a restarting credential vault first refused the send's run (`SendWaiting`). The
        /// five minutes that the send waits for the vault count from here. A reader that skipped
        /// it would give the send five more, so it is must-understand.
        13 opt [must] first_refused_ms: u64,
        /// True, and present, while the vault is what the send waits for.
        14 opt [must] waits_for_vault: bool,
        /// Which modules changed the send's messages before they were stored, as
        /// `PendingInput::changed_by` says it.
        15 opt changed_by: serde_json::Value,
        /// Whether the send opted in when it was queued.
        16 opt [must] wait_for_account: bool,
        /// The send's current account wait, separate from a vault wait.
        17 opt [must] account_wait: Box<AccountWaitState>,
        /// The current admission question, independent of why the send is waiting.
        18 opt [must] account_question: Box<AccountQuestion>,
        /// When the Spending Tracker first did not answer this send's spending check.
        19 opt [must] first_spend_check_ms: u64,
        /// True, and present, while the send waits for the Spending Tracker to answer.
        20 opt [must] waits_for_spend_check: bool,
        /// A private retry that must not become an ordinary runnable send on an older reader.
        21 opt [must] spend_retry: Box<QueuedSpendRetry>,
        /// True while the send waits to start its own turn with the model, variant and service
        /// tier stored in its queued record.
        22 opt [must] selected_turn: bool,
        /// The mode from the current QueuedSend, to be carried into its consuming RunStart.
        23 opt [must] refuse_spend_limit: bool,
    } => Pending::validate
}

impl Pending {
    /// Whether an interrupting send queued it: it drains ahead of every plain send.
    pub fn interrupts(&self) -> bool {
        self.interrupt
    }

    /// Whether the send was ever moved into a run while it waited. Its own list doesn't count for
    /// its delivery from then on, also after that run ended.
    pub fn was_promoted(&self) -> bool {
        self.promoted_into.is_some()
    }

    /// Whether the send was moved into the run `run_id`, which takes it at its next step.
    pub fn joins_run(&self, run_id: &str) -> bool {
        self.promoted_into.as_deref() == Some(run_id)
    }

    /// Whether the running run `run_id` looks at the send at its boundaries, rather than leaving it
    /// queued until the run ends.
    pub fn meets_boundaries_of(&self, run_id: &str) -> bool {
        self.joins_run(run_id) || (self.ordered && !self.was_promoted())
    }

    /// While the send waits for a restarting credential vault: when that first refused its run.
    pub fn vault_wait(&self) -> Option<u64> {
        self.first_refused_ms
            .filter(|_| self.waits_for_vault == Some(true))
    }

    /// While a spending check is unanswered: when the send first tried that check.
    pub fn spend_check_wait(&self) -> Option<u64> {
        self.first_spend_check_ms
            .filter(|_| self.waits_for_spend_check == Some(true))
    }

    /// An expired ordered send can no longer be delivered, even before a drain ends it.
    pub fn expired_at(&self, now_ms: u64) -> bool {
        self.ordered && self.expires_at_ms.is_some_and(|expires| expires <= now_ms)
    }
}

state! {
    /// A run that ended before it started, because its queued send ended undelivered.
    #[derive(Debug, Clone, PartialEq)]
    pub struct Undelivered {
        1 req pub run_id: String => {
            owner: "queue", reset: "run_start or run_end", bound: Bound::Fixed,
        },
        /// The run's error, as its record's `failure` holds it.
        2 req pub error: serde_json::Value => {
            owner: "queue", reset: "run_start or run_end", bound: Bound::Fixed,
        },
        3 req pub at_ms: u64 => {
            owner: "queue", reset: "run_start or run_end", bound: Bound::Fixed,
        },
    }
}

impl Undelivered {
    /// The run `retraction` ended, if the record says its send ended undelivered.
    fn of(retraction: &crate::record::Retraction) -> Option<Self> {
        let ended = retraction.ended.as_ref()?;
        let failure = retraction.failure.as_ref()?;
        Some(Self {
            run_id: failure.get("run_id")?.as_str()?.to_owned(),
            error: failure.get("error")?.clone(),
            at_ms: ended.at_ms,
        })
    }
}

state! {
    /// The operational state rebuilt so far.
    #[derive(Debug, Clone, Default)]
    pub struct Operations {
        /// Only the latest run: an earlier run's state is replaced when the next one starts.
        1 opt pub run: Run => {
            owner: "run loop",
            reset: "run_start",
            bound: Bound::Declared,
        },
        /// Owned by the run loop: the refusal-fallback schedule. Session-scoped: each run start
        /// records the schedule it starts with, and steps record its changes.
        2 opt pub refusal_schedule: serde_json::Value => {
            owner: "run loop",
            reset: "run_start",
            bound: Bound::Fixed,
        },
        /// Sends waiting to run or to be delivered, in drain order: interrupts first, then
        /// plain sends, each in the order they were queued.
        3 rep pub queue: Pending => {
            owner: "queue",
            reset: "never",
            bound: Bound::OpenWork("sends waiting to run"),
        },
        /// The newest compaction view the provider handed over, which applies at the next step
        /// boundary, as its version and checksum. Its edits stay in its record.
        4 opt pub view_accepted: ViewSlot => {
            owner: "compaction",
            reset: "never",
            bound: Bound::Fixed,
        },
        /// The view the latest step rendered with, and that step.
        5 opt pub view_applied: AppliedView => {
            owner: "compaction",
            reset: "never",
            bound: Bound::Fixed,
        },
        /// The change whose intent closed the log, until it aborts. A committed change starts a
        /// new log whose checkpoint has none.
        6 opt pub open_change: crate::codec::Id128 => {
            owner: "writer",
            reset: "change_aborted",
            bound: Bound::Fixed,
        },
        /// After a revert: the ordinal from which the compaction provider must read the
        /// transcript again, owed in the next notice as `transcript_changed`. Two reverts before
        /// a notice owe the lower one.
        7 opt pub transcript_changed: u64 => {
            owner: "compaction",
            reset: "a notice carrying it answered",
            bound: Bound::Fixed,
        },
        /// The session's history version, which every revert moves. The head holds it too; the
        /// fold carries it so a rebuild from records reproduces it.
        8 req pub history_version: u64 => {
            owner: "writer",
            reset: "never",
            bound: Bound::Fixed,
        },
        /// A recovery couldn't rule out that the ledger lost records of actions no surviving
        /// record identifies, so an action may have run with no record of it. Only an operator
        /// clears it.
        9 req pub unattributed_risk: bool => {
            owner: "recovery",
            reset: "never",
            bound: Bound::Fixed,
        },
        /// The setup the latest run started with. A run whose setup equals it starts without a
        /// new `SetupStub`.
        10 opt pub setup: SetupInForce => {
            owner: "admission",
            reset: "run_start",
            bound: Bound::Declared,
        },
        /// The send a `DeliveryOrdered` record just named. Its `QueuedSend` follows in the same
        /// batch and takes the mark.
        11 opt pub ordered_next: String => {
            owner: "queue",
            reset: "queued_send",
            bound: Bound::Fixed,
        },
        /// What compaction estimates the next request's size from: the newest step and the
        /// request body lengths around it. Session-scoped, so a new run's first estimate still
        /// counts from the previous run's last step.
        12 opt pub estimate: Estimate => {
            owner: "compaction",
            reset: "never",
            bound: Bound::Fixed,
        },
        /// The run of the newest request the provider accepted: a step's end, or an attempt
        /// that reached the cache. A compaction ride compares that run's model, tier, account
        /// and surface with the current run's. Cleared by a restore boundary.
        13 opt pub last_send_run: String => {
            owner: "compaction",
            reset: "restore_boundary",
            bound: Bound::Fixed,
        },
        /// The newest request that reached the provider's cache, by when it was sent: the cache's
        /// lifetime counts from it. Cleared by a restore boundary.
        14 opt pub last_cache_send: CacheSend => {
            owner: "compaction",
            reset: "restore_boundary",
            bound: Bound::Fixed,
        },
        /// The ledger holds a record of the first compaction protocol: its notices, waits and
        /// applied views are generic events, while the current contract represents them as
        /// typed records. The run loop does not render such a session, so it refuses it.
        15 req pub first_protocol_compaction: bool => {
            owner: "compaction",
            reset: "never",
            bound: Bound::Fixed,
        },
        /// The newest step whose input the provider measured, which the run loop estimates the
        /// next request's input from when it decides whether a step's output cap must be
        /// lowered. A step without a measurement leaves the older one in place. Session-scoped:
        /// an earlier run's step still measures this run's model.
        16 opt pub output_measure: OutputMeasure => {
            owner: "run loop",
            reset: "never",
            bound: Bound::Fixed,
        },
        /// The body length of the newest attempt no step's end has closed yet, which the next
        /// step's end measures against.
        17 opt pub output_attempt_bytes: u64 => {
            owner: "run loop",
            reset: "run_start",
            bound: Bound::Fixed,
        },
        /// The request digest of the newest attempt that reached the cache. A warm of the
        /// source model's cache counts as reaching the cache only when it refreshed that
        /// request. Cleared by a restore boundary.
        18 opt pub last_cache_attempt_digest: crate::codec::Digest => {
            owner: "compaction",
            reset: "restore_boundary",
            bound: Bound::Fixed,
        },
        /// Who drove the session's runs, which decides who may act on it as its owner.
        19 req pub owner: Owner => {
            owner: "admission",
            reset: "never",
            bound: Bound::Declared,
        },
        /// The session's usage over every step, by model. Absent until a step counted.
        20 opt pub session_usage: SessionUsage => {
            owner: "run loop",
            reset: "never",
            bound: Bound::Declared,
        },
        /// The runs whose spend facts are owed to the usage export: a run's end adds it, unless
        /// the run was seeded from an import or fork and so never called a provider, and its
        /// `Billed` record removes it. The store actor bills every run listed here. A restore
        /// boundary also clears it without claiming any of it was billed.
        21 rep pub billing_owed: String => {
            owner: "billing",
            reset: "billed or restore_boundary",
            bound: Bound::OpenWork("runs that ended and aren't billed yet"),
        },
        /// Where an import's id map is stored, from the seeded run start that names it. Reads
        /// resolve an imported message's source id through it.
        22 opt pub imported_ids: crate::record::ImportedIds => {
            owner: "import",
            reset: "never",
            bound: Bound::Fixed,
        },
        /// The newest title a send to the session carried: on a run start, or in a queued
        /// send's or a steer's receipt, whichever came last. `session.head` serves it. A later
        /// send without a title leaves it.
        23 opt pub title: String => {
            owner: "admission",
            reset: "never",
            bound: Bound::Fixed,
        },
        /// The session's plan changes and the manifests in force: absent until the session's
        /// first run start or refresh. Only fixed-size facts are kept; what was recorded under
        /// one generation or one `send_id` is found by looking up that id.
        24 opt pub plan: Plan => {
            owner: "admission",
            reset: "never",
            bound: Bound::Declared,
        },
        /// The session's move onto the current compaction contract, once a run made it
        /// (`CompactionEnrolled`). A session moves at most once, and never back.
        25 opt pub enrolled: Enrollment => {
            owner: "admission",
            reset: "never",
            bound: Bound::Declared,
        },
        /// The highest part number the projection's numbering is known to have given, from the
        /// records that set or lower it: an enrollment, and a revert that dropped messages.
        /// An archive session (`SessionFacts::archive`) also raises it with every message it
        /// places, by the message's number in the runner's numbering too, and starts it at the
        /// number the messages before its first one took.
        /// Never decreases. The highest part number any message ever took is the larger of this
        /// and the newest message's (`broca_session_loop::entries::lifetime_tag_high`).
        26 req pub tag_high_water: u64 => {
            owner: "admission",
            reset: "never",
            bound: Bound::Fixed,
        },
        /// The converted session's reference namespace, from its move record. Absent on new
        /// sessions and moves written before source lineage was recorded.
        27 opt pub [must] source_lineage: String => {
            owner: "Moved",
            reset: "Moved",
            bound: Bound::Fixed,
        },
        /// Whether a run is going: started or resumed, and not yet ended or paused. A resumed run
        /// counts from its `Resumed` record, before its first step clears the pause.
        28 req pub run_going: bool => {
            owner: "queue",
            reset: "never",
            bound: Bound::Fixed,
        },
        /// True, and present, when the send `ordered_next` names asked to start a run and no run
        /// was going: admission starts its run at once and answers without a submission id.
        29 opt pub ordered_next_starts_run: bool => {
            owner: "queue",
            reset: "queued_send",
            bound: Bound::Fixed,
        },
        /// True, and present, when the list of the send `ordered_next` names doesn't name
        /// `idle_start`: its queue entry takes it as `waits_for_run`.
        30 opt pub ordered_next_waits_for_run: bool => {
            owner: "queue",
            reset: "queued_send",
            bound: Bound::Fixed,
        },
        /// The `expires_at_ms` of the send `ordered_next` names, for its queue entry.
        31 opt pub ordered_next_expires_at_ms: u64 => {
            owner: "queue",
            reset: "queued_send",
            bound: Bound::Fixed,
        },
        /// On a session an import moved in, the id of the entry the move's first view (version
        /// 1, the view its compaction provider took the moved head in with) cuts through: no
        /// later view may cut before it (the compaction contract's MV7). Absent on other
        /// sessions, and on imports whose first view had no cut or was recorded before this was.
        32 opt pub move_cut: String => {
            owner: "import",
            reset: "never",
            bound: Bound::Fixed,
        },
        /// The policy the session's starter froze (llm-runner `session_retention`), as admission
        /// decoded it, from the session's one `Retention` `Set` record. Absent while the session
        /// keeps the policy the runner assigns it. Must be understood: a reader that skipped it
        /// would keep or delete the session by the wrong policy.
        33 opt pub [must] retention_policy: serde_json::Value => {
            owner: "admission",
            reset: "never",
            bound: Bound::Fixed,
        },
        /// When the session's owner released it, from its `Retention` `Released` record. Must be
        /// understood: a reader that skipped it would serve sends to a released session.
        34 opt pub [must] released_at_ms: u64 => {
            owner: "admission",
            reset: "never",
            bound: Bound::Fixed,
        },
        /// When the refusal that armed the active round was recorded, not when a later reply
        /// refreshed its idle clock. Only head readers need this; older readers may skip it.
        35 opt pub refusal_round_started_at_ms: u64 => {
            owner: "refusal fallback",
            reset: "the round ends",
            bound: Bound::Fixed,
        },
        /// The latest display-only activity carried by a terminal, separate from log activity.
        36 opt pub activity_watermark_ms: u64 => {
            owner: "tool outcomes",
            reset: "never",
            bound: Bound::Fixed,
        },
        /// The run of the latest queued send that ended undelivered, while no later run has
        /// started or ended. That run never started, so `run` still holds the one before it.
        /// Readers of the latest run's state show this one unless `run` is going or paused. Boxed,
        /// because every open session holds this state and almost none holds such a run.
        37 opt pub undelivered: Box<Undelivered> => {
            owner: "queue",
            reset: "run_start or run_end",
            bound: Bound::Declared,
        },
        /// The active source freeze. Ignoring it would let a reader admit input or resume a pause.
        /// Boxed, because every open session holds this state and almost none is frozen.
        38 opt pub [must] harness_freeze: Box<HarnessFreeze> => {
            owner: "harness move",
            reset: "harness_thawed",
            bound: Bound::Declared,
        },
        /// In a session created at a chosen message number, and only there: whether it ever
        /// started a run that wasn't an import. Such a session can't be cut back to an earlier
        /// import (`Session::cut_import`), and only its whole ledger would say so otherwise. A
        /// reader that dropped it would let a later cut take away a run's work, so it is
        /// must-understand.
        39 opt pub [must] native_run: bool => {
            owner: "import",
            reset: "never",
            bound: Bound::Fixed,
        },
        /// The last hold revision, including an off revision that fences older requests.
        40 opt pub [must] hold: Box<SessionHoldState> => {
            owner: "session hold",
            reset: "retention release",
            bound: Bound::Fixed,
        },
        /// The accepted request's ledger position when its run changed models. The settings
        /// there may differ from both the original start and the last settings of the run.
        41 opt pub [must] last_send_settings_seq: u64 => {
            owner: "compaction",
            reset: "restore_boundary or accepted request",
            bound: Bound::Fixed,
        },
    }
    runtime {
        /// Whether the fold has already covered ledger history. A checkpoint restores this from
        /// its coverage, not from whether the opening has a name: even an unnamed opening starts
        /// the ledger.
        #[doc(hidden)]
        pub ledger_started: bool => {
            owner: "storage",
            reset: "never",
            bound: Bound::Fixed,
        },
        /// A credited retry is only pending until its matching step commits. Reopening before
        /// that commit sends the source step again, whose own refusal will carry a fresh time.
        pub pending_refusal_time: Option<(u64, u64)> => {
            owner: "refusal fallback",
            reset: "step start or end",
            bound: Bound::Fixed,
        },
        /// Count of bound entries, rebuilt from the queue when opening a checkpoint.
        #[doc(hidden)]
        pub spend_retry_count: usize => {
            owner: "queue",
            reset: "queue removal",
            bound: Bound::Fixed,
        },
        /// Count of marked sends, rebuilt from the queue when opening a checkpoint.
        #[doc(hidden)]
        pub marked_send_count: usize => {
            owner: "queue",
            reset: "queue removal",
            bound: Bound::Fixed,
        },
        /// Changes when a send is enqueued, even when it replaces an identical queue entry.
        pub queue_occurrences: u64 => {
            owner: "queue",
            reset: "checkpoint load",
            bound: Bound::Fixed,
        },
    } => Operations::restore
}

state! {
    /// A session's move onto the current compaction contract: the enrollment record's facts,
    /// and the run that made it.
    #[derive(Debug, Clone, PartialEq)]
    pub struct Enrollment {
        1 req pub through_ordinal: u64 => { owner: "admission", reset: "never", bound: Bound::Fixed },
        2 req pub tag_floor: u64 => { owner: "admission", reset: "never", bound: Bound::Fixed },
        3 req pub tag_high: u64 => { owner: "admission", reset: "never", bound: Bound::Fixed },
        /// Where the per-message decisions are stored: one object per enrollment, sized by the
        /// messages placed before it.
        4 req pub overlay: crate::record::EnrollmentOverlayRef => {
            owner: "admission",
            reset: "never",
            bound: Bound::Fixed,
        },
        /// The enrolling run, whose start the record's batch holds.
        5 req pub run_id: String => { owner: "admission", reset: "never", bound: Bound::Fixed },
    }
}

state! {
    /// A plan manifest, referenced as a run start references the manifest it froze: the setup
    /// parts it is stored as (its plan, each provider's answer, its tools, its system text and its
    /// declarations, in that order) and the rest of its members.
    #[derive(Debug, Clone, Default, PartialEq)]
    pub struct ManifestRef {
        1 rep pub parts: crate::record::PartRef => {
            owner: "admission",
            reset: "a run start or a refresh",
            bound: Bound::Config("one part per manifest member: its plan, its tools, its system text, its declarations, and one answer per provider its plan names"),
        },
        2 opt pub rest: serde_json::Value => {
            owner: "admission",
            reset: "a run start or a refresh",
            bound: Bound::Fixed,
        },
    }
}

state! {
    /// The refresh accepted and not yet applied.
    #[derive(Debug, Clone, Default, PartialEq)]
    pub struct PendingChange {
        1 req pub generation: u64 => { owner: "admission", reset: "session_refresh", bound: Bound::Fixed },
        2 req pub policy: String => { owner: "admission", reset: "session_refresh", bound: Bound::Fixed },
        3 req pub manifest: ManifestRef => {
            owner: "admission",
            reset: "session_refresh",
            bound: Bound::Declared,
        },
    }
}

state! {
    /// The latest applied refresh, with the facts its application recorded for the baseline.
    #[derive(Debug, Clone, Default, PartialEq)]
    pub struct EffectiveChange {
        1 req pub generation: u64 => { owner: "admission", reset: "refresh_applied", bound: Bound::Fixed },
        2 req pub applied_by: String => { owner: "admission", reset: "refresh_applied", bound: Bound::Fixed },
        3 req pub manifest_digest: String => {
            owner: "admission",
            reset: "refresh_applied",
            bound: Bound::Fixed,
        },
        4 opt pub composition_digest: String => {
            owner: "admission",
            reset: "refresh_applied",
            bound: Bound::Fixed,
        },
        /// Owned by the fetch-plan code: each plan item the applied manifest's fetch left absent.
        5 rep pub absent_items: serde_json::Value => {
            owner: "admission",
            reset: "refresh_applied",
            bound: Bound::Config("the applied plan's items"),
        },
    }
}

state! {
    /// The session's plan changes, folded by `broca_protocol::session_change::Transitions`: what
    /// was accepted and applied, the change still pending, and the manifests the latest run and
    /// the latest prefix rebuild froze.
    #[derive(Debug, Clone, Default, PartialEq)]
    pub struct Plan {
        1 req pub accepted_generation: u64 => {
            owner: "admission",
            reset: "never",
            bound: Bound::Fixed,
        },
        2 req pub applied_generation: u64 => {
            owner: "admission",
            reset: "never",
            bound: Bound::Fixed,
        },
        3 opt pub pending: PendingChange => {
            owner: "admission",
            reset: "refresh_applied",
            bound: Bound::Declared,
        },
        4 opt pub effective: EffectiveChange => {
            owner: "admission",
            reset: "refresh_applied",
            bound: Bound::Declared,
        },
        /// The latest run's frozen manifest; absent when it froze none.
        5 opt pub current: ManifestRef => {
            owner: "admission",
            reset: "run_start",
            bound: Bound::Declared,
        },
        /// The manifest of the latest prefix rebuild, or of the first run before any.
        6 opt pub prefix: ManifestRef => {
            owner: "admission",
            reset: "a prefix rebuild",
            bound: Bound::Declared,
        },
        /// A real prefix rebuild happened since the pending acceptance: a compaction view
        /// applied, a model switch between runs, or a prefix flush.
        7 req pub rebuild_since_accept: bool => {
            owner: "admission",
            reset: "session_refresh",
            bound: Bound::Fixed,
        },
        /// A flush has not reached a new run yet.
        8 req pub flushed_since_accept: bool => {
            owner: "admission",
            reset: "run_start",
            bound: Bound::Fixed,
        },
        /// The latest run's model, as `provider:model`.
        9 opt pub last_model: String => {
            owner: "admission",
            reset: "run_start",
            bound: Bound::Fixed,
        },
        /// The latest accepted refresh's manifest, applied or not: the session's senders follow
        /// it from its acceptance.
        10 opt pub accepted: ManifestRef => {
            owner: "admission",
            reset: "session_refresh",
            bound: Bound::Declared,
        },
        /// The model the latest refresh that chooses one chose for the session's next runs, as
        /// that refresh recorded it. Before any does, the session's first run's plan decides.
        11 opt pub selection: serde_json::Value => {
            owner: "admission",
            reset: "a refresh that chooses a model",
            bound: Bound::Fixed,
        },
        /// When the oldest change still pending was accepted, in milliseconds since the Unix
        /// epoch: a newer refresh that replaces the pending one keeps it. Under policy
        /// `notes_until_rebuild` the change applies in full once it is six hours old. Absent when
        /// nothing is pending, or the acceptance recorded no time.
        12 opt pub pending_since_ms: u64 => {
            owner: "admission",
            reset: "refresh_applied",
            bound: Bound::Fixed,
        },
        /// The plan notes delivered since the latest apply (llm-runner `plan_notes`), in log
        /// order: each run's requests render them until the pending change applies in full. A
        /// reader that skipped them would render requests without the notes and send tools the
        /// change removed, so they are must-understand.
        13 rep pub [must] notes: crate::record::PlanNotes => {
            owner: "admission",
            reset: "refresh_applied",
            bound: Bound::Config("one per run start between a refresh's acceptance and its full apply"),
        },
        /// The pending refresh's `system_note`, which a run start delivers while the change
        /// waits under `notes_until_rebuild`. Absent when nothing is pending or the refresh sent
        /// none.
        14 opt pub pending_note: String => {
            owner: "admission",
            reset: "session_refresh",
            bound: Bound::Config("at most 8,192 bytes, as llm-runner bounds a system note"),
        },
    }
}

impl ManifestRef {
    fn of_opening(opening: &crate::record::SessionOpening) -> Self {
        Self {
            parts: opening.setup.clone(),
            rest: Some(opening.manifest.clone()),
        }
    }

    /// What the plan says about replies, kept beside the setup parts for readers that don't open
    /// them. A manifest stored before the end-of-turn word was kept here leaves the word unknown.
    pub fn reply(&self) -> broca_protocol::turn_end_stamp::PlanReply {
        self.rest.as_ref().map(Self::reply_in).unwrap_or_default()
    }

    /// [`Self::reply`] of the members that stand beside a manifest's setup parts.
    pub fn reply_in(rest: &serde_json::Value) -> broca_protocol::turn_end_stamp::PlanReply {
        serde::Deserialize::deserialize(rest).unwrap_or_default()
    }

    /// The manifest `start` froze, as its setup parts from its plan on and the rest its choices
    /// keep; `None` for a run started without a plan.
    pub fn of_start(start: &crate::record::RunStart) -> Option<Self> {
        let first = start.setup.iter().position(|part| part.kind.is_plan())?;
        Some(Self {
            parts: start.setup[first..].to_vec(),
            rest: start
                .run_choices
                .as_ref()
                .and_then(|choices| choices.get("manifest"))
                .cloned(),
        })
    }

    /// The manifest that a record keeps in JSON as `kept`: its setup parts by kind and digest, and
    /// the rest of its members. A queued send's receipt and a run's choices can hold one.
    pub fn of_kept(kept: &serde_json::Value) -> Result<Self, String> {
        let parts = kept.get("parts").and_then(serde_json::Value::as_array);
        let parts = parts.ok_or("a kept plan manifest names no parts")?;
        Ok(Self {
            parts: parts
                .iter()
                .map(crate::record::PartRef::from_json)
                .collect::<Result<_, _>>()?,
            rest: kept.get("rest").filter(|rest| !rest.is_null()).cloned(),
        })
    }

    /// The manifest `refresh` fetched.
    pub fn of_refresh(refresh: &crate::record::SessionRefresh) -> Self {
        Self {
            parts: refresh.setup.clone(),
            rest: refresh.manifest.clone(),
        }
    }

    /// The referenced manifest's plan identity, which stays with the rest of its members.
    pub fn plan_identity(&self) -> Option<&str> {
        self.rest.as_ref()?.get("plan_identity")?.as_str()
    }
}

impl Plan {
    /// The shared transitions over this state, which the fold applies a record through.
    fn transitions(&mut self) -> Transitions<ManifestRef> {
        let plan = std::mem::take(self);
        // What the shared transitions don't touch stays here.
        self.effective = plan.effective;
        self.accepted = plan.accepted;
        self.selection = plan.selection;
        self.pending_since_ms = plan.pending_since_ms;
        self.notes = plan.notes;
        self.pending_note = plan.pending_note;
        Transitions {
            accepted_generation: plan.accepted_generation,
            applied_generation: plan.applied_generation,
            pending: plan.pending.map(|pending| PendingTransition {
                generation: pending.generation,
                policy: pending.policy,
                manifest: pending.manifest,
            }),
            current: plan.current,
            prefix: plan.prefix,
            rebuild_since_accept: plan.rebuild_since_accept,
            flushed_since_accept: plan.flushed_since_accept,
            last_model: plan.last_model,
        }
    }

    /// This state, back from `transitions`.
    fn settle(&mut self, transitions: Transitions<ManifestRef>) {
        self.accepted_generation = transitions.accepted_generation;
        self.applied_generation = transitions.applied_generation;
        self.pending = transitions.pending.map(|pending| PendingChange {
            generation: pending.generation,
            policy: pending.policy,
            manifest: pending.manifest,
        });
        self.current = transitions.current;
        self.prefix = transitions.prefix;
        self.rebuild_since_accept = transitions.rebuild_since_accept;
        self.flushed_since_accept = transitions.flushed_since_accept;
        self.last_model = transitions.last_model;
    }

    /// Folds one ledger record's effect on the session's plan changes. A run-start apply follows
    /// its input in the start batch; a mid-run apply changes the manifest at a step boundary.
    fn apply(plan: &mut Option<Plan>, record: &Record) {
        let changes_plan = match record {
            Record::Event(event) => event.name == FIRST_PROTOCOL_VIEW_APPLIED,
            Record::SessionRefresh(_)
            | Record::RefreshPolicy(_)
            | Record::PrefixFlush(_)
            | Record::ViewApplied(_)
            | Record::RunStart(_)
            | Record::RefreshApplied(_)
            | Record::PlanNotes(_) => true,
            _ => false,
        };
        if !changes_plan {
            return;
        }
        let state = plan.get_or_insert_with(Plan::default);
        if let Record::PlanNotes(notes) = record {
            state.notes.push(notes.clone());
            return;
        }
        if let Record::SessionRefresh(refresh) = record {
            state.accepted = Some(ManifestRef::of_refresh(refresh));
            if refresh.selection.is_some() {
                state.selection.clone_from(&refresh.selection);
            }
            if state.pending.is_none() {
                state.pending_since_ms = refresh.accepted_at_ms;
            }
            state.pending_note.clone_from(&refresh.system_note);
        }
        let mut change = state.transitions();
        match record {
            Record::SessionRefresh(refresh) => change.accepted(
                refresh.generation,
                &refresh.policy,
                ManifestRef::of_refresh(refresh),
            ),
            Record::RefreshPolicy(policy) => {
                change.policy_changed(policy.generation, &policy.policy);
            }
            Record::PrefixFlush(_) => change.flushed(),
            // A view that kept the conversation's first message rebuilt no cached prefix.
            Record::ViewApplied(applied) if applied.head_kept == Some(true) => {}
            Record::ViewApplied(_) | Record::Event(_) => change.view_applied(),
            Record::RunStart(start) => {
                change.run_started(model_key(&start.model), ManifestRef::of_start(start));
            }
            Record::RefreshApplied(applied) => {
                let applying = Applying {
                    generation: applied.generation,
                    applied_by: if applied.applied_by == "fold" {
                        "fold"
                    } else {
                        "append"
                    },
                };
                if let Some(pending) = change.applied(applying) {
                    // A run-start apply already froze its current manifest in RunStart.
                    if applied.at_step.is_some() {
                        change.current = Some(pending.manifest);
                    }
                    // Applied in full: the notes about it stop rendering.
                    state.pending_since_ms = None;
                    state.pending_note = None;
                    state.notes.clear();
                    state.effective = Some(EffectiveChange {
                        generation: applied.generation,
                        applied_by: applied.applied_by.clone(),
                        manifest_digest: applied.manifest_digest.clone(),
                        composition_digest: applied.composition_digest.clone(),
                        absent_items: applied.absent_items.clone(),
                    });
                }
            }
            _ => {}
        }
        state.settle(change);
    }

    pub fn has_rendered_notes(&self) -> bool {
        self.notes.iter().any(|delivery| !delivery.notes.is_empty())
    }

    /// A disclosed note follows its latest delivery. If a later view restores a cut entry,
    /// it must not revive a copy that a subsequent run already delivered again.
    pub fn latest_notes(&self) -> impl Iterator<Item = (u64, &crate::record::PlanNote)> {
        latest_plan_notes(&self.notes)
    }

    /// Prefer the original when the view restores it. Unmarked deliveries keep their original
    /// string-note placement rules regardless of later marked deliveries.
    pub fn visible_notes(
        &self,
        legal: impl Fn(u64) -> bool,
        held: impl Fn(u64) -> bool,
    ) -> Vec<(&crate::record::PlanNotes, &crate::record::PlanNote)> {
        self.visible_note_changes(legal, held)
            .map(|(_, delivery, note)| (delivery, note))
            .collect()
    }

    /// The visible deliveries and the identity of each change across alternate anchors.
    pub fn visible_note_changes(
        &self,
        legal: impl Fn(u64) -> bool,
        held: impl Fn(u64) -> bool,
    ) -> impl Iterator<Item = (usize, &crate::record::PlanNotes, &crate::record::PlanNote)> {
        let mut chosen = std::collections::BTreeSet::new();
        note_copies::changes(&self.notes).filter(move |(change, delivery, _)| {
            if delivery.blocks == Some(true) {
                legal(delivery.anchor) && chosen.insert(*change)
            } else {
                held(delivery.anchor)
            }
        })
    }

    pub fn has_tool_additions(&self) -> bool {
        self.notes
            .iter()
            .flat_map(|delivery| &delivery.notes)
            .any(|note| note.kind == crate::record::PlanNoteKind::ToolAddition)
    }
}

pub fn latest_plan_notes(
    notes: &[crate::record::PlanNotes],
) -> impl Iterator<Item = (u64, &crate::record::PlanNote)> {
    let mut chosen = std::collections::BTreeSet::new();
    note_copies::changes(notes)
        .rev()
        .filter_map(|(id, delivery, note)| chosen.insert(id).then_some((delivery.anchor, note)))
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
}

mod last_step;
mod note_copies;
pub use last_step::scope_has_ended;

/// Name retained by the first compaction protocol's applied view for a generic ledger event.
/// The fold counts it as a prefix rebuild, as it does the current contract's applied event.
const FIRST_PROTOCOL_VIEW_APPLIED: &str = "compaction_view_applied";

state! {
    /// The session's usage summed over every step, as the runner contract's `SessionUsage`
    /// serves it on `session.head`: one count per `by_model` entry a step records, so a step
    /// two models shared counts once under each and twice in the totals.
    #[derive(Debug, Clone, Default, PartialEq)]
    pub struct SessionUsage {
        /// The run of the first counted step.
        1 req pub since: String => {
            owner: "run loop",
            reset: "never",
            bound: Bound::Fixed,
        },
        2 req pub totals: UsageTotals => {
            owner: "run loop",
            reset: "never",
            bound: Bound::Declared,
        },
        /// One entry per distinct (provider, model, variant), in order of first use.
        3 rep pub by_model: ModelTotals => {
            owner: "run loop",
            reset: "never",
            bound: Bound::Distinct("(provider, model, variant)"),
        },
    }
}

state! {
    /// Step counts and token sums. A sum is absent until a step reported that count, so an
    /// unmeasured count never reads as zero.
    #[derive(Debug, Clone, Default, PartialEq)]
    pub struct UsageTotals {
        1 req pub steps: u64 => { owner: "run loop", reset: "never", bound: Bound::Fixed },
        /// Steps whose provider reported no usage at all.
        2 req pub unreported_steps: u64 => {
            owner: "run loop",
            reset: "never",
            bound: Bound::Fixed,
        },
        3 opt pub input_tokens: u64 => { owner: "run loop", reset: "never", bound: Bound::Fixed },
        4 opt pub cached_input_tokens: u64 => {
            owner: "run loop",
            reset: "never",
            bound: Bound::Fixed,
        },
        5 opt pub cache_write_tokens: u64 => {
            owner: "run loop",
            reset: "never",
            bound: Bound::Fixed,
        },
        6 opt pub output_tokens: u64 => { owner: "run loop", reset: "never", bound: Bound::Fixed },
        7 opt pub reasoning_tokens: u64 => {
            owner: "run loop",
            reset: "never",
            bound: Bound::Fixed,
        },
    }
}

state! {
    /// One model's share of the session's usage.
    #[derive(Debug, Clone, Default, PartialEq)]
    pub struct ModelTotals {
        1 req pub provider: String => { owner: "run loop", reset: "never", bound: Bound::Fixed },
        2 req pub model: String => { owner: "run loop", reset: "never", bound: Bound::Fixed },
        3 opt pub variant: String => { owner: "run loop", reset: "never", bound: Bound::Fixed },
        4 req pub totals: UsageTotals => {
            owner: "run loop",
            reset: "never",
            bound: Bound::Declared,
        },
    }
}

impl UsageTotals {
    /// Counts one step, as the runner contract's `RunUsage::record_step` does.
    fn record(&mut self, usage: &broca_protocol::usage::Usage) {
        fn add(total: &mut Option<u64>, step: Option<u64>) {
            if let Some(step) = step {
                *total = Some(total.unwrap_or(0).saturating_add(step));
            }
        }
        let counts = [
            usage.input_tokens,
            usage.cached_input_tokens,
            usage.cache_write_tokens,
            usage.output_tokens,
            usage.reasoning_tokens,
        ];
        self.steps = self.steps.saturating_add(1);
        if counts.iter().all(Option::is_none) {
            self.unreported_steps = self.unreported_steps.saturating_add(1);
        }
        add(&mut self.input_tokens, usage.input_tokens);
        add(&mut self.cached_input_tokens, usage.cached_input_tokens);
        add(&mut self.cache_write_tokens, usage.cache_write_tokens);
        add(&mut self.output_tokens, usage.output_tokens);
        add(&mut self.reasoning_tokens, usage.reasoning_tokens);
    }
}

impl SessionUsage {
    /// Counts each of a step's model shares.
    fn record_step(
        usage: &mut Option<SessionUsage>,
        run_id: &str,
        shares: &[crate::record::ModelStepUsage],
    ) {
        for share in shares {
            let session = usage.get_or_insert_with(|| SessionUsage {
                since: run_id.to_owned(),
                ..SessionUsage::default()
            });
            session.totals.record(&share.usage);
            let position = session.by_model.iter().position(|entry| {
                entry.provider == share.provider
                    && entry.model == share.model
                    && entry.variant == share.variant
            });
            let entry = match position {
                Some(position) => &mut session.by_model[position],
                None => {
                    session.by_model.push(ModelTotals {
                        provider: share.provider.clone(),
                        model: share.model.clone(),
                        variant: share.variant.clone(),
                        totals: UsageTotals::default(),
                    });
                    session.by_model.last_mut().expect("just pushed")
                }
            };
            entry.totals.record(&share.usage);
        }
    }
}

state! {
    /// The owner facts recorded by the session's run starts, summarized by `SessionOwnershipV1`.
    /// Principals and scopes stay in the run start's own JSON form.
    #[derive(Debug, Clone, Default, PartialEq)]
    pub struct Owner {
        /// How many runs have started.
        1 req pub episodes: u64 => {
            owner: "admission",
            reset: "never",
            bound: Bound::Fixed,
        },
        /// The principal the first run recorded, if it recorded one.
        2 opt pub first_principal: serde_json::Value => {
            owner: "admission",
            reset: "never",
            bound: Bound::Fixed,
        },
        /// Whether any run recorded no principal.
        3 req pub any_unrecorded_principal: bool => {
            owner: "admission",
            reset: "never",
            bound: Bound::Fixed,
        },
        /// The first two distinct principals recorded by runs, in the order each first appeared.
        /// The only reader asks for the first that differs from a given principal, and the first
        /// two always answer that.
        4 rep pub principals: serde_json::Value => {
            owner: "admission",
            reset: "never",
            bound: Bound::Capped(2),
        },
        /// The scope the latest scoped run froze. A run start without a scope leaves it.
        5 opt pub scope: serde_json::Value => {
            owner: "admission",
            reset: "never",
            bound: Bound::Fixed,
        },
        /// The session's admitting run start and its frozen setup. For a file import, the seed
        /// stands here until the first owner send applies a plan; that run replaces the seed.
        /// Ownership remains the import's. The run fold keeps only the latest run's start.
        6 opt pub first_start: crate::record::RunStart => {
            owner: "admission",
            reset: "never",
            bound: Bound::Fixed,
        },
        /// The first later run's class when the first start recorded none. On rollback, older
        /// readers skip this field and see the session as unlabelled again without changing
        /// its folder.
        7 opt pub adopted_session_class: String => {
            owner: "admission",
            reset: "never",
            bound: Bound::Fixed,
        },
        /// The plan applied when the owner opened this session without a run.
        8 opt pub opened_plan: ManifestRef => {
            owner: "admission",
            reset: "never",
            bound: Bound::Declared,
        },
        /// The recorded billing identity, retained independently of the run owner facts.
        9 opt pub(crate) [must] billing_binding: Box<BillingBinding> => {
            owner: "admission",
            reset: "never",
            bound: Bound::Fixed,
        },
        /// The first writer opening's verified name, if it had one.
        10 opt pub [must] opening_agent_id: OpeningAgentId => {
            owner: "storage",
            reset: "never",
            bound: Bound::Fixed,
        },
    }
}

impl Owner {
    /// The stored billing binding. `None` means no record, not an ordinary unlinked binding.
    /// If `changed()` is true the binding is permanently locked; check it before comparing IDs.
    pub fn billing_binding(&self) -> Option<&BillingBinding> {
        self.billing_binding.as_deref()
    }

    /// The import seed carries retention and ownership but isn't a real model run. Keep it
    /// until the first such run replaces it, even if an adoption supplied the plan first.
    pub fn has_import_seed(&self) -> bool {
        self.first_start
            .as_ref()
            .is_some_and(|start| start.seeded == Some(true) && start.imported_ids.is_some())
    }

    pub fn awaiting_import_admission(&self) -> bool {
        self.opened_plan.is_none() && self.has_import_seed()
    }

    /// Whether the next send freezes the session's first applied manifest.
    pub fn needs_admission(&self) -> bool {
        (self.episodes == 0 && self.opened_plan.is_none()) || self.awaiting_import_admission()
    }

    fn fold_opening(&mut self, adopted: &crate::record::SessionAdopted) -> Result<(), FoldError> {
        let Some(opening) = &adopted.opening else {
            return Ok(());
        };
        if opening.import_generation.is_none()
            && (self.episodes != 0 || self.opened_plan.is_some() || adopted.last_ordinal.is_some())
        {
            return Err(FoldError::SessionOpening(
                "the session was already recorded",
            ));
        }
        let principal: broca_protocol::BindPrincipal =
            serde_json::from_value(opening.principal.clone())
                .map_err(|_| FoldError::SessionOpening("invalid opening principal"))?;
        let scope: broca_protocol::SessionScope = serde_json::from_value(opening.scope.clone())
            .map_err(|_| FoldError::SessionOpening("invalid opening scope"))?;
        if scope.flow_id.is_some()
            || scope.run_id.is_some()
            || !matches!(principal, broca_protocol::BindPrincipal::Reserved { .. })
            || scope.owner != principal
        {
            return Err(FoldError::SessionOpening(
                "the principal does not own a plain scope",
            ));
        }
        let manifest = ManifestRef::of_opening(opening);
        if !manifest.parts.iter().any(|part| part.kind.is_plan())
            || manifest.plan_identity() != Some(&adopted.plan_identity)
        {
            return Err(FoldError::SessionOpening(
                "the opening does not name its applied plan",
            ));
        }
        if opening.import_generation.is_some() {
            let original = self.first_principal.as_ref().and_then(|value| {
                serde_json::from_value::<broca_protocol::BindPrincipal>(value.clone()).ok()
            });
            if original.as_ref() != Some(&principal) {
                return Err(FoldError::SessionOpening(
                    "the import belongs to another owner",
                ));
            }
            if let Some(value) = &self.scope {
                let mut frozen: broca_protocol::SessionScope =
                    serde_json::from_value(value.clone())
                        .map_err(|_| FoldError::SessionOpening("invalid import scope"))?;
                frozen.scope_epoch = frozen.scope_epoch.max(scope.scope_epoch);
                if frozen != scope {
                    return Err(FoldError::SessionOpening(
                        "the import belongs to another scope",
                    ));
                }
            }
        } else {
            self.first_principal = Some(opening.principal.clone());
            self.principals.push(opening.principal.clone());
        }
        self.scope = Some(opening.scope.clone());
        self.opened_plan = Some(manifest);
        Ok(())
    }

    /// Folds one run start's principal and scope into the owner summary the admission rules
    /// read (`broca_core::scope_admission`, through `broca_session_loop::owner::ownership`), and
    /// keeps the session's admitting start (or its pending import seed).
    fn fold_run_start(&mut self, start: &crate::record::RunStart) {
        let principal = start.principal.as_ref();
        let scope = start.scope.as_ref();
        if self.episodes == 0 {
            if self.opened_plan.is_none() {
                self.first_principal = principal.cloned();
            }
            self.first_start = Some(start.clone());
        } else if self.has_import_seed() && start.seeded != Some(true) {
            // Keep the import's owner and scope, but future plan/baseline reads must use the
            // first admitted run rather than the seed's placeholder model and empty setup.
            self.first_start = Some(start.clone());
        }
        if self.adopted_session_class.is_none()
            && self
                .first_start
                .as_ref()
                .is_some_and(|first| first.session_class.is_none())
        {
            self.adopted_session_class = start.session_class.clone();
        }
        self.episodes = self.episodes.saturating_add(1);
        match principal {
            None => self.any_unrecorded_principal = true,
            Some(principal) => {
                if self.principals.len() < 2 && !self.principals.contains(principal) {
                    self.principals.push(principal.clone());
                }
            }
        }
        if let Some(scope) = scope {
            self.scope = Some(scope.clone());
        }
    }
}

crate::message! {
    /// The facts compaction's request-size estimate reads.
    #[derive(Debug, Clone, Default, PartialEq)]
    pub struct Estimate {
        /// The current run's model.
        1 opt run_model: broca_protocol::request::ModelHandle,
        /// The newest step's end: its run's model, its usage and its fallback (owned by the run
        /// loop: the model that served it and any server-side iterations).
        2 opt step_model: broca_protocol::request::ModelHandle,
        3 opt step_usage: broca_protocol::usage::Usage,
        4 opt step_fallback: serde_json::Value,
        /// Whether a step has ended in this session at all.
        5 req stepped: bool,
        /// The newest attempt's request body length, and the one before the newest step's end.
        6 opt current_request_bytes: u64,
        7 opt previous_request_bytes: u64,
    }
}

crate::message! {
    /// When a request that reached the provider's cache was sent, and its run.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct CacheSend {
        1 req sent_at_ms: u64,
        2 req run_id: String,
        /// The cache lifetime that request asked for, when it asked for one the provider
        /// honours; only then can the cache be proven expired.
        3 opt requested_ttl_ms: u64,
    }
}

state! {
    /// A run's setup as a run start names it: its parts, sorted, and its model.
    #[derive(Debug, Clone, Default, PartialEq)]
    pub struct SetupInForce {
        1 rep pub parts: crate::record::PartRef => {
            owner: "admission",
            reset: "run_start",
            bound: Bound::Config("the run's setup parts: its tool lists, formats, system text and plan answers"),
        },
        2 opt pub model: broca_protocol::request::ModelHandle => {
            owner: "admission",
            reset: "run_start",
            bound: Bound::Fixed,
        },
    }
}

/// The title held in a queued send's or a steer's receipt.
fn receipt_title(receipt: Option<&serde_json::Value>) -> Option<String> {
    receipt?.get("title")?.as_str().map(str::to_owned)
}

/// Which modules changed the messages of a send, as the hooks in its receipt say it.
fn receipt_changed_by(receipt: Option<&serde_json::Value>) -> Option<serde_json::Value> {
    receipt?.get("hooks")?.get("changed_by").cloned()
}

/// The string field `name` of a receipt.
fn receipt_string(receipt: Option<&serde_json::Value>, name: &str) -> Option<String> {
    receipt?.get(name)?.as_str().map(str::to_owned)
}

/// The module id a principal names, when the principal is a module's (a reserved one): who reads
/// name as a message's sender. A person's principal names none.
fn receipt_module(principal: Option<&serde_json::Value>) -> Option<String> {
    match serde_json::from_value(principal?.clone()).ok()? {
        broca_protocol::BindPrincipal::Reserved { module_id } => Some(module_id),
        _ => None,
    }
}

/// The entry a stored view's cut goes through. A view's edits are stored as its provider sent
/// them, a cut as `{"kind": "full", "edit": {"op": "cut", "through": <mid>, ..}}`, except an edit
/// repeated from the previous view, which is stored as that edit's index; a first view repeats
/// none.
fn cut_through(edits: &serde_json::Value) -> Option<String> {
    edits.as_array()?.iter().find_map(|stored| {
        let edit = stored.get("edit")?;
        (edit.get("op")?.as_str()? == "cut")
            .then(|| edit.get("through")?.as_str().map(str::to_owned))
            .flatten()
    })
}

fn active_refusal_round(schedule: &serde_json::Value) -> bool {
    schedule
        .pointer("/phase/kind")
        .and_then(serde_json::Value::as_str)
        == Some("fallback")
        && schedule
            .pointer("/phase/remaining")
            .and_then(serde_json::Value::as_u64)
            .is_some_and(|remaining| remaining > 0)
}

impl Operations {
    /// Installing the compaction provider's summaries can create plan bookkeeping without a manifest.
    /// Only the completed import may exist: no later run has started and no plan is on record.
    pub fn pending_import_generation(&self) -> Option<crate::codec::Id128> {
        if !self.owner.awaiting_import_admission()
            || self.owner.episodes != 1
            || self.run.as_ref()?.finished.is_none()
            || self.plan.as_ref().is_some_and(|plan| {
                plan.current.is_some() || plan.accepted.is_some() || plan.pending.is_some()
            })
        {
            return None;
        }
        Some(self.imported_ids.as_ref()?.generation)
    }

    /// A queued send joins the queue; a run that consumes it, a retraction, an ended send or a
    /// delivery into a running run removes it.
    pub(crate) fn apply_queue(&mut self, record: &Record) {
        let removed = match record {
            Record::DeliveryOrdered(ordered) => {
                self.ordered_next = Some(ordered.submission_id.clone());
                let idle_start = ordered
                    .order
                    .get("modes")
                    .and_then(serde_json::Value::as_array)
                    .is_some_and(|modes| modes.iter().any(|mode| mode == "idle_start"));
                self.ordered_next_starts_run = (idle_start && !self.run_going).then_some(true);
                self.ordered_next_waits_for_run = (!idle_start).then_some(true);
                self.ordered_next_expires_at_ms = ordered
                    .order
                    .get("expires_at_ms")
                    .and_then(serde_json::Value::as_u64);
                return;
            }
            Record::QueuedSend(send) => {
                let ordered =
                    self.ordered_next.take().as_deref() == Some(send.submission_id.as_str());
                let starts_run = ordered && self.ordered_next_starts_run.take().unwrap_or(false);
                let waits_for_run = self.ordered_next_waits_for_run.take().filter(|_| ordered);
                let expires_at_ms = self.ordered_next_expires_at_ms.take().filter(|_| ordered);
                let receipt = send.receipt.as_ref().map(broca_protocol::json::Json::parse);
                let started_at_once = starts_run
                    && receipt
                        .as_ref()
                        .and_then(|receipt| receipt.get("answered_pending"))
                        .is_none();
                let selected = send.is_selected_turn();
                let pending = Pending {
                    // An unkeyed send that started its run at once was answered without its
                    // submission id (when that start failed after this record and the answer was
                    // Pending instead, the log can't tell, so the id stays unserved there too).
                    send_id: send.send_id.clone().or_else(|| {
                        (!selected && !started_at_once).then(|| send.submission_id.clone())
                    }),
                    submission_id: send.submission_id.clone(),
                    interrupt: send.delivery.as_deref() == Some("interrupt"),
                    ordered,
                    sender: receipt_module(
                        receipt.as_ref().and_then(|receipt| {
                            receipt.get("sent_by").or(receipt.get("principal"))
                        }),
                    ),
                    request_identity_digest: receipt_string(
                        receipt.as_ref(),
                        "request_identity_digest",
                    ),
                    message_marks: send.message_marks.clone(),
                    named_speaker: crate::record::marks_name_speaker(send.message_marks.as_ref()),
                    kept_notice: crate::record::marks_kept_notice(send.message_marks.as_ref()),
                    waits_for_run,
                    expires_at_ms,
                    promoted_into: None,
                    first_refused_ms: None,
                    waits_for_vault: None,
                    changed_by: receipt_changed_by(receipt.as_ref()),
                    wait_for_account: send.wait_for_account,
                    account_wait: None,
                    account_question: None,
                    first_spend_check_ms: None,
                    waits_for_spend_check: None,
                    spend_retry: None,
                    selected_turn: selected.then_some(true),
                    refuse_spend_limit: send.refuse_spend_limit,
                };
                let at = if pending.interrupt {
                    self.queue
                        .iter()
                        .position(|queued| !queued.interrupt)
                        .unwrap_or(self.queue.len())
                } else {
                    self.queue.len()
                };
                self.marked_send_count += usize::from(pending.refuse_spend_limit.is_some());
                self.queue_occurrences = self.queue_occurrences.wrapping_add(1);
                self.queue.insert(at, pending);
                return;
            }
            Record::RunStart(start) => {
                self.run_going = true;
                start.submission_id.as_deref()
            }
            Record::Resumed(_) => {
                self.run_going = true;
                None
            }
            Record::RunEnd(_) | Record::Pause(_) => {
                self.run_going = false;
                None
            }
            Record::SendPromoted(promoted) => {
                self.apply_promotion(promoted);
                None
            }
            Record::SendWaiting(wait) => {
                self.apply_send_wait(wait);
                None
            }
            Record::AccountWait(wait) => {
                self.apply_account_wait(wait);
                None
            }
            Record::Retraction(retraction) => Some(retraction.submission_id.as_str()),
            Record::SendEnded(ended) => Some(ended.submission_id.as_str()),
            Record::Delivery(delivery) => Some(delivery.submission_id.as_str()),
            _ => None,
        };
        if let Some(id) = removed {
            self.remove_queued_submission(id);
        }
    }

    fn remove_queued_submission(&mut self, id: &str) {
        self.queue.retain(|pending| {
            if pending.submission_id == id {
                self.spend_retry_count -= usize::from(pending.spend_retry.is_some());
                self.marked_send_count -= usize::from(pending.refuse_spend_limit.is_some());
                false
            } else {
                true
            }
        });
    }

    /// The spending check identifies a send by its submission, not by its caller's id. A replay
    /// cannot safely choose one of two matches. An account wait owns new retries, but a spending
    /// wait that was already active can still end.
    pub(crate) fn spend_check_wait_entry(
        &self,
        wait: &crate::record::SendWaiting,
    ) -> Option<usize> {
        let mut matching = self
            .queue
            .iter()
            .enumerate()
            .filter(|(_, pending)| pending.submission_id == wait.submission_id);
        let (index, pending) = matching.next()?;
        (matching.next().is_none() && (!wait.waiting || pending.account_wait.is_none()))
            .then_some(index)
    }

    fn apply_send_wait(&mut self, wait: &crate::record::SendWaiting) {
        use crate::record::SendWaitReason;

        let index = match wait.reason {
            SendWaitReason::CredentialVaultUnavailable => self
                .queue
                .iter()
                .position(|pending| pending.submission_id == wait.submission_id),
            SendWaitReason::SpendCheck => self.spend_check_wait_entry(wait),
        };
        if let Some(index) = index {
            let pending = &mut self.queue[index];
            let mut clocks = ServiceWaits::from(&*pending);
            clocks.apply(wait);
            clocks.write_to(pending);
        }
    }

    /// A promoted send joins the run it was promoted into, or starts one itself once that run has
    /// ended, and keeps its place in the queue. What only its own list said no longer holds: that it
    /// can't start a run, and when it expires. Joining the run also ends its active vault or
    /// spending-check wait, without resetting either clock.
    fn apply_promotion(&mut self, promoted: &crate::record::SendPromoted) {
        if promoted.outcome != crate::record::PromoteOutcome::Promoted {
            return;
        }
        if let Some(pending) = self
            .queue
            .iter_mut()
            .find(|pending| Some(&pending.submission_id) == promoted.submission_id.as_ref())
        {
            pending.promoted_into = Some(promoted.run_id.clone().unwrap_or_default());
            pending.waits_for_run = None;
            pending.expires_at_ms = None;
            pending.waits_for_vault = None;
            pending.waits_for_spend_check = None;
        }
    }

    /// Whether a run starting with `parts` and `model` changes the setup in force, and so
    /// starts with a `SetupStub`.
    pub fn setup_changed(
        &self,
        parts: &[crate::record::PartRef],
        model: &broca_protocol::request::ModelHandle,
    ) -> bool {
        let mut sorted = parts.to_vec();
        sorted.sort();
        match &self.setup {
            Some(setup) => setup.parts != sorted || setup.model.as_ref() != Some(model),
            None => true,
        }
    }

    pub fn apply(&mut self, record: &Record) -> Result<(), FoldError> {
        self.apply_at(None, record)
    }

    /// A `RestoreBoundary` may land only once the latest run, if any, is finished and no send
    /// waits in the queue. Shared by the fold and the append's early check so both refuse the
    /// same states.
    pub(crate) fn check_restore_boundary(&self) -> Result<(), FoldError> {
        if self.run.as_ref().is_some_and(|run| run.finished.is_none()) {
            return Err(FoldError::RestoreBoundary("the latest run is unfinished"));
        }
        if !self.queue.is_empty() {
            return Err(FoldError::RestoreBoundary("sends are still queued"));
        }
        Ok(())
    }

    /// The newest message placed before the session enrolled in the current compaction
    /// contract, if it enrolled.
    pub fn enrolled_through(&self) -> Option<u64> {
        self.enrolled
            .as_ref()
            .map(|enrolled| enrolled.through_ordinal)
    }

    /// Whether the session is on the current compaction contract: its latest run started under
    /// a compaction plan version. A session moves onto the contract at the run that enrolls it
    /// and never moves back, so its earlier runs may have started off it. Every reader on the
    /// new storage asks here.
    pub fn on_contract(&self) -> bool {
        self.run
            .as_ref()
            .and_then(|run| run.start.as_ref())
            .is_some_and(|start| start.compaction_plan_version.is_some())
    }

    /// A run's end makes its billing owed, unless the latest run it ends was seeded and never
    /// called a provider; `Billed` settles it. A restore boundary drops what is still owed without
    /// asserting that any of it was paid. Applied before the run fold, which reads the same end.
    fn apply_billing(&mut self, record: &Record) {
        match record {
            Record::RunEnd(end) => {
                let billable = self
                    .run
                    .as_ref()
                    .is_some_and(|run| run.run_id == end.run_id && !run.seeded);
                if billable && !self.billing_owed.contains(&end.run_id) {
                    self.billing_owed.push(end.run_id.clone());
                }
            }
            Record::Billed(billed) => self.billing_owed.retain(|owed| *owed != billed.run_id),
            Record::RestoreBoundary(_) => self.billing_owed.clear(),
            _ => {}
        }
    }

    /// The session's latest sends: a run's start names the current model, an attempt its
    /// request's size and whether it reached the cache, and a step's end the newest step. A restore
    /// boundary clears the pre-restore cache and send evidence so nothing refreshes or rides it.
    fn apply_sends(&mut self, seq: Option<u64>, record: &Record) {
        match record {
            Record::RestoreBoundary(_) => {
                self.last_cache_send = None;
                self.last_cache_attempt_digest = None;
                self.last_send_run = None;
                self.last_send_settings_seq = None;
            }
            Record::RunStart(start) => {
                self.estimate
                    .get_or_insert_with(Estimate::default)
                    .run_model = Some(start.model.clone());
                self.output_attempt_bytes = None;
                self.owner.fold_run_start(start);
            }
            Record::Attempt(attempt) => {
                self.output_attempt_bytes = Some(attempt.request_body_len);
                self.estimate
                    .get_or_insert_with(Estimate::default)
                    .current_request_bytes = Some(attempt.request_body_len);
                if attempt.reached_cache == Some(true) {
                    self.last_cache_attempt_digest = Some(attempt.request_body_sha256);
                    self.last_send_run = Some(attempt.run_id.clone());
                    self.note_send_settings(seq, &attempt.run_id);
                    if let Some(sent_at_ms) = attempt.sent_at_ms {
                        if self
                            .last_cache_send
                            .as_ref()
                            .is_none_or(|latest| sent_at_ms >= latest.sent_at_ms)
                        {
                            self.last_cache_send = Some(CacheSend {
                                sent_at_ms,
                                run_id: attempt.run_id.clone(),
                                requested_ttl_ms: attempt.requested_cache_ttl_ms,
                            });
                        }
                    }
                }
            }
            Record::Warmed(warmed) => {
                // A warm that reached the cache restarts its lifetime; a warm of the source
                // model's cache does so only if it refreshed the newest request that reached
                // the cache.
                let refreshed_newest = warmed.trigger.as_deref() != Some("source_keep_warm")
                    || self
                        .last_cache_attempt_digest
                        .is_none_or(|digest| digest == warmed.request_body_sha256);
                if warmed.reached_cache == Some(true)
                    && refreshed_newest
                    && self
                        .last_cache_send
                        .as_ref()
                        .is_none_or(|latest| warmed.sent_at_ms >= latest.sent_at_ms)
                {
                    self.last_cache_send = Some(CacheSend {
                        sent_at_ms: warmed.sent_at_ms,
                        run_id: warmed.run_id.clone(),
                        requested_ttl_ms: warmed.requested_cache_ttl_ms,
                    });
                }
            }
            Record::StepEnd(step) if step.stopped != Some(true) => {
                self.measure_step(step);
                let estimate = self.estimate.get_or_insert_with(Estimate::default);
                estimate.step_model = estimate.run_model.clone();
                estimate.step_usage = step.usage;
                estimate.step_fallback = (step.fallback.clone()).map(|json| json.parse());
                estimate.stepped = true;
                estimate.previous_request_bytes = estimate.current_request_bytes;
                // In a changed run, a finished step is not evidence that the
                // new model's request reached the cache. Keep that reference
                // until an accepted attempt replaces it.
                if self.last_send_settings_seq.is_none()
                    && self
                        .run
                        .as_ref()
                        .is_none_or(|run| run.model_placement().is_none())
                {
                    self.last_send_run = Some(step.run_id.clone());
                }
            }
            _ => {}
        }
    }

    fn note_send_settings(&mut self, seq: Option<u64>, run_id: &str) {
        self.last_send_settings_seq = seq.filter(|_| {
            self.run
                .as_ref()
                .is_some_and(|run| run.run_id == run_id && run.model_placement().is_some())
        });
    }

    /// The records a send writes, a run start, a queued send and a steer, each carry the send's
    /// title when it had one; the newest such title is the session's.
    fn apply_title(&mut self, record: &Record) {
        let title = match record {
            Record::RunStart(start) => start.title.clone(),
            Record::QueuedSend(send) => receipt_title(
                send.receipt
                    .as_ref()
                    .map(broca_protocol::json::Json::parse)
                    .as_ref(),
            ),
            Record::Steer(steer) => receipt_title(
                steer
                    .receipt
                    .as_ref()
                    .map(broca_protocol::json::Json::parse)
                    .as_ref(),
            ),
            _ => None,
        };
        if title.is_some() {
            self.title = title;
        }
    }

    /// A step's end measures its input when the provider reported it, an attempt's body length
    /// is known and the model that served the measured call is: the model the step was routed
    /// to, else the run's, with a server-side handoff measured on the last model that served it.
    fn measure_step(&mut self, step: &crate::record::StepEnd) {
        let bytes = self.output_attempt_bytes.take();
        let fallback = step
            .fallback
            .as_ref()
            .map(broca_protocol::json::Json::parse);
        let fallback = fallback.as_ref();
        let routed: Option<broca_protocol::request::ModelHandle> = fallback
            .and_then(|fallback| fallback.get("route"))
            .and_then(|route| route.get("model"))
            .and_then(|model| serde_json::from_value(model.clone()).ok());
        let Some(requested) = routed.or_else(|| {
            self.estimate
                .as_ref()
                .and_then(|estimate| estimate.run_model.clone())
        }) else {
            return;
        };
        let served = fallback
            .and_then(|fallback| fallback.get("served_model"))
            .and_then(|model| model.as_str());
        let iterations: Option<Vec<broca_protocol::usage::UsageIteration>> = fallback
            .and_then(|fallback| fallback.get("usage_iterations"))
            .and_then(|iterations| serde_json::from_value(iterations.clone()).ok());
        let measured = broca_protocol::usage::model_usage(
            served.unwrap_or(&requested.model_id),
            step.usage.unwrap_or_default(),
            iterations.as_deref(),
        )
        .last()
        .map(|(model, usage)| {
            (
                *usage,
                broca_protocol::request::ModelHandle::new(&requested.provider_module_id, *model),
            )
        });
        if let (Some((usage, model)), Some(request_bytes)) = (measured, bytes) {
            if let Some(input_tokens) = usage.fill_tokens() {
                self.output_measure = Some(OutputMeasure {
                    input_tokens,
                    request_bytes,
                    model,
                });
            }
        }
    }

    pub(crate) fn check_opening_agent_id(&self, seq: Option<u64>) -> Result<(), FoldError> {
        if self.owner.opening_agent_id.is_some() {
            return Err(FoldError::OpeningAgentId("the opening already has a name"));
        }
        match seq {
            None => Err(FoldError::OpeningAgentId("no ledger sequence")),
            Some(1) if !self.ledger_started && self.open_change.is_none() => Ok(()),
            Some(_) => Err(FoldError::OpeningAgentId("not the first opening")),
        }
    }

    /// Folds `record`, which has `seq` in its log. A pending input remembers the seq of the
    /// record that accepted it, so the copy a boundary places can name it.
    pub fn apply_at(&mut self, seq: Option<u64>, record: &Record) -> Result<(), FoldError> {
        self.apply_ledger(seq, record, false)
    }

    /// Only damaged-log repair may fold a record whose missing predecessor can explain a refusal.
    pub(crate) fn apply_after_ledger_gap(&mut self, record: &Record) -> Result<(), FoldError> {
        assert!(matches!(
            record,
            Record::RunStart(_) | Record::Attempt(_) | Record::QueuedSend(_)
        ));
        self.apply_ledger(None, record, true)
    }

    fn apply_ledger(
        &mut self,
        seq: Option<u64>,
        record: &Record,
        lost_predecessor: bool,
    ) -> Result<(), FoldError> {
        if record.stream() != Stream::Ledger {
            return Err(FoldError::TranscriptRecord(record.name()));
        }
        let opening_agent_id = match record {
            Record::WriterOpened(opened) => opened.opening_agent_id.as_ref(),
            _ => None,
        };
        if opening_agent_id.is_some() {
            self.check_opening_agent_id(seq)?;
        }
        // Checked before any state changes so a refused boundary leaves the fold untouched.
        if matches!(record, Record::RestoreBoundary(_)) {
            self.check_restore_boundary()?;
        }
        self.check_selected_turn_queue(record)?;
        self.check_spend_retry_conflicts(record)?;
        let superseded_submission = match self.check_spend_mode(record) {
            Ok(()) => None,
            Err(FoldError::RefuseSpendLimitMismatch(_)) if lost_predecessor => match record {
                Record::QueuedSend(send) => Some(send.submission_id.as_str()),
                Record::RunStart(_) => None,
                _ => unreachable!("only a queued send or run start can disagree with the queue"),
            },
            Err(error) => return Err(error),
        };
        let pending_prepaid_refusal = if lost_predecessor {
            None
        } else {
            self.check_prepaid_run_transitions(record)?;
            self.check_prepaid_refusal(seq, record)?
        };
        if let Record::StepStart(start) = record {
            self.check_answer_check_start(start)
                .map_err(FoldError::InvalidAnswerCheckStart)?;
        }
        self.check_step_spend_transition(record)?;
        if let Record::StepSpendQuestion(question) = record {
            return self.apply_step_spend_question(question);
        }
        // A delivery takes its send out of the queue; the messages it delivers keep who sent it,
        // and the send's marks.
        let delivered_send = match record {
            Record::Delivery(delivery) => self
                .queue
                .iter()
                .find(|pending| pending.submission_id == delivery.submission_id)
                .map(|pending| {
                    (
                        pending.sender.clone(),
                        pending.request_identity_digest.clone(),
                        pending.message_marks.clone(),
                        pending.send_id.clone(),
                        pending.changed_by.clone(),
                    )
                }),
            _ => None,
        };
        if self.open_change.is_none() {
            self.fold_hold(record);
        }
        if let Some(id) = superseded_submission {
            // A lost removal can explain the requeue. The spending retry check above has
            // already ruled out replacing a bound entry.
            self.remove_queued_submission(id);
        }
        self.ledger_started = true;
        self.apply_queue(record);
        match (record, self.open_change) {
            (Record::ChangeAborted(aborted), Some(open)) if aborted.change == open => {
                self.open_change = None;
                return Ok(());
            }
            (_, Some(_)) => return Err(FoldError::LogClosed(record.name())),
            (Record::ChangeIntent(intent), None) => {
                self.open_change = Some(intent.change);
                return Ok(());
            }
            (Record::ChangeAborted(_), None) => return Err(FoldError::LogClosed(record.name())),
            _ => {}
        }
        match record {
            Record::QueuedAdmission(admission) => return self.apply_queued_admission(admission),
            Record::QueuedSpendRetry(retry) => return self.apply_spend_retry(retry),
            Record::BillingBinding(binding) => {
                binding
                    .check_transition(self.owner.billing_binding(), self.owner.episodes)
                    .map_err(FoldError::BillingBinding)?;
                self.owner.billing_binding = Some(Box::new(binding.clone()));
                return Ok(());
            }
            Record::WriterOpened(_) => {
                if let Some(id) = opening_agent_id {
                    self.owner.opening_agent_id = Some(id.clone());
                }
            }
            Record::SessionAdopted(adopted) => {
                if let Some(opening) = &adopted.opening {
                    let eligible = match opening.import_generation {
                        Some(id) => self.pending_import_generation() == Some(id),
                        None => self.plan.is_none(),
                    };
                    if !eligible || !self.queue.is_empty() {
                        return Err(FoldError::SessionOpening(
                            "the session was already recorded",
                        ));
                    }
                }
                self.owner.fold_opening(adopted)?;
                if let Some(opening) = &adopted.opening {
                    let mut parts = opening.setup.clone();
                    parts.sort();
                    self.setup = Some(SetupInForce { parts, model: None });
                    self.plan = Some(Plan {
                        current: self.owner.opened_plan.clone(),
                        ..Plan::default()
                    });
                }
                if self.retention_policy.is_none() {
                    self.retention_policy.clone_from(&adopted.retention_policy);
                }
            }
            Record::Moved(moved) => self.source_lineage.clone_from(&moved.source_lineage),
            Record::ToolOutcome(outcome) => {
                self.activity_watermark_ms = self
                    .activity_watermark_ms
                    .max(outcome.activity_watermark_ms);
            }
            Record::RunStart(_) | Record::RunEnd(_) => self.undelivered = None,
            Record::Retraction(retraction) if retraction.ended.is_some() => {
                self.undelivered = Undelivered::of(retraction).map(Box::new);
            }
            Record::HarnessFrozen(frozen) => return self.fold_harness_frozen(frozen),
            Record::HarnessThawed(thawed) => return self.fold_harness_thawed(thawed),
            Record::HarnessExported(exported) => return self.fold_harness_exported(exported),
            Record::HarnessHeldResult(saved) => return self.fold_harness_held_result(saved),
            // Admission writes at most one of each; were a second written, the first stands, as
            // it was the one in force when the second was.
            Record::Retention(fact) => match fact.event {
                crate::record::RetentionEvent::Set => {
                    if self.retention_policy.is_none() {
                        self.retention_policy.clone_from(&fact.policy);
                    }
                }
                crate::record::RetentionEvent::Released => {
                    self.released_at_ms.get_or_insert(fact.at_ms);
                }
            },
            Record::View(view) => {
                self.view_accepted = Some(ViewSlot {
                    version: view.version,
                    checksum: view.checksum.clone(),
                });
                if view.version == 1 && self.imported_ids.is_some() && self.move_cut.is_none() {
                    self.move_cut = cut_through(&view.edits.parse());
                }
            }
            Record::RecoveryCut(cut) => {
                if let Some(ordinal) = cut.ordinal {
                    self.transcript_changed = Some(
                        self.transcript_changed
                            .map_or(ordinal, |owed| owed.min(ordinal)),
                    );
                }
                if let Some(version) = cut.history_version {
                    self.history_version = version;
                }
                self.unattributed_risk |= cut.unattributed_risk;
            }
            Record::TranscriptReverted(reverted) => {
                self.transcript_changed = Some(
                    self.transcript_changed
                        .map_or(reverted.ordinal, |owed| owed.min(reverted.ordinal)),
                );
                self.history_version = reverted.history_version;
                if let Some(high) = reverted.tag_high {
                    self.tag_high_water = self.tag_high_water.max(high);
                }
                // The log after an undo starts with copies of the views that still apply, and
                // they set these again. A view it has no copy of can't be rebuilt from there.
                self.view_accepted = None;
                self.view_applied = None;
            }
            Record::CompactionEnrolled(enrolled) => {
                if self.enrolled.is_some() {
                    return Err(FoldError::Enrollment("the session already enrolled"));
                }
                let Some(run) = self.run.as_ref() else {
                    return Err(FoldError::Enrollment("no run start precedes it"));
                };
                self.enrolled = Some(Enrollment {
                    through_ordinal: enrolled.through_ordinal,
                    tag_floor: enrolled.tag_floor,
                    tag_high: enrolled.tag_high,
                    overlay: enrolled.overlay.clone(),
                    run_id: run.run_id.clone(),
                });
                self.tag_high_water = self.tag_high_water.max(enrolled.tag_high);
            }
            Record::ViewApplied(applied) => {
                self.view_applied = Some(AppliedView {
                    step_id: applied.step_id,
                    view: ViewSlot {
                        version: applied.version,
                        checksum: applied.checksum.clone(),
                    },
                });
            }
            _ => {}
        }
        self.check_saved_result_transition(record)?;
        self.apply_sends(seq, record);
        self.apply_model_settings(record);
        self.apply_title(record);
        self.apply_billing(record);
        self.fold_model_wait(record);
        Plan::apply(&mut self.plan, record);
        if let Record::RunStart(start) = record {
            self.run = Some(Run::new(start));
            if let Some(native) = &mut self.native_run {
                *native |= start.seeded != Some(true);
            }
            if self.refusal_schedule != start.refusal_schedule {
                self.refusal_round_started_at_ms = None;
            }
            self.pending_refusal_time = None;
            self.refusal_schedule = start.refusal_schedule.clone();
            if let Some(ids) = &start.imported_ids {
                self.imported_ids = Some(ids.clone());
            }
            let mut parts = start.setup.clone();
            parts.sort();
            self.setup = Some(SetupInForce {
                parts,
                model: Some(start.model.clone()),
            });
            return Ok(());
        }
        if matches!(record, Record::StepStart(_) | Record::Resumed(_)) {
            self.pending_refusal_time = None;
        }
        if let Record::StepRefused(refused) = record {
            // A refusal with a pending credited retry arms nothing: the retry's own step end
            // carries the schedule, and a resume starts the step over on the run's own model.
            if refused.credited != Some(true) {
                self.refusal_round_started_at_ms = active_refusal_round(&refused.schedule)
                    .then_some(refused.ts_ms)
                    .flatten();
                self.refusal_schedule = Some(refused.schedule.clone());
            } else if refused.category.is_some()
                && self
                    .run
                    .as_ref()
                    .is_some_and(|run| run.run_id == refused.run_id)
            {
                // Only the source attempt records the category; a refused retry does not.
                self.pending_refusal_time = refused.ts_ms.map(|at| (refused.step_id, at));
            }
            SessionUsage::record_step(&mut self.session_usage, &refused.run_id, &refused.by_model);
        }
        if let Some(step) = match record {
            Record::StepEnd(step) if step.stopped != Some(true) => Some(step),
            _ => None,
        } {
            SessionUsage::record_step(&mut self.session_usage, &step.run_id, &step.by_model);
            let pending = self.pending_refusal_time.take();
            if let Some(fallback) = step
                .fallback
                .as_ref()
                .map(broca_protocol::json::Json::parse)
            {
                if let Some(next) = fallback
                    .get("refusal_fallback")
                    .filter(|next| !next.is_null())
                {
                    if !active_refusal_round(next) {
                        self.refusal_round_started_at_ms = None;
                    } else if next.get("deferred").and_then(serde_json::Value::as_bool)
                        == Some(true)
                    {
                        // The refused reply stood without a retry. The record that arms it also
                        // starts the idle clock, which has not yet been refreshed by a reply.
                        self.refusal_round_started_at_ms = next
                            .get("idle_since_ms")
                            .and_then(serde_json::Value::as_u64);
                    } else if fallback
                        .pointer("/route/reason")
                        .and_then(serde_json::Value::as_str)
                        == Some("refusal")
                    {
                        // An older uncredited refusal already wrote its new schedule. A pending
                        // credited refusal arms nothing until this step end proves it was served.
                        if let Some((_, at)) = pending.filter(|(id, _)| *id == step.step_id) {
                            self.refusal_round_started_at_ms = Some(at);
                        } else if next.get("category").is_some() {
                            self.refusal_round_started_at_ms = None;
                        }
                    }
                    self.refusal_schedule = Some(next.clone());
                }
            }
        }
        if let Record::Event(event) = record {
            if NOT_FOLDED.contains(&event.name.as_str()) {
                return Err(FoldError::NotFolded(event.name.clone()));
            }
            self.first_protocol_compaction |= event.name.starts_with("compaction_");
        }
        let Some(run) = self.run.as_mut() else {
            return Ok(());
        };
        run.fold_key_search(record);
        if let Record::StepEnd(step) = record {
            run.model_answered(&step.run_id, step.step_id);
        }
        run.fold_last_step(record);
        if let Record::RefreshApplied(applied) = record {
            run.removals.clone_from(&applied.removals);
        }
        if let Record::Attempt(attempt) = record {
            if let Some(pending) = pending_prepaid_refusal {
                run.pending_prepaid_refusal = Some(pending);
            }
            if attempt.run_id == run.run_id {
                if let Some(usage) = attempt.stopped_usage {
                    run.usage.accumulate(&usage);
                }
            }
            if attempt.run_id == run.run_id
                && matches!(
                    attempt.outcome.as_str(),
                    "complete" | "tool_args_trailing_garbage"
                )
            {
                run.step_attempt = Some(StepAttempt {
                    step_id: attempt.step_id,
                    ts_ms: attempt.ts_ms,
                });
            }
        }
        match record {
            Record::Attempt(attempt)
                if attempt.run_id == run.run_id
                    && matches!(
                        attempt.outcome.as_str(),
                        "complete" | "tool_args_trailing_garbage"
                    )
                    && !attempt
                        .billing
                        .as_ref()
                        .is_some_and(|billing| billing.parse()["reservation"]["warm"] == true) =>
            {
                run.step_request = Some(StepRequest {
                    step_id: attempt.step_id,
                    sent_at_ms: attempt.sent_at_ms,
                });
            }
            Record::Warmed(warmed)
                if warmed.run_id == run.run_id
                    && run
                        .step_request
                        .as_ref()
                        .is_some_and(|request| request.step_id == warmed.step_id) =>
            {
                run.step_request = None;
            }
            _ => {}
        }
        match record {
            // Older writers could place copies before the quota replay's start. Honor those
            // placements when reopening one of their logs.
            Record::Input(input)
                if run.account_limit_pause.is_some()
                    && input.run_id == run.run_id
                    && matches!(
                        input.placement,
                        crate::record::Placement::Steer
                            | crate::record::Placement::Delivered
                            | crate::record::Placement::DeliveredTurnSystem
                    ) =>
            {
                if let Some(seq) = input.receipt_seq {
                    run.pending_steers
                        .retain(|pending| pending.seq != Some(seq));
                }
            }
            Record::StepStart(start) => {
                if start.answer_check == Some(true) {
                    run.answer_check_step = Some(start.step_id);
                }
                let keeps_waiting = run.next_start_keeps_waiting();
                // A repeated start can name the same message and list the steers it did not
                // place. The next step, not this dispatch of the existing step, takes those steers.
                let repeats_with_waiting_steers = start.run_id == run.run_id
                    && run.provider_call_started
                    && run.completed_steps.checked_add(1) == Some(start.step_id)
                    && start.mid.is_some()
                    && start.mid == run.step_mid
                    && !start.steers.is_empty()
                    && start.steers.iter().all(|steer| steer.mid.is_none());
                let replaying_reminder = run.answer_check_step == Some(start.step_id)
                    && run.completed_steps.checked_add(1) == Some(start.step_id);
                run.step_request = None;
                run.step_attempt = None;
                run.step_mid = start.mid.clone();
                run.client_step = start.started_at_ms.map(|_| true);
                run.warms.clear();
                run.provider_call_started = true;
                // A quota replay restarts the attempt but leaves pending input for the next new
                // step. Older readers clear that input on every start, even this replay's.
                // A reminder goes out unchanged; a steer that arrived meanwhile waits for the
                // next ordinary step so it is never placed with an optional request.
                if !keeps_waiting && !replaying_reminder && !repeats_with_waiting_steers {
                    run.pending_steers.clear();
                }
                run.account_limit_pause = None;
                run.paused = None;
                run.natural_end = None;
            }
            Record::StepEnd(step) if step.stopped != Some(true) => {
                run.output_cap = None;
                run.refused_step = None;
                let usage = step.total_usage.or(step.usage).unwrap_or_default();
                run.usage.accumulate(&usage);
                run.last_step_usage = Some(usage);
                run.retries_used = run.retries_used.saturating_add(step.retries_used);
                run.last_finish_reason = step.finish_reason;
                run.completed_steps += 1;
                run.tool_call_count += u64::from(step.call_count);
                run.budget.finalize_pending = false;
                if step.budget_finalize == Some(true) {
                    run.open_batch = None;
                    run.natural_end = Some(NaturalEnd {
                        stop: None,
                        extendable: false,
                    });
                } else if step.call_count > 0 {
                    if run
                        .open_batch
                        .as_ref()
                        .is_some_and(OpenBatch::holds_call_evidence)
                    {
                        return Err(FoldError::OverlappingBatch);
                    }
                    run.open_batch = None;
                    run.natural_end = None;
                } else {
                    run.natural_end = Some(NaturalEnd {
                        stop: (step.stop_met == Some(true)).then_some(RunFinishReason::Completed),
                        extendable: step.limiting_stop_met != Some(true),
                    });
                }
                run.step_spend_question = None;
            }
            Record::BatchStart(batch) => {
                if run
                    .open_batch
                    .as_ref()
                    .is_some_and(OpenBatch::holds_call_evidence)
                {
                    return Err(FoldError::OverlappingBatch);
                }
                run.open_batch = Some(OpenBatch {
                    batch_id: batch.batch_id.clone(),
                    step_id: batch.step_id,
                    results_mid: batch.mid.clone(),
                    calls: batch
                        .planned
                        .iter()
                        .map(|id| Call {
                            id: id.clone(),
                            intent: false,
                            held: None,
                            key: None,
                            held_reply: None,
                            args: None,
                            routed: false,
                            terminal: None,
                            wake_at_ms: None,
                            slept_from_ms: None,
                            display_fact: None,
                            outcome_call_key: None,
                            schema_pin: None,
                            legacy_answered: None,
                            saved_held_result: None,
                        })
                        .collect(),
                });
            }
            Record::ToolIntent(intent) => {
                if let Some(batch) = run.open_batch.as_mut() {
                    let same_batch =
                        run.run_id == intent.run_id && batch.batch_id == intent.batch_id;
                    for (copy, call) in batch
                        .calls
                        .iter_mut()
                        .filter(|c| c.id == intent.tool_call_id)
                        .enumerate()
                    {
                        if call.saved_held_result.is_some() {
                            return Err(FoldError::HarnessHeldResult(
                                "the saved call was dispatched again",
                            ));
                        }
                        call.intent = true;
                        call.key = intent.call_key.clone();
                        if copy == 0 && same_batch {
                            call.schema_pin.clone_from(&intent.schema_pin);
                        }
                        call.args = intent.args.clone();
                        call.wake_at_ms = intent.wake_at_ms;
                        call.slept_from_ms = intent.wake_at_ms.and(intent.dispatched_at_ms);
                        if intent.tool_route.is_some() {
                            call.routed = true;
                            break;
                        }
                    }
                }
            }
            Record::ToolHeld(held) => {
                if let Some(batch) = run.open_batch.as_mut() {
                    for call in batch.calls.iter_mut().filter(|c| c.id == held.tool_call_id) {
                        if call
                            .saved_held_result
                            .as_ref()
                            .is_some_and(|saved| !held_result::matches_hold(held, saved))
                        {
                            return Err(FoldError::HarnessHeldResult(
                                "the saved call's held identity changed",
                            ));
                        }
                        call.held = Some(held.sequential);
                        call.held_reply = Some(held.clone());
                        if call.routed {
                            break;
                        }
                    }
                }
            }
            Record::ToolOutcome(outcome) => {
                if let Some(batch) = run.open_batch.as_mut() {
                    batch.record_display_outcome(run.run_id == outcome.run_id, outcome);
                    if let Some(call) = batch.first_open(&outcome.tool_call_id) {
                        if let Some(saved) = &call.saved_held_result {
                            held_result::check_terminal(saved, outcome)?;
                        }
                        call.terminal = Some(outcome.outcome);
                        call.saved_held_result = None;
                        // A call answered without a dispatch intent has its key on its outcome.
                        if call.key.is_none() {
                            call.key.clone_from(&outcome.call_key);
                        }
                    }
                }
                // A live outcome_unknown result settled the call. Unlike a stop or crash
                // close-out, it does not bar resuming the run from that recorded result.
                if outcome.outcome == CallOutcome::Unknown
                    && outcome.reason.as_deref() != Some("outcome_unknown")
                {
                    run.unknown.push(outcome.tool_call_id.clone());
                }
            }
            Record::BatchEnd(_) => {
                let closed = run
                    .open_batch
                    .as_ref()
                    .is_some_and(|batch| batch.calls.iter().all(|call| call.terminal.is_some()));
                if closed {
                    if let Some(reason) = run.open_batch.as_ref().and_then(OpenBatch::hard_stop) {
                        run.hard_stopped = Some(reason);
                    }
                    run.open_batch = None;
                }
            }
            // Replay keeps the latest decision for a run that is still going.
            Record::CeilingDecided(decided) if run.finished.is_none() => {
                run.context_ceiling = decided.detail.clone();
            }
            // The refused call was billed and counts toward the run. A refusal whose credited
            // retry was pending leaves the step to start over on the run's own model: the
            // credit was only in memory.
            Record::StepRefused(refused) if refused.run_id == run.run_id => {
                run.usage.accumulate(&refused.usage);
                if refused.credited != Some(true) {
                    run.refused_step = Some(refused.step_id);
                }
            }
            Record::StructuredDowngraded(downgraded) if downgraded.run_id == run.run_id => {
                run.structured_downgraded = true;
            }
            Record::AuthRefrozen(refrozen) if refrozen.run_id == run.run_id => {
                if run
                    .pending_prepaid_refusal
                    .as_ref()
                    .is_some_and(|pending| pending.matches_refreeze(&refrozen.auth_selection))
                {
                    run.pending_prepaid_refusal = None;
                }
            }
            Record::Warmed(warmed)
                if warmed.run_id == run.run_id
                    && (warmed.trigger.as_deref() == Some("keep_warm")
                        || (warmed.trigger.as_deref() == Some("source_keep_warm")
                            && run.client_step == Some(true))) =>
            {
                run.warms.push(WarmSpend {
                    step_id: warmed.step_id,
                    reached_cache: warmed.reached_cache == Some(true),
                    usage: warmed.usage,
                    billing: (warmed.billing.clone()).map(|json| json.parse()),
                    ttl_ms: warmed.ttl_ms,
                });
            }
            Record::OutputCapLowered(lowered) => {
                run.output_cap = Some(OutputCap {
                    step_id: lowered.step_id,
                    max_output_tokens: lowered.max_output_tokens,
                });
            }
            Record::CancelRequest(cancel) => {
                if cancel.run_id == run.run_id && run.finished.is_none() {
                    if run.cancel != Some(CancelPoint::Now) {
                        run.cancel = Some(cancel.at);
                    }
                    if run.cancel_reason.is_none() {
                        run.cancel_reason.clone_from(&cancel.reason);
                    }
                }
            }
            Record::Steer(steer) => {
                let receipt = steer
                    .receipt
                    .as_ref()
                    .map(broca_protocol::json::Json::parse);
                run.pending_steers.push(PendingInput {
                    send_id: receipt_string(receipt.as_ref(), "send_id"),
                    seq,
                    placement: crate::record::Placement::Steer,
                    messages: steer.input.clone(),
                    written_at_ms: steer.written_at_ms,
                    tags_v1: steer.tags_v1.clone(),
                    submission_id: None,
                    sender: receipt_module(
                        receipt.as_ref().and_then(|receipt| receipt.get("sent_by")),
                    ),
                    request_identity_digest: receipt_string(
                        receipt.as_ref(),
                        "request_identity_digest",
                    ),
                    media: steer.media.clone(),
                    message_marks: steer.message_marks.clone(),
                    named_speaker: crate::record::marks_name_speaker(steer.message_marks.as_ref()),
                    kept_notice: crate::record::marks_kept_notice(steer.message_marks.as_ref()),
                    changed_by: receipt_changed_by(receipt.as_ref()),
                });
            }
            Record::Delivery(delivery) if !delivery.input.is_empty() => {
                let (sender, request_identity_digest, message_marks, send_id, changed_by) =
                    delivered_send.unwrap_or_default();
                run.pending_steers.push(PendingInput {
                    send_id,
                    seq,
                    placement: if delivery.mode == "turn_system" {
                        crate::record::Placement::DeliveredTurnSystem
                    } else {
                        crate::record::Placement::Delivered
                    },
                    messages: delivery.input.clone(),
                    written_at_ms: delivery.written_at_ms,
                    tags_v1: delivery.tags_v1.clone(),
                    submission_id: Some(delivery.submission_id.clone()),
                    sender,
                    request_identity_digest,
                    // A delivery names no stored media of its own. The loop writes one only for an
                    // ordered send, which a session in the session store doesn't take yet.
                    media: Vec::new(),
                    named_speaker: crate::record::marks_name_speaker(message_marks.as_ref()),
                    kept_notice: crate::record::marks_kept_notice(message_marks.as_ref()),
                    message_marks,
                    changed_by,
                })
            }
            Record::BudgetFire(fire) => match fire.firing {
                BudgetFiring::Nudge => {
                    if let Some(index) = fire.nudge_index {
                        run.budget.nudges_fired.push(index);
                    }
                }
                BudgetFiring::Finalize => {
                    run.budget.finalize_fired = true;
                    run.budget.finalize_pending = true;
                }
            },
            Record::RunEnd(end) => {
                run.clear_model_change();
                run.step_spend_question = None;
                run.account_limit_pause = None;
                run.pending_prepaid_refusal = None;
                run.finished = Some(end.reason);
                run.retries_used = end.retries_used;
                run.pending_steers.clear();
                run.paused = None;
                run.end_error = (end.error.clone()).map(|json| json.parse());
                run.end_usage = end.usage;
            }
            Record::Pause(pause) => {
                run.account_limit_pause = (pause.account_limit.clone()).map(|json| json.parse());
                run.paused = Some(pause.reason);
                run.finished = None;
                run.end_error = (pause.error.clone()).map(|json| json.parse());
                run.end_usage = None;
            }
            Record::Retraction(retraction)
                if retraction.failure.is_some()
                    && (retraction.ended.is_none() || run.finished.is_some()) =>
            {
                // A send that failed admission ends as a run of its own with no step, so the
                // latest step's finish reason no longer describes the latest run. One that ended
                // undelivered while this run was still open leaves this run the latest.
                run.last_finish_reason = None;
            }
            _ => {}
        }
        Ok(())
    }
}

impl Run {
    /// The latest open search is evidence, not a change to the run's selection.
    pub fn key_search(&self) -> Option<&crate::record::KeySearch> {
        self.key_search.as_deref()
    }

    fn fold_key_search(&mut self, record: &Record) {
        let closed_by = match record {
            Record::KeySearch(search)
                if search.run_id == self.run_id && self.finished.is_none() =>
            {
                if self
                    .step_spend_question()
                    .is_some_and(|question| question.precheck_for(search))
                {
                    self.step_spend_question = None;
                }
                self.key_search = Some(search.clone());
                return;
            }
            Record::AuthRefrozen(row) => &row.run_id,
            // An unanswered question survives a spending wait or a process restart.
            Record::Pause(row)
                if !matches!(
                    row.reason,
                    PauseReason::SpendCheck | PauseReason::SpendingUnsettled | PauseReason::Restart
                ) =>
            {
                &row.run_id
            }
            Record::Attempt(row) => &row.run_id,
            Record::RunEnd(row) => &row.run_id,
            _ => return,
        };
        if *closed_by == self.run_id {
            self.key_search = None;
        }
    }
}

#[cfg(test)]
mod tests;

//! The records a session log holds, split into two streams.
//!
//! - **Transcript:** the entries of the conversation, as the model sees them: inputs, assistant
//!   output, tool replies, text delivered with a reply, and the setup stub marking a setup change.
//!   A revert can cut the transcript.
//! - **Ledger:** what happened: runs, steps, model attempts, tool dispatches and their outcomes.
//!   The ledger is never reverted, because money spent and side effects done stay true.
//!
//! A *fold* is the code that rebuilds a session's state by reading its records in order: the
//! conversation fold reads the transcript, and the operational fold reads the ledger. Each record
//! carries what its own stream's fold needs, so the two folds never read each other.
//!
//! Kind numbers are stored in every frame header and must never be reused. Transcript kinds use
//! 1-63 and ledger kinds 64 and up, so a kind number alone names its stream.
//!
//! Some members are **owned payloads**: JSON values whose structure belongs to the component
//! that reads them (the provider's frozen render config, the vault's auth selection, billing
//! envelopes). The store carries them without interpreting them. Everything the store or its
//! folds read is a typed field.
//!
//! This is the first slice of the record set: the kinds that carry nearly all of a session's bytes
//! and that loading and appending exercise. The remaining kinds (queue, approvals, held calls,
//! compaction, policy waits, recovery) are added as their folds are built.

use broca_protocol::caller::{PauseReason, RunFinishReason};
use broca_protocol::content::{FinishReason, Message, ToolResult};
use broca_protocol::ids::{MessageId, ToolCallId};
use broca_protocol::request::ModelHandle;
use broca_protocol::tags::ReplyCleaning;
use broca_protocol::usage::Usage;
use serde::{Deserialize, Serialize};

use crate::codec::{
    put_varint, DecodeError, DecodeErrorKind, Digest, Message as CodecMessage, Raw, Value, Wire,
};
use crate::interned::{Interned, SharedJson};
use crate::{message, values};

mod account_wait;
mod billing_binding;
mod harness_move;
mod model_change;
mod model_choice;
mod opening_agent_id;
mod outcome_display;
mod queued_admission;
mod queued_spend_retry;
mod refuse_spend_limit;
mod selected_turn;
mod session_hold;
mod setup_refs;
mod step_spend;
mod tool_removals;
pub(crate) use account_wait::validate_account_opt_in;
pub use account_wait::{AccountWait, AccountWaitParty, AccountWaitReason};
pub use billing_binding::BillingBinding;
use broca_protocol::session_change::ToolRemoval;
pub(crate) use harness_move::validate_held_result;
pub(crate) use harness_move::{validate_exported, validate_move_keys};
pub use harness_move::{
    HarnessExported, HarnessFrozen, HarnessHeldResult, HarnessPackage, HarnessThawed,
    HookedHeldResult,
};
pub(crate) mod key_search;
pub use key_search::{
    AuthReplaced, KeySearch, KeySearchGrant, KeySearchLimit, KeySearchOutcome, KeySearchStage,
};
pub(crate) use model_change::ReplacedSettings;
pub use model_change::{ModelChange, ModelChangePhase, RunSettings};
pub use model_choice::{ModelFollow, ModelMoment, ModelTiming};
pub use opening_agent_id::{InvalidOpeningAgentId, OpeningAgentId};
pub use queued_admission::QueuedAdmission;
pub use queued_spend_retry::QueuedSpendRetry;
pub(crate) use refuse_spend_limit::{record_spend_mode, validate_spend_mode};
pub use selected_turn::{IDLE_SERVICE_TIER_LEVEL, SERVICE_TIER_LEVEL};
pub(crate) use session_hold::validate_hold_reason;
pub use session_hold::SessionHold;
pub use setup_refs::{SetupParts, HOOKS_MANIFEST};
pub use step_spend::{StepSpendPhase, StepSpendQuestion, StepSpendQuestionInput, StepSpendTerms};
use tool_removals::{moved_subject, validate_refresh_applied};
pub(crate) use tool_removals::{validate_plan_notes, validate_removals};

/// Which stream a record belongs to. Stored in every frame header.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum Stream {
    Transcript,
    Ledger,
}

impl Value for RunFinishReason {
    const WIRE: Wire = Wire::Varint;
    const NAME: &'static str = "RunFinishReason";
    fn write(&self, out: &mut Vec<u8>) {
        let n: u64 = match self {
            RunFinishReason::Completed => 1,
            RunFinishReason::MaxSteps => 2,
            RunFinishReason::BudgetExhausted => 3,
            RunFinishReason::ContextCeiling => 4,
            RunFinishReason::Cancelled => 5,
            RunFinishReason::Interrupted => 6,
            RunFinishReason::Error => 7,
            RunFinishReason::TransformUnavailable => 8,
        };
        put_varint(out, n);
    }
    fn read(raw: Raw<'_>) -> Result<Self, DecodeError> {
        let n = u64::read(raw).map_err(|e| DecodeError::new(Self::NAME, e.kind))?;
        Ok(match n {
            1 => RunFinishReason::Completed,
            2 => RunFinishReason::MaxSteps,
            3 => RunFinishReason::BudgetExhausted,
            4 => RunFinishReason::ContextCeiling,
            5 => RunFinishReason::Cancelled,
            6 => RunFinishReason::Interrupted,
            7 => RunFinishReason::Error,
            8 => RunFinishReason::TransformUnavailable,
            other => {
                return Err(DecodeError::new(
                    Self::NAME,
                    DecodeErrorKind::UnknownVariant(other),
                ))
            }
        })
    }
}

// Transcript records.

values! {
    /// How an input entry reached the conversation.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
    pub enum Placement {
        /// The run's own input, from the send that started it.
        1 RunInput,
        /// A steer, placed at a step boundary of a running run.
        2 Steer,
        /// A queued send delivered into a running run as a user message (delivery mode `steer`).
        3 Delivered,
        /// The caller's text placed when a tool-call budget threshold fired.
        4 BudgetNudge,
        /// History imported from another harness's log.
        5 Imported,
        /// A queued send delivered as a turn-scoped system entry (delivery mode `turn_system`).
        6 DeliveredTurnSystem,
        /// Written by a recovery that may have lost records (see `session::recover`): storage
        /// damage removed records, and actions near the end may have run unrecorded.
        7 DamageNotice,
        /// The runner's answer-check reminder, placed within the same run as its last reply.
        8 AnswerCheck,
    }
}

pub(crate) mod answer_check;

message! {
    /// Who delivered an entry a person didn't type: a module or the runner, and the plan template
    /// it was rendered from.
    #[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize)]
    pub struct Notice {
        1 req sender: String,
        2 opt template: String,
        /// Present only on the runner's stored answer-check reminder.
        #[serde(skip_serializing_if = "Option::is_none")]
        3 opt [must] answer_check: bool,
    } => answer_check::decode_notice
}

message! {
    /// One message placed into the conversation that the model didn't write: user input,
    /// system or turn-scoped system text, a steer, a delivered send, a budget nudge.
    #[derive(Debug, Clone, PartialEq, Serialize)]
    pub struct Input {
        1 req run_id: String,
        2 req placement: Placement,
        /// Shared with the conversation fold, which places this message.
        3 req message: std::sync::Arc<Message>,
        4 opt written_at_ms: u64,
        5 opt submission_id: String,
        6 opt notice: Notice,
        /// The part numbers a run frozen under runner tags v1 stamped on this message. Runs
        /// frozen later compute their numbers from the transcript and leave this absent.
        7 opt tags_v1: serde_json::Value,
        /// For a message accepted before it was placed (a steer, or a queued send delivered
        /// into a running run): the seq of the ledger record that accepted it. It arrives
        /// while a step runs and is placed at the next step boundary, so the two are apart.
        8 opt receipt_seq: u64,
        /// Opaque payloads removed when the record left the open log (see `prune`).
        9 rep [must] pruned: crate::prune::PrunedOpaque,
        /// Where the bytes of each medium the message carries are stored: a media block, or a
        /// media part of a tool result in it. Only an imported message carries any. A reader
        /// that renders the message needs them, so a record carrying any is refused by a reader
        /// that doesn't know the field.
        10 rep [must] media: InputMedia,
    } => answer_check::decode_input
}

message! {
    /// The stored bytes of one medium of an input message, stored as a tool result's are (see
    /// [`MediaObject`]).
    #[derive(Debug, Clone, PartialEq, Eq, Serialize)]
    pub struct InputMedia {
        /// The message's content block holding the medium.
        1 req block: u32,
        /// For a medium inside a tool result block: its position in the result's parts.
        2 opt part: u32,
        /// The open log the object was written under.
        3 req log: crate::codec::Id128,
        4 req generation: crate::codec::Id128,
        5 req seq: u64,
    }
}

message! {
    /// The stored bytes of one medium of a message accepted before it is placed: a queued send's
    /// or a steer's. The object is written under the accepting record, as an input message's is
    /// (see [`InputMedia`]), and the message's copy in the transcript points at the same object.
    #[derive(Debug, Clone, PartialEq, Eq, Serialize)]
    pub struct SendMedia {
        /// The message's position in the record's messages.
        1 req message: u32,
        /// The message's content block holding the medium.
        2 req block: u32,
        /// For a medium inside a tool result block: its position in the result's parts.
        3 opt part: u32,
        /// The open log the object was written under.
        4 req log: crate::codec::Id128,
        5 req generation: crate::codec::Id128,
        6 req seq: u64,
    }
}

message! {
    /// One model step's assistant message: text, reasoning and tool calls, with the model that
    /// produced it as the message's origin.
    #[derive(Debug, Clone, PartialEq, Serialize)]
    pub struct Assistant {
        1 req run_id: String,
        2 req step_id: u64,
        3 req provider_message_id: MessageId,
        /// Shared with the conversation fold, which places this message.
        4 req message: std::sync::Arc<Message>,
        /// The step's usage, which `session.entries` returns with the entry. The ledger's
        /// `StepEnd` carries it too, for run totals: each fold reads only its own stream.
        5 opt usage: Usage,
        6 opt written_at_ms: u64,
        /// When the last content arrived, from which the entry's `completed_at` comes.
        7 opt last_content_at_ms: u64,
        8 opt tags_v1: serde_json::Value,
        /// The run's last step, taken after its tool-call budget asked the model to finish. Any
        /// calls in it are never run, so the message enters the conversation without them; the
        /// record keeps them as the model wrote them.
        9 opt budget_finalize: bool,
        /// Opaque payloads removed when the record left the open log (see `prune`). A record
        /// carrying any must be rendered without its opaque parts.
        10 rep [must] pruned: crate::prune::PrunedOpaque,
        /// The positions, among the message's content blocks, of the reasoning blocks a Claude
        /// refusal fallback model wrote rather than the run's own model: every reasoning block of
        /// a step a fallback target answered, and those a fallback target added to a refused
        /// answer it continued. Requests back to the run's own model leave such a block out
        /// wherever the run's own reasoning comes before it in the same turn, so a reader that
        /// doesn't know the field would render those requests differently. Empty on every other
        /// message, which then keeps the bytes it had before the field existed.
        #[serde(skip_serializing_if = "Vec::is_empty")]
        11 rep [must] fallback_reasoning: u32,
    }
}

message! {
    /// The result the model sees for one tool call: real output, or a synthetic result for a
    /// call that was refused, never sent, or whose outcome is unknown. Every call of a step gets
    /// exactly one, so the conversation fold knows a step is complete from the transcript alone.
    #[derive(Debug, Clone, PartialEq, Serialize)]
    pub struct ToolReply {
        1 req run_id: String,
        /// The batch the call ran in. Absent only on a closing result that named no batch: an
        /// approval's closing result, or a recovery close-out written before batches were named.
        2 opt batch_id: String,
        3 req result: ToolResult,
        4 opt finished_at_ms: u64,
        5 opt tags_v1: serde_json::Value,
        /// Where the bytes of each media part of `result` are stored. A reader that renders the
        /// result needs them, so a record carrying any is refused by a reader that doesn't know
        /// the field.
        6 rep [must] media: MediaObject,
    }
}

message! {
    /// The stored bytes of one media part: an append object, named by the record that first
    /// named it (`log`, `generation`, `seq`) and a keyed hash of the bytes' digest. A later record
    /// naming the same bytes while that object is in the open log points at the same object.
    #[derive(Debug, Clone, PartialEq, Eq, Serialize)]
    pub struct MediaObject {
        /// The media part's position in the result's parts.
        1 req part: u32,
        /// The open log the object was written under.
        2 req log: crate::codec::Id128,
        3 req generation: crate::codec::Id128,
        4 req seq: u64,
    }
}

message! {
    /// Text delivered with a tool result after the call returned, rendered after that result.
    #[derive(Debug, Clone, PartialEq, Serialize)]
    pub struct ResultAppend {
        1 req run_id: String,
        2 req tool_call_id: ToolCallId,
        3 req text: String,
        4 opt notice: Notice,
        5 opt written_at_ms: u64,
        /// The id of the send whose text this is, which reads serve beside the text. A reader
        /// that doesn't know the field would serve the text without it, so it is
        /// must-understand.
        6 opt [must] send_id: String,
        /// The ride envelope (llm-runner 0.8.11): the carrying call's key, the sender and the
        /// forms the send allowed, fixed when the text was delivered. Text with an envelope is
        /// a ride: it is never joined into the stored result, and every request renders it
        /// after the result through the runner's own ride rules. Text without one was delivered
        /// before envelopes existed and keeps its historical rendering. A reader that doesn't
        /// know the field would render a ride the old way, so it is must-understand.
        7 opt [must] ride: RideEnvelope,
    } => answer_check::decode_result_append
}

values! {
    /// How a ride renders. Only the append form is ever recorded: broca never renders a ride
    /// as system text.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
    pub enum RideForm {
        1 Append,
    }
}

message! {
    /// What a ride carries besides its text and its send's id.
    #[derive(Debug, Clone, PartialEq, Eq, Serialize)]
    pub struct RideEnvelope {
        /// The key of the tool call whose result carries the ride, recorded at delivery and
        /// never looked up again: a call id can repeat in a session, a key can't.
        1 req call_key: String,
        /// The module that sent it, or `broca`.
        2 req sender: String,
        /// The send's delivery list restricted to `tool_result` and `turn_system`, in order.
        3 rep forms: String,
        4 req form: RideForm,
        /// The agent the sending module spoke for (llm-runner's `SpeaksFor` JSON), which reads
        /// serve on the ride's notice. A reader that doesn't know the field would serve the
        /// notice without it, so it is must-understand.
        5 opt [must] speaks_for: serde_json::Value,
        /// True, and present, exactly when `speaks_for` names its speaker (llm-runner's
        /// `SpeaksFor.name`, a display name). It carries nothing a reader uses: the name is in
        /// `speaks_for`. Its must-understand bit makes a reader that predates speaker names refuse the
        /// record rather than serve the speaker without its name. Absent otherwise, so a record
        /// without a name keeps the bytes it had before names existed.
        6 opt [must] named_speaker: bool,
    }
}

message! {
    /// Token counts the provider reported for the request that produced an assistant entry, as
    /// `session.entries` serves them. Absent means not reported, never zero.
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
    pub struct StepUsage {
        1 opt prompt_tokens: u64,
        2 opt cache_read_tokens: u64,
        3 opt cache_write_tokens: u64,
        4 opt output_tokens: u64,
        5 opt reasoning_tokens: u64,
    }
}

message! {
    /// A compaction view, named by its version and checksum.
    #[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize)]
    pub struct ViewRef {
        1 req version: u64,
        2 req checksum: String,
    }
}

message! {
    /// A note a send delivered riding on one of a tool results message's results, as
    /// `session.read` serves it among the message's display facts (llm-runner's `NoticeFact`).
    #[derive(Debug, Clone, PartialEq, Eq, Serialize)]
    pub struct RideNotice {
        /// The result's position among the message's results: its call's position among the
        /// tool calls of the assistant message before it.
        1 req part: u32,
        2 req send_id: String,
        /// The module that sent it, or `broca`.
        3 req sender: String,
        /// The key of the call whose result carries it.
        4 req call_key: String,
        /// The text the send delivered, without the blank line that separates it from the
        /// result when it is rendered.
        5 req text: String,
        /// The agent the sending module spoke for, as the ride's envelope recorded it
        /// (llm-runner's `SpeaksFor` JSON). A reader that doesn't know the field would serve the
        /// notice without it, so it is must-understand.
        6 opt [must] speaks_for: serde_json::Value,
        /// True, and present, exactly when `speaks_for` names its speaker (llm-runner's
        /// `SpeaksFor.name`, a display name). It carries nothing a reader uses: the name is in
        /// `speaks_for`. Its must-understand bit makes a reader that predates speaker names refuse the
        /// record rather than serve the speaker without its name. Absent otherwise, so a record
        /// without a name keeps the bytes it had before names existed.
        7 opt [must] named_speaker: bool,
    }
}

message! {
    /// What `session.entries` serves about one conversation message besides the message itself,
    /// decided when the message was placed and never derived again. Written right after the
    /// record that places the message (or, for an assistant message still waiting for its tool
    /// results, the record that reserves its ordinal), in the same batch. A later `EntryFacts`
    /// for the same ordinal replaces it. Content-free but for the reasoning summaries and ride
    /// notices reads show: delivered text itself stays in its `ResultAppend`, and a notice
    /// repeats it so a read of the message needs no other record.
    #[derive(Debug, Clone, PartialEq, Serialize)]
    pub struct EntryFacts {
        /// The message's place in the whole conversation, counting from 1.
        1 req ordinal: u64,
        /// When the message was written. On a session on the current compaction contract it is
        /// always set and never moves later than an earlier entry's: a message without its own
        /// time takes the newest earlier entry's, as `session.entries` serves it. Off the
        /// contract it is the message's own time, absent when it has none, as `session.read`
        /// serves it there.
        2 opt written_at_ms: u64,
        /// The part number before this message's first numbered part: its parts take the
        /// numbers after it, in order.
        3 req tag_base: u64,
        /// Held once by the session for every message that names the same (see `interned`), as
        /// are its run, how it was delivered, its sender and its Rich UI stamp.
        4 opt notice: Interned<Notice>,
        5 opt usage: StepUsage,
        /// The compaction view in force when the model wrote this message.
        6 opt generated_under: Interned<ViewRef>,
        /// A model step wrote it, so its completion time is `written_at_ms` once every tool call
        /// it made has a result. False for an assistant message that came in as caller input.
        7 req native: bool,
        /// Whether the run's requests render part numbers, and clean them out of the model's
        /// replies. Frozen per run; kept here so a message renders without its run's start.
        8 req render_tags: bool,
        9 req clean_reply: bool,
        /// The message's id, which never repeats in the session, across reverts. A message
        /// converted from the old log format keeps its id. A new message's id is minted from
        /// the writer generation and the seq this record takes (`Session::message_id`).
        10 req mid: String,
        /// The run that placed the message. Absent when no run owns it, such as an imported
        /// seed. `session.read` names it as the message's run.
        11 opt run_id: Interned<str>,
        /// When the message was accepted, as `session.read` serves it. An input, steer or
        /// delivered send takes its send's acceptance time, kept across a queue. An assistant
        /// message takes the send time of its step's last complete attempt, not counting a warm
        /// request. A tool result message has none.
        12 opt created_at_ms: u64,
        /// How a delivered send reached the conversation, as `session.read` names it beside the
        /// message's run: `steer` or `turn_system` for the messages it placed, `idle_start` for
        /// the input of a run it started, `tool_result` for the tool result message it rode
        /// on. A steer that wasn't queued, and every other message, has none.
        13 opt delivery_mode: Interned<str>,
        /// For a send that rode on a tool result: the call whose result carried it.
        14 opt delivery_tool_call_id: Interned<str>,
        /// The `client_message_id` of the send that placed the message, as `session.read`
        /// serves it in the message's display facts.
        15 opt client_message_id: String,
        /// The attested module id of whoever sent the message, as recorded at its send.
        16 opt sender: Interned<str>,
        /// The send's display marks, as llm-runner's `MessageMarks` JSON: `speaks_for` and a
        /// true `notice`. Held once per process for every message with the same marks.
        17 opt marks: SharedJson,
        /// For a message converted from the old log format without lineage, reads do not serve
        /// the display facts that an `include_display_facts` read adds. Absent for every
        /// message broca places itself.
        18 opt no_display_facts: bool,
        /// For an assistant message: the summaries its reasoning blocks carry, in the order of
        /// its content blocks, as `session.read` serves them with display facts. Recorded when
        /// the message is placed because a seal prunes the encrypted reasoning they are read
        /// from. Absent when it has none.
        19 rep reasoning_summaries: ReasoningSummary,
        /// For an assistant message a run placed: the Rich UI stamp the run's plan froze, which
        /// `session.read` serves on it with `include_rich_ui`. Recorded here so a read finds it
        /// without looking up the run's start. Absent when the run's plan has none.
        20 opt rich_ui: Interned<RichUi>,
        /// The highest part number the runner's own numbering (llm-runner's tags: stamped on a
        /// v1 run's records, computed by `broca_protocol::tags::number_message` from each later
        /// run's checkpoint) shows before this message. The message's numbered parts take the
        /// numbers after it, under its run's rules. The current read attaches this numbering to
        /// each message, and output references resolve a reply's `$$tc(N)` against it; on the
        /// compaction contract the model is shown `tag_base`'s numbering instead. Absent on
        /// sessions written before it was recorded.
        21 opt runner_tag_base: u64,
        /// On a session converted from a log whose compaction provider spoke the first
        /// compaction protocol only: the seq of that log's view event (`compaction_view_applied`,
        /// kept whole as a ledger event) in force when the model step that wrote this message
        /// sent its request, which output references check a named part against. Absent when no
        /// such view had applied; the run loop never writes first-protocol views.
        22 opt legacy_view_seq: u64,
        /// For a tool results message: each send that rode on one of its results, in the order
        /// delivered, as `session.read` serves it in the message's `notices` display fact. Only
        /// a ride delivered with its envelope has one; text delivered before envelopes existed
        /// stays joined into its result and has none.
        23 rep notices: RideNotice,
        /// True, and present, exactly when `marks` names its speaker (llm-runner's
        /// `SpeaksFor.name`, a display name). It carries nothing a reader uses: the name is in
        /// `marks`. Its must-understand bit makes a reader that predates speaker names refuse the
        /// record rather than serve the speaker without its name. Absent otherwise, so a record
        /// without a name keeps the bytes it had before names existed.
        24 opt [must] named_speaker: bool,
        /// The caller's send id, or the returned submission id of an unkeyed send. Display
        /// metadata only: absent when unknown, and never part of a message's content identity.
        25 opt send_id: String,
        /// True, and present, exactly when `marks` keeps the notice (llm-runner's
        /// `notice_keep`: the scope owner marked it as the person's own words). It carries nothing
        /// a reader uses: the mark is in `marks`. Its must-understand bit makes a reader that
        /// predates kept notices refuse the record rather than serve the notice unkept, which
        /// would let a compaction provider drop it.
        26 opt [must] kept_notice: bool,
        /// Display metadata frozen with the assistant message. Imported messages may carry their
        /// own source stamp. A reader that predates reply methods can omit it safely.
        #[serde(skip_serializing_if = "Option::is_none")]
        27 opt reply_method: Interned<str>,
        /// Display metadata from the archive's source that is not stored in other fields.
        #[serde(skip_serializing_if = "Option::is_none")]
        28 opt [must] imported_display: Box<broca_protocol::json::Json>,
        /// For a user message: the modules that the person allowed to change messages and that
        /// changed this one before it was stored, in the order in which they did
        /// (`cortexkit_role_llm_runner::hooked_message`). Every read of the message names them.
        /// Empty on every other message, which then keeps the bytes it had before the field
        /// existed. A reader that predates it shows the message without them.
        #[serde(skip_serializing_if = "Vec::is_empty")]
        29 rep changed_by: String,
        /// For an assistant message: the end-of-turn word of the plan it was written under, in the
        /// stored form of `broca_protocol::turn_end_stamp`, which tells a plan without a word from
        /// a word that isn't known. Imported messages may carry what their source recorded. A
        /// reader that predates the field shows the message without it.
        #[serde(skip_serializing_if = "Option::is_none")]
        30 opt turn_end_word: Interned<str>,
        /// The rule this reply's readers use to remove copied part numbers. Absent for the
        /// original rule. Skipping a different rule could change the bytes sent to the model.
        #[serde(skip_serializing_if = "Option::is_none")]
        31 opt [must] reply_cleaning: ReplyCleaning,
    } => answer_check::decode_facts
}

impl Value for ReplyCleaning {
    const WIRE: Wire = Wire::Varint;
    const NAME: &'static str = "reply_cleaning";

    fn write(&self, out: &mut Vec<u8>) {
        self.plan_version().write(out);
    }

    fn read(raw: Raw<'_>) -> Result<Self, DecodeError> {
        let version = u32::read(raw).map_err(|error| DecodeError::new(Self::NAME, error.kind))?;
        Self::from_plan_version(version).ok_or_else(|| {
            DecodeError::new(Self::NAME, DecodeErrorKind::UnknownVariant(version.into()))
        })
    }
}

impl EntryFacts {
    /// Whether every reader is shown the message without the part numbers that the model wrote
    /// into it, when the message is a reply: its run cleans replies, or it came in with an import,
    /// whose replies can repeat numbers of the chat they are from. `imported` says whether an
    /// import wrote messages into the session. A reply that a request replays keeps its numbers.
    pub fn cleans_reply(&self, imported: bool) -> bool {
        self.clean_reply || (imported && !self.native && self.run_id.is_none())
    }

    /// The rule for the stored text, if the display policy cleans this reply at all.
    pub fn reply_cleaning(&self, imported: bool) -> Option<ReplyCleaning> {
        self.cleans_reply(imported)
            .then(|| self.reply_cleaning.unwrap_or_default())
    }

    pub fn reply_method(&self) -> Option<broca_protocol::reply_method::ReplyMethod> {
        self.reply_method
            .as_deref()
            .and_then(broca_protocol::reply_method::from_name)
    }

    /// What the plan that the message was written under said about replies, as far as it is known.
    pub fn reply(&self) -> broca_protocol::turn_end_stamp::PlanReply {
        let mut reply = broca_protocol::turn_end_stamp::PlanReply::default();
        reply.reply_method = self.reply_method();
        reply.turn_end_word = self
            .turn_end_word
            .as_deref()
            .and_then(broca_protocol::turn_end_stamp::from_stored);
        reply
    }
}

message! {
    /// A run's Rich UI stamp: which Rich UI dialect its system text taught, and against which
    /// catalog (llm-runner's `RichUiStamp`).
    #[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize)]
    pub struct RichUi {
        1 req dialect: String,
        2 req catalog_digest: String,
    }
}

message! {
    /// The summary one reasoning block of an assistant message carries.
    #[derive(Debug, Clone, PartialEq, Serialize)]
    pub struct ReasoningSummary {
        /// The block's position among the message's content blocks.
        1 req part: u32,
        2 req text: String,
    }
}

message! {
    /// What reads serve about each tool call of one assistant message besides the message
    /// itself, decided once and never derived again. Written in the batch that places the
    /// message's tool results, so a sealed block never splits it from its turn. A later
    /// `TurnFacts` for the same ordinal replaces it: a run that ends cancelled restates its last
    /// turn's calls it abandoned as cancelled.
    #[derive(Debug, Clone, PartialEq, Serialize)]
    pub struct TurnFacts {
        /// The ordinal of the assistant message that made the calls.
        1 req ordinal: u64,
        /// One per call that has a key, in the order the message made them: a dispatched call's
        /// is its intent's, a call answered without an intent its outcome's
        /// (`ToolOutcome::call_key`).
        2 rep calls: CallFacts,
    }
}

message! {
    /// A terminal's display facts, separate from the times used by older readers.
    #[derive(Debug, Clone, PartialEq, Serialize)]
    pub struct CallDisplayFact {
        1 opt finished_at_ms: u64,
        /// The event's open outcome string, including values this reader doesn't recognize.
        2 opt outcome: String,
        3 opt output_bytes: u64,
    }
}

message! {
    /// One tool call's stored identity and display facts.
    #[derive(Debug, Clone, PartialEq, Serialize)]
    pub struct CallFacts {
        /// The call's id in the message.
        1 req tool_call_id: ToolCallId,
        /// The call's durable key, unique within the runner that minted it.
        2 req call_key: String,
        /// The schema pin the call ran under: for a call broca dispatched, the pin as reads
        /// serve it (the encoded `tp1` or `tp2` pin); for an imported call, as its runner
        /// recorded it. Held once per process for every call under the same pin.
        3 opt schema_pin: SharedJson,
        /// The attested module id of the runner that minted `call_key`, when that wasn't broca:
        /// a call imported from another runner keeps its key, which is unique only within that
        /// runner.
        4 opt carrier: Interned<str>,
        /// The module the call was dispatched to. Held once by the session, as `carrier` is.
        5 opt dispatched_to: Interned<str>,
        6 opt dispatched_at_ms: u64,
        7 opt finished_at_ms: u64,
        /// Why the call has no answer from its tool, when it has none: reads serve it as the
        /// call's `unanswered`. Absent for a call its tool answered.
        8 opt unanswered: Unanswered,
        /// A copy of the intent's display-only routing fact, so history reads can show it
        /// after the tool turn's results have been placed without rereading the intent.
        #[serde(skip_serializing_if = "Option::is_none")]
        9 opt tool_route: broca_protocol::json::Json,
        #[serde(skip_serializing)]
        10 opt display_fact: Box<CallDisplayFact>,
    }
}

values! {
    /// Why a tool call has no answer from its tool, as reads name it (llm-runner's
    /// `ToolTime::unanswered`).
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
    pub enum Unanswered {
        /// Refused: denied by a person or an approval, or blocked by policy.
        1 Denied,
        /// Never run: its input failed validation, or its tool provider couldn't take it.
        2 NotExecuted,
        /// Abandoned before it finished, or sent with no answer back.
        3 Interrupted,
        /// Stopped by a cancel, or by a step limit while it was pending.
        4 Cancelled,
    }
}

impl Unanswered {
    /// The name reads serve.
    pub fn as_str(self) -> &'static str {
        match self {
            Unanswered::Denied => "denied",
            Unanswered::NotExecuted => "not_executed",
            Unanswered::Interrupted => "interrupted",
            Unanswered::Cancelled => "cancelled",
        }
    }

    /// The value read as `name`, if reads serve one by that name.
    pub fn from_name(name: &str) -> Option<Self> {
        Some(match name {
            "denied" => Unanswered::Denied,
            "not_executed" => Unanswered::NotExecuted,
            "interrupted" => Unanswered::Interrupted,
            "cancelled" => Unanswered::Cancelled,
            _ => return None,
        })
    }
}

values! {
    /// What a setup part holds. Setup parts are content-addressed and shared between sessions.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
    pub enum PartKind {
        /// The tools offered to the model, in the order offered.
        1 Tools,
        /// One tool provider's catalog answer, with its declarations and schema pins.
        2 ProviderAnswer,
        3 SystemText,
        /// The plan as the caller sent it.
        4 Plan,
        /// The step-transform declarations, in plan order.
        5 Declarations,
        /// The structured-output response format.
        6 ResponseFormat,
        /// Global instructions of a run without a plan.
        7 GlobalSystem,
        /// The provider's frozen render config, from which the renderer of each of the run's
        /// requests is rebuilt. Opaque to the store and the run loop.
        8 RenderConfig,
        /// A plan that carries tool routes. An older reader refuses this unknown part kind
        /// rather than resuming and sending the routing argument to the default provider.
        9 RoutedPlan,
    }
}

impl PartKind {
    pub fn is_plan(self) -> bool {
        matches!(self, Self::Plan | Self::RoutedPlan)
    }
}

message! {
    /// A setup part, named by the SHA-256 of its canonical bytes.
    #[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize)]
    pub struct PartRef {
        1 req kind: PartKind,
        2 req digest: Digest,
    }
}

message! {
    /// Marks a setup change on the transcript: the parts now in force, the model, and the tool
    /// names, so history reads never need the parts themselves.
    #[derive(Debug, Clone, PartialEq, Serialize)]
    pub struct SetupStub {
        1 rep parts: PartRef,
        2 req model: ModelHandle,
        3 rep tool_names: String,
        /// A digest of what renderers read from this setup's render config when rendering
        /// another run's messages (`broca_provider`'s `episode_render_key`). The conversation
        /// keeps runs past the window only where it changes. Absent on setups converted before
        /// it was recorded.
        4 opt render_key: Digest,
    }
}

// Ledger records.

message! {
    /// A run started: its own choices, and the setup parts it was frozen with.
    #[derive(Debug, Clone, PartialEq, Serialize)]
    pub struct RunStart {
        1 req run_id: String,
        2 req model: ModelHandle,
        3 rep setup: PartRef,
        4 req renderer_version: u32,
        5 opt submission_id: String,
        6 opt send_id: String,
        7 opt request_identity_digest: String,
        8 opt ts_ms: u64,
        9 opt written_at_ms: u64,
        10 opt session_class: String,
        11 opt retention_secs: u64,
        12 opt title: String,
        13 opt context_limit: u64,
        14 opt service_tier: String,
        15 opt route_decision_id: String,
        16 opt compaction_plan_version: u32,
        /// Owned by the vault client: the credential and account chosen for the run.
        18 opt auth_selection: serde_json::Value,
        /// The run loop's remaining frozen choices (generation settings, budgets, stop
        /// conditions, tag rules), owned by the run loop.
        19 opt run_choices: serde_json::Value,
        /// Where the conversation came from: fresh, or seeded from an import or fork.
        20 opt origin: serde_json::Value,
        21 opt principal: serde_json::Value,
        22 opt scope: serde_json::Value,
        23 opt hooks: serde_json::Value,
        24 opt keep_warm: serde_json::Value,
        25 opt on_restart: serde_json::Value,
        /// The run was seeded from an import or fork rather than started by a send. Such a run
        /// never calls a provider, so it can't be resumed, only closed.
        26 opt seeded: bool,
        /// Owned by the run loop: the refusal-fallback schedule the run started with. Decided
        /// at admission: an earlier run's schedule carries over only when this run uses the
        /// model that armed it, and the schedule last changed no more than a day before this
        /// run was admitted (`broca_core::refusal_fallback::on_episode_admitted`). Absent when
        /// the run starts with none.
        27 opt refusal_schedule: serde_json::Value,
        /// On an import's seeded run: the session object that maps each imported message's
        /// source id to its ordinal. Message ids broca mints name where their message is, and
        /// an imported id doesn't, so a reader resolving an imported id needs the map.
        28 opt [must] imported_ids: ImportedIds,
        /// The display marks of the send whose input the run places (llm-runner's
        /// `MessageMarks` JSON: `speaks_for` and a true `notice`), which reads serve on each of
        /// those messages. A reader that doesn't know the field would serve them without their
        /// marks, so it is must-understand.
        29 opt [must] message_marks: serde_json::Value,
        /// True, and present, exactly when `message_marks` names its speaker (llm-runner's
        /// `SpeaksFor.name`, a display name). It carries nothing a reader uses: the name is in
        /// `message_marks`. Its must-understand bit makes a reader that predates speaker names refuse the
        /// record rather than serve the speaker without its name. Absent otherwise, so a record
        /// without a name keeps the bytes it had before names existed.
        30 opt [must] named_speaker: bool,
        /// True, and present, exactly when `message_marks` keeps the notice, as
        /// `EntryFacts::kept_notice` says.
        31 opt [must] kept_notice: bool,
        /// The members of the run's frozen render config that belong to this run or its
        /// session alone (its prompt cache key and the identity a route sends, such as a
        /// Claude Code persona's prompt id), as a JSON object of top-level render config
        /// members. They are kept here rather than in the `RenderConfig` part, so runs on the
        /// same route share that part. The run's whole config is the part with these members put
        /// on top ([`RunStart::render_config`]). Absent when the part holds the whole config.
        /// A reader that skipped it would render without the run's identity, so it is
        /// must-understand.
        32 opt [must] render_identity: serde_json::Value,
        /// Present when the run follows the session's model selection. An older reader must
        /// refuse rather than treat the run as pinned. Boxed because a session retains
        /// both its first and its current start even when neither follows the selection.
        #[serde(skip_serializing_if = "Option::is_none")]
        33 opt [must] model_follow: Box<ModelFollow>,
        /// A run with this mode cannot pause for spending.
        #[serde(skip_serializing_if = "Option::is_none")]
        34 opt [must] refuse_spend_limit: bool,
    } => validate_run_start
}

fn validate_run_start(start: &RunStart) -> Result<(), DecodeError> {
    start.queued_placement_id()?;
    start.validate_model_follow()?;
    start.validate_spend_mode()
}

/// A run start's render config that can't be built from its part and its `render_identity`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RenderConfigUnjoinable {
    pub run_id: String,
    /// Which half isn't a JSON object.
    pub reason: &'static str,
}

impl std::fmt::Display for RenderConfigUnjoinable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "run {}: {}", self.run_id, self.reason)
    }
}

impl RunStart {
    /// The second admission id of a queued send that started in a spending pause. Absence is
    /// distinct from an invalid claim. The caller still has to match the saved question to the
    /// run or its pause: the routing id can contain only a shortened run prefix.
    pub fn queued_placement_id(&self) -> Result<Option<&str>, DecodeError> {
        let Some(choices) = self.run_choices.as_ref() else {
            return Ok(None);
        };
        let Some(marker) = choices
            .get("record")
            .and_then(|v| v.get("queued_placement_id"))
        else {
            return Ok(None);
        };
        let invalid = |why| {
            DecodeError::new(
                "RunStart.run_choices.record.queued_placement_id",
                DecodeErrorKind::BadValue(why),
            )
        };
        let id = marker
            .as_str()
            .ok_or_else(|| invalid("expected a string"))?;
        let submission = self
            .submission_id
            .as_deref()
            .filter(|s| s.strip_prefix("sub-") == Some(self.run_id.as_str()))
            .ok_or_else(|| invalid("expected the run's submission"))?;
        if id == self.run_id || !routing_admission::is_queued_admission_id(submission, id) {
            return Err(invalid("expected a second admission id for the run"));
        }
        if self.send_id.as_deref().is_none_or(str::is_empty) {
            return Err(invalid("expected a nonempty send id"));
        }
        if self.seeded == Some(true) || self.auth_selection.is_some() {
            return Err(invalid("a seeded or granted start cannot carry a marker"));
        }
        if choices.get("config").is_some_and(|config| {
            config.get("auth_selection").is_some() || config.get("route_decision_id").is_some()
        }) {
            return Err(invalid(
                "the run config cannot supply an account or route decision",
            ));
        }
        Ok(Some(id))
    }

    /// Routing had already asked for approval when this run ended in its opening batch.
    /// The caller must also verify the matching end in that batch. A start by itself
    /// never authorizes withdrawal, nor does the absence of a start after a crash.
    pub fn abandoned_routing_admission(&self) -> Option<&str> {
        if self.origin.as_ref()?["kind"] != "fresh" || self.run_id.is_empty() {
            return None;
        }
        self.run_choices.as_ref()?["record"]["abandoned_routing_admission"]
            .as_str()
            .filter(|id| broca_records::admission_id::is_of_run(id, &self.run_id))
    }

    /// Account admission supplied limits; the renderer cap is also the compaction reserve.
    pub fn has_routed_limits(&self) -> bool {
        self.run_choices
            .as_ref()
            .is_some_and(|choices| choices["config"]["routed_limits"] == true)
    }

    /// Routing's own limits, which the start keeps when a caller's limit hid them.
    pub fn route_limits(&self) -> Option<broca_records::record::RouteLimits> {
        let config = self.run_choices.as_ref()?.get("config")?;
        broca_records::record::RouteLimits::deserialize(config.get("route_limits")?).ok()
    }

    /// The context limit that the run's caller asked for. `context_limit` is what the run froze,
    /// which routing or the model list may have decided alone. Earlier versions kept only that.
    pub fn asked_context_limit(&self) -> Option<u64> {
        self.run_choices.as_ref()?["config"]["asked_context_limit"].as_u64()
    }

    /// Once the session declares this capability, later starts carry it forward.
    pub fn declares_mid_run_apply(&self) -> bool {
        self.run_choices
            .as_ref()
            .is_some_and(|choices| choices["config"]["mid_run_apply"] == true)
    }

    /// The run's whole frozen render config, from `part`, its decoded `RenderConfig` setup part:
    /// the part with the run's `render_identity` members put on top. Without `render_identity`
    /// the part is the whole config and comes back unchanged.
    pub fn render_config(
        &self,
        part: std::sync::Arc<serde_json::Value>,
    ) -> Result<std::sync::Arc<serde_json::Value>, RenderConfigUnjoinable> {
        join_render_identity(part, self.render_identity.as_ref()).map_err(|reason| {
            RenderConfigUnjoinable {
                run_id: self.run_id.clone(),
                reason,
            }
        })
    }
}

/// A whole frozen render config: `part`, a decoded `RenderConfig` setup part, with `identity`'s
/// members put on top. Without an identity the part comes back unchanged. The error names the
/// half that isn't a JSON object.
pub fn join_render_identity(
    part: std::sync::Arc<serde_json::Value>,
    identity: Option<&serde_json::Value>,
) -> Result<std::sync::Arc<serde_json::Value>, &'static str> {
    let Some(identity) = identity else {
        return Ok(part);
    };
    let identity = identity
        .as_object()
        .ok_or("render_identity is not a JSON object")?;
    let mut config = std::sync::Arc::unwrap_or_clone(part);
    let members = config
        .as_object_mut()
        .ok_or("the render config part is not a JSON object")?;
    for (member, value) in identity {
        members.insert(member.clone(), value.clone());
    }
    Ok(std::sync::Arc::new(config))
}

message! {
    /// Where an import's id map and receipt are stored: session objects written under the open
    /// log by the batch whose seeded run start names them, before that batch.
    #[derive(Debug, Clone, PartialEq, Eq, Serialize)]
    pub struct ImportedIds {
        1 req log: crate::codec::Id128,
        2 req generation: crate::codec::Id128,
        /// The seq of the run start naming it.
        3 req seq: u64,
    }
}

message! {
    /// One imported message's source id and ordinal.
    #[derive(Debug, Clone, PartialEq, Eq, Serialize)]
    pub struct ImportedId {
        1 req mid: String,
        2 req ordinal: u64,
    }
}

message! {
    /// An import's id map, the body of the object [`ImportedIds`] names: every imported
    /// message's source id, sorted by id.
    #[derive(Debug, Clone, PartialEq, Eq, Serialize)]
    pub struct ImportedIdMap {
        1 rep ids: ImportedId,
    }
}

message! {
    /// One source message of an import's move list and the ordinal it became, if any.
    #[derive(Debug, Clone, PartialEq, Eq, Serialize)]
    pub struct ImportedMove {
        1 req mid: String,
        2 opt ordinal: u64,
        3 opt finished_summary: bool,
    }
}

message! {
    /// What an import answered, kept so a retry of it is answered the same after its source is
    /// gone: the body of a session object written before the import's batch, beside the id
    /// map, at the place [`ImportedIds`] names.
    #[derive(Debug, Clone, PartialEq, Eq, Serialize)]
    pub struct ImportReceipt {
        /// The import's idempotency key, and the digest of the payload it was made with.
        1 req import_id: String,
        2 req digest: String,
        /// The move list's shape, as the reply names it.
        3 req shape: String,
        /// One per source message on the session's path, in source order.
        4 rep moves: ImportedMove,
        5 req imported_messages: u64,
        6 req dropped_system_messages: u64,
        /// Older readers still use the receipt without this field. The JSON lives in separate
        /// objects so replay and first-send admission don't have to load it.
        #[serde(skip_serializing_if = "Option::is_none")]
        7 opt sealed_move: SealedMove,
        /// The move that brought the messages in a package, by the id its coordinator gave it, so
        /// that aborting the move finds the session it staged. Builds that don't know the field
        /// skip it.
        #[serde(skip_serializing_if = "Option::is_none")]
        8 opt move_id: String,
    }
}

message! {
    /// Settings and byte identity of the Magic Context request sealed with an import.
    #[derive(Debug, Clone, PartialEq, Eq, Serialize)]
    pub struct SealedMove {
        1 req reader: String,
        2 req preset: String,
        3 req provider: String,
        4 req model: String,
        5 opt variant: String,
        6 req id: String,
        7 req messages: u64,
        8 req bytes: u64,
        9 req sha256: String,
    }
}

message! {
    /// A run ended. `Interrupted` and `Cancelled` stay distinct: only a caller cancels.
    #[derive(Debug, Clone, PartialEq, Serialize)]
    pub struct RunEnd {
        1 req run_id: String,
        2 req reason: RunFinishReason,
        3 opt usage: Usage,
        4 opt ts_ms: u64,
        5 req retries_used: u32,
        6 opt interrupt_reason: String,
        /// Owned by the provider layer: the typed provider error, when the run failed.
        7 opt error: broca_protocol::json::Json,
    }
}

/// Why a repair of a damaged log ended a run, a queued send or a call: some of its records may be
/// lost (see `session::recover`).
pub const STORAGE_DAMAGE: &str = "storage_damage";

impl RunEnd {
    /// Whether the repair of a damaged log wrote this end. The run's own end may be lost, or it
    /// had none yet.
    pub fn by_repair(&self) -> bool {
        self.interrupt_reason.as_deref() == Some(STORAGE_DAMAGE)
    }
}

message! {
    /// A model step began. Steers wait for this boundary.
    #[derive(Debug, Clone, PartialEq, Serialize)]
    pub struct StepStart {
        1 req run_id: String,
        2 req step_id: u64,
        /// The id of the assistant message this step writes, decided here so a live subscriber
        /// can name the message from the step's start. The new loop mints it from its writer
        /// generation and this record's seq; a step converted into the session store keeps the id
        /// the conversion gave the message at that position. The message's `EntryFacts`
        /// carries the same id, and a fold refuses one that doesn't. A step that writes no
        /// message leaves it unused. Absent on steps written before it was recorded.
        3 opt mid: String,
        /// On a step of a `client`-mode refusal-fallback episode: the time its refusal round
        /// decided where the step goes, so a step resumed after a restart decides as its first
        /// send did, not by the time of the resume. Absent on every other step; a resume
        /// without it decides afresh.
        #[serde(skip_serializing_if = "Option::is_none")]
        4 opt started_at_ms: u64,
        /// On the same steps: the provider account the run sent on when the step started,
        /// which the round compares with its last step's.
        #[serde(skip_serializing_if = "Option::is_none")]
        5 opt account_ref: String,
        /// The steers that waited when the step started, and the message each became. A steer
        /// listed here has a receipt that names its message. The receipt of one that no step of
        /// its run lists names the run instead: broca answered so before it recorded this, and a
        /// receipt that was given once never changes. A reader that doesn't know the field
        /// answers that older form.
        #[serde(skip_serializing_if = "Vec::is_empty")]
        6 rep steers: SteerPlace,
        /// This step started with the run's answer-check reminder.
        #[serde(skip_serializing_if = "Option::is_none")]
        7 opt [must] answer_check: bool,
    } => answer_check::decode_step_start
}

message! {
    /// What a step's start did with a steer that waited for it.
    #[derive(Debug, Clone, PartialEq, Eq, Serialize)]
    pub struct SteerPlace {
        /// The seq of the `Steer` record.
        1 req seq: u64,
        /// The id of the message the steer became, its first one if it has several. Absent when
        /// this start didn't place it, as when a step refused for an account limit is sent again:
        /// the steer then waits for the next step.
        2 opt mid: String,
    }
}

message! {
    /// A model step finished: the ledger half of the assistant entry.
    #[derive(Debug, Clone, PartialEq, Serialize)]
    pub struct StepEnd {
        1 req run_id: String,
        2 req step_id: u64,
        3 opt usage: Usage,
        4 opt finish_reason: FinishReason,
        5 req retries_used: u32,
        6 opt service_tier_used: String,
        7 opt speed_used: String,
        /// How many tool calls the step made.
        8 req call_count: u32,
        /// Owned by the run loop: the refusal-fallback route and schedule.
        9 opt fallback: broca_protocol::json::Json,
        10 opt hooks: broca_protocol::json::Json,
        /// The run's last step, taken after its tool-call budget asked the model to finish. The
        /// transcript's `Assistant` carries the same flag; each fold reads only its own record.
        11 opt budget_finalize: bool,
        /// The step's whole usage, when a provider fallback inside the step served several
        /// model calls and `usage` holds only the last one's. Absent when it equals `usage`.
        12 opt total_usage: Usage,
        /// Whether one of the run's stop conditions was met by this step.
        13 opt stop_met: bool,
        /// Whether a stop condition other than "the loop finished" was met, which forbids an
        /// extra step to place a steer that arrived during this one.
        14 opt limiting_stop_met: bool,
        /// The step's usage split by the model each part counts under, as the run loop decides
        /// it when it writes the step: a refusal fallback's or a provider's own hand-off moves
        /// usage off the run's model. The session's usage by model is the sum of these.
        15 rep [must] by_model: ModelStepUsage,
        /// Counter names whose values came from the runner instead of the provider.
        #[serde(skip_serializing_if = "Vec::is_empty")]
        16 rep [must] estimated: String,
        /// A terminal stop, not a completed model reply. It places no assistant entry.
        #[serde(skip_serializing_if = "Option::is_none")]
        17 opt [must] stopped: bool,
    }
}

message! {
    /// One model's share of a step's usage, as `StepEnd::by_model` and `StepRefused::by_model`
    /// record it. `variant` is the run's variant only when the run's own model answered the
    /// whole step: another model doesn't run the caller's variant.
    #[derive(Debug, Clone, PartialEq, Serialize)]
    pub struct ModelStepUsage {
        1 req provider: String,
        2 req model: String,
        3 opt variant: String,
        4 req usage: Usage,
    }
}

message! {
    /// Private billing evidence from the provider's refusal of the granted prepaid key.
    #[derive(Clone, PartialEq)]
    pub struct PrepaidRefusal {
        /// The granted credential's id, never the key or bearer secret.
        1 present credential_id: String,
        /// The exact account from the Routing grant, even when the vendor supplies no account id.
        2 present routed_account: String,
        /// Unix milliseconds when the refusal was first observed.
        3 present observed_at_ms: u64,
        4 req error: broca_protocol::json::Json,
    } => PrepaidRefusal::validated_http_status
}

mod prepaid_refusal;

message! {
    /// One HTTP attempt of a model step.
    #[derive(Clone, PartialEq, Serialize)]
    pub struct Attempt {
        1 req run_id: String,
        2 req step_id: u64,
        3 req attempt: u32,
        4 opt attempt_id: String,
        5 req outcome: String,
        6 opt http_status: u32,
        7 req request_body_len: u64,
        8 req request_body_sha256: Digest,
        9 req response_body_len: u64,
        10 req response_body_sha256: Digest,
        11 req ts_ms: u64,
        12 opt sent_at_ms: u64,
        13 opt first_content_at_ms: u64,
        14 opt last_content_at_ms: u64,
        15 opt transport: String,
        16 opt served_account_ref: String,
        /// Owned by billing: the reservation and envelope of a billed attempt.
        17 opt billing: broca_protocol::json::Json,
        /// Owned by diagnostics: stream event counts, cache evidence, WebSocket and input
        /// transformation details.
        18 opt telemetry: broca_protocol::json::Json,
        /// Whether the provider accepted the request for processing, so its prompt prefix was
        /// read into or written to the provider's cache, as the run loop decides it when it
        /// records the attempt. Absent means it didn't, or isn't known to have.
        19 opt reached_cache: bool,
        /// For a request that reached the cache: the cache lifetime it asked the provider for,
        /// when it asked for one the provider honours (a first-party Anthropic marker's `ttl`,
        /// or first-party OpenAI's 24-hour retention), as the run loop decides it from the
        /// run's frozen render config when it records the attempt. Only this lifetime can prove
        /// the cache expired. Absent when the request named none.
        20 opt requested_cache_ttl_ms: u64,
        /// Lowercase hex SHA-256 digests of the request's tool list and of the system messages
        /// leading its prompt, without cache markers, as the run loop built them
        /// (`run::attempt::RequestFacts`). Step events fold in the route that rendered them.
        /// Absent on attempts recorded before they were.
        21 opt tools_digest: String,
        22 opt system_digest: String,
        /// The session's signed floor when the request was built, as the id of the entry it goes
        /// through: requests send no signed reasoning of that entry or any before it, because a
        /// run changed the tool set after that reasoning was generated. Absent when the session
        /// had no floor (`broca_core::compaction_v2::host::signed_floor`).
        23 opt signed_floor: String,
        /// The reasoning blocks a Claude refusal fallback model wrote that this request, sent to
        /// the run's own model, left out because the run's own reasoning came before them in the
        /// same turn (see `Assistant::fallback_reasoning`). Empty when it left out none, and on
        /// attempts recorded before this was.
        #[serde(skip_serializing_if = "Vec::is_empty")]
        24 rep removed_reasoning: RemovedReasoning,
        /// Usage of a stopped request, including counters reported before the stop.
        #[serde(skip_serializing_if = "Option::is_none")]
        25 opt [must] stopped_usage: Usage,
        /// Counter names whose values came from the runner instead of the provider.
        #[serde(skip_serializing_if = "Vec::is_empty")]
        26 rep [must] estimated: String,
        /// True when a stop followed the first stream event, or when recovery treats the
        /// request as sent but doesn't know whether a stream event arrived.
        #[serde(skip_serializing_if = "Option::is_none")]
        27 opt [must] stopped_after_start: bool,
        /// Billing evidence belongs only in storage, not in diagnostic output.
        #[serde(skip_serializing)]
        28 opt [must] prepaid_refusal: Box<PrepaidRefusal>,
    } => Attempt::validate_prepaid_refusal
}

impl std::fmt::Debug for Attempt {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Attempt")
            .field("run_id", &self.run_id)
            .field("step_id", &self.step_id)
            .field("attempt", &self.attempt)
            .field("attempt_id", &self.attempt_id)
            .field("outcome", &self.outcome)
            .field("http_status", &self.http_status)
            .field("request_body_len", &self.request_body_len)
            .field("request_body_sha256", &self.request_body_sha256)
            .field("response_body_len", &self.response_body_len)
            .field("response_body_sha256", &self.response_body_sha256)
            .field("ts_ms", &self.ts_ms)
            .field("sent_at_ms", &self.sent_at_ms)
            .field("first_content_at_ms", &self.first_content_at_ms)
            .field("last_content_at_ms", &self.last_content_at_ms)
            .field("transport", &self.transport)
            .field("served_account_ref", &self.served_account_ref)
            .field("billing", &self.billing)
            .field("telemetry", &self.telemetry)
            .field("reached_cache", &self.reached_cache)
            .field("requested_cache_ttl_ms", &self.requested_cache_ttl_ms)
            .field("tools_digest", &self.tools_digest)
            .field("system_digest", &self.system_digest)
            .field("signed_floor", &self.signed_floor)
            .field("removed_reasoning", &self.removed_reasoning)
            .field("stopped_usage", &self.stopped_usage)
            .field("estimated", &self.estimated)
            .field("stopped_after_start", &self.stopped_after_start)
            .finish()
    }
}

impl Attempt {
    /// Cache warming can write a reservation, but does not advance the model request cut.
    pub fn is_cut(&self) -> bool {
        !self
            .billing
            .as_ref()
            .is_some_and(|billing| billing.parse()["reservation"]["warm"] == true)
    }
}

message! {
    /// One reasoning block a request left out: the entry it belongs to, by id, and its position
    /// among that message's content blocks.
    #[derive(Debug, Clone, PartialEq, Eq, Serialize)]
    pub struct RemovedReasoning {
        1 req mid: String,
        2 req part: u32,
    }
}

message! {
    /// Consecutive part numbers, both ends included.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
    pub struct TagRange {
        1 req first: u64,
        2 req last: u64,
    }
}

impl TagRange {
    /// `tags`, ascending and without repeats, as the fewest ranges.
    pub fn of_sorted(tags: &[u64]) -> Vec<TagRange> {
        let mut ranges: Vec<TagRange> = Vec::new();
        for &tag in tags {
            match ranges.last_mut() {
                Some(range) if range.last.checked_add(1) == Some(tag) => range.last = tag,
                _ => ranges.push(TagRange {
                    first: tag,
                    last: tag,
                }),
            }
        }
        ranges
    }

    /// Whether `ranges`, as [`TagRange::of_sorted`] made them, hold `tag`.
    pub fn holds(ranges: &[TagRange], tag: u64) -> bool {
        let at = ranges.partition_point(|range| range.last < tag);
        ranges.get(at).is_some_and(|range| range.first <= tag)
    }
}

message! {
    /// A tool batch began: the calls planned for one step, in order.
    #[derive(Debug, Clone, PartialEq, Serialize)]
    pub struct BatchStart {
        1 req run_id: String,
        2 req batch_id: String,
        3 req step_id: u64,
        4 rep planned: ToolCallId,
        /// The id of the tool-results message this batch's replies make, decided here as
        /// `StepStart::mid` is for the step's assistant message, with the same rules.
        5 opt mid: String,
        /// The part numbers the request whose answer planned these calls showed the model, as
        /// sorted disjoint ranges: what a number one of the calls cites can name (llm-runner
        /// `tag_read`). Empty when the request showed none, and on a batch recorded before
        /// this was. Left out of the record's JSON form when empty, so a batch that shows no
        /// numbers reads as it did before the field existed.
        #[serde(skip_serializing_if = "Vec::is_empty")]
        6 rep shown_tags: TagRange,
    }
}

message! {
    /// Every planned call of a batch has its outcome.
    #[derive(Debug, Clone, PartialEq, Serialize)]
    pub struct BatchEnd {
        1 req run_id: String,
        2 req batch_id: String,
    }
}

message! {
    /// A tool call is about to be dispatched. Durable before the call leaves, so a crash after
    /// this record never re-sends the call.
    #[derive(Debug, Clone, PartialEq, Serialize)]
    pub struct ToolIntent {
        1 req run_id: String,
        2 req batch_id: String,
        3 req tool_call_id: ToolCallId,
        4 opt tool_name: String,
        5 opt module_id: String,
        /// SHA-256 of the dispatched arguments as canonical JSON (RFC 8785).
        6 req args_digest: Digest,
        /// The dispatched arguments, kept only when a hook or approval changed them from the
        /// assistant's call. Otherwise they are the call's own input and aren't stored twice.
        7 opt args: broca_protocol::json::Json,
        8 opt call_key: String,
        9 opt approval_digest: String,
        10 opt dispatched_at_ms: u64,
        /// Owned by the tool router, the code that sends calls to tool provider modules: the
        /// schema pin the call was dispatched under.
        11 opt schema_pin: broca_protocol::json::Json,
        12 opt hooks: broca_protocol::json::Json,
        /// The converter derived `call_key` from the old log format: intents store no key, and
        /// the runner sent `<log lineage id>:<intent's position>`, which the provider keys the
        /// call's late result, approval and withdrawal on. The key is stored so it never has to
        /// be derived from a position again; this marks it as derived, so the record converts
        /// back exactly.
        13 opt key_derived: bool,
        /// Display only: an older reader may skip it because module_id, args and schema_pin
        /// already say what was dispatched, and the transcript stores the call as asked.
        #[serde(skip_serializing_if = "Option::is_none")]
        14 opt tool_route: broca_protocol::json::Json,
        /// For a runner-owned `clock.sleep` call only: when the sleep ends, in milliseconds since
        /// the Unix epoch, recorded before the wait starts (`dispatched_at_ms` is its start). A
        /// sleep has no side effect, so a run resumed before it settled sleeps only the time
        /// left rather than settling the call as an unknown outcome. A reader that doesn't know
        /// the field would settle it that way and stop the run, so it is must-understand.
        #[serde(skip_serializing_if = "Option::is_none")]
        15 opt [must] wake_at_ms: u64,
    }
}

values! {
    /// What kind of terminal a tool call reached.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
    pub enum CallOutcome {
        /// A definite result: real output, or an error result for a call that never left.
        1 Completed,
        /// The call was sent and nothing came back: its side effect may have happened.
        2 Unknown,
        /// Abandoned by a cancel or interrupt before it finished.
        3 Interrupted,
        /// A step limit stopped the run with this call pending.
        4 MaxSteps,
        /// Never dispatched: denied, invalid, blocked by policy, or the tool provider was
        /// unreachable.
        5 NotDispatched,
    }
}

message! {
    /// The display facts recorded with a tool outcome, before the turn places its results.
    #[derive(Debug, Clone, PartialEq, Serialize)]
    pub struct OutcomeDisplayFact {
        1 opt finished_at_ms: u64,
        2 opt outcome: String,
        3 opt output_bytes: u64,
        /// Closed call facts keep this classification in their own `unanswered` field.
        4 opt unanswered: Unanswered,
    }
}

message! {
    /// A tool call's terminal: the ledger half of its `ToolReply`.
    #[derive(Debug, Clone, PartialEq, Serialize)]
    pub struct ToolOutcome {
        1 req run_id: String,
        2 req batch_id: String,
        3 req tool_call_id: ToolCallId,
        4 req outcome: CallOutcome,
        /// SHA-256 of the result as stored on the transcript, so budget and repetition rules can
        /// fold from the ledger without reading the result. Its `refused` mark isn't covered.
        5 req result_digest: Digest,
        6 req is_error: bool,
        7 opt reason: String,
        8 opt finished_at_ms: u64,
        /// Owned by the tool router: why a call wasn't dispatched, held or withdrawn.
        9 opt detail: broca_protocol::json::Json,
        10 opt hooks: broca_protocol::json::Json,
        /// The key of a call answered without a dispatch intent (denied, invalid, synthetic, or
        /// refused with its batch), which no intent holds: the run loop mints it from this
        /// record's writer generation and seq, in the form of the session store's ids, and a
        /// converted call keeps its key, made from the old log's lineage and its terminal
        /// record's seq. Absent for a dispatched call, whose key is its intent's, and on
        /// outcomes written before it was recorded.
        11 opt call_key: String,
        /// Owned by the tool router: the provider a call was handed back from for the person's
        /// steer (llm-runner `call_yield`), whose later terminal for it becomes a notice. Absent
        /// for every other call. A build without it skips it and settles that terminal unread.
        12 opt yielded_by: String,
        /// Display correlation for a routed call proven never sent (`NotDispatched`, or
        /// `Interrupted` before send).
        /// It does not mint a new key. Older readers can still settle the outcome by call order.
        #[serde(skip_serializing_if = "Option::is_none")]
        13 opt unsent_intent_key: String,
        #[serde(skip_serializing)]
        14 opt display_fact: OutcomeDisplayFact,
        /// The display-only activity recorded with this outcome, not the log's activity time.
        #[serde(skip_serializing)]
        15 opt activity_watermark_ms: u64,
    }
}

message! {
    /// A compaction message from the first compaction protocol, found only on converted
    /// sessions, which keep the last view it applied. The body is the record as written; the
    /// first protocol's code is what reads it.
    #[derive(Debug, Clone, PartialEq, Serialize)]
    pub struct Compaction {
        /// Always 1: the protocol the message belongs to.
        1 req version: u32,
        2 req body: broca_protocol::json::Json,
    }
}

message! {
    /// Where the compaction provider's cut falls, from the current compaction contract: the
    /// first entry the applied view keeps, and the view that set it. It sits on the transcript
    /// because an edit and resend can remove it, which moves the cut back.
    #[derive(Debug, Clone, PartialEq, Serialize)]
    pub struct Marker {
        1 req view_version: u64,
        /// The first kept entry's message id and ordinal.
        2 req first_kept_mid: String,
        3 req first_kept_ordinal: u64,
        /// The part number the provider's numbering resumes from at the cut.
        4 req checkpoint: u64,
        /// The session the marker names, which a reader checks against the session it opened.
        5 opt harness: String,
        6 opt session: String,
    }
}

message! {
    /// A compaction view the provider handed over and broca accepted. It applies at the next
    /// step boundary, recorded by `ViewApplied`.
    #[derive(Debug, Clone, PartialEq, Serialize)]
    pub struct View {
        1 req version: u64,
        2 req checksum: String,
        /// Owned by the compaction code: the view's edits as stored, each either the
        /// provider's edit as raw JSON or the index of the identical edit in the previous
        /// accepted view.
        3 req edits: broca_protocol::json::Json,
        /// The view's build metadata as the provider sealed it: the entry it was built
        /// through, and its policy for blocks signed after that. Both are part of the view's
        /// checksum, so a reader that doesn't know them can't rebuild the view; they are
        /// must-understand.
        4 opt [must] built_through: String,
        5 opt [must] new_signed: String,
        /// The compaction provider that handed the view over through `session.apply_view`, as
        /// its route admitted it. Absent for a view a run's step accepted or an import installed.
        /// `session.applied_view` names it, so a reader that doesn't know it would serve the
        /// applied view without it; it is must-understand.
        6 opt [must] applied_by: String,
    }
}

message! {
    /// The view a step renders with, recorded before the step's request is sent.
    #[derive(Debug, Clone, PartialEq, Serialize)]
    pub struct ViewApplied {
        1 req step_id: u64,
        2 req version: u64,
        3 req checksum: String,
        /// The view renders the conversation's first message as the view applied before it
        /// did, so it rebuilt no cached prefix: a plan change waiting for a prefix rebuild
        /// doesn't count it. Absent when nothing told it apart (a view applied before this
        /// was recorded, or the one an import installs), which counts as a rebuild, as every
        /// view did before. A reader that doesn't know it counts every view, as before, so it
        /// isn't must-understand.
        4 opt head_kept: bool,
    }
}

message! {
    /// A send accepted into the queue, durable before the caller is answered. Its input is
    /// written again as a transcript entry when it is placed.
    #[derive(Debug, Clone, PartialEq, Serialize)]
    pub struct QueuedSend {
        1 req submission_id: String,
        2 opt send_id: String,
        3 rep input: Message,
        /// The tool surface the send carried, as a setup part.
        4 rep setup: PartRef,
        5 opt written_at_ms: u64,
        6 opt ts_ms: u64,
        /// Owned by admission: the rest of the request (model, generation, budget, stop
        /// conditions, cache and auth preferences).
        7 opt request: broca_protocol::json::Json,
        /// The receipt: sender, principal, retention, title and hooks.
        8 opt receipt: broca_protocol::json::Json,
        /// How the send asked to be delivered, as the caller named it (`interrupt` drains ahead
        /// of every plain send). Absent for a plain queued send.
        9 opt delivery: String,
        /// Where the bytes of each medium the send's messages carry are stored. The run or
        /// boundary that places the messages points their transcript copies at the same objects.
        /// A reader that places or renders the messages needs them, so a record carrying any is
        /// refused by a reader that doesn't know the field.
        10 rep [must] media: SendMedia,
        /// The send's display marks (llm-runner's `MessageMarks` JSON), which reads serve on the
        /// messages it places. A reader that doesn't know the field would place them without
        /// their marks, so it is must-understand.
        11 opt [must] message_marks: serde_json::Value,
        /// True, and present, exactly when `message_marks` names its speaker (llm-runner's
        /// `SpeaksFor.name`, a display name). It carries nothing a reader uses: the name is in
        /// `message_marks`. Its must-understand bit makes a reader that predates speaker names refuse the
        /// record rather than serve the speaker without its name. Absent otherwise, so a record
        /// without a name keeps the bytes it had before names existed.
        12 opt [must] named_speaker: bool,
        /// True, and present, exactly when `message_marks` keeps the notice, as
        /// `EntryFacts::kept_notice` says.
        13 opt [must] kept_notice: bool,
        /// The sender opted in to staying queued when no account can take the send.
        #[serde(skip_serializing_if = "Option::is_none")]
        14 opt [must] wait_for_account: bool,
        /// The preceding send this selected turn replaces. A reader must not start this send
        /// as an ordinary turn that could use a different model, variant or service tier.
        #[serde(skip_serializing)]
        15 opt [must] replaces_send_id: String,
        /// The spending refusal mode to carry into the run that consumes this send.
        #[serde(skip_serializing_if = "Option::is_none")]
        16 opt [must] refuse_spend_limit: bool,
    } => QueuedSend::validate
}

message! {
    /// Durable receipt for an owner adopting the session, without a transcript ordinal of its own.
    #[derive(Debug, Clone, PartialEq, Serialize)]
    pub struct SessionAdopted {
        1 req send_id: String,
        2 req plan_identity: String,
        /// The last committed message when the adoption was accepted, if there was one.
        3 opt last_ordinal: u64,
        /// Present only on the adoption that establishes the initial plan.
        4 opt opening: SessionOpening,
        /// The policy the request carried, not the policy retained by an existing session.
        5 opt retention_policy: serde_json::Value,
        /// A successful adoption is durable session activity even when it opens no run.
        6 opt at_ms: u64,
        /// Identity of the decoded request plan for exact retries, even if the plan later changes.
        7 opt request_plan_digest: String,
    }
}

message! {
    /// Scope and setup frozen when an adoption opens a new session or admits an import.
    #[derive(Debug, Clone, PartialEq, Serialize)]
    pub struct SessionOpening {
        /// The attested bind principal, in the same form as `RunStart::principal`.
        1 req principal: serde_json::Value,
        /// The plain scope stamped on the bind, in the same form as `RunStart::scope`.
        2 req scope: serde_json::Value,
        3 rep setup: PartRef,
        /// The fetched manifest's members that are not in its setup parts.
        4 req manifest: serde_json::Value,
        /// The generation of the mapping from original to imported message IDs ties the plan
        /// to this particular import, even if the session address is reused.
        5 opt [must] import_generation: crate::codec::Id128,
    }
}

message! {
    /// A session refresh was accepted: the new setup, and when it applies.
    #[derive(Debug, Clone, PartialEq, Serialize)]
    pub struct SessionRefresh {
        1 req generation: u64,
        2 req policy: String,
        3 req run_in_progress: bool,
        4 req applies_from_next_run: bool,
        5 rep setup: PartRef,
        /// The rest of the refreshed manifest, owned by the fetch-plan code.
        6 opt manifest: serde_json::Value,
        /// The model the refreshed plan chooses for the session's next runs (its `model`), as
        /// admission read it from the plan; absent when the plan chooses none. A send that
        /// leaves its model to the session, and `session.head`, follow the latest refresh that
        /// chooses one.
        7 opt selection: serde_json::Value,
        /// The providers the refresh asked to read afresh (llm-runner `refetch`), in the order it
        /// named them; empty when it named none. Only an identical repeat of this refresh reads
        /// it, so a build without the field may skip it.
        8 rep refetch: String,
        /// The owner's short description of the change to the system text, under policy
        /// `notes_until_rebuild` (llm-runner `plan_notes`): what the model is told until the
        /// change applies in full. A reader without it would render the session's runs without
        /// the note, so it is must-understand.
        9 opt [must] system_note: String,
        /// Wall-clock time of the acceptance, in milliseconds since the Unix epoch. Under
        /// `notes_until_rebuild` the oldest change still pending applies in full at the first run
        /// six hours after its acceptance, if no flush, model change or lost prompt cache applied
        /// it sooner; a reader without the field waits for one of those.
        10 opt accepted_at_ms: u64,
        /// The recorded timing of an accepted model choice. A repeat must not decide it again.
        #[serde(skip_serializing_if = "Option::is_none")]
        11 opt [must] model_timing: ModelTiming,
    } => SessionRefresh::validate_model_timing
}

message! {
    /// The pending refresh's policy changed (`session.refresh_policy`), durable before the
    /// caller is answered. `send_id` is the change's idempotency key: a repeat is answered from
    /// this record.
    #[derive(Debug, Clone, PartialEq, Serialize)]
    pub struct RefreshPolicy {
        1 req generation: u64,
        2 req policy: String,
        3 req send_id: String,
    }
}

message! {
    /// The session's frozen prefix was flushed (`session.flush_prefix`): the next run applies any
    /// pending refresh, whatever its policy. `pending_generation` is the refresh pending when the
    /// flush was accepted, which a repeat under the same `send_id` is answered with.
    #[derive(Debug, Clone, PartialEq, Serialize)]
    pub struct PrefixFlush {
        1 req send_id: String,
        2 opt pending_generation: u64,
    }
}

message! {
    /// The run applied the pending refresh `generation`:
    /// `applied_by` is `fold` when a prefix rebuild applied it and `append` when the run applied
    /// it with the prefix intact. It carries the facts the session's baseline reports for the
    /// applied change, decided with it: the whole manifest's digest, its composition digest when
    /// it has one, and the plan items its fetch left absent. At run start, it follows the run's
    /// input records in the same batch. Mid-run, it follows the step's start batch in a separate
    /// durable write before the request can send.
    #[derive(Debug, Clone, PartialEq, Serialize)]
    pub struct RefreshApplied {
        1 req generation: u64,
        2 req applied_by: String,
        3 req manifest_digest: String,
        4 opt composition_digest: String,
        /// Owned by the fetch-plan code: each absent item as the baseline reports it.
        5 rep absent_items: serde_json::Value,
        /// `next_view` for an application under `on_next_view`. Older records can use
        /// `no_note_form` when the route had no system-role turn a plan note could use.
        /// Absent otherwise. A reader without it would
        /// report the apply as an ordinary one, so it is must-understand.
        6 opt [must] reason: String,
        /// The first step whose request renders this plan; absent for a run-start apply.
        #[serde(skip_serializing_if = "Option::is_none")]
        7 opt [must] at_step: u64,
        /// Replaces the run's snapshot of which tools this apply left removed.
        #[serde(skip_serializing)]
        8 rep [must] removals: ToolRemoval,
    } => validate_refresh_applied
}

values! {
    /// What a [`PlanNote`] tells the model about a pending plan change.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
    pub enum PlanNoteKind {
        /// The plan owner's `system_note`: a short description of the change to the system text.
        1 System,
        /// A tool the pending plan no longer offers, in llm-runner's fixed removal wording.
        2 ToolRemoval,
        /// A native declaration that makes a tool callable without replacing the tool list.
        #[serde(rename = "tool_addition")]
        3 ToolAddition,
        /// A tool still in the applied plan whose earlier removal note was undone.
        4 ToolRestored,
    }
}

impl PlanNote {
    /// The tool that this undo makes callable again.
    pub fn restored_tool(&self) -> Option<&str> {
        if self.kind != PlanNoteKind::ToolRestored {
            return None;
        }
        // The stored text is llm-runner's pinned string. Keep accepting these exact bytes
        // when reading logs, even if later versions render the addition differently.
        self.text
            .strip_prefix("Tool \"")?
            .strip_suffix("\" is now available.")
            .filter(|name| !name.is_empty())
    }
}

fn validate_plan_note(note: &PlanNote) -> Result<(), DecodeError> {
    if note.kind == PlanNoteKind::ToolRestored && note.restored_tool().is_none() {
        return Err(DecodeError::new(
            "PlanNote.text",
            DecodeErrorKind::BadValue("a restored tool note must use the fixed addition wording"),
        ));
    }
    Ok(())
}

message! {
    /// One plan note: its text or native tool definition, and the form used to render it.
    #[derive(Debug, Clone, PartialEq, Eq, Serialize)]
    pub struct PlanNote {
        1 req kind: PlanNoteKind,
        2 req text: String,
        3 req form: String,
        /// Native declarations cannot be skipped by an older reader: they make a tool callable.
        #[serde(skip_serializing_if = "Option::is_none")]
        4 opt [must] tool: PlanNoteTool,
        /// The delivering run's tool routing facts, not the latest pending plan's facts.
        #[serde(skip_serializing_if = "Option::is_none")]
        5 opt [must] tool_dispatch: String,
    } => validate_plan_note
}

message! {
    /// The model-facing part of a tool-addition note, independent of its dispatch route.
    #[derive(Debug, Clone, PartialEq, Eq, Serialize)]
    pub struct PlanNoteTool {
        1 req name: String,
        2 req description: String,
        3 req input_schema: String,
    }
}

impl PlanNote {
    pub fn is_anthropic_addition(&self) -> bool {
        self.kind == PlanNoteKind::ToolAddition && self.form == "anthropic_tool_addition"
    }

    /// The tool named by the stored declaration or by llm-runner's fixed correction text.
    pub fn named_tool(&self) -> Option<&str> {
        match self.kind {
            PlanNoteKind::System => None,
            PlanNoteKind::ToolAddition => self.tool.as_ref().map(|tool| tool.name.as_str()),
            PlanNoteKind::ToolRestored => self.restored_tool(),
            PlanNoteKind::ToolRemoval => self
                .plain_removal_subject()
                .or_else(|| moved_subject(&self.text).filter(|name| !name.is_empty())),
        }
    }

    fn plain_removal_subject(&self) -> Option<&str> {
        self.text
            .strip_prefix("Tool \"")?
            .strip_suffix("\" is no longer available. Do not call it.")
            .filter(|name| !name.is_empty())
    }
}

message! {
    /// What the run whose start shares this record's batch tells the model about the pending
    /// refresh `generation` under policy `notes_until_rebuild` (llm-runner `plan_notes`), while
    /// the system text and tools of the applied plan keep rendering. `notes` render right after
    /// the message of ordinal `anchor`, the last message of the user turn that starts the run, in
    /// every request until the change applies in full. `refused_tools` are the tools the pending
    /// plan removes: from this run on, a call to one is refused with its removal wording, whether
    /// or not a note announced it. `model_key` is the model and route the notes' form was chosen
    /// for. A ledger record, so reads, history and step counts never see a note.
    #[derive(Debug, Clone, PartialEq, Eq, Serialize)]
    pub struct PlanNotes {
        1 req generation: u64,
        2 req anchor: u64,
        3 rep notes: PlanNote,
        4 rep refused_tools: String,
        5 req model_key: String,
        /// Encode the notes at an anchor as one system turn with content blocks on Claude,
        /// rather than the original separate system turns with string content.
        #[serde(skip_serializing_if = "Option::is_none")]
        6 opt [must] blocks: bool,
        /// Refused names whose wording directs calls to code programs instead.
        #[serde(skip_serializing)]
        7 rep [must] moved_tools: String,
    } => validate_plan_notes
}

impl Record {
    /// Whether this record ended the named submission's current place in the queue.
    pub fn removes_queued_send(&self, submission_id: &str) -> bool {
        self.removed_queued_submission() == Some(submission_id)
    }

    pub(crate) fn removed_queued_submission(&self) -> Option<&str> {
        match self {
            Self::RunStart(start) => start.submission_id.as_deref(),
            Self::Delivery(delivery) => Some(&delivery.submission_id),
            Self::Retraction(retraction) => Some(&retraction.submission_id),
            Self::SendEnded(ended) => Some(&ended.submission_id),
            _ => None,
        }
    }

    /// The indexed records that can describe the current queue entry, not earlier uses of its id.
    pub fn current_queued_records<'a>(
        records: &'a [(u64, Self)],
        submission_id: &str,
    ) -> &'a [(u64, Self)] {
        let first =
            Self::current_queued_offset(records.iter().map(|(_, record)| record), submission_id);
        &records[first..]
    }

    /// The start of the current occurrence in records ordered from oldest to newest.
    pub fn current_queued_offset<'a>(
        mut records: impl DoubleEndedIterator<Item = &'a Self> + ExactSizeIterator,
        submission_id: &str,
    ) -> usize {
        records
            .rposition(|record| record.removes_queued_send(submission_id))
            .map_or(0, |at| at + 1)
    }

    /// Inspect only records already looked up by submission id, including ended occurrences.
    pub fn queued_records_have_mode<'a>(
        records: impl IntoIterator<Item = &'a Self>,
        submission_id: &str,
    ) -> bool {
        records.into_iter().any(|record| {
            matches!(record, Self::QueuedSend(send)
                if send.submission_id == submission_id && send.refuse_spend_limit.is_some())
        })
    }

    pub(crate) fn validate_tool_removal_facts(&self) -> Result<(), DecodeError> {
        match self {
            Self::PlanNotes(notes) => validate_plan_notes(notes),
            Self::RefreshApplied(applied) => validate_refresh_applied(applied),
            _ => Ok(()),
        }
    }
}

impl PlanNotes {
    /// The tools whose latest recorded change refuses calls. A correction renders alongside
    /// a removal but allows calls to the tool again.
    pub fn refusals(delivered: &[Self]) -> std::collections::BTreeSet<&str> {
        let mut refused = std::collections::BTreeSet::new();
        for delivery in delivered {
            refused.extend(delivery.refused_tools.iter().map(String::as_str));
            for name in delivery.notes.iter().filter_map(PlanNote::restored_tool) {
                refused.remove(name);
            }
        }
        refused
    }
}

values! {
    /// What a [`PersistentNote`] adds to a persistent-reasoning run's requests.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
    pub enum PersistentNoteKind {
        /// An OpenAI API-key run's deadline renewal: the `configuration_update` input item that
        /// asks for a new 24-hour deadline, sent after the tool results once the latest stored
        /// `reasoning_deadline` has passed. It has no text: the item is fixed.
        1 ApiRenewal,
        /// A ChatGPT run's 12-hour budget renewal: the developer message naming the new task
        /// deadline, which replaces the previous one.
        2 DeadlineRenewal,
        /// A ChatGPT run's `<current_time_reminder>` developer message.
        3 TimeReminder,
        /// A ChatGPT run's `<persistent_mode>` developer message, written at the run's start
        /// when the session has not sent the same instructions before.
        4 ModeInstructions,
        /// A ChatGPT run's first budget message (`<developer_instructions>` and the deadline),
        /// written at the run's start.
        5 TurnBudget,
    }
}

message! {
    /// Input a persistent-reasoning run adds to its requests, recorded durably before the first
    /// request that carries it, so a resumed run sends the same bytes. It renders right after
    /// the conversation message whose ordinal is `anchor` (the newest message placed when the
    /// note was written; 0 renders it before every message), in every later request of the
    /// session, after any earlier note at the same anchor. A transcript record because the
    /// model sees it: it leaves the window with the message it follows, at a compaction cut or a
    /// revert. It is not a message, so reads, history and step counts never see it.
    #[derive(Debug, Clone, PartialEq, Eq, Serialize)]
    pub struct PersistentNote {
        1 req run_id: String,
        2 req anchor: u64,
        3 req kind: PersistentNoteKind,
        /// The developer message's exact text; absent for an API renewal.
        4 opt text: String,
        /// When the note was decided, in milliseconds since the Unix epoch: the start of the
        /// budget it names for a budget or renewal, the time it names for a reminder.
        5 req at_ms: u64,
    }
}

message! {
    /// The session was converted here from the old log format, written in the batch that holds
    /// the last of its converted records. Nothing happened in the session: the record's time is
    /// the one the old `session.head` served as the session's last update before the conversion,
    /// so the head reads the same after it, and later records advance it.
    #[derive(Debug, Clone, PartialEq, Eq, Serialize)]
    pub struct Moved {
        /// The move that wrote it, `store-move:<uuid>`.
        1 req move_id: String,
        /// When the session last changed, as the current `session.head` serves it (`updated_at`).
        2 req source_activity_ms: u64,
        /// The source log's lineage, retained as the session's output-reference namespace.
        /// Readers must preserve it so references handed out before conversion still resolve.
        3 opt [must] source_lineage: String,
    }
}

values! {
    /// What a [`Fork`] record says happened to its fork.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
    pub enum ForkEvent {
        /// The fork was prepared: who prepared it, the head request it is based on, and how long
        /// it lives idle and is kept afterwards. The first record of a fork's session.
        1 Prepared,
        /// An ask's numbered attempt began, once the head request the fork is based on was
        /// rebuilt to its recorded digest, under the routing admission it names when the account
        /// is routed.
        2 AskStarted,
        /// Usage the attempt in flight has incurred so far, kept so a restart can store it.
        3 AskUsage,
        /// The attempt ended with a stored answer, finish and usage.
        4 AskFinished,
        /// The attempt was refused after it began and before any model call (routing held or
        /// blocked it, or chose another account): nothing is stored for the ask.
        5 AskRefused,
        /// The fork ended: by its preparer, or because a reply held a tool call.
        6 Ended,
        /// The fork's preparer lost the right to fork the head, so the fork answers nobody.
        7 Revoked,
        /// The routing admission it names was released.
        8 Released,
        /// The finished attempt's spend is in the usage export.
        9 Billed,
    }
}

message! {
    /// One fact of a fork of a head session (llm-runner `fork_answer`): a private branch that asks
    /// questions of a copy of the head's last served request. A fork lives in a short-lived
    /// session of its own, never the head's, holding only these records; its session's records
    /// fold into the fork's state in order. `event` says which fields are set.
    #[derive(Debug, Clone, PartialEq, Serialize)]
    pub struct Fork {
        1 req fork_id: String,
        2 req event: ForkEvent,
        /// Wall-clock time of the fact, in milliseconds since the Unix epoch.
        3 req at_ms: u64,
        4 opt ask_id: String,
        /// The attempt's number for its ask, counted from 1.
        5 opt attempt: u64,
        6 opt question: String,
        7 opt answer: String,
        /// The answer's finish, verbatim (llm-runner `ForkFinish`).
        8 opt finish: String,
        /// llm-runner `RunUsage` JSON.
        9 opt usage: serde_json::Value,
        /// The preparing principal, as fork admission matched it.
        10 opt principal: String,
        /// Owned by the fork's server: the head request the fork is based on, and what the head
        /// froze for routing.
        11 opt base: serde_json::Value,
        12 opt admission_id: String,
        /// How long the fork lives after its last counted activity.
        13 opt idle_ms: u64,
        /// How long the fork's session is kept after the fork can last be used.
        14 opt retain_ms: u64,
        /// Owned by the fork's server: why an attempt was refused, and other facts no fold reads.
        15 opt detail: serde_json::Value,
        /// The effort hint the ask's caller sent (llm-runner `fork_effort`), on the attempt's
        /// `AskStarted`. Part of the ask's identity: a stored answer replays only for the same
        /// hint, or for none when the ask sent none.
        16 opt effort: String,
        /// The lowered effort the attempt sent for its answer, on its `AskFinished`. Absent when
        /// the hint changed nothing.
        17 opt effort_applied: String,
    }
}

values! {
    /// What a [`Retention`] record says happened to the session's retention (llm-runner
    /// `session_retention`).
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
    pub enum RetentionEvent {
        /// A starter's policy froze: the first send carrying one, which writes this in its own
        /// batch. A session has at most one.
        1 Set,
        /// The session's owner released it: it is deleted once no run is active or paused, no
        /// send is queued and no spend is owed. Written and synced before the release is answered.
        2 Released,
    }
}

message! {
    /// One fact of a session's retention: its policy froze, or its owner released it. Neither is
    /// activity: a policy rides the send that carries it, and release doesn't move the clocks a
    /// policy counts from.
    #[derive(Debug, Clone, PartialEq, Serialize)]
    pub struct Retention {
        1 req event: RetentionEvent,
        /// Wall-clock time of the fact, in milliseconds since the Unix epoch.
        2 req at_ms: u64,
        /// On `Set`: the policy as admission decoded it (llm-runner `RetentionPolicy` JSON).
        3 opt policy: serde_json::Value,
    }
}

message! {
    /// A session that ran outside the current compaction contract moved onto it: the run whose
    /// start shares this record's batch is its first run on the contract. The messages already
    /// placed, the session's first through `through_ordinal`, keep their records and their facts; what
    /// `session.entries` serves about them on the contract was decided here, once, and is stored
    /// in the session object `overlay` names. Written after the run's input records, so the run's
    /// start is still followed directly by its input. A session enrolls at most once.
    #[derive(Debug, Clone, PartialEq, Serialize)]
    pub struct CompactionEnrolled {
        /// The newest message placed before the enrolling run.
        1 req through_ordinal: u64,
        /// The highest part number any request before the enrolling run showed the model, or 0:
        /// the earlier messages' parts are numbered after it.
        2 req tag_floor: u64,
        /// The last part number the earlier messages took. The enrolling run's own messages are
        /// numbered after it.
        3 req tag_high: u64,
        4 req overlay: EnrollmentOverlayRef,
    }
}

message! {
    /// Where an enrollment's per-message decisions are stored: a session object written under the
    /// open log, as an import's id map is, and durable before the batch whose
    /// `CompactionEnrolled` names it. Its body is an [`EnrolledEntries`].
    #[derive(Debug, Clone, PartialEq, Eq, Serialize)]
    pub struct EnrollmentOverlayRef {
        1 req log: crate::codec::Id128,
        2 req generation: crate::codec::Id128,
        /// The seq the session's next record would take when the object was written, which the
        /// enrolling run's start batch then takes unless another record came first. It keeps the
        /// object's name apart from every other enrollment object the session could write: a
        /// later one is written at a later seq, unless no batch named this one.
        3 req seq: u64,
    }
}

message! {
    /// What `session.entries` serves about one message placed before a session enrolled in the
    /// current compaction contract, in place of its own facts' contract members, which were
    /// recorded off the contract.
    #[derive(Debug, Clone, PartialEq, Serialize)]
    pub struct EnrolledEntry {
        1 req ordinal: u64,
        /// The part number before the message's first numbered part, in the projection's
        /// numbering.
        2 req tag_base: u64,
        /// The message's own time, else the newest earlier entry's, else 0.
        3 req written_at_ms: u64,
        /// A global system message: the enrolling run's system text takes its place, so it is
        /// neither served nor rendered, and takes no part numbers.
        4 req suppressed: bool,
        /// Who delivered it, where the session's records show a module other than the owner
        /// sent it.
        5 opt notice: Notice,
    } => answer_check::decode_enrolled_entry
}

message! {
    /// An enrollment's per-message decisions, the body of the object [`EnrollmentOverlayRef`]
    /// names: one entry per ordinal from the session's first message through the enrollment's
    /// `through_ordinal`, in order.
    #[derive(Debug, Clone, PartialEq, Serialize)]
    pub struct EnrolledEntries {
        1 rep entries: EnrolledEntry,
    }
}

message! {
    /// A structured-output run's final result.
    #[derive(Debug, Clone, PartialEq, Serialize)]
    pub struct StructuredResult {
        1 req run_id: String,
        2 req result: serde_json::Value,
    }
}

impl Value for PauseReason {
    const WIRE: Wire = Wire::Varint;
    const NAME: &'static str = "PauseReason";
    fn write(&self, out: &mut Vec<u8>) {
        let n: u64 = match self {
            PauseReason::AuthRequired => 1,
            PauseReason::Restart => 2,
            PauseReason::AccountLimit => 3,
            PauseReason::ToolHeld => 4,
            PauseReason::SpendLimit => 5,
            PauseReason::SpendCheck => 6,
            PauseReason::SpendingUnsettled => 7,
        };
        put_varint(out, n);
    }
    fn read(raw: Raw<'_>) -> Result<Self, DecodeError> {
        let n = u64::read(raw).map_err(|e| DecodeError::new(Self::NAME, e.kind))?;
        Ok(match n {
            1 => PauseReason::AuthRequired,
            2 => PauseReason::Restart,
            3 => PauseReason::AccountLimit,
            4 => PauseReason::ToolHeld,
            5 => PauseReason::SpendLimit,
            6 => PauseReason::SpendCheck,
            7 => PauseReason::SpendingUnsettled,
            other => {
                return Err(DecodeError::new(
                    Self::NAME,
                    DecodeErrorKind::UnknownVariant(other),
                ))
            }
        })
    }
}

message! {
    /// A run continued after a crash or a restart: what it rebuilt from its records without
    /// calling anyone, what it does again because no durable record of it survived, and which
    /// calls may have run without a recorded result. Those calls are never sent again.
    #[derive(Debug, Clone, PartialEq, Serialize)]
    pub struct Resumed {
        1 req run_id: String,
        /// The seq of the last durable record the resume read.
        2 req resumed_from_seq: u64,
        /// Messages of the rebuilt conversation, every earlier run included.
        3 req messages: u64,
        /// The run's model steps whose answer is durable and isn't asked for again.
        4 req model_steps: u64,
        /// Durable results of the run's open tool batch, used as recorded.
        5 req tool_results: u64,
        6 rep redone: Redo,
        7 rep indeterminate: ToolCallId,
        /// Whether this batch also ended the run after a saved spending pause.
        /// Absent for legacy resumes and resumes outside that scope.
        #[serde(skip)]
        8 opt [must] terminal_batch: bool,
    }
}

message! {
    /// One thing a resume does again: a model step asked for again (`step_id`), or a planned
    /// call dispatched because it has no durable intent (`tool_call_id`). Exactly one is set.
    #[derive(Debug, Clone, PartialEq, Eq, Serialize)]
    pub struct Redo {
        1 opt step_id: u64,
        2 opt tool_call_id: ToolCallId,
    }
}

/// The service and operation that can give a fresh answer to a spend-limit pause.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum SpendLimitQuestion {
    BudgetOwner,
    RoutingAdmission,
    RoutingContinuation { wall_attempt_seq: u64 },
}

/// The answer that paused a run and the durable identity of the question that got it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SpendLimitPause {
    pub detail: broca_protocol::SpendLimitReached,
    /// Budget request id, run admission id, or refused continuation admission id. Asking
    /// routing for a fresh continuation also requires a fresh selection id.
    pub request_id: String,
    pub question: SpendLimitQuestion,
}

mod spend_limit_disposition;
pub use spend_limit_disposition::SpendLimitDisposition;

impl SpendLimitPause {
    /// A newer runner can leave a cause list on disk. Readers must preserve it there,
    /// but the runner contract puts causes on the run, never inside its spending detail.
    pub fn limit_for_reply(&self) -> broca_protocol::SpendLimitReached {
        let mut detail = broca_protocol::SpendLimitReached::new(self.detail.limit.clone());
        detail.card_id.clone_from(&self.detail.card_id);
        detail
    }
}

impl Value for SpendLimitPause {
    const WIRE: Wire = Wire::Len;
    const NAME: &'static str = "SpendLimitPause";

    fn write(&self, out: &mut Vec<u8>) {
        serde_json::to_value(self)
            .expect("a spend-limit pause serializes as JSON")
            .write(out);
    }

    fn read(raw: Raw<'_>) -> Result<Self, DecodeError> {
        let json = serde_json::Value::read(raw)?;
        // A build cannot open a pause with a scope or period its budget decoder does not know.
        // In particular, 0.4.213 uses the closed enums in cortexkit-role-budget 0.1.0. The active
        // writer and its rollback reader must both read a new value before the owner sends it.
        let pause: Self = serde_json::from_value(json.clone()).map_err(|error| {
            DecodeError::new(Self::NAME, DecodeErrorKind::BadJson(error.to_string()))
        })?;
        if serde_json::to_value(&pause).ok().as_ref() != Some(&json) {
            return Err(DecodeError::new(
                Self::NAME,
                DecodeErrorKind::BadValue("spend-limit pause would lose evidence"),
            ));
        }
        Ok(pause)
    }
}

impl crate::held::HeldBytes for SpendLimitPause {
    fn heap_bytes(&self) -> usize {
        self.request_id.capacity()
            + self.detail.limit.id.as_ref().map_or(0, String::capacity)
            + self.detail.card_id.as_ref().map_or(0, String::capacity)
            + crate::held::HeldBytes::heap_bytes(&self.detail.causes)
    }
}

mod account_question;
mod model_return_wait;
pub use model_return_wait::ModelReturnWait;
mod routing_admission;
mod unsettled_wait;
pub use account_question::{
    AccountQuestion, AccountQuestionInput, InvalidAccountQuestion, ValidatedAccountQuestion,
};
pub use routing_admission::{
    moved_at_a_wall, AdmissionCandidate, AdmissionCandidates, AdmissionParams,
    InvalidRoutingAdmission, RoutingAdmission, ValidatedRoutingAdmission,
};
pub use unsettled_wait::UnsettledWait;

message! {
    /// A run paused without ending; it resumes as the same run when the cause clears.
    #[derive(Clone, PartialEq, Serialize)]
    pub struct Pause {
        1 req run_id: String,
        2 req reason: PauseReason,
        3 opt ts_ms: u64,
        /// Owned by the provider layer: the error that paused the run.
        4 opt error: broca_protocol::json::Json,
        /// Owned by the run loop: when an account-limit pause may resume.
        5 opt account_limit: broca_protocol::json::Json,
        #[serde(skip_serializing_if = "Option::is_none")]
        6 opt [must] spend_limit: Box<SpendLimitPause>,
        /// Private request evidence, available only through the session record codec.
        #[serde(skip_serializing)]
        7 opt [must] routing_admission: Box<RoutingAdmission>,
        #[serde(skip_serializing)]
        8 opt [must] unsettled: Box<UnsettledWait>,
    } => validate_pause
}

impl std::fmt::Debug for Pause {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // A pause may be logged for unrelated failures. Its private request belongs only in storage.
        f.debug_struct("Pause")
            .field("run_id", &self.run_id)
            .field("reason", &self.reason)
            .field("ts_ms", &self.ts_ms)
            .field("error", &self.error)
            .field("account_limit", &self.account_limit)
            .field("spend_limit", &self.spend_limit)
            .finish()
    }
}

fn validate_pause(pause: &Pause) -> Result<(), DecodeError> {
    if (pause.reason == PauseReason::SpendLimit) != pause.spend_limit.is_some() {
        return Err(DecodeError::new(
            "Pause.spend_limit",
            DecodeErrorKind::BadValue("evidence is required exactly for a spend-limit pause"),
        ));
    }
    pause.validate_unsettled()?;
    Ok(())
}

message! {
    /// A tool provider took responsibility for answering a dispatched call later. The call is
    /// not indeterminate while it is held: its result arrives as a late result.
    #[derive(Debug, Clone, PartialEq, Serialize)]
    pub struct ToolHeld {
        1 req batch_id: String,
        2 req tool_call_id: ToolCallId,
        3 req call_key: String,
        4 req module: String,
        5 req reason: String,
        6 opt detail_digest: String,
        7 req held_at_ms: u64,
        /// Whether later calls of the batch wait for this one.
        8 req sequential: bool,
    }
}

values! {
    /// What a tool-call budget firing does.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
    pub enum BudgetFiring {
        /// Reminds the model how many calls it has made.
        1 Nudge,
        /// Asks the model to finish: the next step is the run's last, with tools disabled.
        2 Finalize,
    }
}

message! {
    /// A tool-call budget threshold fired. The message it placed is a transcript `Input` right
    /// after it.
    #[derive(Debug, Clone, PartialEq, Serialize)]
    pub struct BudgetFire {
        1 req run_id: String,
        2 req firing: BudgetFiring,
        3 req threshold: u64,
        /// The conversation position the message took.
        4 req ordinal: u64,
        /// The text the record stored; older records didn't store it.
        5 opt caller_text: String,
        6 opt tags_v1: serde_json::Value,
        /// For a nudge, its index in the run's frozen budget. Decided when the firing was
        /// written, so the fold never re-derives which nudge fired.
        7 opt nudge_index: u64,
    }
}

message! {
    /// A steer accepted into a running run. It keeps its messages: they are durable from
    /// acceptance, and the transcript gets copies where the next step boundary places them.
    #[derive(Debug, Clone, PartialEq, Serialize)]
    pub struct Steer {
        1 rep input: Message,
        2 opt written_at_ms: u64,
        3 opt tags_v1: serde_json::Value,
        /// The receipt: sender, send id, delivery, retention, title and hooks.
        4 opt receipt: broca_protocol::json::Json,
        /// Where the bytes of each medium the steer's messages carry are stored, which the
        /// messages' transcript copies point at. A record carrying any is refused by a reader
        /// that doesn't know the field.
        5 rep [must] media: SendMedia,
        /// The steer's display marks (llm-runner's `MessageMarks` JSON), which reads serve on the
        /// messages it places. A reader that doesn't know the field would place them without
        /// their marks, so it is must-understand.
        6 opt [must] message_marks: serde_json::Value,
        /// True, and present, exactly when `message_marks` names its speaker (llm-runner's
        /// `SpeaksFor.name`, a display name). It carries nothing a reader uses: the name is in
        /// `message_marks`. Its must-understand bit makes a reader that predates speaker names refuse the
        /// record rather than serve the speaker without its name. Absent otherwise, so a record
        /// without a name keeps the bytes it had before names existed.
        7 opt [must] named_speaker: bool,
        /// True, and present, exactly when `message_marks` keeps the notice, as
        /// `EntryFacts::kept_notice` says.
        8 opt [must] kept_notice: bool,
    }
}

message! {
    /// A queued send delivered into a running run: as user messages placed at the next step
    /// boundary, as turn-scoped system text, or as text appended to a tool result.
    #[derive(Debug, Clone, PartialEq, Serialize)]
    pub struct Delivery {
        1 req submission_id: String,
        2 req run_id: String,
        /// `steer`, `turn_system` or `tool_result`.
        3 req mode: String,
        4 rep input: Message,
        5 opt tool_call_id: ToolCallId,
        6 opt appended_text: String,
        7 opt written_at_ms: u64,
        8 opt tags_v1: serde_json::Value,
        /// Whether the record listed `input` at all, which an empty list can't show.
        9 opt input_listed: bool,
        /// The message the send became, which its receipt names. Absent on every delivery that
        /// was recorded without it, whose receipt names the run instead: a receipt that was given
        /// once never changes. A reader that doesn't know the field answers that older form.
        #[serde(skip_serializing_if = "Option::is_none")]
        10 opt message: DeliveredMessage,
    }
}

message! {
    /// The stored message a delivered send's receipt names. It is kept with the delivery because
    /// the message itself can go: an undo takes it out of the conversation, and the send's receipt
    /// has to stay as it was.
    #[derive(Debug, Clone, PartialEq, Eq, Serialize)]
    pub struct DeliveredMessage {
        /// The message's id, as `EntryFacts::mid` has it: the send's own message, its first one if
        /// it has several, or for text appended to a tool result the message holding that result.
        /// Absent only when that result's message wasn't stored yet.
        1 opt mid: String,
        /// For text appended to a tool result: the key of the call whose result carries it.
        2 opt call_key: String,
    }
}

values! {
    /// When a caller asked a run to stop.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
    pub enum CancelPoint {
        1 Now,
        2 StepBoundary,
    }
}

message! {
    /// When and why a queued send ended undelivered.
    #[derive(Debug, Clone, PartialEq, Serialize)]
    pub struct QueueEnd {
        /// Owned by the queue: why it ended, as `SendEnded.reason` stores it.
        1 req reason: serde_json::Value,
        2 req at_ms: u64,
    }
}

message! {
    /// A queued send withdrawn before it was placed: by its sender, or because admitting it as
    /// a run failed.
    #[derive(Debug, Clone, PartialEq, Serialize)]
    pub struct Retraction {
        1 req submission_id: String,
        /// Owned by admission: why admitting the send failed, when it did.
        2 opt failure: serde_json::Value,
        /// Present when the send ended undelivered instead of being retracted: `failure` is then
        /// the error its run ended with, and no `SendEnded` is written. One record holds both, so
        /// a restart finds both or neither. A reader that skipped it would report the send as
        /// retracted, so it is must-understand.
        3 opt [must] ended: QueueEnd,
    }
}

message! {
    /// A queued send ended undelivered: replaced by a newer send with the same dedupe key, or
    /// expired.
    #[derive(Debug, Clone, PartialEq, Serialize)]
    pub struct SendEnded {
        1 req submission_id: String,
        /// Owned by the queue: why it ended.
        2 opt reason: serde_json::Value,
    }
}

impl SendEnded {
    /// Whether the repair of a damaged log wrote this end: nobody knows whether the send was
    /// delivered.
    pub fn by_repair(&self) -> bool {
        self.reason
            .as_ref()
            .and_then(|reason| reason.get("cause"))
            .and_then(serde_json::Value::as_str)
            == Some(STORAGE_DAMAGE)
    }
}

message! {
    /// The ordered delivery list of a queued send, written just before its `QueuedSend`.
    #[derive(Debug, Clone, PartialEq, Serialize)]
    pub struct DeliveryOrdered {
        1 req submission_id: String,
        /// Owned by the queue: the delivery modes in order, the dedupe key and the expiry.
        2 req order: serde_json::Value,
        /// The sender whose dedupe key the send carries, when it isn't the session's owner.
        3 opt sent_by: serde_json::Value,
    }
}

crate::values! {
    /// What the runner decided about a request to move a queued send into the running turn, as
    /// llm-runner's `PromoteReply` answers it.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
    #[serde(rename_all = "snake_case")]
    pub enum PromoteOutcome {
        /// The send was queued and a run was active: that run takes it at its next step, as a
        /// steer. If the run ends first, the send starts a turn of its own from its old place.
        1 Promoted,
        /// It had already started a run or joined one.
        2 Delivered,
        /// It is still queued as before, because no run was active.
        3 NotPromoted,
        /// The caller has no such send, or it ended without being delivered.
        4 NotQueued,
    }
}

message! {
    /// The first answer to one `session.promote` request: a queued send is moved into the running
    /// turn, or why it wasn't. One is written for every first answer, before it is given, so that
    /// a repeat of the request is answered the same after a restart and never decides again. Only
    /// the outcome `Promoted` changes the session's state.
    #[derive(Debug, Clone, PartialEq, Eq, Serialize)]
    pub struct SendPromoted {
        1 req request_id: String,
        /// The attested caller, as `BindPrincipal::canonical_owner_string` spells it. Request ids
        /// are kept apart by caller, as send ids are.
        2 req caller: String,
        3 req send_id: String,
        /// The queued submission `send_id` named. Absent when the caller has no such send.
        4 opt submission_id: String,
        5 req outcome: PromoteOutcome,
        /// Why a send that is still queued wasn't promoted, as llm-runner's `PromoteReason` spells
        /// it.
        6 opt reason: String,
        /// The run that was active when this was decided: the one a promoted send was moved into.
        7 opt run_id: String,
        8 req at_ms: u64,
    }
}

crate::values! {
    /// What a queued send is waiting for before it can run.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
    #[serde(rename_all = "snake_case")]
    pub enum SendWaitReason {
        /// The credential vault was restarting, so the request for the run's sign-in never
        /// reached it.
        1 CredentialVaultUnavailable,
        /// The Spending Tracker did not answer the send's spending check.
        2 SpendCheck,
    }
}

message! {
    /// Whether a queued send waits for something that refused its run before the start. The first
    /// one is written before anybody is told about the wait, and another one each time the send
    /// starts or stops waiting for it, so that a restart finds the wait as it was. A send that
    /// left the queue has none any more: its start or its end is the last word.
    #[derive(Debug, Clone, PartialEq, Eq, Serialize)]
    pub struct SendWaiting {
        1 req submission_id: String,
        2 req reason: SendWaitReason,
        /// When this reason first blocked the send. Its wait counts from this time, even if the
        /// send has since waited for another reason.
        3 req first_refused_ms: u64,
        /// False when the send is no longer waiting for this reason.
        4 req waiting: bool,
        /// When the send started or stopped waiting, not the origin of its clock.
        5 req at_ms: u64,
    }
}

message! {
    /// A restore from a backup's marker. Once the latest run is finished and the queue is empty,
    /// it clears the operational fold's owed billing and pre-restore cache-send evidence without
    /// asserting that anything was paid. `at_ms` is when the restore occurred, not when a person
    /// wrote, so it is not ordinary chat activity. Adds no transcript entry and no checkpoint
    /// member.
    #[derive(Debug, Clone, PartialEq, Eq, Serialize)]
    pub struct RestoreBoundary {
        1 req at_ms: u64,
    }
}

message! {
    /// The context-ceiling check before a step's request: the request doesn't fit the model's
    /// window even after the compaction provider's answer, so the run ends without sending it.
    /// `detail` is the protocol's `ContextCeilingDetail` (the usable window, the request's tokens
    /// and why), kept as the caller reads it; absent when the check let the step send.
    #[derive(Debug, Clone, PartialEq, Serialize)]
    pub struct CeilingDecided {
        1 req step_id: u64,
        2 opt detail: serde_json::Value,
    }
}

message! {
    /// A step's output-token cap, lowered below the run's frozen cap before the step's request
    /// was sent, so the estimated input plus the output reservation stays inside the context
    /// limit. Written only for a step whose cap was lowered, and durable before the request goes
    /// out, so a resume renders the cap the provider saw.
    #[derive(Debug, Clone, PartialEq, Serialize)]
    pub struct OutputCapLowered {
        1 req step_id: u64,
        /// The cap the step's request carries.
        2 req max_output_tokens: u32,
        /// The input-token estimate the cap was derived from, kept for diagnosis only.
        3 req estimated_input_tokens: u64,
        /// The run's frozen context limit the estimate was checked against.
        4 req context_limit: u64,
    }
}

message! {
    /// The provider refused a run's strict structured-output schema as too large a grammar, so
    /// the run's schema goes out without the strict flag from here on: its step is sent again,
    /// and a resume renders the run downgraded. Durable before the step is sent again.
    #[derive(Debug, Clone, PartialEq, Serialize)]
    pub struct StructuredDowngraded {
        1 req run_id: String,
    }
}

message! {
    /// The run's own model refused a step with a content filter, and the step goes to the
    /// run's refusal-fallback model instead. The refused answer is not kept. Its billed usage
    /// counts toward the run, and the schedule the refusal armed applies to the session. Durable
    /// before the step is sent to the fallback, and a resume sends the step there again.
    #[derive(Debug, Clone, PartialEq, Serialize)]
    pub struct StepRefused {
        1 req run_id: String,
        2 req step_id: u64,
        3 req usage: Usage,
        /// Owned by the provider layer: the model that answered and each model's usage, when
        /// the provider handed the request on itself.
        4 opt served_model: String,
        5 opt usage_iterations: serde_json::Value,
        /// How many content blocks the refused answer held.
        6 req discarded_blocks: u32,
        /// Owned by the run loop: the refusal-fallback schedule after this refusal.
        7 req schedule: serde_json::Value,
        8 opt ts_ms: u64,
        /// The refused step's usage split by model, as `StepEnd::by_model`: a refused step was
        /// billed, so it counts as a step of the model that refused.
        9 rep [must] by_model: ModelStepUsage,
        /// The category Anthropic gave the refusal (`stop_details.category`, such as `bio` or
        /// `cyber`), which picks the fallback targets. Absent when the refusal named none.
        #[serde(skip_serializing_if = "Option::is_none")]
        10 opt category: String,
        /// A `client`-mode refusal, written before the step is retried in the same request on a
        /// fallback target (the exact refused request, re-addressed, with the refusal's credit
        /// when it gave one), or the record of such a retry refused too. The credit lives only in
        /// memory, so a resume that finds this record without the step's end starts the step
        /// over on the run's own model, and the record's `schedule` is not applied: the step's
        /// own end carries the schedule a served retry starts. A reader that doesn't know the
        /// field would resume the step on the fallback model instead.
        #[serde(skip_serializing_if = "Option::is_none")]
        11 opt [must] credited: bool,
    }
}

message! {
    /// The run renders with a different config than it froze, from here on. Written in two
    /// places. A paused run resumed before any provider call, whose provider now renders with
    /// a different config: only before the first call is that safe, since no request bytes
    /// depend on the old config. And together with an [`AuthRefrozen`], in the same batch, when
    /// the run moves to another account at a quota wall and its config names the account (a
    /// Claude Code persona does): the next request is the first on the new account, which has
    /// none of the old account's cache to keep. A resume that finds any other config change
    /// after a provider call still ends the run.
    #[derive(Debug, Clone, PartialEq, Serialize)]
    pub struct ConfigRefrozen {
        1 req run_id: String,
        2 opt ts_ms: u64,
        3 req renderer_version: u32,
        /// Owned by the provider layer, as the run start's render config is.
        4 req render_config: serde_json::Value,
        /// A lower context window accepted on an account move. Absent when the window stays.
        /// A reader that missed it could send requests larger than the account's window.
        #[serde(skip_serializing_if = "Option::is_none")]
        5 opt [must] context_limit: u64,
    }
}

message! {
    /// The run uses another provider account than it froze, from here on: its later requests
    /// and its spend name this account. Written when a paused run resumes on another account
    /// routing gives it, and when routing moves the run to another account inside a step whose
    /// account spent its usage window. Account metadata changes no request bytes, so this may
    /// follow provider calls; a config that names the account is refrozen with it (see
    /// [`ConfigRefrozen`]). Not written for a run paused on its account's limit, which resumes
    /// only on that account.
    #[derive(Debug, Clone, PartialEq, Serialize)]
    pub struct AuthRefrozen {
        1 req run_id: String,
        2 opt ts_ms: u64,
        /// Owned by admission, as the run start's auth selection is.
        3 req auth_selection: serde_json::Value,
        /// Previous admission evidence. It does not change the newly frozen selection.
        #[serde(skip_serializing)]
        4 opt replaces: Box<AuthReplaced>,
    }
}

message! {
    /// The runner sent a request to keep the session's prompt cache warm: the prefix a step's
    /// request wrote, read again so it outlives the wait. Billed, and counted toward how long
    /// the cache lives.
    #[derive(Debug, Clone, PartialEq, Serialize)]
    pub struct Warmed {
        1 req run_id: String,
        /// The step whose request was refreshed.
        2 req step_id: u64,
        /// What asked for it: `keep_warm` for a run's own tool wait, `source_keep_warm`, or
        /// absent for a caller's manual warm.
        3 opt trigger: String,
        /// The step's request whose prefix was refreshed.
        4 req request_body_sha256: Digest,
        /// The warm request's own body.
        5 req warm_body_sha256: Digest,
        6 req usage: Usage,
        7 opt served_account_ref: String,
        8 req sent_at_ms: u64,
        /// The cache lifetime the warm was scheduled by, and when the cache then expires.
        9 opt ttl_ms: u64,
        10 opt expires_at_ms: u64,
        11 opt attempt_id: String,
        /// Owned by billing: the reservation and envelope of a billed warm.
        12 opt billing: broca_protocol::json::Json,
        /// Owned by account routing: the provider's rate-limit headers on the warm's answer.
        13 opt ratelimit_headers: broca_protocol::json::Json,
        /// Whether the warm reached the provider's cache, as decided when it was recorded.
        /// Absent means it didn't, or isn't known to have.
        14 opt reached_cache: bool,
        /// For a warm that reached the cache: the lifetime the run's requests ask for, when
        /// they ask for one the provider honours, as on `Attempt`.
        15 opt requested_cache_ttl_ms: u64,
    }
}

message! {
    /// A run's spend facts are in the usage export. A run's end makes its billing owed (see
    /// `Operations::billing_owed`); this record, written only after the facts' insert commits,
    /// settles it. Billing a run again inserts nothing new, so a crash between the insert and
    /// this record only bills the run again.
    #[derive(Debug, Clone, PartialEq, Serialize)]
    pub struct Billed {
        1 req run_id: String,
    }
}

message! {
    /// A caller asked to cancel a run.
    #[derive(Debug, Clone, PartialEq, Serialize)]
    pub struct CancelRequest {
        1 req run_id: String,
        2 req at: CancelPoint,
        /// Why the caller stopped the run, for provider withdrawal after a restart.
        3 opt reason: String,
    }
}

/// A pending plan could have changed the step's reply method, but no apply supplied its
/// display boundary. `body.step_id` identifies the step about to send its request. Older
/// folds ignore this event; it changes no provider, conversation or plan state.
pub const STEP_REQUEST_READY: &str = "step_request_ready";

message! {
    /// A ledger event whose fields no fold reads individually yet: pauses and resumes, policy waits,
    /// approvals, held calls, late results, the rest of the queue, writer and recovery records,
    /// and the v1 compaction protocol. `name` is the old record's type name and `body` its
    /// fields. As each fold is built, the events it reads become typed kinds of their own.
    #[derive(Debug, Clone, PartialEq, Serialize)]
    pub struct Event {
        1 req name: String,
        2 opt run_id: String,
        3 opt body: serde_json::Value,
    }
}

/// The type a record variant holds: the record itself, a box for the rare large kinds, so a
/// loaded log's records don't all pay for the largest one, or an `Arc` for the kinds whose value
/// the conversation fold keeps too, so the fold and the kept records hold it once.
macro_rules! variant_type {
    ($record:ident) => { $record };
    ($record:ident boxed) => { Box<$record> };
    ($record:ident shared) => { std::sync::Arc<$record> };
}

/// Declares the record enum, its kind numbers and streams, and dispatch between them, so a
/// record kind can't exist without a number and a stream.
/// Give a new kind the next `record-fields/vN` in `codec/floor_tests.rs`. Add the name to
/// `KNOWN_FEATURES` at least one release before any writer uses the kind, so rollback can reach
/// a reader that understands it.
macro_rules! records {
    (
        transcript { $( $tnum:literal $tvar:ident $($tbox:ident)? ),* $(,)? }
        ledger { $( $lnum:literal $lvar:ident $($lbox:ident)? ),* $(,)? }
    ) => {
        /// One record of a session log.
        #[derive(Debug, Clone, PartialEq, Serialize)]
        #[serde(tag = "kind")]
        pub enum Record {
            $( $tvar(variant_type!($tvar $($tbox)?)), )*
            $( $lvar(variant_type!($lvar $($lbox)?)), )*
        }

        const _: () = assert!(crate::codec::ascending(&[$($tnum,)* $($lnum,)*]));

        $( impl $tvar { pub(crate) const KIND: u32 = $tnum; } )*
        $( impl $lvar { pub(crate) const KIND: u32 = $lnum; } )*

        impl Record {
            #[cfg(test)]
            pub(crate) const KINDS: &'static [(u32, &'static str)] = &[
                $(($tnum, stringify!($tvar)),)*
                $(($lnum, stringify!($lvar)),)*
            ];

            /// Where a value of the type named `wanted` stands in the records: each kind's name,
            /// and the fields that lead to it.
            #[cfg(test)]
            pub(crate) fn places(wanted: &str) -> Vec<String> {
                let mut found = Vec::new();
                $( <$tvar as Value>::places(wanted, stringify!($tvar), &mut found); )*
                $( <$lvar as Value>::places(wanted, stringify!($lvar), &mut found); )*
                found
            }

            /// The record's kind number, as stored in its frame header.
            pub fn kind(&self) -> u32 {
                match self {
                    $( Record::$tvar(_) => $tvar::KIND, )*
                    $( Record::$lvar(_) => $lvar::KIND, )*
                }
            }

            pub fn name(&self) -> &'static str {
                match self {
                    $( Record::$tvar(_) => stringify!($tvar), )*
                    $( Record::$lvar(_) => stringify!($lvar), )*
                }
            }

            pub fn stream(&self) -> Stream {
                kind_stream(self.kind()).expect("every declared kind has a stream")
            }

            /// The record's body, without its kind: the frame header carries that.
            pub fn encode_body(&self) -> Vec<u8> {
                match self {
                    $( Record::$tvar(record) => record.encode(), )*
                    $( Record::$lvar(record) => record.encode(), )*
                }
            }

            /// Decodes a body of the given kind. An unknown kind refuses: whether such a record
            /// may be skipped is the frame header's to say, not the body's.
            pub fn decode(kind: u32, body: &[u8]) -> Result<Record, DecodeError> {
                match kind {
                    $( $tnum => Ok(Record::$tvar($tvar::decode(body)?.into())), )*
                    $( $lnum => Ok(Record::$lvar($lvar::decode(body)?.into())), )*
                    other => Err(DecodeError::new(
                        "Record",
                        DecodeErrorKind::UnknownVariant(u64::from(other)),
                    )),
                }
            }
        }

        impl crate::held::HeldBytes for Record {
            fn heap_bytes(&self) -> usize {
                match self {
                    $( Record::$tvar(record) => crate::held::HeldBytes::heap_bytes(record), )*
                    $( Record::$lvar(record) => crate::held::HeldBytes::heap_bytes(record), )*
                }
            }
        }

        /// The stream of a known kind number.
        pub fn kind_stream(kind: u32) -> Option<Stream> {
            match kind {
                $( $tnum => Some(Stream::Transcript), )*
                $( $lnum => Some(Stream::Ledger), )*
                _ => None,
            }
        }

        $( const _: () = assert!($tnum >= 1 && $tnum < 64, "transcript kinds are 1-63"); )*
        $( const _: () = assert!($lnum >= 64, "ledger kinds are 64 and up"); )*
    };
}

message! {
    /// A writer opened the log: it committed a new generation in the head and may now mint
    /// identities from (generation, seq). Written as a barrier before the writer's first other
    /// record, so the head and the log can't name different generations.
    #[derive(Debug, Clone, PartialEq, Serialize)]
    pub struct WriterOpened {
        1 req generation: crate::codec::Id128,
        /// Only the first opening may carry a verified name. It is not part of record JSON.
        #[serde(skip)]
        2 opt [must] opening_agent_id: OpeningAgentId,
    }
}

crate::values! {
    /// What a change does.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
    pub enum ChangeKind {
        /// Seals the transcript before a compaction cut, and every ledger record.
        1 Cut,
        /// Seals every ledger record and keeps the transcript open.
        2 LedgerSeal,
        /// Ends the transcript branch before an earlier user input and starts a new run there
        /// with an edited input (see `session::revert`). Seals every ledger record.
        3 Revert,
        /// Seals every ledger record of a session idle for days, and, if no run is unfinished,
        /// prunes finished runs' opaque reasoning from the transcript it keeps open (see
        /// `session::cold`).
        4 Cold,
        /// Repairs a damaged open log (see `session::recover`). Its intent lives in the head, not
        /// in the damaged log, which nothing writes to again.
        5 Recover,
    }
}

message! {
    /// A change began: it may now create objects under its id and a new open log. Written as a
    /// barrier before anything is created, it closes the log: the only record the log accepts
    /// after it is the change's `ChangeAborted`. A committed change settles it by making its new
    /// log the session's open log.
    #[derive(Debug, Clone, PartialEq, Serialize)]
    pub struct ChangeIntent {
        1 req change: crate::codec::Id128,
        2 req kind: ChangeKind,
        /// For a cut, the seq of the first record kept above the cut. For a revert, the seq of
        /// the first transcript record the branch drops.
        3 opt cut: u64,
    }
}

message! {
    /// A revert ended the transcript branch before message `ordinal` and started a new run
    /// there. Its records stay in the ledger: spend, tool side effects and accepted sends aren't
    /// undone. Only a revert's own ledger segment holds this record, never the log the revert
    /// replaced, so a revert that never committed leaves no trace of it.
    #[derive(Debug, Clone, PartialEq, Serialize)]
    pub struct TranscriptReverted {
        1 req change: crate::codec::Id128,
        /// The seq of the first transcript record dropped, and of the last one the branch held.
        /// Between them can lie entry facts the branch keeps: those of messages placed together
        /// with the dropped one and before it, which follow it.
        2 req from_seq: u64,
        3 req through_seq: u64,
        4 req ordinal: u64,
        /// The session's history version after the revert.
        5 req history_version: u64,
        /// On a session on the current compaction contract: the highest part number any message
        /// had taken before the revert, which the dropped branch's messages may have held. Part
        /// numbers never repeat in a session, so later messages are numbered above it. A reader
        /// that ignored it would number them again from the kept branch, so it is
        /// must-understand. Absent off the contract, where part numbers aren't served.
        6 opt [must] tag_high: u64,
    }
}

message! {
    /// A recovery replaced a damaged open log (see `session::recover`). Only the recovery's own
    /// ledger segment holds this record.
    #[derive(Debug, Clone, PartialEq, Serialize)]
    pub struct RecoveryCut {
        1 req change: crate::codec::Id128,
        /// The first damaged byte of the replaced log, and its durable bound.
        2 req at: u64,
        3 req durable_bound: u64,
        /// Seqs from `removed_from` through `removed_through` that the new log doesn't hold are
        /// removed: they were in the damaged bytes, or were never issued. Records written after
        /// the recovery take seqs above `removed_through`.
        4 req removed_from: u64,
        5 req removed_through: u64,
        /// Some record may have been lost, so open work was closed and a damage notice written.
        6 req loss_aware: bool,
        /// When transcript records may have been lost: the first transcript seq dropped, the
        /// ordinal from which the compaction provider must read again, and the new history
        /// version.
        7 opt transcript_from: u64,
        8 opt ordinal: u64,
        9 opt history_version: u64,
        /// The ledger may have lost records of actions no surviving record identifies: an action
        /// may have run without any record of it.
        10 req unattributed_risk: bool,
        /// The object holding the replaced log's bytes from `at` on, kept for an operator.
        11 req saved: String,
    }
}

message! {
    /// A change that never committed was undone: its objects and new log are deleted, and the log
    /// accepts records again.
    #[derive(Debug, Clone, PartialEq, Serialize)]
    pub struct ChangeAborted {
        1 req change: crate::codec::Id128,
    }
}

impl Record {
    /// The time this record says something happened in the session, from whichever time field
    /// its kind carries. `None` for kinds that don't count as chat activity, even if they carry a
    /// timestamp (for example `SessionHold` or `AccountWait`).
    pub fn activity_ms(&self) -> Option<u64> {
        match self {
            Record::Input(r) => r.written_at_ms,
            Record::Assistant(r) => r.last_content_at_ms.or(r.written_at_ms),
            Record::ToolReply(r) => r.finished_at_ms,
            Record::ResultAppend(r) => r.written_at_ms,
            Record::EntryFacts(r) => r.written_at_ms,
            Record::RunStart(r) => r.written_at_ms.or(r.ts_ms),
            Record::RunEnd(r) => r.ts_ms,
            Record::Attempt(r) => r.last_content_at_ms.or(Some(r.ts_ms)),
            Record::ToolOutcome(r) => r.finished_at_ms,
            Record::QueuedSend(r) => r.written_at_ms.or(r.ts_ms),
            Record::Pause(r) => r.ts_ms,
            Record::Steer(r) => r.written_at_ms,
            Record::Delivery(r) => r.written_at_ms,
            Record::Moved(r) => Some(r.source_activity_ms),
            Record::Fork(r) => Some(r.at_ms),
            Record::SessionAdopted(r) => r.at_ms,
            Record::AccountWait(_)
            | Record::QueuedAdmission(_)
            | Record::QueuedSpendRetry(_)
            | Record::StepSpendQuestion(_)
            | Record::KeySearch(_) => None,
            _ => None,
        }
    }
}

records! {
    transcript {
        1 Input,
        2 Assistant,
        3 ToolReply,
        4 ResultAppend,
        5 SetupStub,
        6 Compaction,
        7 Marker,
        // The conversation fold keeps each message's facts, and shares them with these records.
        8 EntryFacts shared,
        9 TurnFacts shared,
        10 PersistentNote,
    }
    ledger {
        // One per run, and much larger than the rest.
        64 RunStart boxed,
        65 RunEnd,
        66 StepStart,
        67 StepEnd,
        68 Attempt boxed,
        69 BatchStart,
        70 BatchEnd,
        71 ToolIntent,
        72 ToolOutcome,
        73 QueuedSend,
        74 SessionRefresh,
        75 StructuredResult,
        76 Event,
        77 Pause,
        78 ToolHeld,
        79 BudgetFire,
        80 Steer,
        81 Delivery,
        82 CancelRequest,
        83 Retraction,
        84 SendEnded,
        85 DeliveryOrdered,
        86 View,
        87 ViewApplied,
        88 WriterOpened,
        89 ChangeIntent,
        90 ChangeAborted,
        91 TranscriptReverted,
        92 RecoveryCut,
        93 Resumed,
        94 CeilingDecided,
        95 OutputCapLowered,
        96 StructuredDowngraded,
        97 Warmed,
        98 ConfigRefrozen,
        99 AuthRefrozen,
        100 StepRefused,
        101 Billed,
        102 RefreshPolicy,
        103 PrefixFlush,
        104 RefreshApplied,
        105 CompactionEnrolled,
        106 Moved,
        107 Fork,
        108 Retention,
        109 PlanNotes,
        110 SessionAdopted boxed,
        111 HarnessFrozen,
        112 HarnessThawed,
        113 HarnessHeldResult shared,
        114 HarnessExported,
        115 SendPromoted,
        116 SendWaiting,
        117 RestoreBoundary,
        118 SessionHold,
        119 AccountWait,
        120 QueuedAdmission,
        121 QueuedSpendRetry,
        122 BillingBinding,
        123 StepSpendQuestion boxed,
        124 ModelChange boxed,
        125 KeySearch boxed,
    }
}

/// The value of a `named_speaker` field beside a stored speaker (llm-runner's `SpeaksFor` JSON):
/// `Some(true)` when the speaker carries a display name, else `None`. Every writer of a speaker
/// sets its sibling field from this, so a named speaker is never stored without the
/// must-understand bit that keeps it from older readers.
pub fn named_speaker(speaks_for: Option<&serde_json::Value>) -> Option<bool> {
    speaks_for
        .and_then(|speaker| speaker.get("name"))
        .map(|_| true)
}

/// [`named_speaker`] for a send's stored marks (llm-runner's `MessageMarks` JSON).
pub fn marks_name_speaker(marks: Option<&serde_json::Value>) -> Option<bool> {
    named_speaker(marks.and_then(|marks| marks.get("speaks_for")))
}

/// The value of a `kept_notice` field beside a send's stored marks (llm-runner's `MessageMarks`
/// JSON): `Some(true)` when the marks keep the notice, else `None`. Every writer of marks sets
/// its sibling field from this, so a kept notice is never stored without the must-understand
/// bit that keeps it from older readers.
pub fn marks_kept_notice(marks: Option<&serde_json::Value>) -> Option<bool> {
    (marks.and_then(|marks| marks.get("keep")) == Some(&serde_json::Value::Bool(true)))
        .then_some(true)
}

#[cfg(test)]
mod promotion_tests;
#[cfg(test)]
pub(crate) mod queued_placement_tests;
#[cfg(test)]
mod render_identity_tests;
#[cfg(test)]
mod restore_boundary_tests;
#[cfg(test)]
mod send_waiting_tests;
#[cfg(test)]
mod speaker_name_tests;
#[cfg(test)]
mod tests;

//! The conversation fold: the messages the model sees, rebuilt from transcript records alone.
//!
//! Transcript records are written in the order their messages take in the conversation, so the
//! fold appends them as they come, with one exception: an assistant message that calls tools is
//! held until every one of its calls has a reply. A run's budget-finalize step is the other
//! exception: its calls are never run, so its message enters at once without them. It then enters the conversation together with
//! one tool message carrying the replies in the order the assistant made the calls, which is
//! the shape every provider requires: a call is never sent without its result.
//!
//! Compaction and setup records don't change the conversation. A compaction view is applied when
//! a request is rendered, never to the conversation itself.
//!
//! Beside each window message the fold keeps what `session.entries` serves about it: its
//! `EntryFacts` record, and the text delivered with its tool calls (from `ResultAppend`: every
//! ride, which carries an envelope, and in sessions that keep delivered text apart from results,
//! text delivered before envelopes existed too). An assistant message still waiting for
//! its tool results already has an ordinal reserved, one past the last placed message, and its
//! facts are kept with it until it is placed.

use std::borrow::Borrow;
use std::sync::Arc;

use broca_protocol::content::{ContentBlock, Message, Role, ToolResult};
use broca_protocol::ids::ToolCallId;

use crate::codec::Digest;
use crate::fold::Bound;
use crate::record::{
    answer_check, EntryFacts, Marker, Notice, PartKind, PartRef, Placement, Record, RideEnvelope,
    Stream, TurnFacts,
};

mod tool_repetition;
use tool_repetition::{ToolRepetition, ToolRepetitionState};

/// Why a record can't be folded into the conversation. Each one means the records don't
/// describe a conversation a provider would accept, so the fold refuses rather than guess.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FoldError {
    /// A ledger record was handed to the conversation fold.
    LedgerRecord(&'static str),
    /// A reply for a call no held assistant message made.
    ReplyWithoutCall(String),
    /// A reply for a call whose every copy already has one.
    SecondReply(String),
    /// A message other than a run's own input arrived while an assistant message was still
    /// waiting for replies, where it would land between a call and its result.
    InputInsideToolTurn,
    /// An answer-check reminder is not a plain text input for a run.
    InvalidAnswerCheckInput(&'static str),
    /// An answer-check mark is misplaced, or its entry facts are invalid or changed.
    InvalidAnswerCheckNotice(&'static str),
    /// An assistant message arrived while another was still waiting for replies.
    AssistantInsideToolTurn,
    /// The cut's repetition checkpoint did not contain readable stop counters.
    RepetitionCheckpoint(String),
    /// Entry facts for an ordinal the conversation hasn't placed or reserved.
    FactsWithoutEntry(u64),
    /// Entry facts carry imported display metadata, in a session that isn't an archive or on a
    /// row a run wrote.
    UnsupportedImportedDisplay,
    /// Delivered text would join a result whose content isn't held in memory: it must be read
    /// back before the fold changes it.
    ResultNotHeld(String),
}

crate::message! {
    /// Text delivered with one of a message's tool calls.
    #[derive(Debug, Clone, PartialEq)]
    pub struct Delivered {
        /// The tool call's position among the message's content blocks.
        1 req part: u32,
        2 opt notice: Notice,
        /// As delivered, before any rendering.
        3 req text: String,
        /// The id of the send the text is, when its record names one.
        4 opt send_id: String,
        /// The ride envelope, when the text was delivered with one: requests render it after
        /// the result through the runner's ride rules, and never join it into the result.
        5 opt ride: RideEnvelope,
    } => validate_delivered
}

fn validate_delivered(delivered: &Delivered) -> Result<(), crate::codec::DecodeError> {
    answer_check::validate_plain_notice(delivered.notice.as_ref()).map_err(|why| {
        crate::codec::DecodeError::new(
            "Delivered.notice",
            crate::codec::DecodeErrorKind::BadValue(why),
        )
    })
}

crate::message! {
    /// What `session.entries` serves about one window message besides the message itself.
    /// Its facts are shared with the records that carry them, and with every read that serves
    /// them.
    #[derive(Debug, Clone, Default, PartialEq)]
    pub struct EntryState {
        /// Absent for sessions written before entry facts were recorded.
        1 opt facts: Arc<EntryFacts>,
        2 rep delivered: Delivered,
        /// For an assistant message that made tool calls: what reads serve about each call.
        3 opt turn: Arc<TurnFacts>,
        /// For an assistant message: the positions, among its content blocks, of the reasoning a
        /// Claude refusal fallback model wrote, from its record's `fallback_reasoning`. Requests
        /// back to the run's own model leave such a block out where the run's own reasoning
        /// comes before it in the same turn. Skippable: a reader that drops it, or a state
        /// written without it, leaves no block out, as before the field existed.
        4 rep fallback_reasoning: u32,
    } => validate_entry_state
}

fn validate_entry_state(entry: &EntryState) -> Result<(), crate::codec::DecodeError> {
    if entry
        .facts
        .as_ref()
        .is_some_and(|facts| facts.imported_display.is_some())
    {
        return Err(crate::codec::DecodeError::new(
            "EntryState",
            crate::codec::DecodeErrorKind::BadValue("imported_display is not supported"),
        ));
    }
    Ok(())
}

crate::message! {
    /// Where one run's input sits in the window, and the render config it ran under. A
    /// request carries every window run's place and config, so a renderer can tell each run's
    /// requests apart from the next one's.
    #[derive(Debug, Clone, PartialEq)]
    pub struct Episode {
        1 req run_id: String,
        /// The ordinal of the run's first input message.
        2 req start: u64,
        /// The ordinal of its first user message, if its input has one.
        3 opt first_user: u64,
        /// The render config part in force when the run started.
        4 opt render_config: PartRef,
        /// What renderers read from that config when rendering other runs' messages.
        5 opt render_key: Digest,
        /// The first model answer's ordinal, derived from an Assistant record rather than input.
        /// Optional so older checkpoints remain readable and older readers may ignore it.
        6 opt first_model_answer: u64,
    }
}

crate::message! {
    /// How far the part numbers of an archive's messages have come, in both numberings (see
    /// `session::import::numbers`): what the next imported row has to stay above.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub struct HighMarks {
        /// The highest number given so far, in the numbering `EntryFacts::tag_base` checkpoints.
        1 req number: u64,
        /// The lowest checkpoint of the runner's own numbering the next row may have: the last
        /// row's that has one, or a higher number that a row lists. 0 while no row has either.
        2 req runner: u64,
    }
}

crate::message! {
    /// An assistant message that called tools, held until each call has its reply.
    #[derive(Debug, Clone)]
    struct ToolTurn {
        1 req assistant: Arc<Message>,
        /// The calls in the order the assistant made them.
        2 rep calls: ToolCallId,
        /// The replies in the order they arrived. A turn holds one step's calls, so finding
        /// one by its call id is a short scan.
        3 rep replies: ToolResult,
    }
}

state! {
    /// The conversation as the model sees it.
    #[derive(Debug, Clone)]
    pub struct Conversation {
        /// The messages in conversation order. An assistant message whose calls aren't all
        /// answered isn't here yet. In a stored session this starts at the open log's
        /// checkpoint, so it holds the active window, never the whole history. Each message is
        /// shared with the record that placed it, where one did, and with every read and request
        /// that takes it.
        1 rep pub messages: WindowMessage => {
            owner: "run loop",
            reset: "never",
            bound: Bound::Window,
        },
        2 opt open: ToolTurn => {
            owner: "run loop",
            reset: "tool replies",
            bound: Bound::OpenWork("one assistant message's tool calls"),
        },
        /// Whether text delivered with a tool result without a ride envelope becomes part of
        /// that result in the conversation. Sessions on the first compaction protocol stored it
        /// that way; sessions on the current contract keep the result as returned and add the
        /// text when a request renders. A ride is always kept apart.
        3 req pub appends_in_conversation: bool => {
            owner: "admission",
            reset: "never",
            bound: Bound::Fixed,
        },
        /// The latest compaction marker: where the provider's cut falls. Requests render from
        /// its first kept entry.
        4 opt pub marker: Marker => {
            owner: "compaction",
            reset: "never",
            bound: Bound::Fixed,
        },
        /// How many messages the conversation has ever placed, the window's included. A message's
        /// ordinal is its place in the whole conversation, counting from 1, so the window's first
        /// message has ordinal `placed - messages.len() + 1`, and older ones are in sealed
        /// segments.
        5 req pub placed: u64 => {
            owner: "run loop",
            reset: "never",
            bound: Bound::Fixed,
        },
        /// One per window message, in the same order.
        6 rep pub entries: EntryState => {
            owner: "run loop",
            reset: "never",
            bound: Bound::Window,
        },
        /// The held assistant message's entry, at its reserved ordinal.
        7 opt pub open_entry: EntryState => {
            owner: "run loop",
            reset: "tool replies",
            bound: Bound::OpenWork("one assistant message's tool calls"),
        },
        /// A revert into sealed history left no window: the messages before the new run are in
        /// sealed segments only. Reads serve them from there, and nothing may render until a
        /// window is copied back in, after the compaction provider answers an `over_limit`
        /// notice (not built yet).
        8 req pub window_pending: bool => {
            owner: "revert",
            reset: "a window copied back in",
            bound: Bound::Fixed,
        },
        /// The render config part the latest setup marker named.
        9 opt pub render_config: PartRef => {
            owner: "admission",
            reset: "setup_stub",
            bound: Bound::Fixed,
        },
        /// One per run whose input is in the window, in run order. After a cut, the first is
        /// the run whose input the cut split, when its later messages are in the window.
        10 rep pub episodes: Episode => {
            owner: "run loop",
            reset: "never",
            bound: Bound::Window,
        },
        /// The render key the latest setup marker named.
        11 opt pub render_key: Digest => {
            owner: "admission",
            reset: "setup_stub",
            bound: Bound::Fixed,
        },
        /// The runs before the window whose settings still shape a request: the session's first
        /// run, and every later one whose render key differs from the run before it. A request
        /// carries them ahead of the window's runs, as it carried every run before history was
        /// sealed. The key changes when a person picks another model or effort. At the cap, a seal
        /// lets go of the oldest change after the first run: a chat must be summarized however
        /// often its model changed.
        12 rep pub sealed_episodes: Episode => {
            owner: "seal",
            reset: "never",
            bound: Bound::Capped(SEALED_EPISODES_CAP),
        },
        /// When the latest cut split a run whose steps continue above it, that run's
        /// repetition-warning counters over its sealed steps (call signatures, result digests and
        /// counts, never call text), so a request's warnings still count them. The run loop
        /// computes and reads them; the store only keeps them.
        13 opt pub window_repetition: serde_json::Value => {
            owner: "seal",
            reset: "a cut",
            bound: Bound::PerRun("one count per distinct failing call"),
        },
        /// The transcript holds a message of the first compaction protocol, which the run loop
        /// does not render, so the run loop refuses the session.
        14 req pub first_protocol_compaction: bool => {
            owner: "compaction",
            reset: "never",
            bound: Bound::Fixed,
        },
        /// How many human prompts the session's runs started with: user messages in a run's
        /// input with anything besides tool results. Steers and delivered sends join the
        /// running prompt, so they don't count. A Claude Code persona numbers its prompts by
        /// this, so it counts the whole history, sealed runs too.
        15 req pub human_prompts: u64 => {
            owner: "run loop",
            reset: "never",
            bound: Bound::Fixed,
        },
        /// On a session that joins delivered text into its tool results
        /// (`appends_in_conversation`) and then enrolled in the current compaction contract: the
        /// last ordinal placed before the enrollment. Results up to it keep the text joined into
        /// them, as they were stored; text delivered with a later result stays apart from it, as
        /// on the contract. Absent on every other session.
        16 opt pub joined_through: u64 => {
            owner: "admission",
            reset: "never",
            bound: Bound::Fixed,
        },
        /// A persistent-reasoning run's renewals and time reminders whose records are in the
        /// window, in record order. A request renders each right after the message it is
        /// anchored to. A seal empties them with the window, whose records are folded again,
        /// and carries forward the latest instructions, budget and renewals from below the cut
        /// (see [`Conversation::seal_window`]).
        17 rep pub [must] persistent_notes: crate::record::PersistentNote => {
            owner: "run loop",
            reset: "never",
            bound: Bound::Window,
        },
        /// The newest `reasoning_deadline` item an assistant message stored, which a persistent
        /// API-key run renews against. Kept across a compaction cut, which can remove the
        /// message that carried it.
        18 opt pub [must] latest_deadline: PersistentDeadline => {
            owner: "run loop",
            reset: "never",
            bound: Bound::Fixed,
        },
        /// In a session created at a chosen message number, and only there: how far the part
        /// numbers have come by the end of the newest message. The next import continues from
        /// here. Finding it in the messages instead would mean reading back through sealed
        /// history to the last one with a checkpoint of the runner's, and through all of it when
        /// there is none. A reader that dropped it would write a state no import can be checked
        /// from, so it is must-understand.
        19 opt pub [must] high_marks: HighMarks => {
            owner: "import",
            reset: "never",
            bound: Bound::Fixed,
        },
        20 opt [must] episode_switch: Box<EpisodeSwitch> => {
            owner: "model admission",
            reset: "model change outcome, first answer or run end",
            bound: Bound::Fixed,
        },
        21 rep pub(crate) [must] copied_model_boundaries: ModelBoundary => {
            owner: "storage",
            reset: "replay of the copied transcript",
            bound: Bound::OpenWork("one entry per retained ledger boundary awaiting replay"),
        },
    }
    runtime {
        /// Which placed window messages changed after they were placed, for a reader that keeps
        /// what it derived from the window and brings it up to date at each read (see
        /// [`WindowChanges`]).
        pub changes: WindowChanges => {
            owner: "run loop",
            reset: "a copy, or a read from storage",
            bound: Bound::Capped(RESTATED_CAP),
        },
        /// The seqs of the records the held assistant message and its replies so far came from,
        /// which both messages of its turn take as their sources once it is placed (see
        /// `WindowMessage::sources`). Empty when the turn was read from a checkpoint.
        open_sources: OpenSources => {
            owner: "run loop",
            reset: "a read from storage",
            bound: Bound::OpenWork("one assistant message's tool calls"),
        },
        /// Settled call digests for the latest run, rebuilt as open records fold on restart.
        /// A cut's serialized seed lives only in `window_repetition`.
        tool_repetition: ToolRepetitionState => {
            owner: "run loop",
            reset: "a run starts or ends, or a cut",
            bound: Bound::Capped(broca_protocol::tool_repetition::WINDOW_CAP),
        },
        /// What the fold knows of its session (see [`SessionFacts`]).
        pub session: SessionFacts => {
            owner: "session",
            reset: "a read from storage",
            bound: Bound::Fixed,
        },
    }
}

/// What a fold has to know of its session before the first record it folds, and no checkpoint
/// stores: the head and the checkpoint decide it together. The session store sets every member
/// at once (`session::stored::session_facts`), and a fold nobody told anything is of a session
/// that is no archive and starts its chat.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SessionFacts {
    /// Whether the session is an archive: created at a chosen message number, or holding an
    /// import whose end was sealed (see `Session::seal_import_end`). An archive keeps the
    /// highest part number of every message in `Operations::tag_high_water`, folded from
    /// each message's facts, because a chat goes on after messages whose numbers no window
    /// and no compaction marker holds.
    pub archive: bool,
    /// Whether imported rows may carry `EntryFacts::imported_display`, as the session's head
    /// says (`Head::takes_imported_displays`). False for a session that only sealed an import's
    /// end, which is an archive too.
    pub(crate) imported_displays: bool,
    /// How many messages the chat has before the session's first one, which other sessions hold
    /// (see `Head::start`). `placed` counts them too: it is the newest message's number.
    pub messages_before: u64,
}

impl SessionFacts {
    /// A session that is no archive, whose first message has number `first_ordinal`.
    pub fn from_message(first_ordinal: u64) -> Self {
        Self {
            messages_before: first_ordinal - 1,
            ..Self::default()
        }
    }
}

impl crate::held::HeldBytes for SessionFacts {
    fn heap_bytes(&self) -> usize {
        0
    }
}

/// The seqs the held tool turn's records so far were folded at (see `Conversation::open_sources`):
/// `None` when one of them isn't known.
#[derive(Debug, Clone, Default)]
pub struct OpenSources(Option<Vec<u64>>);

impl crate::held::HeldBytes for OpenSources {
    fn heap_bytes(&self) -> usize {
        self.0
            .as_ref()
            .map_or(0, |seqs| seqs.capacity() * size_of::<u64>())
    }
}

/// The most restatements [`WindowChanges`] keeps of each kind; past it, the oldest two become
/// one.
pub const RESTATED_CAP: usize = 64;

/// Which placed window messages changed after they were placed: a later record restated a
/// message's entry state (its facts, its turn facts, or the texts delivered with its calls), or
/// joined delivered text into the message itself. A reader that keeps what it derived from the
/// window takes a [`ChangeMark`] at each read, and at its next read asks for the lowest ordinal
/// changed since, rather than comparing every kept message with the window's.
///
/// Kept only in memory, for the fold it belongs to: a fold read from storage or copied starts a
/// new one, which answers a mark taken on another fold with "everything".
pub struct WindowChanges {
    /// Tells this fold's changes apart from any other fold's.
    origin: u64,
    /// How many changes it recorded.
    count: u64,
    states: Restated,
    messages: Restated,
}

/// Where a reader of the window last looked (see [`WindowChanges`]).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ChangeMark {
    origin: u64,
    count: u64,
}

/// Restatements of one kind, each as (the change count after it, the ordinal it changed), in
/// change order. Only those that can still be the lowest ordinal changed since some mark are
/// kept, so both the counts and the ordinals ascend.
#[derive(Debug, Clone, Default)]
struct Restated(Vec<(u64, u64)>);

impl crate::held::HeldBytes for WindowChanges {
    fn heap_bytes(&self) -> usize {
        crate::held::HeldBytes::heap_bytes(&self.states.0)
            + crate::held::HeldBytes::heap_bytes(&self.messages.0)
    }
}

impl Conversation {
    /// Ledger frames are sealed before the open log copies its transcript. Preserve
    /// just the model boundaries still needed to fold that suffix again.
    pub(crate) fn carry_model_boundaries<'a>(
        &mut self,
        records: impl IntoIterator<Item = (u64, &'a Record)>,
    ) {
        let mut state = Self::starting(self.appends_in_conversation, self.session);
        state.episode_switch.clone_from(&self.episode_switch);
        state
            .copied_model_boundaries
            .clone_from(&self.copied_model_boundaries);
        for (seq, record) in records {
            if let Record::Assistant(answer) = record {
                state.replay_model_boundaries(seq);
                state.end_model_episode_on_answer(&answer.run_id, answer.step_id);
            } else if let Some(boundary) = state.capture_model_boundary(seq, record) {
                self.copied_model_boundaries.push(boundary);
            }
        }
        self.copied_model_boundaries
            .sort_unstable_by_key(|boundary| std::cmp::Reverse(boundary.seq));
        self.copied_model_boundaries
            .dedup_by_key(|boundary| boundary.seq);
    }

    /// The heap the assistant message held for its tool results holds, with the replies it has
    /// so far, for the memory report (see `crate::held`).
    pub fn open_heap_bytes(&self) -> usize {
        crate::held::HeldBytes::heap_bytes(&self.open)
    }

    /// The addresses of what the fold holds behind its `Arc`s: every window message, the held
    /// assistant message, and every entry's facts and turn facts. The memory report counts each
    /// once, here, and leaves it out of another holder that shares it.
    pub fn shared_addresses(&self) -> std::collections::HashSet<usize> {
        let entries = self.entries.iter().chain(&self.open_entry);
        self.messages
            .iter()
            .map(WindowMessage::allocation)
            .chain(
                self.open
                    .as_ref()
                    .map(|turn| Arc::as_ptr(&turn.assistant) as usize),
            )
            .chain(
                entries
                    .clone()
                    .filter_map(|entry| entry.facts.as_ref())
                    .map(|facts| Arc::as_ptr(facts) as usize),
            )
            .chain(
                entries
                    .filter_map(|entry| entry.turn.as_ref())
                    .map(|turn| Arc::as_ptr(turn) as usize),
            )
            .collect()
    }
}

impl Restated {
    fn push(&mut self, count: u64, ordinal: u64) {
        // An earlier change at the same or a later ordinal is never the lowest since any mark
        // this one is after.
        while self.0.last().is_some_and(|(_, last)| *last >= ordinal) {
            self.0.pop();
        }
        self.0.push((count, ordinal));
        if self.0.len() > RESTATED_CAP {
            // The oldest two become one at the lower ordinal, which a mark between them reads
            // as an earlier change than it was: more is derived again, never less.
            let (_, oldest) = self.0.remove(0);
            self.0[0].1 = oldest;
        }
    }

    /// The lowest ordinal changed after the change count `count`.
    fn since(&self, count: u64) -> Option<u64> {
        let at = self.0.partition_point(|(changed, _)| *changed <= count);
        self.0.get(at).map(|(_, ordinal)| *ordinal)
    }
}

impl Default for WindowChanges {
    fn default() -> Self {
        static ORIGINS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        Self {
            origin: ORIGINS.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
            count: 0,
            states: Restated::default(),
            messages: Restated::default(),
        }
    }
}

/// A copy is another fold's: it answers the original's marks with "everything".
impl Clone for WindowChanges {
    fn clone(&self) -> Self {
        Self::default()
    }
}

impl std::fmt::Debug for WindowChanges {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Nothing a fold's content decides: two folds of the same records print alike.
        f.write_str("WindowChanges")
    }
}

impl WindowChanges {
    /// Where a reader looking now stands.
    pub fn mark(&self) -> ChangeMark {
        ChangeMark {
            origin: self.origin,
            count: self.count,
        }
    }

    /// The lowest ordinal whose entry state a record restated since `mark`, if any. A mark
    /// taken on another fold reads as everything changed: ordinal 0.
    pub fn states_since(&self, mark: ChangeMark) -> Option<u64> {
        self.since(&self.states, mark)
    }

    /// The lowest ordinal whose message itself changed since `mark` (delivered text joined into
    /// a tool message), if any. A mark taken on another fold reads as everything changed:
    /// ordinal 0.
    pub fn messages_since(&self, mark: ChangeMark) -> Option<u64> {
        self.since(&self.messages, mark)
    }

    fn since(&self, restated: &Restated, mark: ChangeMark) -> Option<u64> {
        if mark.origin != self.origin || mark.count > self.count {
            return Some(0);
        }
        restated.since(mark.count)
    }

    fn state(&mut self, ordinal: u64) {
        self.count += 1;
        self.states.push(self.count, ordinal);
    }

    fn message(&mut self, ordinal: u64) {
        self.count += 1;
        self.messages.push(self.count, ordinal);
    }

    /// The window was emptied or replaced: every reader derives it again.
    fn everything(&mut self) {
        self.state(0);
        self.message(0);
    }
}

/// The most change points [`Conversation::sealed_episodes`] keeps besides the session's first run.
pub const SEALED_EPISODES_CAP: usize = 1_024;

crate::message! {
    /// The newest `reasoning_deadline` item a persistent API-key run's replies carried: where it
    /// is, its id, and the deadline as the provider wrote it (RFC 3339), absent when the item
    /// had none. The run loop reads the deadline; the store only keeps it.
    #[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
    pub struct PersistentDeadline {
        /// The ordinal of the assistant message that carried it.
        1 req ordinal: u64,
        2 req item_id: String,
        3 opt deadline: String,
    }
}

impl PersistentDeadline {
    /// The last `reasoning_deadline` provider item in `message`, placed at `ordinal`.
    fn newest_in(message: &Message, ordinal: u64) -> Option<Self> {
        message.content.iter().rev().find_map(|block| {
            let ContentBlock::ProviderItem { data, .. } = block else {
                return None;
            };
            let item: serde_json::Value = serde_json::from_str(data).ok()?;
            (item.get("type")?.as_str()? == "reasoning_deadline").then(|| Self {
                ordinal,
                item_id: item
                    .get("id")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or_default()
                    .to_owned(),
                deadline: item
                    .get("deadline")
                    .and_then(serde_json::Value::as_str)
                    .map(str::to_owned),
            })
        })
    }
}

/// The notes a compaction cut at `first_kept` carries into the new window, anchored before its
/// first message: the latest persistent-mode instructions, the latest budget and the renewal
/// after it, and the latest API-key renewal when it renewed the newest deadline (the one at
/// `deadline_at`), so a long persistent run keeps its instructions and deadline. A renewal of an
/// older deadline is dropped: moved to the window's start it would read as renewing the newest
/// one. Reminders are not carried: a new window gets a fresh one, as in Codex. Notes at or above
/// the cut are left out, since the open log's records place them again.
fn carried_notes(
    notes: &[crate::record::PersistentNote],
    first_kept: u64,
    deadline_at: Option<u64>,
) -> Vec<crate::record::PersistentNote> {
    use crate::record::PersistentNoteKind as Kind;
    let below: Vec<_> = notes
        .iter()
        .filter(|note| note.anchor < first_kept)
        .collect();
    let latest = |kinds: &[Kind]| below.iter().rposition(|note| kinds.contains(&note.kind));
    let budget = latest(&[Kind::TurnBudget]);
    let renewal =
        latest(&[Kind::DeadlineRenewal]).filter(|at| budget.is_none_or(|budget| *at > budget));
    let mut keep: Vec<usize> = [
        latest(&[Kind::ModeInstructions]),
        budget,
        renewal,
        latest(&[Kind::ApiRenewal])
            .filter(|at| deadline_at.is_some_and(|deadline| below[*at].anchor >= deadline)),
    ]
    .into_iter()
    .flatten()
    .collect();
    keep.sort_unstable();
    keep.into_iter()
        .map(|at| crate::record::PersistentNote {
            anchor: first_kept.saturating_sub(1),
            ..below[at].clone()
        })
        .collect()
}

impl Conversation {
    pub fn new(appends_in_conversation: bool) -> Self {
        Self {
            messages: Vec::new(),
            open: None,
            appends_in_conversation,
            marker: None,
            placed: 0,
            entries: Vec::new(),
            open_entry: None,
            window_pending: false,
            render_config: None,
            episodes: Vec::new(),
            render_key: None,
            sealed_episodes: Vec::new(),
            window_repetition: None,
            first_protocol_compaction: false,
            human_prompts: 0,
            joined_through: None,
            persistent_notes: Vec::new(),
            latest_deadline: None,
            high_marks: None,
            episode_switch: None,
            copied_model_boundaries: Vec::new(),
            changes: WindowChanges::default(),
            open_sources: OpenSources::default(),
            tool_repetition: ToolRepetitionState::default(),
            session: SessionFacts::default(),
        }
    }

    /// The session enrolled in the current compaction contract after placing message
    /// `through_ordinal`: a session that joined delivered text into its results keeps the text
    /// joined into results up to it, and keeps text delivered with a later result apart from it,
    /// as the contract does. Which results join depends only on their ordinals, so a fold that
    /// learns of the enrollment before it folds the records placing them (a session's window,
    /// folded again from a checkpoint older than the enrollment) folds them the same.
    pub fn enrolled(&mut self, through_ordinal: Option<u64>) {
        if let (true, Some(through)) = (self.appends_in_conversation, through_ordinal) {
            self.joined_through = Some(through);
        }
    }

    /// Whether text delivered with a result of the newest tool message is joined into it: on a
    /// session that joins delivered text, unless that message was placed after the session
    /// enrolled in the current compaction contract.
    fn joins_delivered_text(&self) -> bool {
        if !self.appends_in_conversation {
            return false;
        }
        let Some(through) = self.joined_through else {
            return true;
        };
        self.messages
            .iter()
            .rposition(|message| message.role() == Role::Tool)
            .is_some_and(|at| self.window_start() + at as u64 <= through)
    }

    /// A copy without the window: the count of placed messages, the held tool turn and its
    /// entry, and the marker. Applying records to it tells which ordinals they place, for the
    /// cost of one tool turn rather than the window.
    pub fn without_window(&self) -> Self {
        Self {
            messages: Vec::new(),
            open: self.open.clone(),
            appends_in_conversation: self.appends_in_conversation,
            marker: self.marker.clone(),
            placed: self.placed,
            entries: Vec::new(),
            open_entry: self.open_entry.clone(),
            window_pending: self.window_pending,
            render_config: self.render_config.clone(),
            episodes: Vec::new(),
            render_key: self.render_key,
            sealed_episodes: self.sealed_episodes.clone(),
            window_repetition: self.window_repetition.clone(),
            first_protocol_compaction: self.first_protocol_compaction,
            human_prompts: self.human_prompts,
            joined_through: self.joined_through,
            persistent_notes: Vec::new(),
            latest_deadline: self.latest_deadline.clone(),
            high_marks: self.high_marks,
            episode_switch: self.episode_switch.clone(),
            copied_model_boundaries: self.copied_model_boundaries.clone(),
            changes: WindowChanges::default(),
            open_sources: self.open_sources.clone(),
            tool_repetition: ToolRepetitionState::default(),
            session: self.session,
        }
    }

    /// Discard placed entries during a validation-only replay. The same fold still checks
    /// ordinals and maintains the unfinished tool turn and repetition state. Appends to
    /// placed results are immaterial here: a replay never has released results, and appending
    /// to a missing result is allowed. No message can be served from this fold afterwards.
    pub(crate) fn discard_placed(&mut self) {
        self.messages.clear();
        self.entries.clear();
    }

    /// Empties the window, keeping the count of placed messages and any held tool turn. A
    /// checkpoint carries no window: it's rebuilt from the log's own records. Persistent notes
    /// a compaction cut carried to the window's start (anchored before its first message) are
    /// kept, as no record of the log places them again.
    pub fn clear_window(&mut self) {
        self.messages.clear();
        self.entries.clear();
        self.episodes.clear();
        let window_start = self.window_start();
        self.persistent_notes
            .retain(|note| note.anchor < window_start);
        self.tool_repetition.window = None;
        self.changes.everything();
    }

    /// Empties the window for a log that starts at a cut, keeping what of the window's runs still
    /// shapes a request: the run whose input the cut split stays a window run (its later messages
    /// are above the cut), and the runs wholly below the cut join the sealed ones where their
    /// render key changes. `first_kept` is the ordinal of the first entry above the cut, and
    /// `starts_run` the run whose input that entry is, if it's a run's input: a run other than
    /// the last one before the cut starts exactly at the cut, and no earlier run spans it.
    pub fn seal_window(&mut self, first_kept: u64, starts_run: Option<&str>) {
        self.messages.clear();
        self.entries.clear();
        self.persistent_notes = carried_notes(
            &self.persistent_notes,
            first_kept,
            self.latest_deadline
                .as_ref()
                .map(|deadline| deadline.ordinal),
        );
        self.window_repetition = None;
        self.tool_repetition.window = None;
        self.changes.everything();
        let episodes = std::mem::take(&mut self.episodes);
        // The run in force at the cut: the last one starting before it, unless the next run
        // starts at the cut.
        let spanning = episodes
            .iter()
            .rposition(|episode| episode.start < first_kept)
            .filter(|at| {
                let next_at_cut = match episodes.get(at + 1) {
                    Some(next) => next.start <= first_kept,
                    None => starts_run.is_some_and(|run| run != episodes[*at].run_id),
                };
                !next_at_cut
            });
        for (at, episode) in episodes.into_iter().enumerate() {
            if episode.start >= first_kept || Some(at) == spanning {
                self.episodes.push(episode);
                continue;
            }
            let changes = match self.sealed_episodes.last() {
                None => true,
                Some(last) => last.render_key != episode.render_key || last.render_key.is_none(),
            };
            if changes {
                self.sealed_episodes.push(episode);
                // The session's first run, then at most the cap of change points.
                if self.sealed_episodes.len() > SEALED_EPISODES_CAP + 1 {
                    self.sealed_episodes.remove(1);
                }
            }
        }
    }

    /// The window message with `ordinal` and its entry state.
    pub fn window_entry(&self, ordinal: u64) -> Option<(&WindowMessage, &EntryState)> {
        let start = self.window_start();
        if ordinal < start {
            return None;
        }
        let at = (ordinal - start) as usize;
        self.messages.get(at).zip(self.entries.get(at))
    }

    /// The held assistant message, its reserved ordinal and its entry state.
    pub fn open_entry(&self) -> Option<(u64, &Arc<Message>, &EntryState)> {
        let turn = self.open.as_ref()?;
        let entry = self.open_entry.as_ref()?;
        Some((self.placed + 1, &turn.assistant, entry))
    }

    /// The conversation a session of `session`'s kind starts from, before its first message: the
    /// next message placed takes the session's first number.
    pub fn starting(appends_in_conversation: bool, session: SessionFacts) -> Self {
        let mut conversation = Self::new(appends_in_conversation);
        conversation.placed = session.messages_before;
        conversation.session = session;
        conversation
    }

    /// The number of the session's first message in the chat: 1 unless the session continues one.
    /// The session placed `placed + 1 - first_ordinal()` messages.
    pub fn first_ordinal(&self) -> u64 {
        self.session.messages_before + 1
    }

    /// The ordinal of the window's first message, or the next ordinal when the window is empty.
    pub fn window_start(&self) -> u64 {
        self.placed - self.messages.len() as u64 + 1
    }

    /// Every window message with all its content, or the first whose content isn't held.
    pub fn held_messages(&self) -> Result<Vec<Arc<Message>>, NotHeld> {
        let start = self.window_start();
        (start..=self.placed)
            .zip(&self.messages)
            .map(|(ordinal, message)| message.held().cloned().ok_or(NotHeld { ordinal }))
            .collect()
    }

    /// The window's messages of `role` with all their content, or the first whose content isn't
    /// held.
    pub fn held_messages_of(&self, role: Role) -> Result<Vec<Arc<Message>>, NotHeld> {
        (self.window_start()..=self.placed)
            .zip(&self.messages)
            .filter(|(_, message)| message.role() == role)
            .map(|(ordinal, message)| message.held().cloned().ok_or(NotHeld { ordinal }))
            .collect()
    }

    /// The window's newest message, with all its content: the newest message is never released
    /// from memory, so this is `None` only for an empty window.
    pub fn newest(&self) -> Option<&Arc<Message>> {
        self.messages.last().and_then(WindowMessage::held)
    }

    /// The window message with `ordinal` with all its content: `Ok(None)` when it isn't in the
    /// window, `Err` when its content isn't held.
    pub fn held_message(&self, ordinal: u64) -> Result<Option<&Arc<Message>>, NotHeld> {
        match self.window_message(ordinal) {
            None => Ok(None),
            Some(message) => message.held().map(Some).ok_or(NotHeld { ordinal }),
        }
    }

    /// The window message with `ordinal`, if it's in the window.
    pub fn window_message(&self, ordinal: u64) -> Option<&WindowMessage> {
        let start = self.window_start();
        (ordinal >= start)
            .then(|| self.messages.get((ordinal - start) as usize))
            .flatten()
    }

    fn place(&mut self, message: Arc<Message>, entry: EntryState, sources: Arc<[u64]>) {
        self.messages
            .push(WindowMessage::from_records(message, sources));
        self.entries.push(entry);
        self.placed += 1;
        // A steer or a carried result can be placed before the new model's
        // first reply. It belongs to the history the new episode reads.
        if let (Some(switch), Some(episode)) = (&mut self.episode_switch, self.episodes.last_mut())
        {
            if switch.start == self.placed
                && episode.start == switch.start
                && episode.run_id == switch.run_id
            {
                switch.start += 1;
                episode.start = switch.start;
                episode.first_user = None;
            }
        }
    }

    /// A run's input message is about to be placed: the first one of a run starts its episode,
    /// and the first user message among them is the episode's first user message.
    fn note_run_input(&mut self, input: &crate::record::Input) {
        let ordinal = self.placed + 1;
        let starts = self
            .episodes
            .last()
            .is_none_or(|episode| episode.run_id != input.run_id);
        if starts {
            self.tool_repetition.window = Some(Box::default());
            self.episodes.push(Episode {
                run_id: input.run_id.clone(),
                start: ordinal,
                first_user: None,
                render_config: self.render_config.clone(),
                render_key: self.render_key,
                first_model_answer: None,
            });
        }
        let episode = self.episodes.last_mut().expect("pushed above");
        if episode.first_user.is_none() && input.message.role == Role::User {
            episode.first_user = Some(ordinal);
        }
        if input.message.role == Role::User
            && input
                .message
                .content
                .iter()
                .any(|block| !matches!(block, ContentBlock::ToolResult(_)))
        {
            self.human_prompts += 1;
        }
    }

    /// The assistant message still waiting for replies, if any.
    pub fn open_tool_turn(&self) -> Option<&Message> {
        self.open.as_ref().map(|turn| &*turn.assistant)
    }

    /// Counts the calls of a finished tool turn, which is about to be placed, for the stop window.
    fn observe_repetition(
        &mut self,
        assistant: &Message,
        results: &[ContentBlock],
    ) -> Result<(), FoldError> {
        if self.tool_repetition.window.is_none() {
            let seed = self.repetition_seed();
            self.tool_repetition.window = Some(
                seed.map(Box::new)
                    .map_err(|error| FoldError::RepetitionCheckpoint(error.to_string()))?,
            );
        }
        let window = self.tool_repetition.window.as_mut();
        let repetition = window.expect("initialized above");
        let calls = assistant.content.iter().filter_map(|block| match block {
            ContentBlock::ToolCall(call) => Some(call),
            _ => None,
        });
        for (call, result) in calls.zip(results) {
            if let ContentBlock::ToolResult(result) = result {
                repetition.observe(self.placed + 2, call, result);
            }
        }
        Ok(())
    }

    fn repetition_seed(&self) -> Result<ToolRepetition, serde_json::Error> {
        if let Some(seed) = &self.window_repetition {
            serde::Deserialize::deserialize(seed)
        } else {
            Ok(ToolRepetition::default())
        }
    }

    /// The smallest period that would make the next call repeat a settled cycle. No message
    /// contents are needed, even if the earlier calls and results have left memory.
    pub fn tool_loop_period(
        &self,
        call: &broca_protocol::ToolCall,
        allow_single: bool,
    ) -> Result<Option<usize>, serde_json::Error> {
        Ok(match &self.tool_repetition.window {
            Some(history) => history.stop_period(call, allow_single),
            None => self.repetition_seed()?.stop_period(call, allow_single),
        })
    }

    /// Once the run has ended, it cannot dispatch another call. Later requests rebuild guidance
    /// for that run from its transcript, not from its live stop window.
    pub(crate) fn drop_tool_repetition(&mut self) {
        self.tool_repetition.window = None;
    }

    /// A render-only view before an entry in the window. A held tool turn and everything after
    /// the cut are omitted, so rebuilding the request that produced that turn cannot include
    /// its own answer or results. The original conversation is unchanged.
    pub fn before_entry(&self, ordinal: u64) -> Option<Self> {
        let start = self.window_start();
        if ordinal < start || ordinal > self.placed + 1 {
            return None;
        }
        let mut before = self.clone();
        let keep = (ordinal - start) as usize;
        before.messages.truncate(keep);
        before.entries.truncate(keep);
        before.placed = ordinal - 1;
        before.open = None;
        before.open_entry = None;
        before.episodes.retain(|episode| episode.start < ordinal);
        before.tool_repetition.window = None;
        before.persistent_notes.retain(|note| note.anchor < ordinal);
        before.changes.everything();
        Some(before)
    }

    /// Folds `record` without knowing its seq: the messages it places can't be released from
    /// memory, since nothing could read them back (see `WindowMessage::sources`).
    pub fn apply(&mut self, record: &Record) -> Result<(), FoldError> {
        self.apply_at(None, record)
    }

    /// Folds `record`, at `seq` in the open log when it is known.
    pub fn apply_at(&mut self, seq: Option<u64>, record: &Record) -> Result<(), FoldError> {
        if let Some(seq) = seq {
            self.replay_model_boundaries(seq);
        }
        let sources =
            || -> Arc<[u64]> { seq.map_or_else(|| Arc::from([]), |seq| Arc::from([seq])) };
        if record.stream() != Stream::Transcript {
            return Err(FoldError::LedgerRecord(record.name()));
        }
        match record {
            Record::Input(input) => {
                if input.placement == Placement::AnswerCheck {
                    crate::placement::validate_answer_check_input(input)
                        .map_err(FoldError::InvalidAnswerCheckInput)?;
                }
                answer_check::validate_plain_notice(input.notice.as_ref())
                    .map_err(FoldError::InvalidAnswerCheckNotice)?;
                if self.open.is_some() {
                    // A new run's input ends a turn its interrupted run left unanswered: that
                    // turn never reached the conversation and never will. Any other input there
                    // would split a call from its result.
                    if input.placement != Placement::RunInput {
                        return Err(FoldError::InputInsideToolTurn);
                    }
                    self.open = None;
                    self.open_entry = None;
                }
                if input.placement == Placement::RunInput {
                    self.note_run_input(input);
                }
                self.place(Arc::clone(&input.message), EntryState::default(), sources());
            }
            Record::Assistant(assistant) => {
                self.end_model_episode_on_answer(&assistant.run_id, assistant.step_id);
                if let Some(deadline) =
                    PersistentDeadline::newest_in(&assistant.message, self.placed + 1)
                {
                    self.latest_deadline = Some(deadline);
                }
                if let Some(episode) = self
                    .episodes
                    .last_mut()
                    .filter(|episode| episode.run_id == assistant.run_id)
                {
                    episode.first_model_answer.get_or_insert(self.placed + 1);
                }
                if self.open.is_some() {
                    return Err(FoldError::AssistantInsideToolTurn);
                }
                let calls: Vec<ToolCallId> = assistant
                    .message
                    .content
                    .iter()
                    .filter_map(|block| match block {
                        ContentBlock::ToolCall(call) => Some(call.tool_call_id.clone()),
                        _ => None,
                    })
                    .collect();
                let marked = EntryState {
                    fallback_reasoning: assistant.fallback_reasoning.clone(),
                    ..EntryState::default()
                };
                if assistant.budget_finalize == Some(true) {
                    // A run's budget-finalize step is its last, and the calls a provider emits in
                    // it anyway are never run, so they have no results. Its message enters at
                    // once without them, keeping its text, and its marks follow the blocks kept.
                    let mut message = Message::clone(&assistant.message);
                    let kept: Vec<u32> = (0..message.content.len() as u32)
                        .filter(|at| {
                            !matches!(message.content[*at as usize], ContentBlock::ToolCall(_))
                        })
                        .collect();
                    message
                        .content
                        .retain(|block| !matches!(block, ContentBlock::ToolCall(_)));
                    let marked = EntryState {
                        fallback_reasoning: marked
                            .fallback_reasoning
                            .iter()
                            .filter_map(|at| kept.iter().position(|k| k == at))
                            .map(|at| at as u32)
                            .collect(),
                        ..EntryState::default()
                    };
                    self.place(Arc::new(message), marked, sources());
                } else if calls.is_empty() {
                    self.place(Arc::clone(&assistant.message), marked, sources());
                } else {
                    self.open = Some(ToolTurn {
                        assistant: Arc::clone(&assistant.message),
                        calls,
                        replies: Vec::new(),
                    });
                    self.open_entry = Some(marked);
                    self.open_sources = OpenSources(seq.map(|seq| vec![seq]));
                }
            }
            Record::ToolReply(reply) => {
                let id = &reply.result.tool_call_id;
                let Some(turn) = self.open.as_mut().filter(|turn| turn.calls.contains(id)) else {
                    return Err(FoldError::ReplyWithoutCall(id.0.clone()));
                };
                // A model can repeat a call id in one message; each copy gets its own reply, in
                // the order they come, and no copy gets a second one.
                let replied = turn
                    .replies
                    .iter()
                    .filter(|known| &known.tool_call_id == id)
                    .count();
                let asked = turn.calls.iter().filter(|call| *call == id).count();
                if replied >= asked {
                    return Err(FoldError::SecondReply(id.0.clone()));
                }
                turn.replies.push(reply.result.clone());
                // A reply whose seq isn't known, or a turn read from a checkpoint, leaves the turn's
                // messages without sources.
                self.open_sources.0 = match (self.open_sources.0.take(), seq) {
                    (Some(mut known), Some(seq)) => {
                        known.push(seq);
                        Some(known)
                    }
                    _ => None,
                };
                if turn.replies.len() == turn.calls.len() {
                    let mut turn = self.open.take().expect("checked above");
                    let results: Vec<_> = turn
                        .calls
                        .iter()
                        .map(|id| {
                            let at = turn
                                .replies
                                .iter()
                                .position(|reply| &reply.tool_call_id == id)
                                .expect("every call has a reply");
                            ContentBlock::ToolResult(turn.replies.remove(at))
                        })
                        .collect();
                    if !self.tool_repetition.unused {
                        self.observe_repetition(&turn.assistant, &results)?;
                    }
                    let entry = self.open_entry.take().unwrap_or_default();
                    // Both messages of the turn come back from the same records: the assistant's
                    // record and its replies, folded again in order.
                    let turn_sources: Arc<[u64]> = self
                        .open_sources
                        .0
                        .take()
                        .map_or_else(|| Arc::from([]), Arc::from);
                    self.place(turn.assistant, entry, Arc::clone(&turn_sources));
                    self.place(
                        Arc::new(Message::new(Role::Tool, results)),
                        EntryState::default(),
                        turn_sources,
                    );
                }
            }
            Record::ResultAppend(append) => {
                answer_check::validate_plain_notice(append.notice.as_ref())
                    .map_err(FoldError::InvalidAnswerCheckNotice)?;
                // A ride (text with an envelope) is never joined into the stored result, in
                // either layout: requests render it after the result through the runner's ride
                // rules, and reads serve the result as the tool returned it. Text without one is
                // joined on a session that joins delivered text, unless the result was placed
                // after the session enrolled in the current compaction contract
                // (`joined_through`).
                if append.ride.is_none() && self.joins_delivered_text() {
                    if let Some((at, block)) = append_to_newest_result(
                        &mut self.messages,
                        &append.tool_call_id,
                        &append.text,
                    )? {
                        let ordinal = self.window_start() + at as u64;
                        let held = self.messages[at].held().expect("just changed in place");
                        if let (Some(repetition), ContentBlock::ToolResult(result)) =
                            (&mut self.tool_repetition.window, &held.content[block])
                        {
                            repetition.replace_result(
                                ordinal,
                                held.content.len() - block - 1,
                                result,
                            );
                        }
                        self.changes.message(ordinal);
                        match seq {
                            Some(seq) => self.messages[at].add_source(seq),
                            // Its content changed by a record nothing can read back: it stays
                            // held for good.
                            None => {
                                let held = Arc::clone(
                                    self.messages[at].held().expect("just changed in place"),
                                );
                                self.messages[at] = WindowMessage::new(held);
                            }
                        }
                    }
                } else {
                    self.attach_delivery(append);
                }
            }
            Record::EntryFacts(facts) => {
                answer_check::validate_facts(facts).map_err(FoldError::InvalidAnswerCheckNotice)?;
                if facts.imported_display.is_some()
                    && (!self.session.imported_displays || facts.native || facts.run_id.is_some())
                {
                    return Err(FoldError::UnsupportedImportedDisplay);
                }
                let start = self.window_start();
                if self.open.is_some() && facts.ordinal == self.placed + 1 {
                    let old = self
                        .open_entry
                        .as_ref()
                        .and_then(|entry| entry.facts.as_deref());
                    answer_check::validate_replacement(old, facts)
                        .map_err(FoldError::InvalidAnswerCheckNotice)?;
                    self.open_entry
                        .get_or_insert_with(EntryState::default)
                        .facts = Some(Arc::clone(facts));
                } else if facts.ordinal >= start && facts.ordinal <= self.placed {
                    let entry = &mut self.entries[(facts.ordinal - start) as usize];
                    answer_check::validate_replacement(entry.facts.as_deref(), facts)
                        .map_err(FoldError::InvalidAnswerCheckNotice)?;
                    entry.facts = Some(Arc::clone(facts));
                    self.changes.state(facts.ordinal);
                } else if facts.ordinal > self.placed {
                    return Err(FoldError::FactsWithoutEntry(facts.ordinal));
                }
                // Facts for a message below the window have nothing to attach to here, as the
                // message itself isn't held: a fold that keeps only counts drops both.
                if let Some(marks) = self.high_marks {
                    self.high_marks = Some(crate::placement::marks_after(self, marks, facts));
                }
            }
            Record::TurnFacts(turn) => {
                let start = self.window_start();
                if self.open.is_some() && turn.ordinal == self.placed + 1 {
                    self.open_entry.get_or_insert_with(EntryState::default).turn =
                        Some(Arc::clone(turn));
                } else if turn.ordinal >= start && turn.ordinal <= self.placed {
                    self.entries[(turn.ordinal - start) as usize].turn = Some(Arc::clone(turn));
                    self.changes.state(turn.ordinal);
                } else if turn.ordinal > self.placed {
                    return Err(FoldError::FactsWithoutEntry(turn.ordinal));
                }
            }
            Record::Marker(marker) => self.marker = Some(marker.clone()),
            // A note follows the newest message placed when it was written, so a note anchored
            // after a message the conversation hasn't placed is a record out of order.
            Record::PersistentNote(note) => {
                if note.anchor > self.placed {
                    return Err(FoldError::FactsWithoutEntry(note.anchor));
                }
                // A note kept across a window rebuild is folded once.
                if !self.persistent_notes.contains(note) {
                    self.persistent_notes.push(note.clone());
                }
            }
            Record::SetupStub(stub) => {
                self.render_config = stub
                    .parts
                    .iter()
                    .find(|part| part.kind == PartKind::RenderConfig)
                    .cloned();
                self.render_key = stub.render_key;
            }
            Record::Compaction(compaction) => {
                self.first_protocol_compaction |= compaction.version == 1;
            }
            _ => unreachable!("every transcript kind is matched above"),
        }
        Ok(())
    }
}

crate::message! {
    #[derive(Debug, Clone)]
    struct EpisodeSwitch {
        1 req run_id: String,
        2 req generation: u64,
        3 req step_id: u64,
        4 req start: u64,
        5 opt render_config: PartRef,
        6 opt render_key: Digest,
        7 opt committed: bool,
    }
}

crate::message! {
    #[derive(Debug, Clone)]
    pub(crate) struct ModelBoundary {
        1 req seq: u64,
        2 opt phase: crate::record::ModelChangePhase,
        3 opt run_id: String,
        4 opt generation: u64,
        5 opt step_id: u64,
        6 opt render_config: PartRef,
        7 opt render_key: Digest,
    }
}

impl Conversation {
    /// Ledger facts that place or settle a boundary in the model-facing window.
    /// A replay of both streams feeds these alongside its transcript records.
    pub fn apply_model_boundary_at(&mut self, seq: u64, record: &Record) {
        self.capture_model_boundary(seq, record);
    }

    /// A repaired log copies transcript batches but seals their ledger. Keep just
    /// the facts needed to replay the model boundary with the copied messages.
    pub(crate) fn capture_model_boundary(
        &mut self,
        seq: u64,
        record: &Record,
    ) -> Option<ModelBoundary> {
        use crate::record::ModelChangePhase::*;
        self.replay_model_boundaries(seq);
        let boundary = match record {
            Record::ModelChange(change)
                if change.phase == Sending
                    || (matches!(change.phase, Done | Failed | Dropped)
                        && self.episode_switch.as_ref().is_some_and(|episode| {
                            episode.run_id == change.run_id
                                && episode.generation == change.generation
                        })) =>
            {
                let render_config = change.settings.as_ref().and_then(|settings| {
                    settings
                        .setup
                        .iter()
                        .find(|part| part.kind == PartKind::RenderConfig)
                        .cloned()
                });
                ModelBoundary {
                    seq,
                    phase: Some(change.phase),
                    run_id: Some(change.run_id.clone()),
                    generation: Some(change.generation),
                    step_id: Some(change.step_id),
                    render_config,
                    render_key: change.settings.as_ref().map(|settings| settings.render_key),
                }
            }
            _ if match record {
                Record::StepEnd(step) => self.episode_switch.as_ref().is_some_and(|change| {
                    change.run_id == step.run_id && change.step_id == step.step_id
                }),
                Record::RunStart(_) => self.episode_switch.is_some(),
                Record::RunEnd(end) => self
                    .episode_switch
                    .as_ref()
                    .is_some_and(|change| change.run_id == end.run_id),
                _ => false,
            } =>
            {
                ModelBoundary {
                    seq,
                    phase: None,
                    run_id: None,
                    generation: None,
                    step_id: None,
                    render_config: None,
                    render_key: None,
                }
            }
            _ => return None,
        };
        self.place_model_boundary(&boundary);
        Some(boundary)
    }

    pub(crate) fn replay_model_boundaries(&mut self, seq: u64) {
        // Newest first lets each replay step take the next boundary off the end.
        while self
            .copied_model_boundaries
            .last()
            .is_some_and(|boundary| boundary.seq <= seq)
        {
            if let Some(boundary) = self.copied_model_boundaries.pop() {
                self.place_model_boundary(&boundary);
            }
        }
    }

    fn end_model_episode_on_answer(&mut self, run_id: &str, step_id: u64) {
        if self
            .episode_switch
            .as_ref()
            .is_some_and(|change| change.run_id == run_id && change.step_id == step_id)
        {
            self.episode_switch = None;
        }
    }

    fn place_model_boundary(&mut self, change: &ModelBoundary) {
        use crate::record::ModelChangePhase::*;
        let Some(phase) = change.phase else {
            self.episode_switch = None;
            return;
        };
        let (Some(run_id), Some(generation), Some(step_id)) =
            (&change.run_id, change.generation, change.step_id)
        else {
            return;
        };
        match phase {
            Sending => {
                let Some(render_key) = change.render_key else {
                    return;
                };
                let start = self.placed + 1;
                let render_config = change.render_config.clone();
                self.episode_switch = Some(Box::new(EpisodeSwitch {
                    run_id: run_id.clone(),
                    generation,
                    step_id,
                    start,
                    render_config: std::mem::replace(
                        &mut self.render_config,
                        render_config.clone(),
                    ),
                    render_key: self.render_key.replace(render_key),
                    committed: None,
                }));
                self.episodes.push(Episode {
                    run_id: run_id.clone(),
                    start,
                    first_user: None,
                    render_config,
                    render_key: Some(render_key),
                    first_model_answer: None,
                });
            }
            Done | Failed | Dropped => {
                if self.episode_switch.as_ref().is_some_and(|episode| {
                    episode.run_id == *run_id && episode.generation == generation
                }) {
                    if phase == Done {
                        if let Some(episode) = &mut self.episode_switch {
                            episode.committed = Some(true);
                        }
                    } else if let Some(episode) = self
                        .episode_switch
                        .take()
                        .filter(|episode| episode.committed != Some(true))
                    {
                        self.render_config = episode.render_config;
                        self.render_key = episode.render_key;
                        if let Some(position) = self.episodes.iter().rposition(|candidate| {
                            candidate.run_id == episode.run_id && candidate.start == episode.start
                        }) {
                            self.episodes.remove(position);
                        }
                    }
                }
            }
            Asked => {}
        }
    }
}

impl Conversation {
    /// Attaches delivered text to the newest window message that made the call. Delivered text is
    /// only ever attached to a result of a batch that already finished, so an unknown call is
    /// one whose message left the window, and the text goes with it.
    fn attach_delivery(&mut self, append: &crate::record::ResultAppend) {
        let start = self.window_start();
        for (at, (message, entry)) in self
            .messages
            .iter()
            .zip(&mut self.entries)
            .enumerate()
            .rev()
        {
            let part = message.blocks().position(|block| {
                block.kind() == BlockKind::ToolCall
                    && block.tool_call_id() == Some(&append.tool_call_id)
            });
            if let Some(part) = part {
                entry.delivered.push(Delivered {
                    part: part as u32,
                    notice: append.notice.clone(),
                    text: append.text.clone(),
                    send_id: append.send_id.clone(),
                    ride: append.ride.clone(),
                });
                self.changes.state(start + at as u64);
                return;
            }
        }
    }
}

mod window_message;
pub use window_message::{BlockKind, BlockRef, BlockShape, Blocks, NotHeld, WindowMessage};

/// Why a window message couldn't be read back (see [`Conversation::read_back`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReadBackError {
    /// No message with that ordinal is in the window.
    NotInWindow(u64),
    /// The records didn't fold.
    Fold(FoldError),
    /// The records folded to a message other than the one the window holds.
    Mismatch(u64),
}

impl Conversation {
    /// The window message at `ordinal` with all its content: the message itself while it is
    /// held, or else folded again from `records`, the records at its sources in order
    /// (`WindowMessage::sources`), and checked against what the window keeps of it.
    pub fn read_back(
        &self,
        ordinal: u64,
        records: &[impl Borrow<Record>],
    ) -> Result<Arc<Message>, ReadBackError> {
        let mut read = self.read_back_together(ordinal, 1, records)?;
        Ok(read.pop().expect("one message was asked for"))
    }

    /// As [`read_back`](Self::read_back) for `count` neighbours from `first` on that come back from
    /// the same `records`, as the two messages of a tool turn do. The records are folded once.
    pub fn read_back_together(
        &self,
        first: u64,
        count: usize,
        records: &[impl Borrow<Record>],
    ) -> Result<Vec<Arc<Message>>, ReadBackError> {
        let ordinals = first..first + count as u64;
        let mut folded = None;
        ordinals
            .map(|ordinal| {
                let message = self
                    .window_message(ordinal)
                    .ok_or(ReadBackError::NotInWindow(ordinal))?;
                if let Some(held) = message.held() {
                    return Ok(Arc::clone(held));
                }
                let folded = match &mut folded {
                    Some(folded) => folded,
                    none => none.insert(self.fold_again(ordinal, message.role(), records)?),
                };
                let read = folded
                    .held_message(ordinal)
                    .ok()
                    .flatten()
                    .ok_or(ReadBackError::Mismatch(ordinal))?;
                if !message.stands_for(read) {
                    return Err(ReadBackError::Mismatch(ordinal));
                }
                Ok(Arc::clone(read))
            })
            .collect()
    }

    /// A conversation of only the messages that `records` place, of which the one of `role` is
    /// message `ordinal`.
    fn fold_again(
        &self,
        ordinal: u64,
        role: Role,
        records: &[impl Borrow<Record>],
    ) -> Result<Conversation, ReadBackError> {
        // A tool turn's records place its assistant message, then its results message, so the
        // results message's records start one place before it.
        let turn = matches!(
            records.first().map(Borrow::borrow),
            Some(Record::Assistant(assistant))
                if assistant.message.content.iter().any(|block| matches!(block, ContentBlock::ToolCall(_)))
                    && assistant.budget_finalize != Some(true)
        );
        let first = if turn && role == Role::Tool {
            ordinal - 1
        } else {
            ordinal
        };
        let mut scratch = Conversation::new(self.appends_in_conversation);
        scratch.tool_repetition.unused = true;
        scratch.joined_through = self.joined_through;
        scratch.session = self.session;
        scratch.placed = first - 1;
        for record in records {
            scratch
                .apply(record.borrow())
                .map_err(ReadBackError::Fold)?;
        }
        Ok(scratch)
    }

    /// Releases the blocks at `blocks` (indexes into its blocks) of the window message at
    /// `ordinal` from memory, unless it is the window's newest message, which the fold may still
    /// change, or its sources aren't known. Whether anything was released.
    pub fn release(&mut self, ordinal: u64, blocks: &[usize]) -> bool {
        if ordinal >= self.placed {
            return false;
        }
        let start = self.window_start();
        let Some(at) = ordinal.checked_sub(start).map(|at| at as usize) else {
            return false;
        };
        let Some(released) = self
            .messages
            .get(at)
            .and_then(|message| message.releasing(blocks))
        else {
            return false;
        };
        let changed = released != self.messages[at];
        self.messages[at] = released;
        changed
    }

    /// The ordinals of the window's messages whose content was released, ascending.
    pub fn released_ordinals(&self) -> Vec<u64> {
        let start = self.window_start();
        self.messages
            .iter()
            .enumerate()
            .filter(|(_, message)| message.is_released())
            .map(|(at, _)| start + at as u64)
            .collect()
    }

    /// Holds the window message at `ordinal` whole again: `whole` is that message read back
    /// (see [`Conversation::read_back`]), checked against what the window keeps of it. Whether
    /// it was taken: a message not in the window, or one `whole` doesn't stand for, is left as it
    /// is.
    pub fn restore(&mut self, ordinal: u64, whole: Arc<Message>) -> bool {
        let start = self.window_start();
        let Some(at) = ordinal.checked_sub(start).map(|at| at as usize) else {
            return false;
        };
        let Some(message) = self.messages.get_mut(at) else {
            return false;
        };
        if message.held().is_some() || !message.stands_for(&whole) {
            return false;
        }
        let sources: Arc<[u64]> = message.sources().into();
        *message = WindowMessage::from_records(whole, sources);
        true
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod generate;

/// Appends `text` to the named result in the newest tool message, if it holds that result, and
/// says where that message is in `messages`. Delivered text is only ever attached to a result of
/// the batch that just finished. The message is copied first only when another holder shares it.
fn append_to_newest_result(
    messages: &mut [WindowMessage],
    id: &ToolCallId,
    text: &str,
) -> Result<Option<(usize, usize)>, FoldError> {
    use broca_protocol::content::{ToolOutput, ToolOutputPart};
    let Some(at) = messages.iter().rposition(|m| m.role() == Role::Tool) else {
        return Ok(None);
    };
    let Some(block) = messages[at].blocks().position(|block| {
        block.kind() == BlockKind::ToolResult && block.tool_call_id() == Some(id)
    }) else {
        return Ok(None);
    };
    let not_held = || FoldError::ResultNotHeld(id.0.clone());
    if let ContentBlock::ToolResult(result) =
        &messages[at].held().ok_or_else(not_held)?.content[block]
    {
        if matches!(
            result.output,
            ToolOutput::Json { .. } | ToolOutput::Denied { .. }
        ) {
            return Ok(None);
        }
    }
    let held = messages[at].held_mut().ok_or_else(not_held)?;
    let ContentBlock::ToolResult(result) = &mut held.content[block] else {
        unreachable!("found above");
    };
    match &mut result.output {
        ToolOutput::Text { text: output } => *output = output.appended(text),
        ToolOutput::Error { message, .. } => message.push_str(text),
        ToolOutput::Parts { parts } => parts.push(ToolOutputPart::Text {
            text: text.to_owned().into(),
        }),
        ToolOutput::Json { .. } | ToolOutput::Denied { .. } => unreachable!("checked above"),
    }
    Ok(Some((at, block)))
}

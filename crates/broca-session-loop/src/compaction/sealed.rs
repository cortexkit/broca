//! The sealed messages a step's transcript holds in front of the window's.
//!
//! A cut that was applied is sealed: the messages before it leave the window. The views in force
//! still need some of them. Each new view is checked against the messages it names, so those are
//! read back ([`front`]). And a later view may cut earlier than the one before it, or not at all.
//! The messages after its cut are then part of the request again, though they stay sealed, so
//! every sealed message after the earliest cut in force is read back too. A long stretch is read
//! a batch at a time (`Writer::entries_between`).
//!
//! On a session that continues a chat, an empty message stands in front of them for the last one of
//! the chat's earlier parts, which the session doesn't hold but a view may cut through.
//!
//! What was read is kept for the open session ([`SealedTranscript`]), so the steps after the one
//! that first needed a message read nothing.
//!
//! A message that comes back is sent as a session that never sealed it would send it, with one
//! exception: a seal removed the opaque parts of its finished runs' replies, such as signed
//! reasoning (`broca_session_store::prune`). It is sent without them ([`without_pruned`]), and
//! signed reasoning written while the model still saw them can't follow it any more ([`cutoff`]).

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::{Arc, Mutex};

use broca_core::compaction_v2::views;
use broca_core::repetition::RepetitionGuidance;
use broca_core::tool_repetition::WarningRules;
use broca_protocol::content::{ContentBlock, Message, Role};
use broca_session_store::fold::conversation::{Conversation, EntryState};
use broca_session_store::held::HeldBytes;
use broca_session_store::session::StoredEntry;
use cortexkit_role_compaction::read::Entry;
use cortexkit_role_compaction::view::{EditOp, InsertAt, View};

use crate::parts::Parts;
use crate::run::LoopError;
use crate::writer::{StepBoundary, Writer, SEALED_BATCH};

/// One sealed message as read, with its projected entry.
pub struct SealedEntry {
    pub(crate) entry: Entry,
    pub(crate) ordinal: u64,
    pub(crate) message: Arc<Message>,
    /// Its facts, the texts delivered with its calls, and what else is recorded about it.
    pub(crate) state: EntryState,
    /// A seal removed opaque parts of it.
    pruned: bool,
}

impl SealedEntry {
    fn of(stored: StoredEntry) -> Result<Self, LoopError> {
        Ok(Self {
            entry: crate::entries::project(&stored).map_err(LoopError::Parts)?,
            ordinal: stored.ordinal,
            message: stored.message,
            state: stored.state,
            pruned: stored.pruned,
        })
    }

    /// For `entry`, which stands in for a message of another store. Rendering lines messages up
    /// with entries by position, so it has a message too, an empty one.
    fn stand_in(entry: Entry) -> Self {
        Self {
            ordinal: entry.ordinal,
            entry,
            message: Arc::new(Message::new(Role::System, Vec::new())),
            state: EntryState::default(),
            pruned: false,
        }
    }

    fn run(&self) -> Option<&str> {
        run_of(&self.state)
    }
}

/// The entry that stands in for the last message before the session's first one, when an earlier
/// part of the chat holds it.
async fn border<W: Writer>(writer: &W) -> Result<Option<Entry>, LoopError> {
    if writer.conversation().first_ordinal() == 1 {
        return Ok(None);
    }
    let moved = writer.moved_through().await?;
    Ok(moved.and_then(|moved| super::moved_in_view(moved).stand_in()))
}

fn run_of(state: &EntryState) -> Option<&str> {
    state.facts.as_ref()?.run_id.as_deref()
}

/// The sealed messages in front of a transcript's window, in ordinal order.
#[derive(Default)]
pub struct Front {
    pub(crate) messages: Vec<Arc<SealedEntry>>,
    /// The first ordinal from which on every sealed message is here, up to the window's start:
    /// the message after the earliest cut in force. The messages before it are here only
    /// because a view names them, and every view in force leaves them out of the request.
    /// `None` when no view in force reaches back before the window.
    pub(crate) from: Option<u64>,
}

/// A [`Front`], shared by every holder of the transcript.
pub type SealedMessages = Arc<Front>;

impl Front {
    /// The messages that a view in force may send again.
    fn sendable(&self) -> &[Arc<SealedEntry>] {
        let Some(from) = self.from else {
            return &[];
        };
        let at = self.messages.partition_point(|entry| entry.ordinal < from);
        &self.messages[at..]
    }

    /// The entries of the messages that a view in force may send again.
    pub(super) fn entries_sent(&self) -> Vec<Entry> {
        self.sendable()
            .iter()
            .map(|sealed| sealed.entry.clone())
            .collect()
    }

    /// The messages held, each with its ordinal, in order.
    pub fn messages(&self) -> impl ExactSizeIterator<Item = (u64, &Arc<Message>)> {
        self.messages
            .iter()
            .map(|sealed| (sealed.ordinal, &sealed.message))
    }

    pub(super) fn held_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
            + self.messages.capacity() * std::mem::size_of::<Arc<SealedEntry>>()
            + self
                .messages
                .iter()
                .map(|sealed| {
                    std::mem::size_of::<SealedEntry>()
                        + sealed.message.heap_bytes()
                        + sealed.state.delivered.heap_bytes()
                })
                .sum::<usize>()
    }
}

/// What the transcript keeps, for the open session, of the sealed messages in front of the
/// window: the session holds it while it's open and drops it when its history version moves (see
/// `Session::keep_sealed_derived`). Sealed history never changes otherwise, so each message is
/// read and projected once, by the first run that needs it, and goes when no view in force needs
/// it any more.
#[derive(Default)]
struct SealedTranscript(Mutex<SealedParts>);

#[derive(Default)]
struct SealedParts {
    by_ordinal: BTreeMap<u64, Arc<SealedEntry>>,
    ordinals: HashMap<String, u64>,
    /// The repetition warnings' rules of the runs whose messages came back.
    rules: HashMap<String, WarningRules>,
    /// The repetition counters of the run that the front's first message continues, taken before
    /// that message.
    counters: Option<(CountersAt, Option<RepetitionGuidance>)>,
}

/// The message the counters were taken before, and whether a run's own input is left uncounted.
type CountersAt = (u64, bool);

impl SealedParts {
    fn insert(&mut self, sealed: SealedEntry) {
        self.ordinals
            .insert(sealed.entry.mid.clone(), sealed.ordinal);
        self.by_ordinal.insert(sealed.ordinal, Arc::new(sealed));
    }
}

/// The session's [`SealedTranscript`], kept by the writer's session; a new one when it keeps
/// none, or keeps nothing at all.
async fn sealed_transcript<W: Writer>(writer: &W) -> Result<Arc<SealedTranscript>, LoopError> {
    if let Some(kept) = writer.sealed_derived().await? {
        if let Ok(kept) = kept.downcast::<SealedTranscript>() {
            return Ok(kept);
        }
    }
    let fresh = Arc::new(SealedTranscript::default());
    writer.keep_sealed_derived(fresh.clone()).await?;
    Ok(fresh)
}

/// Every message `views` name, each once: the cut targets, and the rest.
fn named(views: &[Arc<View>]) -> (BTreeSet<String>, BTreeSet<String>) {
    let mut cuts = BTreeSet::new();
    let mut named = BTreeSet::new();
    for edit in views.iter().flat_map(|view| &view.edits) {
        match &edit.op {
            EditOp::Cut { through } => {
                cuts.insert(through.clone());
            }
            EditOp::Drop { mid, .. }
            | EditOp::Replace { mid, .. }
            | EditOp::Insert {
                at: InsertAt::Before(mid),
                ..
            } => {
                named.insert(mid.clone());
            }
            _ => {}
        }
    }
    (cuts, named)
}

/// Whether one of `views` sends messages from before the window. Reads no message but a cut
/// target the window doesn't hold.
pub(super) async fn reaches_back<W: Writer>(
    writer: &W,
    views: &[Arc<View>],
) -> Result<bool, LoopError> {
    let window_start = writer.conversation().window_start();
    if window_start <= writer.conversation().first_ordinal() {
        return Ok(false);
    }
    for view in views {
        let Some(through) = views::cut_through(view) else {
            return Ok(true);
        };
        let back = match writer.entry_by_mid(through).await? {
            Some(cut) => cut.ordinal + 1 < window_start,
            None => border(writer)
                .await?
                .is_some_and(|border| border.mid == through),
        };
        if back {
            return Ok(true);
        }
    }
    Ok(false)
}

/// The sealed messages `views`, the views in force, need: each one they name, and every one
/// after the earliest of their cuts. A view with no cut starts at the session's first message.
/// Named messages are read through the session's id lookup, which finds broca's own ids and an
/// import's source ids alike. A cut target the session doesn't hold, or a message missing from
/// the stretch after the cut, fails the read; any other named message it doesn't hold is left
/// out, and the check refuses a view naming it, by that id. A cut through the message before the
/// session's first one starts at the first, and that message's stand-in comes before all others.
pub(super) async fn front<W: Writer>(writer: &W, views: &[Arc<View>]) -> Result<Front, LoopError> {
    let border = border(writer).await?;
    let conversation = writer.conversation();
    let window_start = conversation.window_start();
    if window_start <= conversation.first_ordinal() {
        return Ok(Front {
            messages: border
                .map(|border| Arc::new(SealedEntry::stand_in(border)))
                .into_iter()
                .collect(),
            from: None,
        });
    }
    let is_border = |mid: &str| border.as_ref().is_some_and(|border| border.mid == mid);
    let (cuts, named) = named(views);
    // The ids of the window's entries, the held assistant message's included.
    let in_window: HashSet<&str> = conversation
        .entries
        .iter()
        .chain(conversation.open_entry().map(|(_, _, state)| state))
        .filter_map(|state| state.facts.as_ref())
        .map(|facts| facts.mid.as_str())
        .collect();
    let wanted: Vec<&String> = cuts
        .union(&named)
        .filter(|mid| !in_window.contains(mid.as_str()) && !is_border(mid))
        .collect();
    let kept = sealed_transcript(writer).await?;
    let missing: Vec<String> = {
        let parts = kept.0.lock().expect("sealed transcript");
        wanted
            .iter()
            .filter(|mid| !parts.ordinals.contains_key(mid.as_str()))
            .map(|mid| (*mid).clone())
            .collect()
    };
    let read = writer.entries_by_mid(&missing).await?;
    let read = read
        .into_iter()
        .filter(|stored| stored.ordinal < window_start && stored.state.facts.is_some())
        .collect();
    keep(writer, &kept, read).await?;
    let from = {
        let parts = kept.0.lock().expect("sealed transcript");
        if let Some(mid) = cuts.iter().find(|mid| {
            !in_window.contains(mid.as_str())
                && !parts.ordinals.contains_key(*mid)
                && !is_border(mid)
        }) {
            return Err(LoopError::Parts(format!(
                "a compaction view cuts through {mid}, which the session doesn't hold"
            )));
        }
        views
            .iter()
            .filter_map(|view| match views::cut_through(view) {
                None => Some(conversation.first_ordinal()),
                Some(through) if is_border(through) => Some(conversation.first_ordinal()),
                Some(through) => parts.ordinals.get(through).map(|ordinal| ordinal + 1),
            })
            .min()
            .filter(|from| *from < window_start)
    };
    if let Some(from) = from {
        read_stretch(writer, &kept, from, window_start - 1).await?;
    }
    let mut parts = kept.0.lock().expect("sealed transcript");
    // Only what the current views need is kept: a message an earlier view needed and these don't
    // would otherwise stay held for as long as the session is open.
    let named_now: BTreeSet<u64> = wanted
        .iter()
        .filter_map(|mid| parts.ordinals.get(mid.as_str()).copied())
        .collect();
    let needed =
        |ordinal: u64| named_now.contains(&ordinal) || from.is_some_and(|from| ordinal >= from);
    parts.by_ordinal.retain(|ordinal, _| needed(*ordinal));
    parts.ordinals.retain(|_, ordinal| needed(*ordinal));
    if from.is_none() {
        parts.rules.clear();
        parts.counters = None;
    }
    let read = parts.by_ordinal.values().cloned();
    Ok(Front {
        messages: border
            .map(|border| Arc::new(SealedEntry::stand_in(border)))
            .into_iter()
            .chain(read)
            .collect(),
        from,
    })
}

/// Reads the sealed messages from `from` to `through` that aren't kept yet, a batch at a time.
async fn read_stretch<W: Writer>(
    writer: &W,
    kept: &SealedTranscript,
    from: u64,
    through: u64,
) -> Result<(), LoopError> {
    let mut next = from;
    while next <= through {
        // The next messages that aren't kept: from the first missing one up to a kept one.
        let (first, last) = {
            let parts = kept.0.lock().expect("sealed transcript");
            let mut held = parts.by_ordinal.range(next..=through).map(|(at, _)| *at);
            let mut first = next;
            let next_held = loop {
                match held.next() {
                    Some(ordinal) if ordinal == first => first += 1,
                    other => break other,
                }
            };
            if first > through {
                return Ok(());
            }
            let last = next_held.map_or(through, |ordinal| ordinal - 1);
            (first, last.min(first + SEALED_BATCH - 1))
        };
        keep(writer, kept, every_entry(writer, first, last).await?).await?;
        next = last + 1;
    }
    Ok(())
}

/// The sealed messages from `first` to `last`. A read that lacks one of them is an error, so no
/// request is ever made without it.
async fn every_entry<W: Writer>(
    writer: &W,
    first: u64,
    last: u64,
) -> Result<Vec<StoredEntry>, LoopError> {
    let read = writer.entries_between(first, last).await?;
    if !read.iter().map(|stored| stored.ordinal).eq(first..=last) {
        return Err(LoopError::Parts(format!(
            "sealed history no longer holds messages {first} to {last}, which a compaction view \
             brings back"
        )));
    }
    Ok(read)
}

/// Projects `read` and keeps it. An imported tool turn's results can span several rows; the
/// projection reads all of them.
async fn keep<W: Writer>(
    writer: &W,
    kept: &SealedTranscript,
    read: Vec<StoredEntry>,
) -> Result<(), LoopError> {
    if read.is_empty() {
        return Ok(());
    }
    let joined = crate::entries::join_read_turns(
        writer.conversation().placed,
        read,
        move |ordinal| async move {
            Ok(writer.entry_at(ordinal).await?.map(|entry| entry.message))
        },
    )
    .await?;
    let sealed = joined
        .into_iter()
        .map(SealedEntry::of)
        .collect::<Result<Vec<_>, _>>()?;
    let mut parts = kept.0.lock().expect("sealed transcript");
    for sealed in sealed {
        parts.insert(sealed);
    }
    Ok(())
}

/// The ordinal of the last message `view` leaves out of the request with its cut, 0 for a view
/// with no cut. `entries` hold the message it cuts through, as every transcript does.
fn cut_ordinal(view: &View, entries: &[Entry]) -> u64 {
    views::cut_through(view)
        .and_then(|through| entries.iter().find(|entry| entry.mid == through))
        .map_or(0, |entry| entry.ordinal)
}

/// How many messages `applied` brings back that `previous`, the view applied before it, cut.
pub(super) fn brought_back(
    previous: Option<&View>,
    applied: &View,
    entries: &[Entry],
    first_ordinal: u64,
) -> u64 {
    let before = previous.map_or(0, |view| cut_ordinal(view, entries));
    let after = cut_ordinal(applied, entries).max(first_ordinal - 1);
    before.saturating_sub(after)
}

/// Where a request that renders `view` stops sending signed reasoning, when the messages it
/// brings back lost some of theirs in a seal. The model signed each later reply over a history
/// that still held it, so none of the replies written so far can be sent with their signatures:
/// the cutoff goes through the newest of them. Replies written from now on are signed over the
/// history as it is sent, so the cutoff moves once: it isn't due when `floor`, the cutoff in
/// force, already covers every message that lost something. A view that cuts away a message asks
/// for nothing on its account.
pub(super) fn cutoff(
    front: &Front,
    conversation: &Conversation,
    entries: &[Entry],
    view: &View,
    floor: Option<u64>,
) -> Option<StepBoundary> {
    let after = cut_ordinal(view, entries).max(floor.unwrap_or(0));
    let sent = front.sendable();
    if !sent
        .iter()
        .any(|sealed| sealed.pruned && sealed.ordinal > after)
    {
        return None;
    }
    let boundary = |ordinal: u64, state: &EntryState| {
        Some(StepBoundary {
            ordinal,
            mid: state.facts.as_ref()?.mid.clone(),
        })
    };
    // The input after the newest reply holds no reasoning. Naming the reply itself gives the
    // same cutoff whether or not a restart placed another message before the step was sent.
    (conversation.window_start()..=conversation.placed)
        .rev()
        .filter_map(|ordinal| Some((ordinal, conversation.window_entry(ordinal)?)))
        .find(|(_, (message, _))| message.role() == Role::Assistant)
        .and_then(|(ordinal, (_, state))| boundary(ordinal, state))
        .or_else(|| {
            sent.iter()
                .rev()
                .find(|sealed| sealed.message.role == Role::Assistant)
                .and_then(|sealed| boundary(sealed.ordinal, &sealed.state))
        })
}

/// Leaves out of `prompt` what a seal emptied in the messages of `front`, so each is sent as a
/// message that never had it. A seal keeps every block in its place, because part ids are block
/// positions: this runs after the view is rendered, when they no longer count. A signature or a
/// thought signature a seal removed is simply absent already, and only a request to Bedrock
/// Converse, under the frozen render config `config`, still has to leave its thinking out: that
/// API's renderer sends unsigned thinking, which some of its models write, and a model that signs
/// its thinking refuses it unsigned.
pub(super) fn without_pruned(prompt: &mut [Message], front: &Front, config: &serde_json::Value) {
    let unsigned_goes = config["family_id"].as_str() == Some("bedrock_converse");
    let goes = |block: &ContentBlock| match block {
        ContentBlock::RedactedReasoning { data, .. } => data.is_empty(),
        ContentBlock::Reasoning { signature, .. } => unsigned_goes && signature.is_none(),
        ContentBlock::TextWithState { provider_state, .. } => provider_state.data.is_empty(),
        _ => false,
    };
    for message in prompt {
        let pruned = message.ordinal.is_some_and(|position| {
            let messages = &front.messages;
            messages
                .binary_search_by_key(&(position + 1), |sealed| sealed.ordinal)
                .is_ok_and(|at| messages[at].pruned)
        });
        if !pruned || !message.content.iter().any(goes) {
            continue;
        }
        let marked = message.cache_prefix_blocks;
        let mut content = Vec::with_capacity(message.content.len());
        for (at, block) in std::mem::take(&mut message.content).into_iter().enumerate() {
            let kept = match block {
                // A text block can be there only to carry its state.
                ContentBlock::TextWithState { text, .. } if goes(&block) => {
                    (!text.is_empty()).then_some(ContentBlock::Text { text })
                }
                block => (!goes(&block)).then_some(block),
            };
            if kept.is_none() && marked.is_some_and(|marked| at < marked as usize) {
                message.cache_prefix_blocks = message
                    .cache_prefix_blocks
                    .map(|count| count.saturating_sub(1));
            }
            content.extend(kept);
        }
        message.content = content;
    }
}

/// The messages of `front` as a request's stored prompt holds them: each stamped with its own
/// position, and those that can be sent again with the repetition warnings their runs' steps
/// earned, as `prompt::contract_prompt` gives them to the window's. A run's counters start at its
/// first step, which can lie before the first message that came back. `after_input` says whether a
/// run's own input is left uncounted (`crate::repetition::after_input`).
pub(super) async fn stored_messages<W: Writer>(
    writer: &W,
    parts: &dyn Parts,
    front: &Front,
    after_input: bool,
) -> Result<Vec<Message>, LoopError> {
    let mut out: Vec<Message> = front
        .messages
        .iter()
        .map(|sealed| {
            let mut message = Message::clone(&sealed.message);
            message.ordinal = Some(sealed.ordinal - 1);
            crate::entries::project_answer_check(
                &mut message,
                sealed.ordinal,
                sealed.state.facts.as_deref(),
            );
            message
        })
        .collect();
    let sent = front.sendable();
    if !sent.iter().any(|sealed| sealed.message.role == Role::Tool) {
        return Ok(out);
    }
    let kept = sealed_transcript(writer).await?;
    learn_rules(writer, parts, &kept, sent).await?;
    let mut counting = counters_before(writer, &kept, &sent[0], after_input).await?;
    let mut run = sent[0].run();
    let skipped = out.len() - sent.len();
    for (sealed, message) in sent.iter().zip(&mut out[skipped..]) {
        if sealed.run() != run {
            run = sealed.run();
            counting = None;
        }
        let Some(run) = run else {
            continue;
        };
        if counting.is_none() && starts_counting(&sealed.message, &sealed.state, after_input) {
            counting = Some(RepetitionGuidance::new(rules_of(&kept, run)));
        }
        if let Some(counting) = &mut counting {
            counting.guide(message);
        }
    }
    Ok(out)
}

/// Whether `message` is one a run's repetition counting can start at: an assistant message, and
/// with `after_input` one the model wrote rather than the run's caller.
fn starts_counting(message: &Message, state: &EntryState, after_input: bool) -> bool {
    message.role == Role::Assistant
        && (!after_input || state.facts.as_ref().is_some_and(|facts| facts.native))
}

fn rules_of(kept: &SealedTranscript, run: &str) -> WarningRules {
    let parts = kept.0.lock().expect("sealed transcript");
    parts
        .rules
        .get(run)
        .copied()
        .unwrap_or(WarningRules::Legacy)
}

/// Reads the warning rules each run of `sent` froze, once per run while its messages are kept.
async fn learn_rules<W: Writer>(
    writer: &W,
    parts: &dyn Parts,
    kept: &SealedTranscript,
    sent: &[Arc<SealedEntry>],
) -> Result<(), LoopError> {
    let runs: Vec<String> = {
        let known = kept.0.lock().expect("sealed transcript");
        let mut seen = HashSet::new();
        sent.iter()
            .filter_map(|sealed| sealed.run())
            .filter(|run| !known.rules.contains_key(*run) && seen.insert(*run))
            .map(str::to_owned)
            .collect()
    };
    if runs.is_empty() {
        return Ok(());
    }
    let starts = writer.run_starts(&runs).await?;
    for (run, start) in runs.into_iter().zip(starts) {
        // An import's own rows name a run the session has no start for; it froze no rules.
        let rules = match start.as_ref().and_then(|start| {
            start
                .setup
                .iter()
                .find(|part| part.kind == broca_session_store::record::PartKind::RenderConfig)
        }) {
            Some(part) => crate::repetition::warning_rules_of(
                &crate::parts::value(parts, part).map_err(LoopError::Parts)?,
            ),
            None => WarningRules::Legacy,
        };
        let mut known = kept.0.lock().expect("sealed transcript");
        known.rules.insert(run, rules);
    }
    Ok(())
}

/// The repetition counters of `first`'s run just before `first`, when the run started before it;
/// `None` when it took no step there. The run's earlier messages are read a batch at a time and
/// not kept, since the views leave them out.
async fn counters_before<W: Writer>(
    writer: &W,
    kept: &SealedTranscript,
    first: &SealedEntry,
    after_input: bool,
) -> Result<Option<RepetitionGuidance>, LoopError> {
    let at = (first.ordinal, after_input);
    if let Some((_, counters)) = kept
        .0
        .lock()
        .expect("sealed transcript")
        .counters
        .as_ref()
        .filter(|(taken, _)| *taken == at)
    {
        return Ok(counters.clone());
    }
    let mut counting = None;
    if let Some(run) = first.run() {
        let session_first = writer.conversation().first_ordinal();
        // Back to the run's first message, then forward through its steps.
        let mut start = first.ordinal;
        while start > session_first {
            let from = start.saturating_sub(SEALED_BATCH).max(session_first);
            let read = every_entry(writer, from, start - 1).await?;
            let own = read
                .iter()
                .rev()
                .take_while(|stored| run_of(&stored.state) == Some(run))
                .count() as u64;
            start -= own;
            if own < read.len() as u64 {
                break;
            }
        }
        let rules = rules_of(kept, run);
        while start < first.ordinal {
            let through = (start + SEALED_BATCH).min(first.ordinal) - 1;
            for stored in every_entry(writer, start, through).await? {
                if counting.is_none()
                    && starts_counting(&stored.message, &stored.state, after_input)
                {
                    counting = Some(RepetitionGuidance::new(rules));
                }
                if let Some(counting) = &mut counting {
                    counting.guide(&mut Message::clone(&stored.message));
                }
            }
            start = through + 1;
        }
    }
    kept.0.lock().expect("sealed transcript").counters = Some((at, counting.clone()));
    Ok(counting)
}

/// The sealed messages that `prompt` sends with reasoning in them, as stored, for a reader that
/// compares the two; empty when `prompt` reaches back to none.
pub(crate) async fn answers_sent<W: Writer>(
    writer: &W,
    prompt: &[Message],
) -> Result<Vec<Arc<SealedEntry>>, LoopError> {
    let window_start = writer.conversation().window_start();
    let mut out = Vec::new();
    for message in prompt {
        let Some(ordinal) = message
            .ordinal
            .map(|position| position + 1)
            .filter(|ordinal| *ordinal < window_start)
        else {
            continue;
        };
        if message.content.iter().any(crate::refusal::is_reasoning) {
            if let Some(stored) = writer.entry_at(ordinal).await? {
                out.push(Arc::new(SealedEntry::of(stored)?));
            }
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests;

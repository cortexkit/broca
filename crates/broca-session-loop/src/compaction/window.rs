//! The run's projection of the transcript a step's compaction calls read (see
//! [`super::transcript`]), kept between those calls.
//!
//! A step reads the transcript four times: at its boundary, to prepare its request, in the
//! notice after its answer, and in the notice after its tool results. Projecting an entry
//! computes SHA-256 digests of its canonical JSON (JCS) content, so projecting the whole window
//! each time costs time in proportion to the window. The run keeps each window message's projected entry instead and, at
//! each read, projects only the messages placed since the last one.
//!
//! A placed message's entry still changes in a few ways, which the conversation fold records as
//! they happen (`Conversation::changes`), so each read asks it what changed since the last one
//! rather than comparing every kept entry:
//! - a later record restates a placed message's facts or turn facts, or delivers text with one of
//!   its calls: the message is projected again with everything after it;
//! - text delivered without an envelope on a session that joins it into results changes the
//!   newest tool message itself, and the entry of the assistant message whose calls it answers:
//!   both are projected again, with everything after them;
//! - the assistant message whose calls are still running is projected again at every read.
//!
//! A run leaves what it kept to the session's next run (`compaction_v2::between_runs`), which
//! reads another copy of the conversation, and a seal rebuilds the window's messages. Either way
//! the conversation can't say what changed, so each kept message is compared with the window's:
//! the records its content came from, which never change, and its entry state. A seal moves the
//! window's start forward, and the entries of the messages it moved out go. An enrollment changes
//! how messages placed before it are served, so it replaces everything kept, as does a window
//! that starts earlier or a transcript read through another session. The sealed entries the
//! views name come in front of the window's, rebuilt when the views or the window's start change.

use std::collections::HashSet;
use std::sync::{Arc, Mutex};

use broca_core::compaction_v2::entries::RideEnvelopes;
use broca_protocol::content::{ContentBlock, Message, Role, ToolOutput};
use broca_protocol::text::Text;
use broca_session_store::fold::conversation::{
    BlockRef, ChangeMark, Conversation, Delivered, EntryState, WindowMessage,
};
use broca_session_store::held::{serde_heap_bytes, HeldBytes};
use broca_session_store::session::{EnrollmentOverlay, StoredEntry};
use cortexkit_role_compaction::part::{Part, PartBody};
use cortexkit_role_compaction::read::Entry;

use super::prompt::KeptPrompt;
use super::{BuiltFor, Transcript};

/// What a run keeps of the transcript between its steps' reads. Every read the run makes shares
/// one: cloning it shares the kept projection. A new one keeps nothing, and the first read
/// projects the whole window.
#[derive(Clone, Default)]
pub struct WindowTranscript(Arc<Mutex<Kept>>);

/// What the window's entries were served under.
#[derive(Clone)]
struct WindowKey {
    session: String,
    window_start: u64,
    /// How the messages placed before the session enrolled are served, for a session that
    /// enrolled.
    enrollment: Option<EnrollmentOverlay>,
}

impl WindowKey {
    /// Whether an entry served under this key is served the same under `other`, wherever the two
    /// windows start.
    fn serves_as(&self, other: &Self) -> bool {
        self.session == other.session
            && match (&self.enrollment, &other.enrollment) {
                (Some(ours), Some(theirs)) => ours.same_as(theirs),
                (None, None) => true,
                _ => false,
            }
    }
}

/// What of the kept window still stands for a conversation.
struct Standing {
    /// How many of the first kept messages left the window.
    gone: usize,
    /// How many of the kept messages after those stand.
    stand: usize,
    /// Whether the window may hold them as other copies than the kept entries share text with.
    copied: bool,
}

#[derive(Default)]
struct Kept {
    key: Option<WindowKey>,
    /// Where the conversation's record of changes stood at the last read.
    seen: ChangeMark,
    /// Each window message projected so far, in window order.
    states: Vec<KeptMessage>,
    /// The transcript: `sealed` sealed entries in front, then one entry per window message, then
    /// the held assistant message's entry when `open` is set.
    entries: Arc<Vec<Entry>>,
    sealed: usize,
    open: Option<OpenRides>,
    /// What decided which sealed entries are in front; `None` when there are none.
    sealed_for: Option<BuiltFor>,
    sealed_messages: crate::compaction::SealedMessages,
    sealed_delivered: Arc<Vec<(String, Vec<Delivered>)>>,
    /// The ride envelopes of the sealed entries and the served window entries, rebuilt from them
    /// when `rides_stale` is set.
    rides: Arc<RideEnvelopes>,
    rides_stale: bool,
    /// The run's stored prompt, while no run uses it.
    prompt: Option<KeptPrompt>,
}

/// One projected window message: its entry state as it was when projected, and whether it is a
/// global system message the session's enrollment suppressed, whose entry has no parts and
/// carries no rides.
struct KeptMessage {
    state: EntryState,
    suppressed: bool,
    content: Content,
}

/// What tells the content of one window message, for a reader that keeps what it derived from it.
pub(super) struct Content {
    /// The records the content came from. A record never changes, so a message from the same ones
    /// has the same content.
    sources: Arc<[u64]>,
    /// The message itself, when its records aren't known.
    message: Option<Arc<Message>>,
}

impl Content {
    pub(super) fn of(message: &WindowMessage) -> Self {
        let sources = message.shared_sources();
        let message = message.held().filter(|_| sources.is_empty()).cloned();
        Self { sources, message }
    }

    /// Whether `message` has this content.
    pub(super) fn is(&self, message: &WindowMessage) -> bool {
        match &self.message {
            Some(kept) => message.held().is_some_and(|held| Arc::ptr_eq(kept, held)),
            None => !self.sources.is_empty() && *self.sources == *message.sources(),
        }
    }
}

/// The held assistant message's id and delivered texts, whose rides a transcript adds.
struct OpenRides {
    mid: String,
    delivered: Vec<Delivered>,
}

impl Kept {
    /// Forgets the window's entries, keeping the sealed ones in front.
    fn reset_window(&mut self, key: WindowKey) {
        self.key = Some(key);
        self.states.clear();
        let sealed = self.sealed;
        Arc::make_mut(&mut self.entries).truncate(sealed);
        self.open = None;
        self.sealed_for = None;
        self.rides_stale = true;
    }

    /// Forgets the entries of the window messages from position `from` on, and their rides.
    fn truncate_window(&mut self, from: usize) {
        #[cfg(test)]
        CHECKED.with(|count| count.set(count.get() + self.states.len().saturating_sub(from)));
        if from >= self.states.len() {
            return;
        }
        // Every window message has an entry, so the window's entries before `from` are `from`.
        let keep = self.sealed + from;
        if !self.rides_stale {
            let rides = Arc::make_mut(&mut self.rides);
            for kept in &self.states[from..] {
                if let (false, Some(facts)) = (kept.suppressed, &kept.state.facts) {
                    crate::entries::forget_rides(rides, &facts.mid, &kept.state.delivered);
                }
            }
        }
        self.states.truncate(from);
        Arc::make_mut(&mut self.entries).truncate(keep);
    }

    /// What of the kept window stands for `conversation`, served under `key`; `None` when nothing
    /// does.
    fn standing(&self, key: &WindowKey, conversation: &Conversation) -> Option<Standing> {
        let kept = self.key.as_ref().filter(|kept| kept.serves_as(key))?;
        let gone = key.window_start.checked_sub(kept.window_start)? as usize;
        let left = self.states.len().checked_sub(gone)?;
        let changed = self.first_changed(conversation);
        let copied = changed == Some(0);
        let changed = match changed {
            // Everything: a seal replaced the window, or this is another copy of it.
            Some(0) => self.first_differing(gone, conversation),
            changed => {
                changed.map(|ordinal| ordinal.saturating_sub(conversation.window_start()) as usize)
            }
        };
        Some(Standing {
            gone,
            stand: changed.unwrap_or(left).min(left),
            copied,
        })
    }

    /// The lowest ordinal whose entry changed since the last read, by the conversation's own
    /// record of changes: its entry state was restated, or the message after it changed (text
    /// joined into a tool message changes the entry of the assistant message whose calls it
    /// answers, too). 0 when that record can't tell.
    fn first_changed(&self, conversation: &Conversation) -> Option<u64> {
        let changes = &conversation.changes;
        let restated = changes.states_since(self.seen);
        let rewritten = changes
            .messages_since(self.seen)
            .map(|ordinal| ordinal.saturating_sub(1));
        match (restated, rewritten) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        }
    }

    /// The window position of the first kept message, after the `gone` that left the window,
    /// whose entry may differ from the one `conversation`'s message has now: its entry state
    /// differs, or the content of the message after it does. The newest kept message is always
    /// one, since what was placed after it may belong to its entry.
    fn first_differing(&self, gone: usize, conversation: &Conversation) -> Option<usize> {
        let kept = &self.states[gone..];
        let start = conversation.window_start();
        for (at, kept) in kept.iter().enumerate() {
            match conversation.window_entry(start + at as u64) {
                Some((message, _)) if !kept.content.is(message) => {
                    return Some(at.saturating_sub(1))
                }
                Some((_, state)) if kept.state != *state => return Some(at),
                Some(_) => {}
                None => return Some(at.saturating_sub(1)),
            }
        }
        kept.len().checked_sub(1)
    }

    /// Forgets the entries of the first `gone` kept messages, which left the window, and their
    /// rides. The sealed entries in front were for the window as it started before.
    fn drop_front(&mut self, gone: usize) {
        if gone == 0 {
            return;
        }
        if !self.rides_stale {
            let rides = Arc::make_mut(&mut self.rides);
            for kept in &self.states[..gone] {
                if let (false, Some(facts)) = (kept.suppressed, &kept.state.facts) {
                    crate::entries::forget_rides(rides, &facts.mid, &kept.state.delivered);
                }
            }
        }
        self.states.drain(..gone);
        let sealed = self.sealed;
        Arc::make_mut(&mut self.entries).drain(sealed..sealed + gone);
        self.sealed_for = None;
    }

    /// Shares the kept window entries' tool outputs and facts with `conversation`'s messages
    /// again, where equal: a seal reads the window's messages anew, and the entries would
    /// otherwise hold a second copy of every output.
    fn share_with(&mut self, conversation: &Conversation) {
        let (sealed, start) = (self.sealed, conversation.window_start());
        for (at, kept) in self.states.iter_mut().enumerate() {
            let ordinal = start + at as u64;
            if let Some((_, state)) = conversation.window_entry(ordinal) {
                kept.state = state.clone();
            }
            let Some(results) = conversation
                .window_message(ordinal + 1)
                .filter(|next| next.role() == Role::Tool)
            else {
                continue;
            };
            let unshared = |part: &Part, text: &Text| match &part.body {
                PartBody::Tool(tool) => tool
                    .output
                    .as_deref()
                    .is_some_and(|output| output.as_ptr() != text.as_ptr() && *output == **text),
                _ => false,
            };
            for block in results.blocks() {
                let BlockRef::Held(ContentBlock::ToolResult(result)) = block else {
                    continue;
                };
                let ToolOutput::Text { text } = &result.output else {
                    continue;
                };
                let entry = sealed + at;
                let Some(part) = self.entries[entry]
                    .parts
                    .iter()
                    .position(|part| unshared(part, text))
                else {
                    continue;
                };
                if let PartBody::Tool(tool) =
                    &mut Arc::make_mut(&mut self.entries)[entry].parts[part].body
                {
                    tool.output = Some(text.shared().into());
                }
            }
        }
    }

    fn rebuild_rides(&mut self) {
        let mut rides = RideEnvelopes::default();
        for (mid, delivered) in self.sealed_delivered.iter() {
            crate::entries::push_rides(&mut rides, mid, delivered);
        }
        for kept in &self.states {
            if let (false, Some(facts)) = (kept.suppressed, &kept.state.facts) {
                crate::entries::push_rides(&mut rides, &facts.mid, &kept.state.delivered);
            }
        }
        self.rides = Arc::new(rides);
        self.rides_stale = false;
    }
}

/// `stored` as the transcript serves it: as the session's enrollment decided for a message placed
/// before it, with no content for one it suppressed.
fn served(enrollment: Option<&EnrollmentOverlay>, stored: StoredEntry) -> StoredEntry {
    match enrollment {
        Some(overlay) => overlay.apply(stored),
        None => stored,
    }
}

/// One window entry's projection, counted for the tests that check how many a step makes.
fn project(stored: &StoredEntry) -> Result<Entry, String> {
    #[cfg(test)]
    PROJECTED.with(|count| count.set(count.get() + 1));
    crate::entries::project(stored)
}

#[cfg(test)]
thread_local! {
    /// How many window entries this thread projected through the kept transcript.
    pub(super) static PROJECTED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// How many kept window entries this thread's reads went back over because they changed.
    pub(super) static CHECKED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// A handle on a run's kept transcript that doesn't keep it: the session's owner sizes it for a
/// memory report while the run holds it, and finds nothing once the run has dropped it.
#[derive(Clone, Default)]
pub struct WeakWindow(std::sync::Weak<Mutex<Kept>>);

impl WeakWindow {
    /// What the run's kept transcript holds (see `broca_session_store::held`), or `None` once
    /// the run has dropped it. Holds it, and the lock each of the run's reads takes, only for
    /// the length of the walk. `conversation` is the actor's window, already counted separately.
    pub fn held_bytes(&self, conversation: &Conversation) -> Option<usize> {
        let kept = self.0.upgrade()?;
        let held = kept.lock().ok().map(|kept| kept.held_bytes(conversation));
        held
    }
}

impl Kept {
    /// The projected entries, retained sealed messages, and metadata for replaying delivered text.
    fn held_bytes(&self, conversation: &Conversation) -> usize {
        // Only subtract output bytes the native messages still hold. A released or rewritten
        // result can leave the projected entry as the only holder of the old text.
        let native_outputs: HashSet<_> = conversation
            .messages
            .iter()
            .flat_map(|message| message.blocks())
            .filter_map(|block| match block {
                BlockRef::Held(block) => Some(block),
                BlockRef::Released(_) => None,
            })
            .chain(
                self.sealed_messages
                    .iter()
                    .flat_map(|(_, message)| &message.content),
            )
            .filter_map(|block| match block {
                ContentBlock::ToolResult(result) => match &result.output {
                    ToolOutput::Text { text } => Some(text.as_ptr()),
                    _ => None,
                },
                _ => None,
            })
            .collect();
        let entries = 2 * std::mem::size_of::<usize>()
            + std::mem::size_of::<Vec<Entry>>()
            + self.entries.capacity() * std::mem::size_of::<Entry>()
            + self
                .entries
                .iter()
                .map(|entry| entry_projection_heap(entry, &native_outputs))
                .sum::<usize>();
        let states = self.states.capacity() * std::mem::size_of::<KeptMessage>()
            + self
                .states
                .iter()
                .enumerate()
                .map(|(index, kept)| {
                    let native = self.key.as_ref().and_then(|key| {
                        conversation
                            .window_entry(key.window_start + index as u64)
                            .map(|(_, state)| state)
                    });
                    entry_state_heap(&kept.state, native)
                })
                .sum::<usize>();
        let key = self.key.as_ref().map_or(0, |key| key.session.heap_bytes());
        let open = self.open.as_ref().map_or(0, |open| {
            std::mem::size_of::<OpenRides>() + open.mid.heap_bytes() + open.delivered.heap_bytes()
        });
        std::mem::size_of::<Self>()
            + entries
            + states
            + key
            + open
            + self.sealed_messages.heap_bytes()
            + self.sealed_delivered.heap_bytes()
            + self.prompt.as_ref().map_or(0, KeptPrompt::held_bytes)
            + 2 * std::mem::size_of::<usize>()
            + std::mem::size_of::<RideEnvelopes>()
    }
}

/// Cloning the entry state copies deliveries but shares fact records unless the actor's
/// window has since restated or dropped them.
fn entry_state_heap(state: &EntryState, native: Option<&EntryState>) -> usize {
    fn unique<T: HeldBytes>(kept: &Option<Arc<T>>, native: Option<&Arc<T>>) -> usize {
        kept.as_ref()
            .filter(|kept| !native.is_some_and(|native| Arc::ptr_eq(kept, native)))
            .map_or(0, HeldBytes::heap_bytes)
    }

    state.delivered.heap_bytes()
        + unique(&state.facts, native.and_then(|state| state.facts.as_ref()))
        + unique(&state.turn, native.and_then(|state| state.turn.as_ref()))
}

/// A part serializes as a flattened map, but owns no JSON object for that map. Count its vector's
/// actual slots, strings and leaves rather than charging a JSON tree and serialized checksums.
fn entry_projection_heap(entry: &Entry, native_outputs: &HashSet<*const u8>) -> usize {
    entry.mid.capacity()
        + serde_heap_bytes(&entry.notice)
        + serde_heap_bytes(&entry.speaks_for)
        + serde_heap_bytes(&entry.host_parts)
        + serde_heap_bytes(&entry.host_frame)
        + serde_heap_bytes(&entry.host_frames)
        + serde_heap_bytes(&entry.reasoning_tokens)
        + entry.parts.capacity() * std::mem::size_of::<Part>()
        + entry
            .parts
            .iter()
            .map(|part| part_projection_heap(part, native_outputs))
            .sum::<usize>()
}

fn part_projection_heap(part: &Part, native_outputs: &HashSet<*const u8>) -> usize {
    let text_heap = |text: &str| 2 * std::mem::size_of::<usize>() + text.len();
    let body = match &part.body {
        PartBody::Text { text, .. } => text_heap(text),
        PartBody::Reasoning { text, .. } => text.as_deref().map_or(0, text_heap),
        PartBody::Tool(tool) => {
            // The tool input is the call's canonical text, already counted with the native
            // message. Plain outputs count here only if they aren't counted with one too.
            let output = tool
                .output
                .as_deref()
                .filter(|text| !native_outputs.contains(&text.as_ptr()))
                .map_or(0, text_heap);
            tool.call_id.capacity()
                + tool.name.capacity()
                + output
                + serde_heap_bytes(tool.attachments())
                + serde_heap_bytes(&tool.approval())
                + serde_heap_bytes(&tool.delivered())
        }
        PartBody::File(file) => serde_heap_bytes(file),
        PartBody::Opaque(opaque) => serde_heap_bytes(opaque),
        other => serde_heap_bytes(other),
    };
    part.id.capacity() + serde_heap_bytes(&part.tokens) + body
}

impl WindowTranscript {
    /// A handle on what this transcript keeps that doesn't keep it (see [`WeakWindow`]).
    pub fn downgrade(&self) -> WeakWindow {
        WeakWindow(Arc::downgrade(&self.0))
    }

    /// The first window ordinal [`WindowTranscript::update`] would project, when brought up to
    /// `conversation` read through session `session` under `enrollment`: a caller reads back the
    /// released messages from there on first.
    pub(super) fn projects_from(
        &self,
        session: String,
        conversation: &Conversation,
        enrollment: Option<&EnrollmentOverlay>,
    ) -> u64 {
        let kept = self.0.lock().expect("window transcript");
        let key = window_key(session, conversation, enrollment);
        let from = kept
            .standing(&key, conversation)
            .map_or(0, |standing| standing.stand);
        conversation.window_start() + from as u64
    }

    /// Brings the window's entries up to `conversation`, read through session `session` under
    /// `enrollment`: projects the messages placed since the last read, and again any whose entry
    /// changed (see the module's notes). `whole` gives a window message whose content was
    /// released, read back, for each one from [`WindowTranscript::projects_from`] on.
    pub(super) fn update(
        &self,
        session: String,
        conversation: &Conversation,
        enrollment: Option<&EnrollmentOverlay>,
        whole: impl Fn(u64) -> Option<Arc<Message>>,
    ) -> Result<(), String> {
        let mut kept = self.0.lock().expect("window transcript");
        let key = window_key(session, conversation, enrollment);
        // The held assistant message's entry, projected at the last read, goes first: it is
        // projected again below.
        if kept.open.take().is_some() {
            Arc::make_mut(&mut kept.entries).pop();
        }
        match kept.standing(&key, conversation) {
            Some(Standing {
                gone,
                stand,
                copied,
            }) => {
                kept.drop_front(gone);
                kept.truncate_window(stand);
                kept.key = Some(key);
                if copied {
                    kept.share_with(conversation);
                }
            }
            None => kept.reset_window(key),
        }
        kept.seen = conversation.changes.mark();
        let from = conversation.window_start() + kept.states.len() as u64;
        let not_held = |not: broca_session_store::fold::conversation::NotHeld| {
            format!("window message {} isn't held in memory", not.ordinal)
        };
        let mut window = broca_session_store::session::window_entries_with(
            conversation,
            from,
            usize::MAX,
            &whole,
        )
        .map_err(not_held)?;
        crate::entries::join_window_turns(conversation, &mut window, &whole).map_err(not_held)?;
        for stored in window {
            let state = stored.state.clone();
            let suppressed = enrollment.is_some_and(|overlay| overlay.suppressed(stored.ordinal));
            let placed = conversation.window_message(stored.ordinal);
            let content = Content::of(placed.ok_or("a served window message isn't in the window")?);
            let stored = served(enrollment, stored);
            let entry = project(&stored)?;
            Arc::make_mut(&mut kept.entries).push(entry);
            if let (false, false, Some(facts)) = (kept.rides_stale, suppressed, &stored.state.facts)
            {
                crate::entries::push_rides(
                    Arc::make_mut(&mut kept.rides),
                    &facts.mid,
                    &stored.state.delivered,
                );
            }
            kept.states.push(KeptMessage {
                state,
                suppressed,
                content,
            });
        }
        if let Some((ordinal, message, state)) = conversation.open_entry() {
            let stored = served(
                enrollment,
                StoredEntry {
                    ordinal,
                    message: message.clone(),
                    next: None,
                    state: state.clone(),
                    open: true,
                },
            );
            let entry = project(&stored)?;
            Arc::make_mut(&mut kept.entries).push(entry);
            kept.open = Some(OpenRides {
                mid: stored
                    .state
                    .facts
                    .as_ref()
                    .map(|facts| facts.mid.clone())
                    .unwrap_or_default(),
                delivered: stored.state.delivered,
            });
        }
        Ok(())
    }

    /// The stored prompt a run before left with this transcript, or a new one. The run gives it
    /// back with [`WindowTranscript::keep_prompt`].
    pub(crate) fn take_prompt(&self) -> KeptPrompt {
        let mut kept = self.0.lock().expect("window transcript");
        kept.prompt.take().unwrap_or_default()
    }

    pub(crate) fn keep_prompt(&self, prompt: KeptPrompt) {
        self.0.lock().expect("window transcript").prompt = Some(prompt);
    }

    /// The transcript a run left between runs (see [`WindowTranscript::leave`]).
    pub(crate) fn left(kept: Arc<dyn std::any::Any + Send + Sync>) -> Option<Self> {
        kept.downcast().ok().map(Self)
    }

    /// What this run leaves of its transcript for the session's next run, with the bytes it
    /// holds. The sealed entries in front stay only until that run's first read: a revert into
    /// sealed history between the runs could have changed them.
    pub(crate) fn leave(
        self,
        conversation: &Conversation,
    ) -> Option<(Arc<dyn std::any::Any + Send + Sync>, usize)> {
        let bytes = {
            let mut kept = self.0.lock().ok()?;
            kept.sealed_for = None;
            kept.held_bytes(conversation)
        };
        Some((self.0, bytes))
    }

    /// What decided the sealed entries in front, if any are kept.
    pub(super) fn sealed_for(&self) -> Option<BuiltFor> {
        self.0.lock().expect("window transcript").sealed_for.clone()
    }

    /// Puts `entries` in front of the window's, as the sealed entries the views under `key` name,
    /// with their messages and delivered texts. Nothing changes when the same views are kept and
    /// there are no sealed entries either way.
    pub(super) fn set_sealed(
        &self,
        key: Option<BuiltFor>,
        entries: Vec<Entry>,
        messages: Vec<(u64, Arc<Message>)>,
        delivered: Vec<(String, Vec<Delivered>)>,
    ) {
        let mut kept = self.0.lock().expect("window transcript");
        if kept.sealed == 0 && entries.is_empty() && kept.sealed_for == key {
            return;
        }
        if !kept.rides_stale {
            // The rides of the sealed entries in front change with them; the window's stay.
            let old = Arc::clone(&kept.sealed_delivered);
            let rides = Arc::make_mut(&mut kept.rides);
            for (mid, delivered) in old.iter() {
                crate::entries::forget_rides(rides, mid, delivered);
            }
            for (mid, delivered) in &delivered {
                crate::entries::push_rides(rides, mid, delivered);
            }
        }
        let sealed = kept.sealed;
        let count = entries.len();
        Arc::make_mut(&mut kept.entries).splice(..sealed, entries);
        kept.sealed = count;
        kept.sealed_for = key;
        kept.sealed_messages = Arc::new(messages);
        kept.sealed_delivered = Arc::new(delivered);
    }

    /// The transcript as kept: shared, so dropping it drops a reference rather than the window.
    pub(super) fn transcript(&self) -> Transcript {
        let mut kept = self.0.lock().expect("window transcript");
        if kept.rides_stale {
            kept.rebuild_rides();
        }
        let rides = match &kept.open {
            Some(open) if !open.delivered.is_empty() && !open.mid.is_empty() => {
                let mut rides = (*kept.rides).clone();
                crate::entries::push_rides(&mut rides, &open.mid, &open.delivered);
                Arc::new(rides)
            }
            _ => Arc::clone(&kept.rides),
        };
        Transcript {
            entries: Arc::clone(&kept.entries),
            sealed: Arc::clone(&kept.sealed_messages),
            rides,
        }
    }

    /// How many sealed entries the kept transcript puts in front of the window's.
    #[cfg(debug_assertions)]
    pub(super) fn sealed_count(&self) -> usize {
        self.0.lock().expect("window transcript").sealed
    }
}

#[cfg(test)]
mod tests;

/// What the window's kept entries were projected under (see [`WindowTranscript::update`]).
fn window_key(
    session: String,
    conversation: &Conversation,
    enrollment: Option<&EnrollmentOverlay>,
) -> WindowKey {
    WindowKey {
        session,
        window_start: conversation.window_start(),
        enrollment: enrollment.cloned(),
    }
}

//! Bounded, advisory current-step replay. Nothing here is a durable transcript source.
//!
//! The display has two lanes (see `broca_session_loop::run::block_order`): the plain lane, which
//! subscribers that didn't opt in to block order read, and the ordered lane, which subscribers
//! that opted in read. Each has its own ring and its own replay of the current step, so neither
//! lane's events take room in the other's.
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, Weak};

use broca_protocol::DisplayEvent;
use broca_session_store::record::Record;
use tokio::sync::broadcast;

const MAX_BYTES: usize = 1024 * 1024;
const MAX_PARTS: usize = 1024;

#[derive(Default)]
struct State {
    status_source: Option<RunStatusSource>,
    plain: LaneState,
    ordered: OrderedState,
}

/// One lane's replay of the current step's words.
#[derive(Default)]
struct LaneState {
    bytes: usize,
    parts: BTreeMap<u64, Option<DisplayEvent>>,
    gap: bool,
}

impl LaneState {
    /// Keeps `event`'s words in the replay, within the lane's caps; `reserved` bytes of the
    /// budget are taken already.
    fn keep(&mut self, event: &DisplayEvent, reserved: usize) {
        if let (Some((_, part)), Some(delta)) = (event.coordinates(), event.delta()) {
            if self.parts.len() >= MAX_PARTS && !self.parts.contains_key(&part) {
                self.gap = true;
            } else if self.parts.get(&part) != Some(&None) {
                let added = if self.parts.contains_key(&part) {
                    delta.len()
                } else {
                    event.retained_bytes()
                };
                if self.bytes.saturating_add(reserved).saturating_add(added) > MAX_BYTES {
                    if let Some(Some(previous)) = self.parts.insert(part, None) {
                        self.bytes -= previous.retained_bytes();
                    }
                } else {
                    self.bytes += added;
                    match self.parts.entry(part) {
                        std::collections::btree_map::Entry::Vacant(slot) => {
                            slot.insert(Some(event.clone()));
                        }
                        std::collections::btree_map::Entry::Occupied(mut slot) => {
                            if let Some(previous) = slot.get_mut() {
                                previous.append_delta(delta);
                            }
                        }
                    }
                }
            }
        } else if matches!(event, DisplayEvent::DisplayGap { .. }) {
            self.gap = true;
        }
    }

    /// The replay's words after its reset, run status and announcements: each part's coalesced
    /// words, then a gap marker if anything was left out.
    fn replay(&self, events: &mut Vec<DisplayEvent>) {
        for value in self.parts.values() {
            events.push(
                value
                    .clone()
                    .unwrap_or(DisplayEvent::DisplayGap { dropped: 1 }),
            );
        }
        if self.gap {
            events.push(DisplayEvent::DisplayGap { dropped: 1 });
        }
    }
}

/// What the ordered lane does with one event.
#[derive(Debug, PartialEq, Eq)]
enum OrderedSend {
    /// Publish it.
    Send,
    /// Publish a gap in its place: the replay can't hold its announcement, so its block, and
    /// every later block of the message, goes unannounced until the message is reset or stored.
    Gap,
    /// Leave it out: it belongs to a block whose announcement was left out.
    Skip,
}

/// The ordered lane's live state: for each message not finished yet, its announcements and words.
/// A message's state starts with its first event, is replaced by a reset of it, and ends when the
/// record that finishes it is published, so a replay never announces a finished message again.
#[derive(Default)]
struct OrderedState {
    messages: Vec<(Option<String>, MessageState)>,
    /// Each started step's message, by run and step, noted as the step's start is appended: the
    /// message the step's end finishes.
    steps: std::collections::HashMap<(String, u64), String>,
    /// The run each started step's message belongs to, and the seq of the step start that
    /// named it: a pause or end of a run finishes only its own messages whose start was appended
    /// before it, never a message a resumed step of the same run started after it.
    runs: std::collections::HashMap<String, (String, u64)>,
}

/// One unfinished message's announcements and words on the ordered lane.
#[derive(Default)]
struct MessageState {
    words: LaneState,
    /// The message's announcements so far, in order. A replay sends them before the words.
    blocks: Vec<DisplayEvent>,
    block_bytes: usize,
    /// The first order whose announcement the replay couldn't hold: no later announcement or
    /// word of the message is published until it is reset or finished.
    omitted_from: Option<u32>,
}

impl OrderedState {
    /// Keeps `event` in the state of its message, `mid`.
    fn keep(&mut self, event: &DisplayEvent, mid: Option<&str>) -> OrderedSend {
        if matches!(event, DisplayEvent::DisplayReset) {
            self.messages.retain(|(other, _)| other.as_deref() != mid);
            return OrderedSend::Send;
        }
        let state = match self
            .messages
            .iter()
            .position(|(other, _)| other.as_deref() == mid)
        {
            Some(index) => &mut self.messages[index].1,
            None => {
                self.messages
                    .push((mid.map(str::to_owned), MessageState::default()));
                &mut self.messages.last_mut().expect("just pushed").1
            }
        };
        state.keep(event)
    }

    /// Notes a step's start, appended at `seq`: the step's message, and its run. Returns whether
    /// the message already had live state: an earlier attempt of it (a step resumed after a
    /// pause whose end isn't published yet), which the new attempt replaces.
    fn note_step(&mut self, start: &broca_session_store::record::StepStart, seq: u64) -> bool {
        let Some(mid) = &start.mid else {
            return false;
        };
        self.steps
            .insert((start.run_id.clone(), start.step_id), mid.clone());
        self.runs.insert(mid.clone(), (start.run_id.clone(), seq));
        self.messages
            .iter()
            .any(|(other, _)| other.as_deref() == Some(mid.as_str()))
    }

    /// Notes `records`, the first appended at `first`, as published: a step's end finishes its
    /// step's message, and a pause or the end of a run finishes that run's messages whose start
    /// was appended before it, and any message no step names.
    fn published(&mut self, first: u64, records: &[Record]) {
        for (offset, record) in records.iter().enumerate() {
            let seq = first + offset as u64;
            match record {
                Record::StepEnd(end) => {
                    if let Some(finished) = self.steps.remove(&(end.run_id.clone(), end.step_id)) {
                        self.runs.remove(&finished);
                        self.messages
                            .retain(|(mid, _)| mid.as_deref() != Some(finished.as_str()));
                    }
                }
                Record::Pause(broca_session_store::record::Pause { run_id, .. })
                | Record::RunEnd(broca_session_store::record::RunEnd { run_id, .. }) => {
                    let ends = |(run, started): &(String, u64)| run == run_id && *started < seq;
                    let runs = &self.runs;
                    self.messages.retain(|(mid, _)| {
                        mid.as_ref()
                            .and_then(|mid| runs.get(mid))
                            .is_some_and(|start| !ends(start))
                    });
                    let ended: std::collections::HashSet<String> = self
                        .runs
                        .iter()
                        .filter(|(_, start)| ends(start))
                        .map(|(mid, _)| mid.clone())
                        .collect();
                    self.runs.retain(|mid, _| !ended.contains(mid));
                    self.steps
                        .retain(|(run, _), mid| run != run_id || !ended.contains(mid));
                }
                _ => {}
            }
        }
    }

    /// Every unfinished message's announcements and words, in the order the messages started.
    fn replay(&self, events: &mut Vec<DisplayEvent>) {
        for (_, state) in &self.messages {
            events.extend(state.blocks.iter().cloned());
            state.words.replay(events);
        }
    }
}

impl MessageState {
    fn keep(&mut self, event: &DisplayEvent) -> OrderedSend {
        match event {
            DisplayEvent::BlockStarted { .. } if self.omitted_from.is_some() => OrderedSend::Skip,
            DisplayEvent::BlockStarted { order, .. } => {
                let bytes = start_bytes(event);
                if self.blocks.len() >= MAX_PARTS
                    || self
                        .words
                        .bytes
                        .saturating_add(self.block_bytes)
                        .saturating_add(bytes)
                        > MAX_BYTES
                {
                    self.omitted_from = Some(*order);
                    self.words.gap = true;
                    return OrderedSend::Gap;
                }
                self.block_bytes += bytes;
                self.blocks.push(event.clone());
                OrderedSend::Send
            }
            event if event.delta().is_some() => {
                if let (Some(from), Some(part)) = (self.omitted_from, event.part()) {
                    if part >= u64::from(from) {
                        return OrderedSend::Skip;
                    }
                }
                self.words.keep(event, self.block_bytes);
                OrderedSend::Send
            }
            event => {
                self.words.keep(event, self.block_bytes);
                OrderedSend::Send
            }
        }
    }
}

/// The bytes an announcement's strings hold, charged to the replay's budget.
fn start_bytes(event: &DisplayEvent) -> usize {
    match event {
        DisplayEvent::BlockStarted {
            mid,
            kind,
            tool_call_id,
            name,
            ..
        } => {
            mid.as_ref().map_or(0, String::len)
                + kind.len()
                + tool_call_id.as_ref().map_or(0, |id| id.0.len())
                + name.as_ref().map_or(0, String::len)
        }
        _ => 0,
    }
}

struct RunStatusSource {
    run_id: broca_protocol::RunId,
    progress: Weak<Mutex<Option<broca_protocol::provider::InFlightStep>>>,
}

impl State {
    /// The run's retry wait, when the step waits to retry, as a snapshot shows it after its reset.
    fn run_status(&self) -> Option<DisplayEvent> {
        let source = self.status_source.as_ref()?;
        let progress = source.progress.upgrade()?;
        let step = progress.lock().unwrap();
        let wait = step
            .as_ref()
            .and_then(|step| step.retry_awaits.as_deref())?;
        let event = broca_protocol::provider::retry_status_display(
            source.run_id.clone(),
            Some(wait),
            crate::store_awaits::now_ms(),
        );
        matches!(
            &event,
            DisplayEvent::RunStatus {
                awaits: Some(_),
                ..
            }
        )
        .then_some(event)
    }
}

/// An ordered-lane event and the control lane's position when it was published: the number of
/// control items published before it, which a subscriber delivers before it.
pub(crate) type OrderedItem = (u64, Arc<DisplayEvent>);

#[derive(Clone)]
pub struct DisplaySender {
    ring: LazyRing<Arc<DisplayEvent>>,
    ordered: LazyRing<OrderedItem>,
    state: Arc<Mutex<State>>,
    epoch: Arc<std::sync::atomic::AtomicU64>,
}

impl DisplaySender {
    pub(crate) fn new(capacity: usize) -> Self {
        Self {
            ring: LazyRing::new(capacity),
            ordered: LazyRing::new(capacity),
            state: Arc::default(),
            epoch: Arc::default(),
        }
    }

    /// Publishes `event` on the ordered lane, after the control lane's first `position` items,
    /// unless the live state left out its block's announcement. `current` is the message the
    /// session is on, which a reset withdraws.
    pub(crate) fn send_ordered(
        &self,
        position: u64,
        event: Arc<DisplayEvent>,
        current: Option<&str>,
    ) {
        let mut state = self.state.lock().unwrap();
        let mid = event.mid().or(current);
        match state.ordered.keep(&event, mid) {
            OrderedSend::Send => {
                let _ = self.ordered.send((position, event));
            }
            OrderedSend::Gap => {
                let gap = Arc::new(DisplayEvent::DisplayGap { dropped: 1 });
                let _ = self.ordered.send((position, gap));
            }
            OrderedSend::Skip => {}
        }
    }

    /// Registers an ordered-lane receiver and returns the ordered replay: a reset, then every
    /// unfinished message's announcements and words. A retry status isn't part of block replay;
    /// `session.head` carries the current wait. Registration and replay take the same lock as
    /// publication, so the replay ends exactly where the receiver starts.
    pub(crate) fn subscribe_ordered_snapshot(
        &self,
    ) -> (broadcast::Receiver<OrderedItem>, Vec<DisplayEvent>) {
        let state = self.state.lock().unwrap();
        let rx = self.ordered.subscribe();
        let mut events = vec![DisplayEvent::DisplayReset];
        state.ordered.replay(&mut events);
        (rx, events)
    }

    /// Notes `records`, the first at seq `first`, as published on the control lane: the messages
    /// they finish leave the ordered lane's live state.
    pub(crate) fn ordered_published(&self, first: u64, records: &[Record]) {
        self.state.lock().unwrap().ordered.published(first, records);
    }

    /// Notes a step's start as it is appended at `seq` (see [`OrderedState::note_step`]).
    /// Returns whether an earlier attempt of the step's message has live state.
    pub(crate) fn note_step(
        &self,
        start: &broca_session_store::record::StepStart,
        seq: u64,
    ) -> bool {
        self.state.lock().unwrap().ordered.note_step(start, seq)
    }

    /// Empties the ordered lane's live state, whose history was replaced, and tells every ordered
    /// subscriber to recover from it (see [`DisplaySender::ordered_epoch`]).
    pub(crate) fn clear_ordered(&self) {
        let mut state = self.state.lock().unwrap();
        state.ordered = OrderedState::default();
        self.epoch
            .fetch_add(1, std::sync::atomic::Ordering::Release);
    }

    /// How many times the ordered lane's live state was emptied: an ordered subscriber that saw
    /// a lower count recovers.
    pub(crate) fn ordered_epoch(&self) -> u64 {
        self.epoch.load(std::sync::atomic::Ordering::Acquire)
    }

    /// How many unfinished messages the ordered lane's live state holds.
    #[cfg(test)]
    pub(crate) fn ordered_messages(&self) -> usize {
        self.state.lock().unwrap().ordered.messages.len()
    }

    /// Ends the plain lane's step, when the record that ends it is appended.
    pub fn finish_step(&self) {
        self.state.lock().unwrap().plain = LaneState::default();
    }

    pub(crate) fn set_run_status_source(
        &self,
        run_id: broca_protocol::RunId,
        progress: &broca_core::provider::LiveStepProgress,
    ) {
        self.state.lock().unwrap().status_source = Some(RunStatusSource {
            run_id,
            progress: Arc::downgrade(progress),
        });
    }

    /// Publishes `event` on the plain lane.
    pub fn send(
        &self,
        event: Arc<DisplayEvent>,
    ) -> Result<usize, broadcast::error::SendError<Arc<DisplayEvent>>> {
        let mut state = self.state.lock().unwrap();
        if matches!(
            *event,
            DisplayEvent::DisplayReset | DisplayEvent::RunStatus { .. }
        ) {
            state.plain = LaneState::default();
        } else {
            state.plain.keep(&event, 0);
        }
        self.ring.send(event)
    }

    /// A model choice changes the session summary without ending or restarting the live step.
    /// Keep the words a plain subscriber would replay if it attaches during that step.
    pub(crate) fn send_model_wait_hint(&self, event: Arc<DisplayEvent>) {
        debug_assert!(matches!(*event, DisplayEvent::RunStatus { .. }));
        let _ = self.ring.send(event);
    }

    /// Register under the same lock as publication: the snapshot ends exactly where this
    /// receiver starts, even when provider output arrives during a slow durable replay.
    pub(crate) fn subscribe_snapshot(
        &self,
    ) -> (broadcast::Receiver<Arc<DisplayEvent>>, Vec<DisplayEvent>) {
        let state = self.state.lock().unwrap();
        let rx = self.ring.subscribe();
        let mut events = vec![DisplayEvent::DisplayReset];
        // Captured frames are not current run state. A weak reference reads the actor's slot
        // without keeping a finished step alive; cleared waits and past next times stay absent.
        events.extend(state.run_status());
        state.plain.replay(&mut events);
        (rx, events)
    }
}

impl From<broadcast::Sender<Arc<DisplayEvent>>> for DisplaySender {
    fn from(sender: broadcast::Sender<Arc<DisplayEvent>>) -> Self {
        Self {
            ring: sender.into(),
            ordered: LazyRing::new(crate::fanout::DISPLAY_RING_CAPACITY),
            state: Arc::default(),
            epoch: Arc::default(),
        }
    }
}

/// A broadcast ring that allocates its slot buffer when the first receiver subscribes.
///
/// Tokio's `broadcast::channel` allocates all of its slots up front. Most sessions never get a
/// subscriber (a one-shot send, a background run), so creating the control and display rings at
/// actor open cost every open actor about 40 KB for nothing. Until something subscribes there is
/// no receiver, and a broadcast send with no receiver delivers nothing and retains nothing, so
/// dropping those sends here is the same behavior the eager channel had. Once created, the ring
/// lives as long as the fan-out that owns it.
pub struct LazyRing<T> {
    capacity: usize,
    sender: Arc<std::sync::OnceLock<broadcast::Sender<T>>>,
}

impl<T> Clone for LazyRing<T> {
    fn clone(&self) -> Self {
        Self {
            capacity: self.capacity,
            sender: Arc::clone(&self.sender),
        }
    }
}

impl<T: Clone> LazyRing<T> {
    fn new(capacity: usize) -> Self {
        Self {
            capacity,
            sender: Arc::new(std::sync::OnceLock::new()),
        }
    }

    /// Register a receiver, creating the ring on the first call.
    fn subscribe(&self) -> broadcast::Receiver<T> {
        self.sender
            .get_or_init(|| broadcast::channel(self.capacity).0)
            .subscribe()
    }

    /// Broadcast to the current receivers. Before the first subscribe there are none, so the
    /// value is returned as unsent, exactly as a broadcast send with no receivers reports it.
    pub fn send(&self, value: T) -> Result<usize, broadcast::error::SendError<T>> {
        match self.sender.get() {
            Some(sender) => sender.send(value),
            None => Err(broadcast::error::SendError(value)),
        }
    }
}

impl<T> From<broadcast::Sender<T>> for LazyRing<T> {
    /// Wrap a channel that already exists, for callers that build their own sender. The ring is
    /// allocated already, so the capacity used for lazy creation is never read.
    fn from(sender: broadcast::Sender<T>) -> Self {
        Self {
            capacity: 0,
            sender: Arc::new(std::sync::OnceLock::from(sender)),
        }
    }
}

#[cfg(test)]
mod tests {
    /// Publishes `event` on `display`'s ordered lane, after `position` control items, while the
    /// session is on message `m7`.
    fn send_ordered_to(display: &DisplaySender, position: u64, event: Arc<DisplayEvent>) {
        display.send_ordered(position, event, Some("m7"));
    }

    use super::*;
    use broca_core::provider::LiveStepProgress;
    use broca_protocol::provider::{AwaitParty, RunAwaits};

    fn step_progress(wait: Option<RunAwaits>) -> LiveStepProgress {
        Arc::new(Mutex::new(Some(broca_protocol::provider::InFlightStep {
            retry_awaits: wait.map(Box::new),
            report_awaits: true,
            step_id: broca_protocol::StepId(1),
            started_at_ms: 1,
            attempt: 1,
            attempt_started_at_ms: 1,
            liveness: Default::default(),
            last_content_at_ms: None,
            max_content_gap_ms: None,
            max_content_gap_ended_at_ms: None,
            request: Default::default(),
        })))
    }

    #[test]
    fn run_awaits_snapshot_reads_the_current_slot_without_retaining_a_finished_step() {
        let display = DisplaySender::new(16);
        let progress = step_progress(None);
        display.set_run_status_source(broca_protocol::RunId("r1".into()), &progress);
        let _ = display.send(Arc::new(DisplayEvent::DisplayReset));
        let now = crate::store_awaits::now_ms();
        let mut wait = RunAwaits::new(AwaitParty::Runner, now - 2000);
        wait.next_ms = Some(now - 1000);
        progress.lock().unwrap().as_mut().unwrap().retry_awaits = Some(Box::new(wait.clone()));
        let (_, events) = display.subscribe_snapshot();
        let Some(DisplayEvent::RunStatus {
            awaits: Some(actual),
            ..
        }) = events.get(1)
        else {
            panic!("the retry slot is visible after a display reset")
        };
        assert_eq!(actual.since_ms, wait.since_ms);
        assert_eq!(actual.next_ms, None);
        assert_eq!(Arc::strong_count(&progress), 1);
        progress.lock().unwrap().as_mut().unwrap().retry_awaits = None;
        display.finish_step();
        assert!(display
            .subscribe_snapshot()
            .1
            .iter()
            .all(|event| !matches!(event, DisplayEvent::RunStatus { .. })));
        drop(progress);
        assert!(display
            .subscribe_snapshot()
            .1
            .iter()
            .all(|event| !matches!(event, DisplayEvent::RunStatus { .. })));
    }

    #[test]
    fn model_wait_hint_keeps_plain_replay_words() {
        let display = DisplaySender::new(8);
        let (mut live, _) = display.subscribe_snapshot();
        let words = text(0, "first words");
        display.send(words.clone()).unwrap();
        let hint = Arc::new(DisplayEvent::RunStatus {
            run_id: broca_protocol::RunId("r1".into()),
            state: "active".into(),
            reason: None,
            deadline_ms: None,
            awaits: None,
        });
        display.send_model_wait_hint(hint.clone());
        assert_eq!(live.try_recv().unwrap(), words);
        assert_eq!(live.try_recv().unwrap(), hint);
        let (_, replay) = display.subscribe_snapshot();
        assert_eq!(replay, [DisplayEvent::DisplayReset, (*words).clone()]);
    }

    #[test]
    fn ordered_attach_during_a_retry_wait_does_not_replay_run_status() {
        let display = DisplaySender::new(8);
        let mut wait = RunAwaits::new(AwaitParty::Runner, 1);
        wait.next_ms = Some(2_001);
        let progress = step_progress(Some(wait));
        let run_id = broca_protocol::RunId("r1".into());
        display.set_run_status_source(run_id.clone(), &progress);

        // The retry slot is already visible when the receiver and its replay are taken.
        let (mut live, snapshot) = display.subscribe_ordered_snapshot();
        assert_eq!(snapshot, [DisplayEvent::DisplayReset]);

        progress.lock().unwrap().as_mut().unwrap().retry_awaits = None;
        let status = Arc::new(broca_protocol::provider::retry_status_display(
            run_id, None, 2_001,
        ));
        send_ordered_to(&display, 0, Arc::clone(&status));
        assert_eq!(live.try_recv().unwrap(), (0, status));
    }

    fn text(part: u64, delta: &str) -> Arc<DisplayEvent> {
        Arc::new(DisplayEvent::TextDelta {
            mid: Some("m7".into()),
            part: Some(part),
            message_id: broca_protocol::MessageId("provider".into()),
            tool_call_id: None,
            delta: delta.into(),
        })
    }

    #[test]
    fn attach_coalesces_parts_then_delivers_each_live_delta_once() {
        let display = DisplaySender::new(8);
        let _ = display.send(text(1, "a"));
        let _ = display.send(text(1, "b"));
        let _ = display.send(text(3, "c"));
        let (mut rx, snapshot) = display.subscribe_snapshot();
        assert_eq!(
            snapshot,
            vec![
                DisplayEvent::DisplayReset,
                (*text(1, "ab")).clone(),
                (*text(3, "c")).clone()
            ]
        );
        assert!(rx.try_recv().is_err());
        display.send(text(1, "d")).unwrap();
        assert_eq!(rx.try_recv().unwrap(), text(1, "d"));
        display.finish_step();
        assert_eq!(
            display.subscribe_snapshot().1,
            vec![DisplayEvent::DisplayReset]
        );
    }

    fn block(order: u32, kind: &str) -> Arc<DisplayEvent> {
        Arc::new(DisplayEvent::BlockStarted {
            mid: Some("m7".into()),
            order,
            kind: kind.into(),
            tool_call_id: None,
            name: None,
        })
    }

    /// An ordered attach mid-step gets the step's block announcements after the snapshot's reset
    /// and before its coalesced deltas, in the order they were announced; a reset withdraws them.
    /// The plain lane's replay holds none of them.
    #[test]
    fn attach_sends_the_step_announcements_before_its_deltas() {
        let display = DisplaySender::new(8);
        send_ordered_to(&display, 0, block(0, "other"));
        send_ordered_to(&display, 0, block(1, "text"));
        send_ordered_to(&display, 0, text(1, "a"));
        send_ordered_to(&display, 0, block(2, "reasoning"));
        send_ordered_to(&display, 0, text(1, "b"));
        assert_eq!(
            display.subscribe_ordered_snapshot().1,
            vec![
                DisplayEvent::DisplayReset,
                (*block(0, "other")).clone(),
                (*block(1, "text")).clone(),
                (*block(2, "reasoning")).clone(),
                (*text(1, "ab")).clone(),
            ]
        );
        assert_eq!(
            display.subscribe_snapshot().1,
            vec![DisplayEvent::DisplayReset]
        );
        send_ordered_to(&display, 0, Arc::new(DisplayEvent::DisplayReset));
        assert_eq!(
            display.subscribe_ordered_snapshot().1,
            vec![DisplayEvent::DisplayReset]
        );
    }

    /// The ordered replay holds as many parts as the plain one, besides its announcements.
    #[test]
    fn the_ordered_replay_holds_a_full_set_of_parts_besides_its_announcements() {
        let display = DisplaySender::new(8);
        for order in 0..MAX_PARTS as u32 {
            send_ordered_to(&display, 0, block(order, "text"));
            send_ordered_to(&display, 0, text(u64::from(order), "x"));
        }
        let snapshot = display.subscribe_ordered_snapshot().1;
        assert_eq!(
            snapshot
                .iter()
                .filter(|event| event.delta().is_some())
                .count(),
            MAX_PARTS
        );
        assert!(!snapshot.contains(&DisplayEvent::DisplayGap { dropped: 1 }));
    }

    /// When the replay can't hold an announcement, neither it nor any later block of the message
    /// goes out live or in a replay: a gap marks the loss, and no word goes out without its
    /// announcement, until the message is reset.
    #[test]
    fn a_start_the_replay_cant_hold_stops_the_message_on_the_ordered_lane() {
        let display = DisplaySender::new(4096);
        let (mut rx, _) = display.subscribe_ordered_snapshot();
        for order in 0..=MAX_PARTS as u32 {
            send_ordered_to(&display, 0, block(order, "text"));
        }
        send_ordered_to(&display, 0, text(MAX_PARTS as u64, "late"));
        send_ordered_to(&display, 0, block(MAX_PARTS as u32 + 1, "text"));
        let mut live = Vec::new();
        while let Ok((_, event)) = rx.try_recv() {
            live.push((*event).clone());
        }
        assert_eq!(live.len(), MAX_PARTS + 1);
        assert_eq!(live.last(), Some(&DisplayEvent::DisplayGap { dropped: 1 }));
        let snapshot = display.subscribe_ordered_snapshot().1;
        assert!(snapshot.iter().all(|event| event.delta().is_none()));
        send_ordered_to(&display, 0, Arc::new(DisplayEvent::DisplayReset));
        send_ordered_to(&display, 0, block(0, "text"));
        assert_eq!(
            display.subscribe_ordered_snapshot().1,
            vec![DisplayEvent::DisplayReset, (*block(0, "text")).clone()]
        );
    }

    /// An announcement's strings count against the replay's byte budget.
    #[test]
    fn announcements_count_against_the_byte_budget() {
        let display = DisplaySender::new(8);
        let named = |order: u32| {
            Arc::new(DisplayEvent::BlockStarted {
                mid: Some("m7".into()),
                order,
                kind: "tool_call".into(),
                tool_call_id: Some(broca_protocol::ToolCallId("c".repeat(MAX_BYTES / 2))),
                name: None,
            })
        };
        send_ordered_to(&display, 0, named(0));
        send_ordered_to(&display, 0, named(1));
        send_ordered_to(&display, 0, named(2));
        let snapshot = display.subscribe_ordered_snapshot().1;
        let starts = snapshot
            .iter()
            .filter(|event| matches!(event, DisplayEvent::BlockStarted { .. }))
            .count();
        assert_eq!(starts, 1, "{} starts kept", starts);
    }

    /// A run status between attempts leaves the ordered replay as it is: only a reset withdraws
    /// the announcements, on the ordered lane as in the run loop.
    #[test]
    fn a_run_status_keeps_the_ordered_replay() {
        let display = DisplaySender::new(8);
        send_ordered_to(&display, 0, block(0, "text"));
        send_ordered_to(
            &display,
            0,
            Arc::new(DisplayEvent::RunStatus {
                run_id: broca_protocol::RunId("r1".into()),
                state: "waiting".into(),
                reason: None,
                deadline_ms: None,
                awaits: None,
            }),
        );
        assert_eq!(
            display.subscribe_ordered_snapshot().1,
            vec![DisplayEvent::DisplayReset, (*block(0, "text")).clone()]
        );
    }

    /// The two lanes keep separate replays: an event on one takes no room in the other's.
    #[test]
    fn each_lane_keeps_its_own_replay() {
        let display = DisplaySender::new(8);
        let _ = display.send(text(0, "plain"));
        send_ordered_to(&display, 0, block(0, "text"));
        send_ordered_to(&display, 0, text(0, "ordered"));
        assert_eq!(
            display.subscribe_snapshot().1,
            vec![DisplayEvent::DisplayReset, (*text(0, "plain")).clone()]
        );
        assert_eq!(
            display.subscribe_ordered_snapshot().1,
            vec![
                DisplayEvent::DisplayReset,
                (*block(0, "text")).clone(),
                (*text(0, "ordered")).clone()
            ]
        );
    }

    #[test]
    fn capped_part_is_dropped_until_reset_without_losing_other_parts() {
        let display = DisplaySender::new(8);
        let _ = display.send(text(0, &"x".repeat(MAX_BYTES)));
        let _ = display.send(text(0, "overflow"));
        let _ = display.send(text(0, "must not restart the lost prefix"));
        let _ = display.send(text(1, "retained"));
        let snapshot = display.subscribe_snapshot().1;
        assert_eq!(
            snapshot,
            vec![
                DisplayEvent::DisplayReset,
                DisplayEvent::DisplayGap { dropped: 1 },
                (*text(1, "retained")).clone()
            ]
        );
        let state = display.state.lock().unwrap();
        assert_eq!(state.plain.bytes, text(1, "retained").retained_bytes());
        drop(state);
        let _ = display.send(Arc::new(DisplayEvent::DisplayReset));
        let _ = display.send(text(0, "retry"));
        assert_eq!(display.subscribe_snapshot().1[1], *text(0, "retry"));
    }
}

#[cfg(test)]
#[test]
fn oversized_provider_identity_cannot_escape_the_step_byte_cap() {
    let display = DisplaySender::new(8);
    let event = DisplayEvent::TextDelta {
        mid: Some("m1".into()),
        part: Some(0),
        message_id: broca_protocol::MessageId("p".repeat(MAX_BYTES + 1)),
        tool_call_id: None,
        delta: "x".into(),
    };
    let _ = display.send(Arc::new(event));
    assert_eq!(
        display.subscribe_snapshot().1,
        vec![
            DisplayEvent::DisplayReset,
            DisplayEvent::DisplayGap { dropped: 1 }
        ]
    );
    assert_eq!(display.state.lock().unwrap().plain.bytes, 0);
}

//! The step's events on their way to the display lane: tool-input deltas joined per call, and
//! an answer streamed again when what streamed live isn't what is stored.
//!
//! Tool-input deltas, joined per call.
//!
//! A provider streams a call's input as many small fragments, a large input as hundreds of them
//! in a burst. Each is a display event, and the display lane keeps only the newest 256 events per
//! session for its readers: a burst longer than that overruns a reader that falls behind, which
//! then gets a gap where the frames were. Joining a call's consecutive fragments into one event
//! keeps such a burst to a few events. A joined event is held at most [`HOLD`] or until it
//! reaches [`MAX_BYTES`], and goes out before any other event, so a reader still sees the input
//! grow, and in order with everything around it.
//!
//! The join also names each call's tool on one chunk only: providers put the tool's name on every
//! fragment they know it for, and the join keeps it on the first chunk of each call since the
//! last display reset, as llm-runner's `tool_input_delta.tool_name` asks.

use broca_core::output_events::{OrderedDisplaySink, OutputEvent};
use broca_protocol::content::AssistantMessage;
use broca_protocol::tags::ReplyCleaning;
use broca_protocol::{DisplayEvent, ToolCallId};
use tokio::sync::mpsc;
use tokio::time::{Duration, Instant};

use super::live_reply::{goes_out, served};

/// The longest a joined tool-input delta waits for the next fragment of its call.
const HOLD: Duration = Duration::from_millis(100);

/// The most input text one joined delta carries before it goes out.
const MAX_BYTES: usize = 4096;

/// The tool-input delta being joined, and when its first fragment arrived.
#[derive(Default)]
pub(super) struct ToolInputJoin {
    held: Option<(DisplayEvent, Instant)>,
    /// The calls whose input has begun on the display lane since its last reset; a later chunk
    /// of one of them goes out without the tool's name.
    begun: Vec<ToolCallId>,
}

impl ToolInputJoin {
    /// Takes `event`, arriving at `now`, and returns the events to send now, in order. A
    /// fragment of the held call's input is added to it; any other event first releases the
    /// held one.
    pub(super) fn take(&mut self, mut event: DisplayEvent, now: Instant) -> Vec<DisplayEvent> {
        let mut out = Vec::new();
        let DisplayEvent::ToolInputDelta {
            tool_call_id,
            tool_name,
            ..
        } = &mut event
        else {
            if matches!(event, DisplayEvent::DisplayReset) {
                self.begun.clear();
            }
            // An announcement takes no place among the words: a call's input still joins
            // across another block's start.
            if !matches!(event, DisplayEvent::BlockStarted { .. }) {
                out.extend(self.release());
            }
            out.push(event);
            return out;
        };
        if self.begun.contains(tool_call_id) {
            *tool_name = None;
        } else {
            self.begun.push(tool_call_id.clone());
        }
        match &mut self.held {
            Some((held, _)) if same_call(held, &event) => {
                held.append_delta(event.delta().unwrap_or_default());
            }
            _ => {
                out.extend(self.release());
                self.held = Some((event, now));
            }
        }
        if let Some((held, since)) = &self.held {
            let full = held.delta().map_or(0, str::len) >= MAX_BYTES;
            if full || now.duration_since(*since) >= HOLD {
                out.extend(self.release());
            }
        }
        out
    }

    /// The held delta, if any, to send before anything that isn't a display event.
    pub(super) fn release(&mut self) -> Option<DisplayEvent> {
        self.held.take().map(|(event, _)| event)
    }

    /// When the held delta must go out if no fragment arrives first: a provider that pauses
    /// mid-input must not leave the fragments it already streamed unshown. `None` holds nothing.
    pub(super) fn deadline(&self) -> Option<Instant> {
        self.held.as_ref().map(|(_, since)| *since + HOLD)
    }
}

/// Where a step's display events go: the plain lane's channel, and the ordered lane's sink, which
/// a run without subscriptions has none of (see [`broca_core::output_events::OrderedDisplaySink`]).
#[derive(Clone, Copy)]
pub(super) struct Lanes<'a> {
    pub(super) out: Option<&'a mpsc::Sender<OutputEvent>>,
    pub(super) ordered: Option<&'a dyn OrderedDisplaySink>,
}

impl<'a> Lanes<'a> {
    pub(super) fn of<P, T>(seams: &super::Seams<'a, P, T>) -> Self {
        Self {
            out: seams.out,
            ordered: seams.ordered,
        }
    }

    /// Sends `event` on the plain lane.
    async fn plain(&self, event: DisplayEvent) {
        if let Some(out) = self.out {
            let _ = out.send(OutputEvent::Display(event)).await;
        }
    }

    /// Sends `event` on the plain lane and, with `mirror` (a message that isn't ordered),
    /// publishes the same event on the ordered lane, noting what it leaves there in `live`.
    async fn plain_mirrored(&self, event: DisplayEvent, mirror: bool, live: &mut LiveDisplay) {
        if mirror && self.ordered.is_some() {
            live.note_ordered(&event);
            self.ordered(event.clone());
        }
        self.plain(event).await;
    }

    /// Publishes `event` on the ordered lane.
    fn ordered(&self, event: DisplayEvent) {
        if let Some(sink) = self.ordered {
            sink.publish(event);
        }
    }
}

/// What each display lane shows of the step under way, which a reset would have to withdraw: the
/// plain lane's words, and the ordered lane's words and announcements.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct LiveDisplay {
    pub(super) plain: bool,
    pub(super) ordered: bool,
    /// The ordered lane's announcements since its last reset, in order.
    pub(super) announced: Vec<super::block_order::Announced>,
}

impl LiveDisplay {
    /// Notes what `event`, published on the ordered lane, leaves there.
    fn note_ordered(&mut self, event: &DisplayEvent) {
        if matches!(event, DisplayEvent::DisplayReset) {
            self.ordered = false;
            self.announced.clear();
        } else if matches!(event, DisplayEvent::BlockStarted { .. }) {
            self.ordered = true;
            self.announced
                .push(super::block_order::Announced::of_event(event));
        } else {
            note_live(event, &mut self.ordered);
        }
    }
}

/// A step's display events on their way to both lanes: each lane joins its own tool-input
/// fragments, so the plain lane's frames are what they were before the ordered lane existed. For
/// a message that isn't ordered, the ordered lane gets each of the plain lane's events, published
/// as it is sent: no second copy goes through the plain lane's channel.
pub(super) struct LaneJoins {
    plain: ToolInputJoin,
    ordered: ToolInputJoin,
    /// The step's message is ordered, so its events go on the ordered lane themselves.
    ordered_on: bool,
}

impl LaneJoins {
    pub(super) fn new(ordered_on: bool) -> Self {
        Self {
            plain: ToolInputJoin::default(),
            ordered: ToolInputJoin::default(),
            ordered_on,
        }
    }

    /// Sends `event` on `lane`'s lanes, through each lane's join, named as a delta of message
    /// `mid`, and notes what each lane now shows in `live`.
    pub(super) async fn send(
        &mut self,
        lanes: Lanes<'_>,
        lane: super::block_order::Lane,
        event: DisplayEvent,
        mid: Option<&str>,
        live: &mut LiveDisplay,
    ) {
        use super::block_order::Lane;
        let now = Instant::now();
        let ordered_on = self.ordered_on && lanes.ordered.is_some();
        let (plain, ordered) = match lane {
            Lane::Both if ordered_on => (Some(event.clone()), Some(event)),
            Lane::Both | Lane::Plain => (Some(event), None),
            Lane::Ordered if ordered_on => (None, Some(event)),
            Lane::Ordered => (None, None),
        };
        // A lane shows what it was given once it is given it, even while its join holds it.
        if let Some(event) = plain {
            note_live(&event, &mut live.plain);
            for event in self.plain.take(event, now) {
                lanes
                    .plain_mirrored(stamp(event, mid), !self.ordered_on, live)
                    .await;
            }
        }
        if let Some(event) = ordered {
            live.note_ordered(&event);
            for event in self.ordered.take(event, now) {
                lanes.ordered(stamp(event, mid));
            }
        }
    }

    /// When the first held delta must go out (see [`ToolInputJoin::deadline`]).
    pub(super) fn deadline(&self) -> Option<Instant> {
        match (self.plain.deadline(), self.ordered.deadline()) {
            (Some(plain), Some(ordered)) => Some(plain.min(ordered)),
            (plain, ordered) => plain.or(ordered),
        }
    }

    /// Sends each lane's held delta whose time is up.
    pub(super) async fn flush_due(
        &mut self,
        lanes: Lanes<'_>,
        mid: Option<&str>,
        live: &mut LiveDisplay,
    ) {
        let now = Instant::now();
        if self.plain.deadline().is_some_and(|due| due <= now) {
            if let Some(held) = self.plain.release() {
                lanes
                    .plain_mirrored(stamp(held, mid), !self.ordered_on, live)
                    .await;
            }
        }
        if self.ordered.deadline().is_some_and(|due| due <= now) {
            if let Some(held) = self.ordered.release() {
                lanes.ordered(stamp(held, mid));
            }
        }
    }

    /// Sends both lanes' held deltas, before anything that isn't a display event.
    pub(super) async fn flush(
        &mut self,
        lanes: Lanes<'_>,
        mid: Option<&str>,
        live: &mut LiveDisplay,
    ) {
        if let Some(held) = self.plain.release() {
            lanes
                .plain_mirrored(stamp(held, mid), !self.ordered_on, live)
                .await;
        }
        if let Some(held) = self.ordered.release() {
            lanes.ordered(stamp(held, mid));
        }
    }
}

/// The message the step under way writes, minted when its start was written: its deltas are
/// named by it (see [`stamp`]).
pub(super) fn step_mid<W: crate::writer::Writer>(writer: &W) -> Option<String> {
    writer
        .operations()
        .run
        .as_ref()
        .and_then(|run| run.step_mid.clone())
}

/// Names `event`, a delta of the step that writes message `mid`, as that message's. The display
/// lane otherwise names a delta by the message the session is on when it takes the delta, and a
/// delta still queued when the next step starts would be named as the next step's.
pub(super) fn stamp(mut event: DisplayEvent, mid: Option<&str>) -> DisplayEvent {
    if let Some(mid) = mid {
        let named = event.delta().is_some() || matches!(event, DisplayEvent::BlockStarted { .. });
        if named && event.mid().is_none() {
            event.set_mid(Some(mid.to_owned()));
        }
    }
    event
}

/// Notes in `live` whether `event` leaves something on its display lane: a reset clears it, and a
/// delta, a block announcement or a gap marker puts something there. The plain lane carries no
/// announcement.
pub(super) fn note_live(event: &DisplayEvent, live: &mut bool) {
    if matches!(event, DisplayEvent::DisplayReset) {
        *live = false;
    } else if event.delta().is_some()
        || matches!(
            event,
            DisplayEvent::DisplayGap { .. } | DisplayEvent::BlockStarted { .. }
        )
    {
        *live = true;
    }
}

/// Waits until `deadline`, or forever when there is none.
pub(super) async fn until(deadline: Option<Instant>) {
    match deadline {
        Some(deadline) => tokio::time::sleep_until(deadline).await,
        None => std::future::pending().await,
    }
}

/// Resets both display lanes and streams `message` on them again, each text, reasoning and
/// tool-input block at its index in `message`, so a live view shows the answer as reads will
/// serve it once it is stored: with `clean`, its text cleaned of copied part numbers. With
/// `announce` (an ordered message), the ordered lane announces every block of the message first,
/// in stored order (see [`super::block_order::restream_events`]); otherwise it carries the plain
/// lane's events.
pub(super) async fn restream(
    lanes: Lanes<'_>,
    message: &AssistantMessage,
    clean: Option<ReplyCleaning>,
    mid: Option<&str>,
    live: &mut LiveDisplay,
    announce: bool,
) {
    if lanes.out.is_none() {
        return;
    }
    live.plain = false;
    for event in super::block_order::restream_events(&served(message, clean), false) {
        if !goes_out(&event, clean.is_some()) {
            continue;
        }
        note_live(&event, &mut live.plain);
        lanes
            .plain_mirrored(stamp(event, mid), !announce, live)
            .await;
    }
    if announce {
        restream_ordered(lanes, message, clean, mid, live);
    }
}

/// Resets the ordered lane and streams `message` on it again as reads will serve it, every block
/// announced first.
fn restream_ordered(
    lanes: Lanes<'_>,
    message: &AssistantMessage,
    clean: Option<ReplyCleaning>,
    mid: Option<&str>,
    live: &mut LiveDisplay,
) {
    if lanes.ordered.is_none() {
        return;
    }
    for event in super::block_order::restream_events(&served(message, clean), true) {
        if !goes_out(&event, clean.is_some()) {
            continue;
        }
        live.note_ordered(&event);
        lanes.ordered(stamp(event, mid));
    }
}

/// Makes the ordered lane announce exactly `message`, the message about to be stored, before it
/// is stored: when what the lane announced since its last reset isn't `message`'s blocks, kind,
/// call id and tool name each, in order (an edit after the provider's answer, an answer an
/// earlier attempt showed and a retry withdrew, a refusal that stands), the lane is reset and
/// given `message` whole, its text cleaned when `clean`. Only an ordered message's lane announces
/// anything.
pub(super) fn settle_ordered(
    lanes: Lanes<'_>,
    message: &AssistantMessage,
    clean: Option<ReplyCleaning>,
    mid: Option<&str>,
    live: &mut LiveDisplay,
    ordered: bool,
) {
    if !ordered || lanes.ordered.is_none() {
        return;
    }
    let stored: Vec<_> = message
        .content
        .iter()
        .map(super::block_order::Announced::of)
        .collect();
    if live.announced != stored {
        restream_ordered(lanes, message, clean, mid, live);
    }
}

/// Whether two tool-input deltas are fragments of the same call's input, at the same place.
fn same_call(held: &DisplayEvent, next: &DisplayEvent) -> bool {
    match (held, next) {
        (
            DisplayEvent::ToolInputDelta {
                mid,
                part,
                tool_call_id,
                ..
            },
            DisplayEvent::ToolInputDelta {
                mid: next_mid,
                part: next_part,
                tool_call_id: next_call,
                ..
            },
        ) => mid == next_mid && part == next_part && tool_call_id == next_call,
        _ => false,
    }
}

/// Withdraws what the ordered lane shows of the step under way.
pub(super) fn reset_ordered(lanes: Lanes<'_>, live: &mut LiveDisplay) {
    live.note_ordered(&DisplayEvent::DisplayReset);
    lanes.ordered(DisplayEvent::DisplayReset);
}

/// Tells a live display to drop what the step showed, on each lane that showed anything: the call
/// it came from failed or was discarded. A lane that showed nothing gets no reset, so the plain
/// lane is reset exactly when it streamed words, as before the ordered lane existed.
pub(super) async fn reset_live_display(lanes: Lanes<'_>, live: &mut LiveDisplay) {
    let LiveDisplay { plain, ordered, .. } = std::mem::take(live);
    if plain {
        lanes.plain(DisplayEvent::DisplayReset).await;
    }
    if ordered {
        lanes.ordered(DisplayEvent::DisplayReset);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fragment(call: &str, text: &str) -> DisplayEvent {
        DisplayEvent::ToolInputDelta {
            mid: None,
            part: None,
            tool_call_id: ToolCallId(call.into()),
            tool_name: None,
            delta: text.into(),
        }
    }

    fn named(call: &str, text: &str) -> DisplayEvent {
        let mut event = fragment(call, text);
        if let DisplayEvent::ToolInputDelta { tool_name, .. } = &mut event {
            *tool_name = Some("say".into());
        }
        event
    }

    /// Each call's tool is named on the first chunk of its input only, though the provider names
    /// every fragment, and named again on its first chunk after a display reset.
    #[test]
    fn a_call_is_named_on_its_first_chunk_since_a_reset() {
        let start = Instant::now();
        let mut join = ToolInputJoin::default();
        join.take(named("c1", "{\"te"), start);
        assert_eq!(
            join.take(named("c1", "xt\""), start + HOLD),
            [named("c1", "{\"text\"")]
        );
        join.take(named("c2", "{"), start + HOLD);
        assert_eq!(
            join.take(named("c1", ": 1}"), start + HOLD),
            [named("c2", "{")]
        );
        assert_eq!(
            join.take(DisplayEvent::DisplayReset, start + HOLD),
            [fragment("c1", ": 1}"), DisplayEvent::DisplayReset]
        );
        join.take(named("c1", "{"), start + HOLD);
        assert_eq!(join.release(), Some(named("c1", "{")));
    }

    fn text(delta: &str) -> DisplayEvent {
        DisplayEvent::TextDelta {
            mid: None,
            part: None,
            message_id: broca_protocol::ids::MessageId("m".into()),
            tool_call_id: None,
            delta: delta.into(),
        }
    }

    /// A burst of one call's fragments goes out as one event carrying all of them, released by
    /// the next event of another kind, which follows it.
    #[test]
    fn a_burst_of_one_calls_fragments_goes_out_as_one_event() {
        let start = Instant::now();
        let mut join = ToolInputJoin::default();
        for piece in ["{\"pa", "th\":", " \"a\"", "}"] {
            assert!(join.take(fragment("c1", piece), start).is_empty());
        }
        assert_eq!(
            join.take(text("done"), start),
            [fragment("c1", "{\"path\": \"a\"}"), text("done")]
        );
        assert_eq!(join.release(), None);
    }

    /// A fragment of another call releases the held one first, so each call's input stays in
    /// order and apart.
    #[test]
    fn another_calls_fragment_releases_the_held_one() {
        let start = Instant::now();
        let mut join = ToolInputJoin::default();
        join.take(fragment("c1", "{\"a\""), start);
        assert_eq!(
            join.take(fragment("c2", "{\"b\""), start),
            [fragment("c1", "{\"a\"")]
        );
        assert_eq!(join.release(), Some(fragment("c2", "{\"b\"")));
    }

    /// A held delta goes out once it has waited its time or reached its size, so a slow or long
    /// input still shows progress.
    #[test]
    fn a_held_delta_goes_out_after_its_time_or_size() {
        let start = Instant::now();
        let mut join = ToolInputJoin::default();
        join.take(fragment("c1", "a"), start);
        assert_eq!(
            join.take(fragment("c1", "b"), start + HOLD),
            [fragment("c1", "ab")]
        );
        let long = "x".repeat(MAX_BYTES);
        assert_eq!(
            join.take(fragment("c1", &long), start + HOLD),
            [fragment("c1", &long)]
        );
        assert_eq!(join.release(), None);
    }

    fn announcement() -> DisplayEvent {
        DisplayEvent::BlockStarted {
            mid: None,
            order: 1,
            kind: "tool_call".into(),
            tool_call_id: None,
            name: None,
        }
    }

    /// An announcement takes no place among the words: a call's input held for joining stays
    /// held across another block's start.
    #[test]
    fn an_announcement_never_releases_a_held_fragment() {
        let start = Instant::now();
        let mut join = ToolInputJoin::default();
        join.take(fragment("c1", "{\"a"), start);
        assert_eq!(join.take(announcement(), start), [announcement()]);
        join.take(fragment("c1", "\"}"), start);
        assert_eq!(join.release(), Some(fragment("c1", "{\"a\"}")));
    }

    /// The ordered lane's events a test's run published.
    #[derive(Default)]
    pub(crate) struct Collected(pub(crate) std::sync::Mutex<Vec<DisplayEvent>>);

    impl OrderedDisplaySink for Collected {
        fn publish(&self, event: DisplayEvent) {
            self.0.lock().unwrap().push(event);
        }
    }

    /// An announcement shows something on the ordered lane only: a step abandoned after one
    /// resets the ordered lane and sends the plain lane nothing, as before announcements existed.
    #[tokio::test]
    async fn a_silent_announcement_resets_only_the_ordered_lane() {
        let (out, mut events) = mpsc::channel(8);
        let sink = Collected::default();
        let lanes = Lanes {
            out: Some(&out),
            ordered: Some(&sink),
        };
        let mut joins = LaneJoins::new(true);
        let mut live = LiveDisplay::default();
        joins
            .send(
                lanes,
                super::super::block_order::Lane::Ordered,
                announcement(),
                None,
                &mut live,
            )
            .await;
        assert!(!live.plain && live.ordered);
        reset_live_display(lanes, &mut live).await;
        assert_eq!(
            *sink.0.lock().unwrap(),
            [announcement(), DisplayEvent::DisplayReset]
        );
        assert!(events.try_recv().is_err());
    }
}

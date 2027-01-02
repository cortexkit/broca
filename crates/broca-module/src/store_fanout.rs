//! The `session.subscribe` stream of a session kept in the session store.
//!
//! Its control lane delivers every unit after its attach point exactly once, first from a
//! catch-up over the session's stored records, then from the live projection; its display
//! lane is lossy.
//!
//! - **The barrier.** The actor registers the subscriber's live receiver and takes the
//!   session's durable end H in one step between appends: its last seq, except for a batch
//!   appended without a barrier, which is published once a barrier makes it durable. A task
//!   then projects the stored records through H for a cursor attach. A live attach instead
//!   takes the open step's retained durable controls at H, before the display snapshot. Both
//!   deliver live units only past H ([`crate::fanout::deliver_from_ring`]), so a unit in both
//!   is delivered once.
//! - **Live.** The session calls [`Publisher::appended`] right after each append returns; each
//!   batch is projected once, when durable, and its units published on a bounded broadcast.
//!   A subscriber that falls behind is detached and resumes from its last cursor. The actor
//!   seeds the live projection in the background when it opens, from the open log's
//!   checkpoint through H, and again after the projection loses continuity; batches made
//!   durable meanwhile wait for it. The projection keeps its state and the cursor of the
//!   stream's last unit, which actor reads serve as `session.read`'s `head` from memory. Only
//!   the open step's visible controls are retained for live attaches; a queued attach is
//!   answered exactly when seeding reaches its H.
//! - **Cursors.** `wal_seq` is the store record's seq and `sub_index` the unit's index among
//!   that record's units. `incarnation` is the session head's incarnation in hex, as
//!   `session.read` serves it, and `digest` the first 8 bytes of HMAC-SHA256 over the record's
//!   canonical encoding, keyed from the session's data key
//!   ([`broca_session_store::keys::CursorKey`]).
//! - **Resume.** A cursor is checked against the record it names in the session's current
//!   history, before notice visibility filters that record's units: another incarnation, a
//!   seq past the durable end, a record a revert removed when it replaced the session's
//!   history, another digest, or a `sub_index` the record doesn't yield is refused
//!   `cursor_expired`. A position-only cursor resumes after its position without validation.
//! - **Catch-up cost.** A catch-up starts from the checkpoint of the log holding its cursor
//!   and folds forward from there, never from the session's start.
//! - **Display.** The run's provider output feeds [`DisplaySender`]: a replay of the current
//!   step at attach, then live deltas, with gaps reported in band. The step a delta belongs to
//!   is taken from the records: a step's start resets the replay and names the message its
//!   deltas belong to.
//! - **Read access.** An accepted policy change wakes each subscriber to recheck its own
//!   access before sending more data (see [`StoreFanout::recheck_read_access`]).

use std::sync::{Arc, Mutex};

use broca_core::Cursor;
use broca_diagnostics::{spawn_blocking, JobKind};
use broca_protocol::caller::ControlUnit;
use broca_session_store::backend::SessionBackend;
use broca_session_store::keys::CursorKey;
use broca_session_store::record::Record;
use broca_session_store::session::{replay_start, Appended, LogFrom, Session, StoredRecords};
use tokio::sync::{broadcast, mpsc, oneshot, Notify};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::fanout::{
    deliver, deliver_from_ring, AttachFrom, ControlEvent, Delivery, DisplaySender, FromCursor,
    OrderedItem, StepReplay, SubscribeMode,
};
use crate::store_control::{StoreControl, StoreUnit};

mod park;
pub(crate) use park::ParkedSubscription;
use park::{LiveRing, Progress, Subscriber};

/// What a store session's cursors carry besides their position.
#[derive(Clone)]
pub(crate) struct CursorIdentity {
    pub(crate) incarnation: [u8; 16],
    pub(crate) key: CursorKey,
}

impl CursorIdentity {
    pub(crate) fn of<B: SessionBackend>(session: &Session<B>) -> Self {
        Self {
            incarnation: session.head().served_incarnation().0,
            key: session.cursor_key(),
        }
    }

    /// The cursor of `unit`, whose record has `digest`.
    pub(crate) fn cursor(&self, unit: &StoreUnit, digest: u64) -> Cursor {
        Cursor::new(unit.seq, unit.sub_index).with_store_identity(self.incarnation, digest)
    }
}

/// One item of the live broadcast, in the order the session recorded what it stands for.
#[derive(Debug, Clone)]
pub(crate) enum LiveItem {
    AdmissionChanged,
    Unit(Arc<ControlEvent>),
    /// The live projection lost continuity: every subscriber resumes from its last cursor.
    Detach,
}

enum Live {
    /// Nothing seeds the live projection: before the first seeding, or after it lost
    /// continuity, until the actor seeds it again (see [`StoreFanout::ensure_seeded`]).
    Unseeded,
    /// A catch-up is projecting through its barrier; the batches made durable since wait for the
    /// state it reaches there.
    Seeding {
        generation: u64,
        waiting: Vec<Publication>,
    },
    Seeded(Box<LiveProjection>),
}

type Publication = (u64, Vec<Record>);

const SEED_FAILED: &str = "the catch-up seeding the live projection failed";
type LiveReplay = Result<Vec<Arc<ControlEvent>>, String>;
type LiveAttaches = Vec<(u64, oneshot::Sender<LiveReplay>)>;

struct LiveProjection {
    control: StoreControl,
    last: Option<Cursor>,
    step: StepReplay<Arc<ControlEvent>>,
    through: u64,
    last_stamp_position: u64,
}

impl LiveProjection {
    fn project(
        &mut self,
        seq: u64,
        record: &Record,
        next: Option<&Record>,
        identity: &CursorIdentity,
        appended: bool,
    ) -> Result<Vec<Arc<ControlEvent>>, String> {
        self.step.observe(record);
        let units = if appended {
            self.control.project_live(seq, record, next)?
        } else {
            self.control.project(seq, record, next)?
        };
        let digest = identity.key.digest(record);
        let mut visible = Vec::new();
        for unit in units {
            let cursor = identity.cursor(&unit, digest);
            self.last = Some(cursor);
            if unit.visible {
                let event = Arc::new((cursor, unit.unit, unit.event));
                match record {
                    Record::RefreshApplied(apply)
                        if matches!(
                            event.2,
                            Some(
                                cortexkit_role_llm_runner::live::LiveEvent::ReplyMethodChanged(_)
                                    | cortexkit_role_llm_runner::live::LiveEvent::TurnEndWordChanged(_)
                            )
                        ) =>
                    {
                        self.step.apply_reply_change(
                            apply.at_step.expect("a change of the reply has a step"),
                            Arc::clone(&event),
                        );
                    }
                    Record::RefreshApplied(apply)
                        if matches!(
                            event.2,
                            Some(cortexkit_role_llm_runner::live::LiveEvent::RichUiChanged(_))
                        ) =>
                    {
                        self.step.apply_stamp(
                            apply.at_step.expect("a stamp change has a step"),
                            Arc::clone(&event),
                        );
                    }
                    _ => self.step.push(Arc::clone(&event)),
                }
                visible.push(event);
            }
        }
        self.through = seq;
        Ok(visible)
    }

    fn answer_attaches(&self, attaches: &mut LiveAttaches) {
        let mut pending = Vec::new();
        for (head, answer) in std::mem::take(attaches) {
            if head == self.through {
                let _ = answer.send(Ok(self.step.units().to_vec()));
            } else if head < self.through {
                let _ = answer.send(Err(SEED_FAILED.into()));
            } else {
                pending.push((head, answer));
            }
        }
        *attaches = pending;
    }
}

/// The live side of a store session's stream, shared by the session's append hook and the
/// catch-ups that seed it. It holds the projector's state, which the session's folds bound, and
/// the cursor of the stream's last unit, and only the open step's controls for live attaches.
pub(crate) struct Publisher {
    live: Live,
    /// Counts seedings, so a catch-up that started before the projection lost continuity can't
    /// seed the projection a later catch-up is seeding.
    seedings: u64,
    /// Batches appended without a barrier, published once a barrier makes them durable.
    unsynced: Vec<(u64, Vec<Record>)>,
    live_attaches: LiveAttaches,
    ring: LiveRing,
    display: DisplaySender,
    /// The id of the message the current step writes, which its display deltas name.
    display_mid: Arc<Mutex<Option<String>>>,
    identity: CursorIdentity,
    seed_settled: Arc<Notify>,
    /// The ordered lane's epoch each time subscribers were detached, for a test to check that a
    /// revert empties the ordered lane before it detaches anyone.
    #[cfg(test)]
    epochs_at_detach: Vec<u64>,
}

impl Publisher {
    /// The hook the session calls right after each append returns (see
    /// `Session::observe_appends`): each batch's units are projected once and published, once the
    /// batch is durable.
    pub(crate) fn appended(&mut self, appended: Appended<'_>) {
        match appended {
            Appended::Records {
                first,
                records,
                durable,
            } => {
                self.display_context(first, records);
                self.unsynced.push((first, records.to_vec()));
                if durable {
                    self.publish_durable();
                }
            }
            Appended::Synced => self.publish_durable(),
            Appended::Replaced => {
                self.unsynced.clear();
                // The history the ordered lane's live state came from is gone: it starts over
                // before any subscriber hears of the revert, so no stream can send one more
                // event of the replaced history ahead of its detach. Every subscriber is then
                // detached and attaches again from its cursor, which is how an ordered subscriber
                // recovers from a revert: its new attach replays the emptied live state.
                self.display.clear_ordered();
                self.lose_continuity("a revert replaced the session's history");
            }
        }
    }

    /// Publishes the batches a barrier just made durable, in seq order.
    fn publish_durable(&mut self) {
        for batch in std::mem::take(&mut self.unsynced) {
            self.publish(batch);
        }
    }

    fn publish(&mut self, publication: Publication) {
        match &mut self.live {
            // Nothing is published, but the messages the batch ends are over on the ordered
            // lane all the same.
            Live::Unseeded => self
                .display
                .ordered_published(publication.0, &publication.1),
            Live::Seeding { waiting, .. } => waiting.push(publication),
            Live::Seeded(projection) => {
                if let Err(error) = publish(
                    projection,
                    &self.identity,
                    &mut self.ring,
                    &self.display,
                    publication,
                    &mut self.live_attaches,
                ) {
                    self.lose_continuity(&error);
                }
            }
        }
    }

    /// Publishes `event` on the ordered display lane, after the control events published so far,
    /// named by the message the session is on when it names none. The session flushes a run's
    /// display events before it appends a record that ends their message (see
    /// `broca_session_loop::shared::RunLink::flush_display`), and a step's display events exist
    /// only after the step before it ended durably, so an event published now belongs after
    /// everything published so far.
    pub(crate) fn publish_ordered(&mut self, mut event: broca_protocol::DisplayEvent) {
        let current = self.display_mid.lock().unwrap().clone();
        if event.mid().is_none() {
            event.set_mid(current.clone());
        }
        self.display
            .send_ordered(self.ring.position(), Arc::new(event), current.as_deref());
    }

    /// Withdraws whatever both display lanes show of the step under way.
    pub(crate) fn reset_display(&mut self) {
        let reset = broca_protocol::DisplayEvent::DisplayReset;
        let _ = self.display.send(Arc::new(reset.clone()));
        self.publish_ordered(reset);
    }

    /// Tracks the plain lane's step lifetime as its records are appended, including any tool
    /// batch. The ordered lane ends messages when their finish records are published
    /// (see [`DisplaySender::ordered_published`]).
    fn display_context(&self, first: u64, records: &[Record]) {
        for (offset, record) in records.iter().enumerate() {
            match record {
                Record::StepStart(start) => {
                    self.display.finish_step();
                    if self.display.note_step(start, first + offset as u64) {
                        // A step resumed after a pause whose end isn't published yet: the ordered
                        // lane withdraws the earlier attempt's announcements before this attempt
                        // announces from 0 again.
                        self.display.send_ordered(
                            self.ring.position(),
                            Arc::new(broca_protocol::DisplayEvent::DisplayReset),
                            start.mid.as_deref(),
                        );
                    }
                    *self.display_mid.lock().unwrap() = start.mid.clone();
                }
                // StepEnd stores the model's answer before its calls run. A subscriber
                // attaching while those calls are outstanding still needs the step's words.
                Record::StepEnd(end) if end.call_count == 0 => self.display.finish_step(),
                Record::BatchEnd(_) | Record::Pause(_) => self.display.finish_step(),
                Record::RunEnd(_) => {
                    self.display.finish_step();
                    *self.display_mid.lock().unwrap() = None;
                }
                _ => {}
            }
        }
    }

    /// Every subscriber detaches and resumes from its last cursor; the projection is seeded
    /// again by the actor's next seeding.
    fn lose_continuity(&mut self, why: &str) {
        tracing::warn!(
            target: "broca.store_fanout",
            reason = why,
            "the live projection lost continuity; subscribers resume from their cursors",
        );
        if let Live::Seeding { waiting, .. } = std::mem::replace(&mut self.live, Live::Unseeded) {
            for (first, records) in &waiting {
                self.display.ordered_published(*first, records);
            }
        }
        for (_, answer) in std::mem::take(&mut self.live_attaches) {
            let _ = answer.send(Err(SEED_FAILED.into()));
        }
        #[cfg(test)]
        self.epochs_at_detach.push(self.display.ordered_epoch());
        self.ring.send(LiveItem::Detach);
        self.seed_settled.notify_waiters();
    }

    /// Starts seeding the live projection from a catch-up through the barrier just taken, when
    /// nothing seeds it yet: the seeding's number, which the catch-up hands back with its state.
    fn start_seeding(&mut self) -> Option<u64> {
        if !matches!(self.live, Live::Unseeded) {
            return None;
        }
        self.seedings += 1;
        self.live = Live::Seeding {
            generation: self.seedings,
            waiting: Vec::new(),
        };
        Some(self.seedings)
    }

    /// The state the seeding catch-up reached at its head and the cursor of the last unit
    /// through it, or `None` when it failed. The batches made durable since are projected and
    /// published from it.
    fn seeded(&mut self, generation: u64, seed: Option<LiveProjection>) {
        if !matches!(&self.live, Live::Seeding { generation: seeding, .. } if *seeding == generation)
        {
            return;
        }
        let Live::Seeding { waiting, .. } = std::mem::replace(&mut self.live, Live::Unseeded)
        else {
            unreachable!("checked above");
        };
        let Some(mut projection) = seed else {
            // The batches that waited for the seed are never published, but the messages they
            // end are over on the ordered lane all the same.
            for (first, records) in &waiting {
                self.display.ordered_published(*first, records);
            }
            self.lose_continuity(SEED_FAILED);
            return;
        };
        projection.answer_attaches(&mut self.live_attaches);
        let mut waiting = waiting.into_iter();
        while let Some(publication) = waiting.next() {
            match publish(
                &mut projection,
                &self.identity,
                &mut self.ring,
                &self.display,
                publication,
                &mut self.live_attaches,
            ) {
                Ok(()) => {}
                Err(error) => {
                    for (first, records) in waiting {
                        self.display.ordered_published(first, &records);
                    }
                    self.lose_continuity(&error);
                    return;
                }
            }
        }
        self.live = Live::Seeded(Box::new(projection));
        self.seed_settled.notify_waiters();
    }

    /// The cursor of the stream's last unit, when the live projection is seeded: `Some(None)`
    /// for a stream with no unit yet, `None` while nothing is seeded.
    pub(crate) fn head(&self) -> Option<Option<Cursor>> {
        match &self.live {
            Live::Seeded(projection) => Some(projection.last),
            _ => None,
        }
    }

    /// The seq of the last durable record, given `last`, the seq of the last record appended:
    /// the records before the first batch still waiting for a barrier.
    fn durable_end(&self, last: u64) -> u64 {
        self.unsynced
            .first()
            .map_or(last, |(first, _)| first.saturating_sub(1))
    }
}

/// Projects each durable record once and answers live attaches at their exact barrier.
fn publish(
    projection: &mut LiveProjection,
    identity: &CursorIdentity,
    ring: &mut LiveRing,
    display: &DisplaySender,
    (first, records): Publication,
    attaches: &mut LiveAttaches,
) -> Result<(), String> {
    for (offset, record) in records.iter().enumerate() {
        let seq = first + offset as u64;
        let events = match projection.project(seq, record, records.get(offset + 1), identity, true)
        {
            Ok(events) => events,
            Err(error) => {
                // The rest of the batch is never published, but the messages it ends are over
                // on the ordered lane all the same.
                display.ordered_published(seq, &records[offset..]);
                return Err(error);
            }
        };
        let releases_step = plan_display_boundary(record)
            && events
                .iter()
                .any(|event| matches!(event.1, Some(ControlUnit::StepStarted { .. })));
        let changes_stamp = events.iter().any(|event| {
            matches!(
                event.2,
                Some(
                    cortexkit_role_llm_runner::live::LiveEvent::RichUiChanged(_)
                        | cortexkit_role_llm_runner::live::LiveEvent::ReplyMethodChanged(_)
                        | cortexkit_role_llm_runner::live::LiveEvent::TurnEndWordChanged(_)
                )
            )
        });
        for event in events {
            ring.send(LiveItem::Unit(event));
        }
        if changes_stamp || releases_step {
            // A plan boundary can also release the step's message start. Drain the controls
            // it published before the plain display lane sends the step's words.
            projection.last_stamp_position = ring.position();
        }
        projection.answer_attaches(attaches);
        display.ordered_published(seq, std::slice::from_ref(record));
    }
    Ok(())
}

fn plan_display_boundary(record: &Record) -> bool {
    matches!(record, Record::RefreshApplied(apply) if apply.at_step.is_some())
        || matches!(record, Record::Event(event) if event.name == broca_session_store::record::STEP_REQUEST_READY)
}

/// The subscriptions of one store session, held by its actor.
pub(crate) struct StoreFanout<B> {
    labels: crate::store_awaits::Labels,
    publisher: Arc<Mutex<Publisher>>,
    display: DisplaySender,
    /// Handles on the session's storage that only read, one per catch-up.
    readers: Arc<dyn Fn() -> B + Send + Sync>,
    subscribers: Vec<Subscriber>,
    /// Holds each seeding until notified, so a test can read while nothing is seeded.
    #[cfg(test)]
    seed_gate: Option<Arc<tokio::sync::Notify>>,
}

impl<B: SessionBackend + Send + Sync + 'static> StoreFanout<B> {
    /// The subscriptions of `session`, whose appends it observes from now on. A catch-up reads
    /// the session's records over a backend `readers` makes. The live projection starts seeding
    /// at once, in the background (see [`StoreFanout::ensure_seeded`]).
    pub(crate) fn new(
        session: &mut Session<B>,
        readers: Arc<dyn Fn() -> B + Send + Sync>,
        labels: crate::store_awaits::Labels,
    ) -> Self {
        let mut fanout = Self::unseeded(session, readers, labels);
        fanout.ensure_seeded(session);
        fanout
    }

    /// [`StoreFanout::new`], with each seeding held until `gate` is notified.
    #[cfg(test)]
    pub(crate) fn held(
        session: &mut Session<B>,
        readers: Arc<dyn Fn() -> B + Send + Sync>,
        gate: Arc<tokio::sync::Notify>,
        labels: crate::store_awaits::Labels,
    ) -> Self {
        let mut fanout = Self::unseeded(session, readers, labels);
        fanout.seed_gate = Some(gate);
        fanout.ensure_seeded(session);
        fanout
    }

    /// The subscriptions of `session` before anything seeds their live projection.
    fn unseeded(
        session: &mut Session<B>,
        readers: Arc<dyn Fn() -> B + Send + Sync>,
        labels: crate::store_awaits::Labels,
    ) -> Self {
        let display = DisplaySender::new(crate::fanout::DISPLAY_RING_CAPACITY);
        let display_mid = Arc::new(Mutex::new(None));
        let publisher = Arc::new(Mutex::new(Publisher {
            live: Live::Unseeded,
            seedings: 0,
            unsynced: Vec::new(),
            live_attaches: Vec::new(),
            ring: LiveRing::new(),
            display: display.clone(),
            display_mid,
            identity: CursorIdentity::of(session),
            seed_settled: Arc::new(Notify::new()),
            #[cfg(test)]
            epochs_at_detach: Vec::new(),
        }));
        let hook = Arc::clone(&publisher);
        session.add_append_observer(Box::new(move |appended| {
            hook.lock().unwrap().appended(appended);
        }));
        Self {
            labels,
            publisher,
            display,
            readers,
            subscribers: Vec::new(),
            #[cfg(test)]
            seed_gate: None,
        }
    }

    /// Waits until no seeding reads the session's records any more.
    #[cfg(all(test, feature = "test-clock"))]
    pub(crate) async fn finish_seeding(&self) {
        while matches!(self.publisher.lock().unwrap().live, Live::Seeding { .. }) {
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
    }

    /// Seeds the live projection in the background when nothing seeds it: before the first
    /// seeding, and after it lost continuity. The seeding reads the open log over a backend of
    /// its own, from its checkpoint through the session's durable end, and never blocks the
    /// actor; batches made durable meanwhile wait for the state it reaches. Outside a runtime it
    /// does nothing; the next call inside one seeds.
    pub(crate) fn ensure_seeded(&mut self, session: &Session<B>) {
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let (seeding, head, identity) = {
            let mut publisher = self.publisher.lock().unwrap();
            let head = publisher.durable_end(session.next_seq().saturating_sub(1));
            (publisher.start_seeding(), head, publisher.identity.clone())
        };
        let Some(generation) = seeding else {
            return;
        };
        let reader = session.stored_records((self.readers)());
        let labels = self.labels.clone();
        let publisher = Arc::clone(&self.publisher);
        #[cfg(test)]
        let gate = self.seed_gate.clone();
        runtime.spawn(async move {
            #[cfg(test)]
            if let Some(gate) = gate {
                gate.notified().await;
            }
            let read = tokio::runtime::Handle::current();
            let seeded = spawn_blocking(JobKind::Projection, move || {
                read.block_on(seed_with_labels(&reader, head, &identity, labels))
            })
            .await;
            let seed = match seeded {
                Ok(Ok(seed)) => Some(seed),
                Ok(Err(error)) => {
                    tracing::warn!(
                        target: "broca.store_fanout",
                        error = %error,
                        "seeding the live projection failed",
                    );
                    None
                }
                Err(error) => {
                    tracing::warn!(
                        target: "broca.store_fanout",
                        error = %error,
                        "the task seeding the live projection failed",
                    );
                    None
                }
            };
            publisher.lock().unwrap().seeded(generation, seed);
        });
    }

    /// The cursor of the stream's last unit, when the live projection is seeded.
    pub(crate) fn head(&self) -> Option<Option<Cursor>> {
        self.publisher.lock().unwrap().head()
    }

    /// Use the seeded projection if it is ready. Otherwise, compute just the cursor outside
    /// the actor's stack from the same checkpoint and range as a stored view would use.
    pub(crate) async fn cursor_for_read(
        &self,
        session: &Session<B>,
    ) -> Result<Option<Cursor>, crate::serve::ServeError> {
        if let Some(head) = self.head() {
            return Ok(head);
        }
        let reader = session.stored_records((self.readers)());
        let identity = CursorIdentity::of(session);
        let through = session.next_seq().saturating_sub(1);
        let read = tokio::runtime::Handle::current();
        spawn_blocking(JobKind::Projection, move || {
            read.block_on(last_unit(&reader, through + 1, through, &identity))
        })
        .await
        .map_err(|error| crate::store_read::stream_head_error(&error.to_string()))?
        .map_err(|error| crate::store_read::stream_head_error(&error))
    }

    /// Attaches a subscriber from `from`, delivering to `sink`: registers its live receiver and
    /// takes the session's durable end as its barrier, then catches it up in a task of its own.
    #[cfg(test)]
    pub(crate) fn attach(
        &mut self,
        session: &Session<B>,
        from: AttachFrom,
        sink: mpsc::Sender<Delivery>,
    ) {
        self.attach_mode(session, from, sink, SubscribeMode::Both);
    }

    #[cfg(test)]
    fn attach_ordered(
        &mut self,
        session: &Session<B>,
        from: AttachFrom,
        sink: mpsc::Sender<Delivery>,
        block_order: bool,
    ) {
        self.attach_mode(
            session,
            from,
            sink,
            SubscribeMode::with_block_order(block_order),
        );
    }

    /// Attach to the durable stream at its current barrier, with display only when requested.
    pub(crate) fn attach_mode(
        &mut self,
        session: &Session<B>,
        from: AttachFrom,
        sink: mpsc::Sender<Delivery>,
        mode: SubscribeMode,
    ) {
        self.has_live_subscribers();
        // The live projection a subscriber's stream continues from.
        self.ensure_seeded(session);
        let (rx, position, identity, head, live_replay, ordered) = {
            let mut publisher = self.publisher.lock().unwrap();
            let rx = publisher.ring.subscribe();
            // The ordered display lane registers at the same barrier as the control lane, so
            // nothing published after the attach point reaches the subscriber on one lane and not
            // the other. While the session's projection is being seeded, its live state may
            // still hold messages whose end the seeding publishes: the subscriber registers once
            // the seeding is done instead.
            let ordered = (mode == SubscribeMode::BlockOrder).then(|| match publisher.live {
                Live::Seeded(_) => {
                    let epoch = self.display.ordered_epoch();
                    let (rx, replay) = self.display.subscribe_ordered_snapshot();
                    OrderedAttach::Ready(rx, replay, epoch)
                }
                _ => OrderedAttach::AfterSeeding,
            });
            let head = publisher.durable_end(session.next_seq().saturating_sub(1));
            let live_replay = if matches!(from, AttachFrom::Live) {
                let (answer, replay) = oneshot::channel();
                publisher.live_attaches.push((head, answer));
                if let Live::Seeded(projection) = &publisher.live {
                    // The publisher lock makes snapshot and ring registration one attach barrier.
                    let through = projection.through;
                    let step = projection.step.units().to_vec();
                    let (_, answer) = publisher.live_attaches.pop().unwrap();
                    let _ = answer.send(if through == head {
                        Ok(step)
                    } else {
                        Err(SEED_FAILED.into())
                    });
                }
                Some(replay)
            } else {
                None
            };
            (
                rx,
                publisher.ring.position(),
                publisher.identity.clone(),
                head,
                live_replay,
                ordered,
            )
        };
        let cancel = CancellationToken::new();
        let terminal = sink.downgrade();
        let progress = Arc::new(Progress::default());
        let task = subscriber(
            Attach {
                labels: self.labels.clone(),
                from,
                head,
                rx,
                position,
                progress: Arc::clone(&progress),
                reader: session.stored_records((self.readers)()),
                identity,
                display: (mode != SubscribeMode::Control).then(|| self.display.clone()),
                publisher: Arc::clone(&self.publisher),
                cancel: cancel.clone(),
                live_replay,
                mode,
                ordered,
            },
            sink,
        );
        self.subscribers.push(Subscriber {
            cancel,
            task: tokio::spawn(task),
            terminal,
            progress,
        });
    }

    /// Whether any subscriber is still attached. A subscriber's task is all there is of it: the
    /// task ends when its stream is dropped, when the stream ends it (a lost continuity, a lag,
    /// read access ending) or when this fanout is dropped. Finished tasks are let go of here, so
    /// a session held open for its subscribers keeps no entry for the ones that left.
    pub(crate) fn has_live_subscribers(&mut self) -> bool {
        self.subscribers.retain(|sub| !sub.task.is_finished());
        !self.subscribers.is_empty()
    }

    /// What the live side of the stream holds, estimated by walking it when asked (see
    /// `broca_session_store::held`): the projector's copies of the folds and its run facts, the
    /// open step's units, and the batches waiting for a barrier. A unit counts by its compact
    /// JSON, which stands in for its heap. The broadcast ring's retained units can't be walked:
    /// each counts only its slot.
    pub(crate) fn held_bytes(&self) -> usize {
        use broca_session_store::held::HeldBytes;
        let Ok(publisher) = self.publisher.lock() else {
            return 0;
        };
        let unit = |event: &Arc<ControlEvent>| {
            2 * std::mem::size_of::<usize>()
                + std::mem::size_of::<ControlEvent>()
                + serde_json::to_vec(&event.1).map_or(0, |bytes| bytes.len())
        };
        let live = match &publisher.live {
            Live::Unseeded => 0,
            Live::Seeding { waiting, .. } => {
                waiting.capacity() * std::mem::size_of::<Publication>()
                    + waiting
                        .iter()
                        .map(|(_, records)| records.heap_bytes())
                        .sum::<usize>()
            }
            Live::Seeded(projection) => {
                std::mem::size_of::<LiveProjection>()
                    + projection.control.held_bytes()
                    + projection.step.units().iter().map(unit).sum::<usize>()
            }
        };
        std::mem::size_of::<Self>()
            + std::mem::size_of::<Publisher>()
            + live
            + publisher.unsynced.heap_bytes()
            + publisher.ring.len() * std::mem::size_of::<LiveItem>()
            + self.subscribers.capacity() * std::mem::size_of::<Subscriber>()
    }

    /// The display lanes' sender and the publisher that publishes on them, for a run's output
    /// drain.
    pub(crate) fn display(&self) -> (DisplaySender, Arc<Mutex<Publisher>>) {
        (self.display.clone(), Arc::clone(&self.publisher))
    }

    /// Stops content delivery before deletion, then sends the content-free `Expired` terminal.
    /// A slow subscriber never holds the session lease.
    pub(crate) async fn expire(&mut self, expired_at_ms: u64) {
        let subscribers: Vec<_> = self
            .subscribers
            .drain(..)
            .map(|sub| (sub.cancel, sub.task, sub.terminal.upgrade()))
            .collect();
        for (cancel, _, _) in &subscribers {
            cancel.cancel();
        }
        for (_, task, sink) in subscribers {
            let _ = task.await;
            if let Some(sink) = sink {
                tokio::spawn(async move {
                    let _ = sink.send(Delivery::Expired { expired_at_ms }).await;
                });
            }
        }
    }

    /// Wake idle streams after durable policy acceptance. Each route checks its own caller,
    /// leaving subscribers whose admission is unchanged connected.
    pub(crate) fn recheck_read_access(&self) {
        self.publisher
            .lock()
            .unwrap()
            .ring
            .send(LiveItem::AdmissionChanged);
    }
}

impl<B> Drop for StoreFanout<B> {
    fn drop(&mut self) {
        for (_, answer) in std::mem::take(&mut self.publisher.lock().unwrap().live_attaches) {
            let _ = answer.send(Err(SEED_FAILED.into()));
        }
        for sub in &self.subscribers {
            sub.cancel.cancel();
        }
    }
}

/// Drains a store run's output into the display lane: provider deltas, each naming the message
/// its step writes. Control events come from the records, never from here. A flush request is
/// answered once everything sent before it is published, and is never a frame.
pub(crate) fn drain_display(
    mut events: mpsc::Receiver<broca_core::OutputEvent>,
    (display, publisher): (DisplaySender, Arc<Mutex<Publisher>>),
) -> JoinHandle<()> {
    let display_mid = Arc::clone(&publisher.lock().unwrap().display_mid);
    tokio::spawn(async move {
        while let Some(event) = events.recv().await {
            match event {
                broca_core::OutputEvent::Display(mut delta) => {
                    // The run names its deltas by their step's message; one it didn't name takes
                    // the message the session is on.
                    if delta.mid().is_none() {
                        delta.set_mid(display_mid.lock().unwrap().clone());
                    }
                    let _ = display.send(Arc::new(delta));
                }
                broca_core::OutputEvent::Flush(ack) => ack.ack(),
                _ => {}
            }
        }
    })
}

/// Where a store run publishes the ordered display lane: the session's publisher, which keeps
/// each event in its place among the control events.
pub(crate) struct OrderedSink(pub(crate) Arc<Mutex<Publisher>>);

impl broca_core::output_events::OrderedDisplaySink for OrderedSink {
    fn publish(&self, event: broca_protocol::DisplayEvent) {
        self.0.lock().unwrap().publish_ordered(event);
    }
}

/// How an ordered subscriber's display lane starts.
enum OrderedAttach {
    /// Registered at the attach point, with the ordered replay taken there and the live
    /// state's epoch then (see [`DisplaySender::ordered_epoch`]).
    Ready(
        broadcast::Receiver<OrderedItem>,
        Vec<broca_protocol::DisplayEvent>,
        u64,
    ),
    /// Registered once the session's projection is seeded.
    AfterSeeding,
}

/// One subscriber's attach.
struct Attach<R> {
    labels: crate::store_awaits::Labels,
    from: AttachFrom,
    /// The barrier: the session's durable end when the subscriber's receiver was registered.
    head: u64,
    rx: broadcast::Receiver<LiveItem>,
    position: u64,
    progress: Arc<Progress>,
    reader: StoredRecords<R>,
    identity: CursorIdentity,
    display: Option<DisplaySender>,
    publisher: Arc<Mutex<Publisher>>,
    cancel: CancellationToken,
    live_replay: Option<oneshot::Receiver<LiveReplay>>,
    mode: SubscribeMode,
    /// For a subscriber that opted in: its ordered display receiver and the ordered replay, both
    /// taken at the attach point.
    ordered: Option<OrderedAttach>,
}

/// A replay of a session's records for an attach from `from`, fed in order a chunk at a time:
/// it keeps the projection, the resume cursor's check and the record whose successor the next
/// chunk brings, so the replay itself keeps no more than the chunk it is being fed; how many
/// records that chunk holds is up to the reader that feeds it.
struct Replayer<'a> {
    control: StoreControl,
    from: AttachFrom,
    identity: &'a CursorIdentity,
    cursor_valid: bool,
    found: bool,
    /// The last record fed, projected only once its successor (or the end) is known.
    carried: Option<(u64, Record)>,
}

impl<'a> Replayer<'a> {
    fn new(
        checkpoint: &broca_session_store::checkpoint::Checkpoint,
        from: AttachFrom,
        head: u64,
        identity: &'a CursorIdentity,
        labels: crate::store_awaits::Labels,
    ) -> Self {
        let resume = Self::resume_of(from);
        Self {
            control: StoreControl::at_checkpoint(
                &checkpoint.conversation,
                &checkpoint.operational,
                checkpoint.covers_through,
            )
            .with_labels(labels),
            from,
            identity,
            // A cursor past the durable end names no record the session holds; one whose record
            // is gone is never found.
            cursor_valid: resume.is_none_or(|(cursor, _)| cursor.wal_seq <= head),
            found: resume.is_none(),
            carried: None,
        }
    }

    fn resume_of(from: AttachFrom) -> Option<(Cursor, crate::fanout::ResumeCursorProof)> {
        match from {
            AttachFrom::Cursor(FromCursor::Resume { cursor, proof }) => Some((cursor, proof)),
            _ => None,
        }
    }

    /// Projects `records`, the next records in seq order, and returns the units they yield past
    /// the attach point. The last of them waits for the next chunk, which holds its successor.
    fn feed(&mut self, records: Vec<(u64, Record)>) -> Result<Vec<ControlEvent>, String> {
        let mut units = Vec::new();
        for record in records {
            if let Some(previous) = self.carried.take() {
                units.extend(self.project(&previous, Some(&record.1))?);
            }
            self.carried = Some(record);
        }
        Ok(units)
    }

    /// Projects the record held back for its successor, at the end of the replay.
    fn finish(&mut self) -> Result<Vec<ControlEvent>, String> {
        match self.carried.take() {
            Some(last) => self.project(&last, None),
            None => Ok(Vec::new()),
        }
    }

    /// Whether a resume cursor named a unit of the record it names, as the session holds it.
    /// Final once the replay has passed the cursor's record.
    fn cursor_valid(&self) -> bool {
        self.cursor_valid && self.found
    }

    /// Whether every record through seq `seq` is projected: a record past it was fed. Seqs a
    /// replay reads skip (a record sealed into the checkpoint, one a revert removed), so the
    /// record after `seq` may be far past it.
    fn past(&self, seq: u64) -> bool {
        self.carried.as_ref().is_some_and(|(at, _)| *at > seq)
    }

    fn project(
        &mut self,
        (seq, record): &(u64, Record),
        next: Option<&Record>,
    ) -> Result<Vec<ControlEvent>, String> {
        let projected = self.control.project(*seq, record, next)?;
        let resume = Self::resume_of(self.from);
        let named = resume.filter(|(cursor, _)| cursor.wal_seq == *seq);
        if projected.is_empty() && named.is_none() {
            return Ok(Vec::new());
        }
        let digest = self.identity.key.digest(record);
        if let Some((cursor, proof)) = named {
            self.found = true;
            // Every unit the record yields counts here, notices hidden from subscribers too.
            self.cursor_valid &= projected.iter().any(|unit| {
                unit.sub_index == cursor.sub_index
                    && proof.matches(self.identity.cursor(unit, digest))
            });
        }
        let AttachFrom::Cursor(delivered_from) = self.from else {
            return Ok(Vec::new());
        };
        let mut units = Vec::new();
        for unit in projected {
            let cursor = self.identity.cursor(&unit, digest);
            if unit.visible && delivered_from.includes(cursor) {
                units.push((cursor, unit.unit, unit.event));
            }
        }
        Ok(units)
    }
}

/// Where a projection reads a session's logs from: the writer's session itself, or a handle that
/// reads apart from it ([`StoredRecords`]).
#[allow(async_fn_in_trait)]
pub(crate) trait Logs {
    /// The log holding `seq`, from its checkpoint through `last`.
    async fn log_holding(&self, seq: u64, last: u64) -> Result<LogFrom, String>;
}

impl<B: SessionBackend> Logs for Session<B> {
    async fn log_holding(&self, seq: u64, last: u64) -> Result<LogFrom, String> {
        self.from_log_holding(seq, last)
            .await
            .map_err(|error| format!("the session's records can't be read: {error:?}"))
    }
}

impl<R: SessionBackend> Logs for StoredRecords<R> {
    async fn log_holding(&self, seq: u64, last: u64) -> Result<LogFrom, String> {
        self.from_log_holding(seq, last)
            .await
            .map_err(|error| format!("the session's records can't be read: {error:?}"))
    }
}

/// The open log projected once, retaining only the current step's visible controls.
fn project_log(log: LogFrom, identity: &CursorIdentity) -> Result<LiveProjection, String> {
    project_log_with_labels(log, identity, Default::default())
}

fn project_log_with_labels(
    log: LogFrom,
    identity: &CursorIdentity,
    labels: crate::store_awaits::Labels,
) -> Result<LiveProjection, String> {
    let mut projection = LiveProjection {
        control: StoreControl::at_checkpoint(
            &log.checkpoint.conversation,
            &log.checkpoint.operational,
            log.checkpoint.covers_through,
        )
        .with_labels(labels),
        last: None,
        step: StepReplay::default(),
        through: log.checkpoint.covers_through,
        last_stamp_position: 0,
    };
    for (at, (seq, record)) in log.records.iter().enumerate() {
        let next = log.records.get(at + 1).map(|(_, next)| next);
        projection.project(*seq, record, next, identity, false)?;
    }
    Ok(projection)
}

/// The cursor of the stream's last unit through seq `through`, starting from the log holding
/// `seq`: that log's last unit, else the newest earlier log's that has one, reading one log at a
/// time. `None` when the stream has no unit through `through`.
async fn last_unit(
    logs: &impl Logs,
    mut seq: u64,
    mut through: u64,
    identity: &CursorIdentity,
) -> Result<Option<Cursor>, String> {
    loop {
        let log = logs.log_holding(seq, through).await?;
        let covers = log.checkpoint.covers_through;
        if let Some(last) = project_log(log, identity)?.last {
            return Ok(Some(last));
        }
        if covers == 0 {
            return Ok(None);
        }
        (seq, through) = (covers, covers);
    }
}

/// The live projection's seed: the open log projected from its checkpoint through `head`, the
/// session's durable end, and the cursor of the stream's last unit through it.
async fn seed(
    logs: &impl Logs,
    head: u64,
    identity: &CursorIdentity,
) -> Result<LiveProjection, String> {
    seed_with_labels(logs, head, identity, Default::default()).await
}

async fn seed_with_labels(
    logs: &impl Logs,
    head: u64,
    identity: &CursorIdentity,
    labels: crate::store_awaits::Labels,
) -> Result<LiveProjection, String> {
    let log = logs.log_holding(head + 1, head).await?;
    let covers = log.checkpoint.covers_through;
    let mut projection = project_log_with_labels(log, identity, labels)?;
    projection.last = match projection.last {
        Some(last) => Some(last),
        None if covers == 0 => None,
        // The open log has no unit yet: the last one is in sealed history.
        None => last_unit(logs, covers, covers, identity).await?,
    };
    projection.through = head;
    Ok(projection)
}

/// The cursor of the last unit of `session`'s control stream, which `session.read` serves as its
/// `head`: a subscriber resuming from it gets exactly the units recorded after what the read
/// covered. `None` when the stream has no unit yet.
pub(crate) async fn last_cursor<B: SessionBackend>(
    session: &Session<B>,
) -> Result<Option<Cursor>, String> {
    let head = session.next_seq().saturating_sub(1);
    last_unit(session, head + 1, head, &CursorIdentity::of(session)).await
}

/// Seeds a live projection from `session`'s open log, as the actor does when it opens, and
/// returns the projector state's estimated memory (see [`StoreControl::held_bytes`]) and the
/// cursor of the stream's last unit. For the store actor's read-cost measure
/// (`store_actor::read_cost`) and `session-convert subscribe-cost`; the actor seeds in its own
/// task.
#[doc(hidden)]
pub async fn measure_seed<B: SessionBackend>(
    session: &Session<B>,
) -> Result<(usize, Option<Cursor>), String> {
    let head = session.next_seq().saturating_sub(1);
    let projection = seed(session, head, &CursorIdentity::of(session)).await?;
    Ok((projection.control.held_bytes(), projection.last))
}

/// Records a catch-up reads and projects at a time, so one attaching far back in a long session
/// holds one chunk of records, not its whole history. Tests use chunks of a few records, so every
/// catch-up they run crosses chunk boundaries.
#[cfg(not(test))]
const CATCH_UP_CHUNK: u64 = 4096;
#[cfg(test)]
const CATCH_UP_CHUNK: u64 = 3;

/// What a catch-up hands its subscriber, in order.
enum CatchUp {
    /// The units of one chunk past the attach point.
    Units(Vec<ControlEvent>),
    /// The catch-up reached the barrier.
    Done,
    /// The resume cursor names no unit of the record it names, as the session holds it.
    CursorExpired,
    Failed(String),
}

/// Replays `reader`'s records through `head` for an attach from `from`, from the start of the log
/// holding `start`, a chunk at a time, sending each chunk's units on `chunks`. A resume cursor is
/// checked before any unit goes: its record is the first the replay reaches. Stops when the
/// subscriber stops reading: before the log is read, and before each chunk, since a chunk that
/// holds nothing for the subscriber sends nothing that could fail.
#[allow(clippy::too_many_arguments)]
fn catch_up<R: SessionBackend>(
    runtime: &tokio::runtime::Handle,
    reader: &StoredRecords<R>,
    start: u64,
    head: u64,
    from: AttachFrom,
    identity: &CursorIdentity,
    labels: crate::store_awaits::Labels,
    chunks: &mpsc::Sender<CatchUp>,
) {
    let failed = |error: broca_session_store::session::SessionError| {
        CatchUp::Failed(format!("the session's records can't be read: {error:?}"))
    };
    if chunks.is_closed() {
        return;
    }
    // The log holding `start` is replayed from its checkpoint a chunk at a time, its records
    // before `start` included: they build the projection the units after it come from.
    let checkpoint = match runtime.block_on(reader.log_start(start)) {
        Ok(checkpoint) => checkpoint,
        Err(error) => {
            let _ = chunks.blocking_send(failed(error));
            return;
        }
    };
    let mut replayer = Replayer::new(&checkpoint, from, head, identity, labels);
    let mut through = replay_start(&checkpoint).saturating_sub(1);
    let mut checked = false;
    // Units of records before the cursor's: none pass a cursor attach's filter, so this stays
    // empty, yet none may go before the cursor is checked.
    let mut held = Vec::new();
    loop {
        if chunks.is_closed() {
            return;
        }
        let first = through + 1;
        through = head.min(through.saturating_add(CATCH_UP_CHUNK));
        let mut fed = match runtime.block_on(reader.replay_between(&checkpoint, first, through)) {
            Ok(records) => replayer.feed(records),
            Err(error) => {
                let _ = chunks.blocking_send(failed(error));
                return;
            }
        };
        let finished = through >= head;
        if finished {
            fed = fed.and_then(|mut units| {
                units.extend(replayer.finish()?);
                Ok(units)
            });
        }
        let units = match fed {
            Ok(units) => units,
            Err(error) => {
                let _ = chunks.blocking_send(CatchUp::Failed(error));
                return;
            }
        };
        // The cursor's record is projected once its successor is fed, so past it the check is
        // final; no unit is sent before it is.
        if !checked {
            if replayer.past(start) || finished {
                checked = true;
                if !replayer.cursor_valid() {
                    let _ = chunks.blocking_send(CatchUp::CursorExpired);
                    return;
                }
            } else {
                held.extend(units);
                continue;
            }
        }
        let units = if held.is_empty() {
            units
        } else {
            let mut all = std::mem::take(&mut held);
            all.extend(units);
            all
        };
        if !units.is_empty() && chunks.blocking_send(CatchUp::Units(units)).is_err() {
            return;
        }
        if finished {
            let _ = chunks.blocking_send(CatchUp::Done);
            return;
        }
    }
}

/// One subscriber: its catch-up through the barrier, then the live stream.
async fn subscriber<R: SessionBackend + Send + Sync + 'static>(
    attach: Attach<R>,
    sink: mpsc::Sender<Delivery>,
) -> Option<ParkedSubscription> {
    let mut resume = attach.from;
    let progress = Arc::clone(&attach.progress);
    let mode = attach.mode;
    subscriber_stream(attach, &sink, &mut resume).await;
    (progress.parking() && !sink.is_closed()).then_some(ParkedSubscription {
        sink,
        from: resume,
        mode,
    })
}

async fn subscriber_stream<R: SessionBackend + Send + Sync + 'static>(
    attach: Attach<R>,
    sink: &mpsc::Sender<Delivery>,
    resume: &mut AttachFrom,
) {
    let Attach {
        labels,
        from,
        head,
        rx,
        position,
        progress,
        reader,
        identity,
        display,
        publisher,
        cancel,
        live_replay,
        mode,
        ordered,
    } = attach;
    if let Some(replay) = live_replay {
        let replay = tokio::select! {
            _ = cancel.cancelled() => Err(SEED_FAILED.into()),
            _ = sink.closed() => return,
            replay = replay => replay.unwrap_or_else(|_| Err(SEED_FAILED.into())),
        };
        let units = match replay {
            Ok(units) => units,
            Err(error) => {
                // Closing the actor cancels subscribers too; still finish a queued attach with
                // the same error as a failed seed, without waiting on a closed or full sink.
                let _ = sink.try_send(Delivery::Error(error));
                return;
            }
        };
        for unit in units {
            if park::deliver_control(sink, &cancel, unit, resume)
                .await
                .is_break()
            {
                return;
            }
        }
    }
    // Cursor attaches read history; live attaches use only the projection's open-step snapshot.
    if !matches!(from, AttachFrom::Live) {
        let start = match from {
            AttachFrom::Live => head + 1,
            AttachFrom::Cursor(cursor) => cursor
                .position()
                .map_or(1, |position| position.wal_seq)
                .min(head + 1),
        };
        // The catch-up reads and projects on the blocking pool, off the runtime worker carrying
        // other sessions' streams; the read is driven there by the runtime's handle. It reads a
        // chunk at a time and hands each chunk's units over before reading on, so the first units
        // go out after one chunk, and a subscriber that leaves stops the reading.
        let read_identity = identity.clone();
        let runtime = tokio::runtime::Handle::current();
        let (chunks_tx, mut chunks) = mpsc::channel(1);
        let _reading = spawn_blocking(JobKind::Projection, move || {
            catch_up(
                &runtime,
                &reader,
                start,
                head,
                from,
                &read_identity,
                labels,
                &chunks_tx,
            )
        });
        loop {
            let chunk = tokio::select! {
                _ = cancel.cancelled() => return,
                _ = sink.closed() => return,
                chunk = chunks.recv() => chunk,
            };
            match chunk {
                Some(CatchUp::Units(units)) => {
                    for unit in units {
                        if park::deliver_control(sink, &cancel, Arc::new(unit), resume)
                            .await
                            .is_break()
                        {
                            return;
                        }
                    }
                }
                Some(CatchUp::Done) => break,
                Some(CatchUp::CursorExpired) => {
                    let _ = deliver(sink, &cancel, Delivery::CursorExpired).await;
                    return;
                }
                Some(CatchUp::Failed(error)) => {
                    let _ = deliver(sink, &cancel, Delivery::Error(error)).await;
                    return;
                }
                None => {
                    let error = "the catch-up task failed".to_owned();
                    let _ = deliver(sink, &cancel, Delivery::Error(error)).await;
                    return;
                }
            }
        }
    }
    let from = match from {
        AttachFrom::Live => FromCursor::Start,
        AttachFrom::Cursor(cursor) => cursor,
    };
    let mut tail = LiveTail {
        rx,
        queued: std::collections::VecDeque::new(),
        position,
        head,
        from,
    };
    // Control-only attaches never subscribe to the display ring or build its snapshot.
    let mut display_rx = if let Some(display) = display {
        if let Some(ordered) = ordered {
            ordered_stream(
                tail, ordered, &display, &publisher, sink, &cancel, resume, &progress,
            )
            .await;
            return;
        }
        let (rx, snapshot) = display.subscribe_snapshot();
        for event in snapshot {
            if event.delta().is_some()
                && tail
                    .before_display(&publisher, sink, &cancel, resume)
                    .await
                    .is_break()
            {
                return;
            }
            if deliver(sink, &cancel, Delivery::Display(Arc::new(event)))
                .await
                .is_break()
            {
                return;
            }
        }
        Some(rx)
    } else {
        None
    };
    progress.reached(tail.position);
    loop {
        tokio::select! {
            // A queued read-policy change must reach the forwarder before another display delta.
            biased;
            _ = cancel.cancelled() => return,
            _ = sink.closed() => return,
            item = tail.recv() => {
                if mode == SubscribeMode::Control && matches!(item, Ok(LiveItem::Detach)) {
                    // This is a loss of history continuity, not display ring lag.
                    let gap = broca_protocol::DisplayEvent::DisplayGap { dropped: 0 };
                    let _ = deliver(sink, &cancel, Delivery::Display(Arc::new(gap))).await;
                    return;
                }
                if tail.handle(item, sink, &cancel, resume).await.is_break() {
                    return;
                }
                progress.reached(tail.position);
            },
            event = async { display_rx.as_mut().unwrap().recv().await }, if display_rx.is_some() => match event {
                Ok(event) => {
                    if event.delta().is_some()
                        && tail.before_display(&publisher, sink, &cancel, resume).await.is_break()
                    {
                        return;
                    }
                    if deliver(sink, &cancel, Delivery::Display(event)).await.is_break() {
                        return;
                    }
                    progress.reached(tail.position);
                }
                // Display is lossy: a gap is reported in band, never a detach.
                Err(broadcast::error::RecvError::Lagged(dropped)) => {
                    let gap = broca_protocol::display::DisplayEvent::DisplayGap { dropped };
                    if deliver(sink, &cancel, Delivery::Display(Arc::new(gap))).await.is_break() {
                        return;
                    }
                }
                Err(broadcast::error::RecvError::Closed) => display_rx = None,
            }
        }
    }
}

/// The most ordered display events a subscriber holds that wait for the control events published
/// before them. One more, or falling behind the ring, drops them all for a recovery (see
/// [`OrderedQueue::recover`]).
const ORDERED_QUEUE: usize = crate::fanout::DISPLAY_RING_CAPACITY;

/// The most ordered display events a subscriber takes off the ring between two deliveries.
const ORDERED_INTAKE: usize = 64;

/// The live stream of a subscriber that opted in to block order: the control lane and the
/// ordered display lane, merged by the position each display event was published at. A display
/// event goes out once every control item published before it has, and before every control item
/// published after it; within one position, display goes first. So an announcement or a word
/// never comes after the `message_finished` of its message, nor before the control events that
/// preceded it. `ordered` is the display lane registered at the attach point (with the replay
/// taken there), or once the session's projection is seeded. When the subscriber falls behind on
/// the display lane it drops what it holds and takes one recovery: a gap, a reset and the live
/// state at the head, which goes out once the control events before the head have.
#[allow(clippy::too_many_arguments)]
async fn ordered_stream(
    mut tail: LiveTail,
    ordered: OrderedAttach,
    display: &DisplaySender,
    publisher: &Mutex<Publisher>,
    sink: &mpsc::Sender<Delivery>,
    cancel: &CancellationToken,
    resume: &mut AttachFrom,
    progress: &Progress,
) {
    use broadcast::error::{RecvError, TryRecvError};
    let mut queue = OrderedQueue::default();
    let mut display_rx = match ordered {
        OrderedAttach::Ready(rx, replay, epoch) => {
            queue.epoch = epoch;
            queue.opening(tail.position, replay);
            rx
        }
        OrderedAttach::AfterSeeding => {
            let settled = Arc::clone(&publisher.lock().unwrap().seed_settled);
            loop {
                let notified = settled.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                {
                    let publisher = publisher.lock().unwrap();
                    if matches!(publisher.live, Live::Seeded(_)) {
                        queue.epoch = display.ordered_epoch();
                        let (rx, replay) = display.subscribe_ordered_snapshot();
                        queue.opening(publisher.ring.position(), replay);
                        break rx;
                    }
                }
                // Control events go on while the seeding runs.
                let item = match tail.queued.pop_front() {
                    Some(item) => item,
                    None => tokio::select! {
                        biased;
                        _ = cancel.cancelled() => return,
                        _ = sink.closed() => return,
                        () = &mut notified => continue,
                        item = tail.rx.recv() => item,
                    },
                };
                if tail.handle(item, sink, cancel, resume).await.is_break() {
                    return;
                }
            }
        }
    };
    let mut display_open = true;
    loop {
        // A control item ready now is taken before the display events are read: every display
        // event published before it is on the ring by then.
        let control = match tail.queued.pop_front() {
            Some(item) => Some(item),
            None => match tail.rx.try_recv() {
                Ok(item) => Some(Ok(item)),
                Err(TryRecvError::Empty) => None,
                Err(TryRecvError::Lagged(dropped)) => Some(Err(RecvError::Lagged(dropped))),
                Err(TryRecvError::Closed) => Some(Err(RecvError::Closed)),
            },
        };
        // The live state it showed was replaced (a revert): the subscriber recovers from the
        // new one.
        if display.ordered_epoch() != queue.epoch {
            display_rx = queue.recover(0, display, publisher);
        }
        // At most a turn's worth of events is taken before the next delivery, and none after a
        // recovery, whose replay covers everything published before it: a producer that keeps
        // refilling the ring never holds a ready control back.
        let mut taken = 0;
        while display_open && taken < ORDERED_INTAKE {
            match display_rx.try_recv() {
                Ok(item) => {
                    taken += 1;
                    if !queue.push(item) {
                        display_rx = queue.recover(1, display, publisher);
                        break;
                    }
                }
                Err(TryRecvError::Empty) => break,
                Err(TryRecvError::Lagged(dropped)) => {
                    display_rx = queue.recover(dropped, display, publisher);
                    break;
                }
                Err(TryRecvError::Closed) => display_open = false,
            }
        }
        if let Some(event) = queue.due(tail.position) {
            if let Some(item) = control {
                tail.queued.push_front(item);
            }
            if deliver(sink, cancel, Delivery::Display(event))
                .await
                .is_break()
            {
                return;
            }
            if !queue.in_opening() {
                progress.reached(tail.position);
            }
            continue;
        }
        if let Some(item) = control {
            if tail.handle(item, sink, cancel, resume).await.is_break() {
                return;
            }
            if !queue.in_opening() {
                progress.reached(tail.position);
            }
            continue;
        }
        tokio::select! {
            biased;
            _ = cancel.cancelled() => return,
            _ = sink.closed() => return,
            item = tail.rx.recv() => tail.queued.push_back(item),
            item = display_rx.recv(), if display_open => match item {
                Ok(item) => {
                    if !queue.push(item) {
                        display_rx = queue.recover(1, display, publisher);
                    }
                }
                Err(RecvError::Lagged(dropped)) => {
                    display_rx = queue.recover(dropped, display, publisher);
                }
                Err(RecvError::Closed) => display_open = false,
            },
        }
    }
}

/// An ordered subscriber's display events waiting to go out: at most one recovery, then the
/// events published after it, each with the control position it goes out after.
#[derive(Default)]
struct OrderedQueue {
    /// The recovery (or the opening replay), with the position it was taken at.
    recovery: Option<(
        u64,
        std::collections::VecDeque<broca_protocol::DisplayEvent>,
    )>,
    /// The recovery is the opening replay, which the subscriber must get before it counts as
    /// caught up.
    opening: bool,
    /// The epoch of the live state the subscriber's replay came from (see
    /// [`DisplaySender::ordered_epoch`]).
    epoch: u64,
    events: std::collections::VecDeque<OrderedItem>,
}

impl OrderedQueue {
    /// The opening replay, taken at position `at`.
    fn opening(&mut self, at: u64, replay: Vec<broca_protocol::DisplayEvent>) {
        self.recovery = Some((at, replay.into()));
        self.opening = true;
    }

    /// Whether the opening replay hasn't all gone out yet.
    fn in_opening(&self) -> bool {
        self.opening && self.recovery.is_some()
    }

    /// Queues an event off the ring; `false` when the queue is full and must recover.
    fn push(&mut self, item: OrderedItem) -> bool {
        if self.events.len() >= ORDERED_QUEUE {
            return false;
        }
        self.events.push_back(item);
        true
    }

    /// The subscriber fell behind, losing `dropped` events: every queued event is dropped, and
    /// one recovery replaces any earlier one: a gap, then a reset and the live state at the head,
    /// taken under the publication lock together with a fresh receiver, which gets every event
    /// published after it. A message the recovery leaves out finished before the head: the
    /// subscriber still gets its finish, and no announcement after it.
    fn recover(
        &mut self,
        dropped: u64,
        display: &DisplaySender,
        publisher: &Mutex<Publisher>,
    ) -> broadcast::Receiver<OrderedItem> {
        let (rx, replay, head) = {
            let publisher = publisher.lock().unwrap();
            self.epoch = display.ordered_epoch();
            let (rx, replay) = display.subscribe_ordered_snapshot();
            (rx, replay, publisher.ring.position())
        };
        let mut recovery = std::collections::VecDeque::with_capacity(replay.len() + 1);
        recovery.push_back(broca_protocol::DisplayEvent::DisplayGap { dropped });
        recovery.extend(replay);
        self.events.clear();
        self.recovery = Some((head, recovery));
        rx
    }

    /// The next event, when it may go out once control position `delivered` is given.
    fn due(&mut self, delivered: u64) -> Option<Arc<broca_protocol::DisplayEvent>> {
        if let Some((at, recovery)) = &mut self.recovery {
            if *at > delivered {
                return None;
            }
            let event = recovery.pop_front();
            if recovery.is_empty() {
                self.recovery = None;
                self.opening = false;
            }
            if let Some(event) = event {
                return Some(Arc::new(event));
            }
        }
        if self
            .events
            .front()
            .is_none_or(|(position, _)| *position > delivered)
        {
            return None;
        }
        self.events.pop_front().map(|(_, event)| event)
    }
}

struct LiveTail {
    rx: broadcast::Receiver<LiveItem>,
    /// Control items taken off the ring ahead of handling them (only for a subscriber that
    /// opted in to block order), handled before anything still on the ring.
    queued: std::collections::VecDeque<Result<LiveItem, broadcast::error::RecvError>>,
    position: u64,
    head: u64,
    from: FromCursor,
}

impl LiveTail {
    /// The next control item: a queued one first, then the ring's.
    async fn recv(&mut self) -> Result<LiveItem, broadcast::error::RecvError> {
        match self.queued.pop_front() {
            Some(item) => item,
            None => self.rx.recv().await,
        }
    }

    async fn handle(
        &mut self,
        item: Result<LiveItem, broadcast::error::RecvError>,
        sink: &mpsc::Sender<Delivery>,
        cancel: &CancellationToken,
        resume: &mut AttachFrom,
    ) -> std::ops::ControlFlow<()> {
        use std::ops::ControlFlow;
        match item {
            Ok(LiveItem::Unit(event)) => {
                // A unit at or before the attach barrier came with the catch-up.
                if deliver_from_ring(event.0, self.head, self.from) {
                    park::deliver_control(sink, cancel, event, resume).await?;
                }
            }
            Ok(LiveItem::AdmissionChanged) => {
                deliver(sink, cancel, Delivery::AdmissionChanged).await?
            }
            Ok(LiveItem::Detach) | Err(broadcast::error::RecvError::Lagged(_)) => {
                let _ = deliver(sink, cancel, Delivery::Detached).await;
                return ControlFlow::Break(());
            }
            Err(broadcast::error::RecvError::Closed) => return ControlFlow::Break(()),
        }
        self.position += 1;
        ControlFlow::Continue(())
    }

    /// Once a display delta exists, its step's apply (if any) is already durable. Drain up to
    /// the stamp's control, even if a snapshot or a pending seal replay made the display delta
    /// available before the subscriber caught up with that control.
    async fn before_display(
        &mut self,
        publisher: &Mutex<Publisher>,
        sink: &mpsc::Sender<Delivery>,
        cancel: &CancellationToken,
        resume: &mut AttachFrom,
    ) -> std::ops::ControlFlow<()> {
        use std::ops::ControlFlow;
        let settled = Arc::clone(&publisher.lock().unwrap().seed_settled);
        let through = loop {
            let notified = settled.notified();
            {
                let publisher = publisher.lock().unwrap();
                match &publisher.live {
                    Live::Seeded(projection) => break projection.last_stamp_position,
                    Live::Unseeded => break publisher.ring.position(),
                    Live::Seeding { waiting, .. } => {
                        // The attach already covers the seed's history. Only plan boundaries
                        // in the unpublished tail could be missing from the control stream.
                        if !waiting
                            .iter()
                            .any(|(_, records)| records.iter().any(plan_display_boundary))
                        {
                            break 0;
                        }
                    }
                }
            }
            tokio::select! {
                _ = notified => {},
                _ = cancel.cancelled() => return ControlFlow::Break(()),
                _ = sink.closed() => return ControlFlow::Break(()),
            }
        };
        while self.position < through {
            let item = tokio::select! {
                item = self.recv() => item,
                _ = cancel.cancelled() => return ControlFlow::Break(()),
                _ = sink.closed() => return ControlFlow::Break(()),
            };
            self.handle(item, sink, cancel, resume).await?;
        }
        ControlFlow::Continue(())
    }
}

#[cfg(test)]
mod tests;

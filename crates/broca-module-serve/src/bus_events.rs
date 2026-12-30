//! Run events from session writers into the outbox, and the asynchronous ck-bus claim-check
//! publisher that drains it.

use async_trait::async_trait;
use broca_module::{
    serve::{ServeHandler, StatusResponse},
    LineageRegistry,
};
use broca_protocol::{
    run_events::{RunEvent, RunEventDetail},
    send_states::SendStateNotice,
    BindIdentity,
};
use broca_session_store::session::AppendWait;
use broca_store::{
    bus_events::{
        next_publication, BusPublisher, DrainResult, Metrics, OutboxBatches, RunEventBatch,
        RunEventStore,
    },
    StoreError,
};
use cortexkit_bus_naming::AccountNames;
use std::{
    collections::{HashMap, HashSet, VecDeque},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex, OnceLock,
    },
    time::Duration,
};
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

static METRICS: OnceLock<Arc<Metrics>> = OnceLock::new();

/// Whether this process started the publisher. Settings no longer disable run events; health
/// distinguishes a running publisher from one that has had nothing to send.
static ENABLED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Whether the enabled publisher is actually doing its work, as opposed to merely running.
///
/// The counters in [`Metrics`] only move once events reach the outbox, so a publisher that is
/// stuck before that point reads exactly like an idle one: every number zero while runs flow.
/// These readings separate the stages: batches waiting with none recorded means events never
/// reach the outbox; a loop age that keeps growing means one pass of the loop is stuck.
struct Liveness {
    /// Whether the machine account is known, which is what recording events waits for.
    account_known: std::sync::atomic::AtomicBool,
    /// When the loop last began a pass, on `broca_diagnostics`' monotonic clock; zero before the
    /// first pass.
    pass_started_ms: AtomicU64,
    /// Batches of run events from sessions in the session store recorded in the outbox.
    store_batches_recorded: AtomicU64,
    /// Batches of them waiting to be recorded, because the machine account isn't known yet or
    /// recording failed. A count that stays above zero means none reach the outbox.
    store_batches_waiting: AtomicU64,
    /// Batches of them dropped because too many were waiting.
    store_batches_dropped: AtomicU64,
    /// Batches of send state notices dropped because too many were waiting for the account.
    send_state_batches_dropped: AtomicU64,
    /// Batches of route facts dropped because too many were waiting for the account.
    route_fact_batches_dropped: AtomicU64,
}

impl Liveness {
    const fn new() -> Self {
        Self {
            account_known: std::sync::atomic::AtomicBool::new(false),
            pass_started_ms: AtomicU64::new(0),
            store_batches_recorded: AtomicU64::new(0),
            store_batches_waiting: AtomicU64::new(0),
            store_batches_dropped: AtomicU64::new(0),
            send_state_batches_dropped: AtomicU64::new(0),
            route_fact_batches_dropped: AtomicU64::new(0),
        }
    }

    fn pass_started(&self) {
        self.pass_started_ms
            .store(broca_diagnostics::now_ms(), Ordering::Relaxed);
    }
}

static LIVENESS: Liveness = Liveness::new();

pub fn health() -> serde_json::Value {
    let mut snapshot = METRICS
        .get()
        .map(|m| m.snapshot())
        .unwrap_or_else(|| Metrics::default().snapshot());
    if let Some(fields) = snapshot.as_object_mut() {
        fields.insert(
            "enabled".into(),
            serde_json::Value::Bool(ENABLED.load(Ordering::Relaxed)),
        );
        let count = |value: &AtomicU64| serde_json::Value::from(value.load(Ordering::Relaxed));
        fields.insert(
            "bus_account_known".into(),
            serde_json::Value::Bool(LIVENESS.account_known.load(Ordering::Relaxed)),
        );
        fields.insert(
            "bus_store_batches_recorded".into(),
            count(&LIVENESS.store_batches_recorded),
        );
        fields.insert(
            "bus_store_batches_waiting".into(),
            count(&LIVENESS.store_batches_waiting),
        );
        fields.insert(
            "bus_store_batches_dropped".into(),
            count(&LIVENESS.store_batches_dropped),
        );
        fields.insert(
            "bus_send_state_batches_dropped".into(),
            count(&LIVENESS.send_state_batches_dropped),
        );
        fields.insert(
            "bus_route_fact_batches_dropped".into(),
            count(&LIVENESS.route_fact_batches_dropped),
        );
        // Milliseconds since the loop began its latest pass. A running loop begins one every
        // quarter second, so a value that keeps growing means a pass is stuck. Null when no
        // loop has started.
        let started = LIVENESS.pass_started_ms.load(Ordering::Relaxed);
        fields.insert(
            "bus_loop_pass_age_ms".into(),
            (started != 0)
                .then(|| broca_diagnostics::now_ms().saturating_sub(started))
                .into(),
        );
    }
    snapshot
}

/// The run events of sessions kept in the session store (see [`broca_module::store_run_events`]),
/// on their way to the outbox.
///
/// A session's writer hands each durable batch's events here, and its append returns once they are
/// recorded in the outbox. So a run's `run.ended` is in the outbox before its end can retire the
/// session's recovery registration, and a crash can lose it only between the barrier and that
/// write. Recording needs the machine account, which is known once the bus has connected; until
/// then the events wait here, in order, and the publisher's loop records them. Once any wait,
/// later ones queue behind them, keeping each session's order.
///
/// The outbox is in a database with one connection, which other parts of the module use too, and
/// a commit there takes tens of milliseconds. So no session writes it on its own thread, which
/// other sessions share: one job off the async threads commits what every session has handed over
/// since the commit before it.
pub struct StoreRunEvents {
    recorder: Arc<Recorder>,
    /// Each session's epoch and the seq of its last durable record, which a `run.progress`
    /// beat carries as its `seq`.
    positions: Mutex<HashMap<BindIdentity, (String, u64)>>,
}

/// What waits for the outbox, and the store it goes to.
struct Recorder {
    store: Arc<dyn RunEventStore>,
    waiting: Mutex<Waiting>,
    #[cfg(test)]
    commits: std::sync::atomic::AtomicUsize,
}

/// Route facts, each its event id and its event body.
type RouteFacts = Vec<(String, Vec<u8>)>;

/// The most batches of each kind that wait for the account. Past it the oldest are dropped: a
/// module that can't reach the bus for that long has readers on their fallback polls already.
const STORE_EVENTS_WAITING_CAP: usize = 10_000;

/// The most batches of each kind that one commit records, so that a long backlog doesn't hold the
/// connection for as long as it takes.
const BATCHES_PER_COMMIT: usize = 256;

/// What waits to be recorded.
#[derive(Default)]
struct Waiting {
    run_events: Line<RunEventBatch>,
    /// Send state notices (see [`broca_module::store_send_states`]), each with the module it is
    /// for.
    send_states: Line<Vec<(String, SendStateNotice)>>,
    /// Route facts the ends of routed runs owe routing (see [`broca_module::store_run_events`]).
    route_facts: Line<RouteFacts>,
    /// A job records them, and goes on until none wait.
    recording: bool,
}

impl Waiting {
    fn is_empty(&self) -> bool {
        self.run_events.batches.is_empty()
            && self.send_states.batches.is_empty()
            && self.route_facts.batches.is_empty()
    }
}

/// Batches of one kind, oldest first.
struct Line<T> {
    batches: VecDeque<HandedOver<T>>,
    /// How many batches before them the job has taken out to record.
    taken: usize,
}

struct HandedOver<T> {
    batch: T,
    /// The append that handed the batch over waits until this is dropped.
    waits: Option<oneshot::Sender<()>>,
}

impl<T> Default for Line<T> {
    fn default() -> Self {
        Self {
            batches: VecDeque::new(),
            taken: 0,
        }
    }
}

impl<T> Line<T> {
    /// Queues `batch` behind the rest: `true` when the oldest still queued was dropped to stay
    /// within [`STORE_EVENTS_WAITING_CAP`]. The batches the job has taken out count toward it.
    fn push(&mut self, batch: T, waits: Option<oneshot::Sender<()>>) -> bool {
        let dropped = self.batches.len() + self.taken >= STORE_EVENTS_WAITING_CAP
            && self.batches.pop_front().is_some();
        self.batches.push_back(HandedOver { batch, waits });
        dropped
    }

    /// Takes out what the next commit records.
    fn take(&mut self) -> (Vec<T>, Vec<oneshot::Sender<()>>) {
        let count = self.batches.len().min(BATCHES_PER_COMMIT);
        self.taken = count;
        let mut waits = Vec::new();
        let batches = self
            .batches
            .drain(..count)
            .map(|handed| {
                waits.extend(handed.waits);
                handed.batch
            })
            .collect();
        (batches, waits)
    }

    /// Puts back what was taken out and not recorded, and lets every append that waits go on.
    fn put_back(&mut self, left: Vec<T>) {
        self.taken = 0;
        for handed in &mut self.batches {
            handed.waits = None;
        }
        for batch in left.into_iter().rev() {
            self.batches.push_front(HandedOver { batch, waits: None });
        }
    }
}

/// The one job that records what waits. Dropped before it finished (the store refused a batch or
/// doesn't know the account, the runtime stops, or a write panics), it leaves what it didn't
/// record for the publisher's next pass.
struct Job {
    recorder: Arc<Recorder>,
    taken: OutboxBatches,
    /// The appends that wait for `taken`.
    waits: Vec<oneshot::Sender<()>>,
    finished: bool,
}

impl Job {
    fn new(recorder: &Arc<Recorder>) -> Self {
        Self {
            recorder: Arc::clone(recorder),
            taken: OutboxBatches::default(),
            waits: Vec::new(),
            finished: false,
        }
    }

    /// Records what waits, oldest first, until nothing does: `false` while the account isn't
    /// known or a recording failed, leaving the rest waiting.
    fn run(mut self) -> bool {
        while self.take() {
            #[cfg(test)]
            self.recorder.commits.fetch_add(1, Ordering::SeqCst);
            let events = self.taken.run_events.len();
            let recorded = self
                .recorder
                .store
                .record_batches(&mut self.taken, now_ms());
            LIVENESS.store_batches_recorded.fetch_add(
                (events - self.taken.run_events.len()) as u64,
                Ordering::Relaxed,
            );
            match recorded {
                Ok(true) => self.waits.clear(),
                Ok(false) => return false,
                Err(error) => {
                    tracing::warn!(
                        target: "bus",
                        %error,
                        "could not record waiting entries; retrying on the next pass",
                    );
                    return false;
                }
            }
        }
        self.finished = true;
        true
    }

    /// Takes out what the next commit records. With nothing left the job is over, which the lock
    /// makes one step with finding that out: a batch handed over later starts the next job.
    fn take(&mut self) -> bool {
        let mut waiting = self.recorder.waiting.lock().unwrap();
        let (run_events, for_events) = waiting.run_events.take();
        let (send_states, for_sends) = waiting.send_states.take();
        let (route_facts, for_facts) = waiting.route_facts.take();
        let any = !(run_events.is_empty() && send_states.is_empty() && route_facts.is_empty());
        waiting.recording = any;
        if !any {
            LIVENESS.store_batches_waiting.store(0, Ordering::Relaxed);
        }
        self.taken = OutboxBatches {
            run_events,
            send_states,
            route_facts,
        };
        self.waits = for_events;
        self.waits.extend(for_sends);
        self.waits.extend(for_facts);
        any
    }
}

impl Drop for Job {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        let Ok(mut waiting) = self.recorder.waiting.lock() else {
            return;
        };
        let left = std::mem::take(&mut self.taken);
        waiting.run_events.put_back(left.run_events);
        waiting.send_states.put_back(left.send_states);
        waiting.route_facts.put_back(left.route_facts);
        waiting.recording = false;
        LIVENESS
            .store_batches_waiting
            .store(waiting.run_events.batches.len() as u64, Ordering::Relaxed);
    }
}

impl Recorder {
    /// Hands `batch` to the line that `line` picks. A batch dropped to make room is counted in
    /// `dropped` and logged with its `kind`. Returns what the append waits for, unless the batch
    /// is left to the publisher's loop.
    fn hand_over<T>(
        self: &Arc<Self>,
        line: fn(&mut Waiting) -> &mut Line<T>,
        batch: T,
        kind: &'static str,
        dropped: &AtomicU64,
    ) -> Option<AppendWait> {
        let mut waiting = self.waiting.lock().unwrap();
        // With batches waiting and no job, the last one failed or the account isn't known: the
        // publisher's loop tries again.
        let starts = !waiting.recording && waiting.is_empty();
        waiting.recording |= starts;
        let recording = waiting.recording;
        let line = line(&mut waiting);
        // Behind a backlog, the append would wait for all of it.
        let soon = recording && line.batches.len() < BATCHES_PER_COMMIT;
        let (waits, recorded) = soon.then(oneshot::channel).unzip();
        if line.push(batch, waits) {
            dropped.fetch_add(1, Ordering::Relaxed);
            tracing::warn!(target: "bus", kind, "too many batches wait for the bus; dropping the oldest");
        }
        if !recording {
            LIVENESS
                .store_batches_waiting
                .store(waiting.run_events.batches.len() as u64, Ordering::Relaxed);
        }
        drop(waiting);
        if starts {
            let job = Job::new(self);
            broca_diagnostics::spawn_blocking(broca_diagnostics::JobKind::StoreWrite, move || {
                job.run()
            });
        }
        let recorded = recorded?;
        Some(Box::pin(async move {
            // The job drops its end, whether the batch is recorded or left to the loop.
            let _ = recorded.await;
        }))
    }

    /// Records the batches waiting, unless a job does already: `false` when it leaves some.
    fn record_waiting(self: &Arc<Self>) -> bool {
        {
            let mut waiting = self.waiting.lock().unwrap();
            if waiting.recording || waiting.is_empty() {
                return !waiting.recording;
            }
            waiting.recording = true;
        }
        Job::new(self).run()
    }
}

impl StoreRunEvents {
    pub fn new(store: Arc<dyn RunEventStore>) -> Arc<Self> {
        Arc::new(Self {
            recorder: Arc::new(Recorder {
                store,
                waiting: Mutex::default(),
                #[cfg(test)]
                commits: Default::default(),
            }),
            positions: Mutex::default(),
        })
    }

    /// The session's epoch and last durable seq, while its writer has told one.
    fn position(&self, session: &BindIdentity) -> Option<(String, u64)> {
        self.positions.lock().unwrap().get(session).cloned()
    }

    /// Forgets the positions of sessions with no run in flight, which no beat names.
    fn keep_positions(&self, active: &HashSet<BindIdentity>) {
        self.positions
            .lock()
            .unwrap()
            .retain(|session, _| active.contains(session));
    }
}

impl broca_module::store_send_states::SendStateSink for StoreRunEvents {
    fn durable(
        &self,
        _session: &BindIdentity,
        changes: Vec<broca_module::store_send_states::SendStateChange>,
    ) -> Option<AppendWait> {
        let changes: Vec<(String, SendStateNotice)> = changes
            .into_iter()
            .map(|change| (change.sender, change.notice))
            .collect();
        self.recorder.hand_over(
            |waiting| &mut waiting.send_states,
            changes,
            "send state notices",
            &LIVENESS.send_state_batches_dropped,
        )
    }
}

impl crate::route_facts::RouteFactOutbox for StoreRunEvents {
    fn settle(&self, fact_id: &str) {
        if let Err(error) = self.recorder.store.settle_route_fact(fact_id, now_ms()) {
            tracing::warn!(target: "bus", %error, fact_id, "could not settle a stored route fact; the drain will publish it, and routing applies it once");
        }
    }
}

impl broca_module::store_run_events::RunEventSink for StoreRunEvents {
    fn routed_ends(
        &self,
        _session: &BindIdentity,
        ends: Vec<broca_module::store_run_events::RoutedRunEnd>,
    ) -> Option<AppendWait> {
        let facts: RouteFacts = ends
            .into_iter()
            .filter_map(|end| {
                let params = crate::account_routing::run_finished_body(
                    &end.event_id,
                    &end.admission_id,
                    &end.run_id,
                    end.reason,
                    None,
                );
                match crate::route_facts::fact_body(crate::account_routing::ACCOUNT_OBSERVE_OP, &params) {
                    Ok(body) => Some((end.event_id, body)),
                    Err(error) => {
                        tracing::warn!(target: "bus", %error, run_id = end.run_id, "a routed run's end report can't be stored as a route fact");
                        None
                    }
                }
            })
            .collect();
        if facts.is_empty() {
            return None;
        }
        self.recorder.hand_over(
            |waiting| &mut waiting.route_facts,
            facts,
            "route facts",
            &LIVENESS.route_fact_batches_dropped,
        )
    }

    fn durable(
        &self,
        session: &BindIdentity,
        epoch: &str,
        through: u64,
        events: Vec<RunEvent>,
    ) -> Option<AppendWait> {
        self.positions
            .lock()
            .unwrap()
            .insert(session.clone(), (epoch.to_owned(), through));
        if events.is_empty() {
            return None;
        }
        let batch = RunEventBatch {
            session: session.clone(),
            epoch: epoch.to_owned(),
            events,
        };
        self.recorder.hand_over(
            |waiting| &mut waiting.run_events,
            batch,
            "run events",
            &LIVENESS.store_batches_dropped,
        )
    }
}

/// A transport connection with its machine account and next credential refresh deadline.
pub struct BusConnection {
    pub publisher: Arc<dyn BusPublisher>,
    pub account: AccountNames,
    pub refresh_at_ms: u64,
}

#[async_trait]
pub trait BusConnector: Send + Sync {
    async fn connect(&self) -> Result<BusConnection, String>;
    async fn compaction_consumer(
        &self,
    ) -> Result<Box<dyn cortexkit_bus_trait::StreamCursor>, String> {
        Err("compaction bus consumer unavailable".into())
    }
}

pub fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .try_into()
        .unwrap_or(u64::MAX)
}

/// Longest a single pass of the publisher loop spends publishing from the outbox.
const DRAIN_SLICE: Duration = Duration::from_millis(200);

/// Runs `work` on `store` off the async threads: it waits for a connection that every other user
/// of the database takes too, and a write waits for the drive.
async fn off_runtime<T: Send + 'static>(
    store: &Arc<dyn RunEventStore>,
    kind: broca_diagnostics::JobKind,
    work: impl FnOnce(&dyn RunEventStore) -> Result<T, StoreError> + Send + 'static,
) -> Result<T, StoreError> {
    let store = Arc::clone(store);
    broca_diagnostics::spawn_blocking(kind, move || work(store.as_ref()))
        .await
        .map_err(|error| StoreError::BusEvent(format!("the outbox task failed: {error}")))?
}

/// Publishes the next publication in `store` through `bus`, if there is one.
async fn publish_next(
    store: &Arc<dyn RunEventStore>,
    bus: &dyn BusPublisher,
) -> Result<DrainResult, StoreError> {
    let now = now_ms();
    let next = off_runtime(store, broca_diagnostics::JobKind::StoreRead, move |store| {
        next_publication(store, now)
    });
    let Some(event) = next.await? else {
        return Ok(DrainResult::Empty);
    };
    match bus.publish(&event).await {
        Ok(receipt) => {
            let acknowledged =
                move |store: &dyn RunEventStore| store.acknowledge_bus_event(&event, receipt, now);
            off_runtime(store, broca_diagnostics::JobKind::StoreWrite, acknowledged).await?;
            Ok(DrainResult::Published)
        }
        Err(_) => {
            store
                .bus_metrics()
                .bus_publish_failures
                .fetch_add(1, Ordering::Relaxed);
            Ok(DrainResult::Retry)
        }
    }
}

pub struct Service {
    pub store: Arc<dyn RunEventStore>,
    pub registry: LineageRegistry,
    pub connector: Arc<dyn BusConnector>,
    pub store_events: Arc<StoreRunEvents>,
    /// Ends the wait after a failed connection.
    pub try_again: Arc<tokio::sync::Notify>,
    pub stop: CancellationToken,
}

impl Service {
    pub fn spawn(self) -> tokio::task::JoinHandle<()> {
        let Self {
            store,
            registry,
            connector,
            store_events,
            try_again,
            stop,
        } = self;
        let _ = METRICS.set(store.bus_metrics_arc());
        ENABLED.store(true, Ordering::Relaxed);
        tokio::spawn(async move {
            let mut publisher = None;
            let mut account_known = false;
            let mut refresh_at_ms = 0;
            let mut retry_at = tokio::time::Instant::now();
            let mut backoff = Duration::from_secs(1);
            // Whether the stale backlog must be replaced with skip markers before the next
            // publish: set when a connection comes up and after a failed publish, which is
            // how an outage shows while a publisher is held.
            let mut skip_due = true;
            let mut progress = ProgressThrottle::default();
            let mut progress_at = tokio::time::Instant::now();
            let mut prune_at = tokio::time::Instant::now();
            let mut tick = tokio::time::interval(Duration::from_millis(250));
            loop {
                tokio::select! {
                    _ = stop.cancelled() => break,
                    _ = try_again.notified() => {
                        if publisher.is_none() {
                            retry_at = tokio::time::Instant::now();
                            backoff = Duration::from_secs(1);
                        }
                    }
                    _ = tick.tick() => {}
                }
                LIVENESS.pass_started();
                let now = now_ms();
                if publisher.is_none() && tokio::time::Instant::now() >= retry_at {
                    let result = async {
                        let connection = connector.connect().await?;
                        let account = &connection.account;
                        for name in [
                            "run.started",
                            "run.paused",
                            "run.ended",
                            "run.steer_consumed",
                            "run.progress",
                            broca_store::bus_events::SKIPPED_EVENT,
                        ] {
                            account
                                .event_subject("broca", name, 1)
                                .map_err(|_| "bus naming client refuses dotted run events")?;
                        }
                        let name = account.account().to_owned();
                        off_runtime(&store, broca_diagnostics::JobKind::StoreRead, move |store| {
                            store.enable_bus_events(&name).map_err(StoreError::BusEvent)
                        })
                        .await
                        .map_err(|error| error.to_string())?;
                        if !account_known {
                            tracing::info!(target: "bus", account = account.account(), "run events armed: the machine account is known, so durable runs' events are now recorded and published");
                        }
                        account_known = true;
                        LIVENESS.account_known.store(true, Ordering::Relaxed);
                        refresh_at_ms = connection.refresh_at_ms;
                        Ok::<_, String>(connection.publisher)
                    }
                    .await;
                    match result {
                        // Once the account is known, events reach the outbox even while the
                        // broker is away, so a new connection only has to drain it.
                        Ok(connected) => {
                            publisher = Some(connected);
                            backoff = Duration::from_secs(1);
                            skip_due = true;
                        }
                        Err(_) => {
                            store
                                .bus_metrics()
                                .bus_publish_failures
                                .fetch_add(1, Ordering::Relaxed);
                            retry_at = tokio::time::Instant::now() + backoff;
                            backoff = (backoff * 2).min(Duration::from_secs(60));
                        }
                    }
                }
                if publisher.is_some() && now >= refresh_at_ms {
                    publisher = None;
                    retry_at = tokio::time::Instant::now();
                }
                if account_known {
                    let recorder = Arc::clone(&store_events.recorder);
                    let _ = broca_diagnostics::spawn_blocking(
                        broca_diagnostics::JobKind::StoreWrite,
                        move || recorder.record_waiting(),
                    )
                    .await;
                }
                if tokio::time::Instant::now() >= prune_at {
                    let s = store.clone();
                    let _ = broca_diagnostics::spawn_blocking(
                        broca_diagnostics::JobKind::StoreWrite,
                        move || s.prune_bus_events(now),
                    )
                    .await;
                    prune_at = tokio::time::Instant::now() + Duration::from_secs(60);
                }
                if let Some(bus) = publisher.as_ref() {
                    if skip_due && tokio::time::Instant::now() >= retry_at {
                        let s = store.clone();
                        match broca_diagnostics::spawn_blocking(
                            broca_diagnostics::JobKind::StoreWrite,
                            move || s.skip_stale_bus_events(now_ms()),
                        )
                        .await
                        {
                            Ok(Ok(summary)) => {
                                skip_due = false;
                                if summary.skipped > 0 {
                                    tracing::warn!(target: "bus", skipped = summary.skipped, sessions = summary.sessions, "queued run events older than two minutes are not published; one run.skipped marker per session stands in for them");
                                }
                            }
                            failed => {
                                // Publishing now could replay stale events, so the drain waits
                                // until the backlog has been replaced.
                                let error = match failed {
                                    Ok(Err(error)) => error.to_string(),
                                    _ => "the skip task stopped".to_string(),
                                };
                                tracing::warn!(target: "bus", %error, "could not replace the stale run event backlog; publishing waits");
                                retry_at = tokio::time::Instant::now() + backoff;
                                backoff = (backoff * 2).min(Duration::from_secs(60));
                            }
                        }
                    }
                    if !skip_due && tokio::time::Instant::now() >= retry_at {
                        // One sequential publisher preserves each run's record order through retries.
                        // A pass drains until the outbox is empty or its budget is spent, so a
                        // backlog clears at the broker's pace rather than a fixed count per pass.
                        let drain_started = tokio::time::Instant::now();
                        while drain_started.elapsed() < DRAIN_SLICE {
                            match publish_next(&store, bus.as_ref()).await {
                                Ok(DrainResult::Published) => {
                                    backoff = Duration::from_secs(1);
                                }
                                Ok(DrainResult::Empty) => break,
                                _ => {
                                    retry_at = tokio::time::Instant::now() + backoff;
                                    backoff = (backoff * 2).min(Duration::from_secs(60));
                                    skip_due = true;
                                    break;
                                }
                            }
                        }
                    }
                    if tokio::time::Instant::now() < progress_at {
                        continue;
                    }
                    progress_at = tokio::time::Instant::now() + Duration::from_secs(30);
                    let active = registry.active_event_sessions();
                    store_events.keep_positions(&active.iter().cloned().collect());
                    for session in active {
                        if let Ok(StatusResponse::Active { run_id, .. }) =
                            registry.status(&session).await
                        {
                            if let Ok(broca_wire::RunStatusResponse::Active {
                                step: Some(broca_wire::ReportedStep::Live(step)),
                                ..
                            }) = registry
                                .run_status(&session, broca_protocol::RunId(run_id.clone()))
                                .await
                            {
                                if step
                                    .liveness
                                    .phase
                                    .as_ref()
                                    .is_some_and(|phase| phase.as_str() == "running_tools")
                                    || !progress.due(&run_id, tokio::time::Instant::now())
                                {
                                    continue;
                                }
                                // A session beats at its last durable record.
                                let Some((epoch, seq)) = store_events.position(&session) else {
                                    continue;
                                };
                                if seq == 0 {
                                    continue;
                                }
                                let event = RunEvent {
                                    v: 1,
                                    session_ref: broca_core::session_refs::agent_session_ref(
                                        &session,
                                    ),
                                    run_id,
                                    seq,
                                    at_ms: now,
                                    detail: RunEventDetail::Progress {
                                        step: step.step_id.0,
                                        last_content_at_ms: step.last_content_at_ms,
                                        max_content_gap_ms: step.max_content_gap_ms,
                                    },
                                };
                                let kind = broca_diagnostics::JobKind::StoreWrite;
                                let retained = off_runtime(&store, kind, move |store| {
                                    store.retain_bus_progress(&session, &epoch, &event, now)
                                });
                                if let Ok(Some(event)) = retained.await {
                                    match bus.publish(&event).await {
                                        Ok(receipt) => {
                                            let _ = off_runtime(&store, kind, move |store| {
                                                store.acknowledge_bus_event(&event, receipt, now)
                                            })
                                            .await;
                                        }
                                        Err(_) => {
                                            store
                                                .bus_metrics()
                                                .bus_publish_failures
                                                .fetch_add(1, Ordering::Relaxed);
                                        }
                                    }
                                }
                            }
                        }
                    }
                    progress.prune();
                }
            }
        })
    }
}

#[derive(Default)]
struct ProgressThrottle(HashMap<String, tokio::time::Instant>);
impl ProgressThrottle {
    fn due(&mut self, run: &str, now: tokio::time::Instant) -> bool {
        if self
            .0
            .get(run)
            .is_some_and(|last| now.duration_since(*last) < Duration::from_secs(120))
        {
            return false;
        }
        self.0.insert(run.into(), now);
        true
    }
    fn prune(&mut self) {
        let now = tokio::time::Instant::now();
        self.0
            .retain(|_, last| now.duration_since(*last) < Duration::from_secs(240));
    }
}

#[cfg(test)]
use broca_store::SqliteStore;
#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    #[test]
    fn bus_event_consumer_declaration_names_the_message_bus() {
        use subc_protocol::manifest::ConsumerRole;
        assert!(crate::consumer_routes::ConsumerRoutes::default().with_bus_events().consumer_roles().iter().any(|role| matches!(role,ConsumerRole::ServiceClient {of} if of.iter().any(|id|id=="ckbus"))));
    }

    /// A session in the session store hands its run events to [`StoreRunEvents`]. Before the
    /// machine account is known they wait, in order; once it is, the first pass records them,
    /// and later ones are recorded as they arrive. Each is published with the id, subject and
    /// headers prefrontal checks.
    #[tokio::test]
    async fn store_run_events_wait_for_the_account_then_publish_in_order() {
        use broca_module::store_run_events::RunEventSink;
        use broca_protocol::RunFinishReason;
        use cortexkit_bus_trait::PublishReceipt;
        use sha2::Digest as _;
        let root = broca_test_support::scratch_root().join(format!("store-events-{}", now_ms()));
        std::fs::create_dir_all(&root).unwrap();
        let store = Arc::new(SqliteStore::open(root.join("run-index.db")).unwrap());
        let events = StoreRunEvents::new(store.clone());
        let session = BindIdentity::new(&root, "broca", "s1");
        let session_ref = broca_core::session_refs::agent_session_ref(&session);
        let event = |seq: u64, detail: RunEventDetail| RunEvent {
            v: 1,
            session_ref: session_ref.clone(),
            run_id: "r1".into(),
            seq,
            at_ms: now_ms(),
            detail,
        };
        let epoch = "0123456789abcdef0123456789abcdef";
        let left = events.durable(
            &session,
            epoch,
            2,
            vec![event(
                2,
                RunEventDetail::Started {
                    session: None,
                    start_mid: None,
                    system_mid: None,
                },
            )],
        );
        left.expect("the first batch finds out that the account isn't known")
            .await;
        assert!(events.durable(&session, epoch, 5, Vec::new()).is_none());
        assert!(
            store.pending_bus_event().unwrap().is_none(),
            "nothing is recorded before the account is known"
        );
        assert_eq!(events.position(&session), Some((epoch.to_owned(), 5)));
        store.enable_bus_events("box_test").unwrap();
        assert!(
            events.recorder.record_waiting(),
            "the account is known: nothing waits"
        );
        let recorded = events.durable(
            &session,
            epoch,
            9,
            vec![event(
                9,
                RunEventDetail::Ended {
                    terminal: RunFinishReason::Completed,
                    error_class: None,
                    structured_output: Some(
                        broca_protocol::run_events::StructuredOutputStatus::Absent,
                    ),
                },
            )],
        );
        recorded.expect("the append waits for its events").await;
        let mut published = Vec::new();
        while let Some(publication) = store.pending_bus_event().unwrap() {
            store
                .acknowledge_bus_event(&publication, PublishReceipt::new(1, false), now_ms())
                .unwrap();
            published.push(publication);
        }
        let shapes: Vec<_> = published
            .iter()
            .map(|p| {
                (
                    p.subject.clone(),
                    p.headers["kind"].clone(),
                    p.headers["run_id"].clone(),
                    p.headers["session_ref"].clone(),
                    p.headers["epoch"].clone(),
                    p.headers["seq"].clone(),
                )
            })
            .collect();
        assert_eq!(
            shapes,
            [
                (
                    "ck.box_test.event.broca.run.started.v1".to_owned(),
                    "run.started".to_owned(),
                    "r1".to_owned(),
                    session_ref.clone(),
                    epoch.to_owned(),
                    "2".to_owned(),
                ),
                (
                    "ck.box_test.event.broca.run.ended.v1".to_owned(),
                    "run.ended".to_owned(),
                    "r1".to_owned(),
                    session_ref.clone(),
                    epoch.to_owned(),
                    "9".to_owned(),
                ),
            ]
        );
        // The id prefrontal dedupes on: the SHA-256 of the JSON Canonicalization Scheme (RFC
        // 8785) encoding of `[epoch, run_id, seq, subject, null]`.
        for publication in &published {
            let seq: u64 = publication.headers["seq"].parse().unwrap();
            let key =
                serde_jcs::to_vec(&(epoch, "r1", seq, &publication.subject, None::<u64>)).unwrap();
            let expected: String = sha2::Sha256::digest(key)
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect();
            assert_eq!(publication.event_key, expected);
            // The stored body for this event key is what `run.event.get` serves: it belongs to
            // the session that wrote it and matches the digest the bus message carried.
            let (owner, body) = store
                .get_bus_event(&publication.event_key)
                .unwrap()
                .expect("the published event's body is kept for run.event.get");
            assert_eq!(owner, session);
            assert_eq!(
                cortexkit_bus_trait::ContentDigest::of_bytes(&body),
                publication.digest()
            );
        }
        let _ = std::fs::remove_dir_all(&root);
    }

    /// A [`SqliteStore`] that runs a hook once, inside the next write of handed-over batches, and
    /// notes which threads use it.
    struct HookedStore {
        inner: Arc<SqliteStore>,
        hook: Mutex<Option<Box<dyn FnOnce() + Send>>>,
        /// What the next write is refused with.
        refusal: Mutex<Option<&'static str>>,
        /// Each use and the thread it ran on.
        used_on: Mutex<Vec<(&'static str, std::thread::ThreadId)>>,
    }

    impl HookedStore {
        fn new(inner: SqliteStore) -> Arc<Self> {
            Arc::new(Self {
                inner: Arc::new(inner),
                hook: Mutex::default(),
                refusal: Mutex::default(),
                used_on: Mutex::default(),
            })
        }

        fn used(&self, how: &'static str) {
            let thread = std::thread::current().id();
            self.used_on.lock().unwrap().push((how, thread));
        }

        /// Holds the next write, as a long commit would, until the returned sender is dropped.
        fn hold_next_write(&self) -> std::sync::mpsc::Sender<()> {
            let (release, held) = std::sync::mpsc::channel::<()>();
            *self.hook.lock().unwrap() = Some(Box::new(move || {
                let _ = held.recv();
            }));
            release
        }
    }

    impl RunEventStore for HookedStore {
        fn enable_bus_events(&self, account: &str) -> Result<(), String> {
            self.used("enable");
            self.inner.enable_bus_events(account)
        }
        fn bus_metrics(&self) -> &Metrics {
            self.inner.bus_metrics()
        }
        fn bus_metrics_arc(&self) -> Arc<Metrics> {
            self.inner.bus_metrics_arc()
        }
        fn retain_bus_progress(
            &self,
            session: &BindIdentity,
            epoch: &str,
            event: &RunEvent,
            now_ms: u64,
        ) -> Result<Option<broca_store::bus_events::Publication>, broca_store::StoreError> {
            self.inner
                .retain_bus_progress(session, epoch, event, now_ms)
        }
        fn get_bus_event(
            &self,
            event_key: &str,
        ) -> Result<Option<(BindIdentity, Vec<u8>)>, broca_store::StoreError> {
            self.inner.get_bus_event(event_key)
        }
        fn pending_bus_event(
            &self,
        ) -> Result<Option<broca_store::bus_events::Publication>, broca_store::StoreError> {
            self.used("select");
            self.inner.pending_bus_event()
        }
        fn acknowledge_bus_event(
            &self,
            event: &broca_store::bus_events::Publication,
            receipt: cortexkit_bus_trait::PublishReceipt,
            now_ms: u64,
        ) -> Result<(), broca_store::StoreError> {
            self.used("acknowledge");
            self.inner.acknowledge_bus_event(event, receipt, now_ms)
        }
        fn skip_stale_bus_events(
            &self,
            now_ms: u64,
        ) -> Result<broca_store::bus_events::SkipSummary, broca_store::StoreError> {
            self.inner.skip_stale_bus_events(now_ms)
        }
        fn prune_bus_events(&self, now_ms: u64) -> Result<usize, broca_store::StoreError> {
            self.used("prune");
            self.inner.prune_bus_events(now_ms)
        }
        fn record_batches(
            &self,
            batches: &mut OutboxBatches,
            now_ms: u64,
        ) -> Result<bool, broca_store::StoreError> {
            self.used("record");
            let hook = self.hook.lock().unwrap().take();
            if let Some(hook) = hook {
                hook();
            }
            if let Some(refusal) = self.refusal.lock().unwrap().take() {
                return Err(broca_store::StoreError::BusEvent(refusal.into()));
            }
            self.inner.record_batches(batches, now_ms)
        }
        fn settle_route_fact(
            &self,
            fact_id: &str,
            now_ms: u64,
        ) -> Result<(), broca_store::StoreError> {
            RunEventStore::settle_route_fact(self.inner.as_ref(), fact_id, now_ms)
        }
        fn pending_route_fact(
            &self,
            now_ms: u64,
        ) -> Result<Option<broca_store::bus_events::Publication>, broca_store::StoreError> {
            RunEventStore::pending_route_fact(self.inner.as_ref(), now_ms)
        }
        fn pending_findings_event(
            &self,
        ) -> Result<Option<broca_store::bus_events::Publication>, broca_store::StoreError> {
            RunEventStore::pending_findings_event(self.inner.as_ref())
        }
    }

    fn started(session: &BindIdentity, seq: u64) -> RunEvent {
        RunEvent {
            v: 1,
            session_ref: broca_core::session_refs::agent_session_ref(session),
            run_id: "r1".into(),
            seq,
            at_ms: now_ms(),
            detail: RunEventDetail::Started {
                session: None,
                start_mid: None,
                system_mid: None,
            },
        }
    }

    /// Publishes everything in `store` and returns each run event's session and seq in order.
    fn drained(store: &SqliteStore) -> Vec<(String, String)> {
        let mut drained = Vec::new();
        while let Some(publication) = store.pending_bus_event().unwrap() {
            let receipt = cortexkit_bus_trait::PublishReceipt::new(1, false);
            store
                .acknowledge_bus_event(&publication, receipt, now_ms())
                .unwrap();
            drained.push((
                publication.headers["session_ref"].clone(),
                publication.headers["seq"].clone(),
            ));
        }
        drained
    }

    /// While a commit runs, the sessions that have something for the outbox don't hold up the
    /// thread they share. What gathered meanwhile takes one more commit, in the order it came,
    /// and each append that waits goes on once its events are recorded.
    #[tokio::test]
    async fn sessions_that_record_at_the_same_time_share_a_commit_and_block_no_thread() {
        use broca_module::store_run_events::RunEventSink;
        use futures::FutureExt;
        let store = HookedStore::new(SqliteStore::open_in_memory().unwrap());
        store.inner.enable_bus_events("box_test").unwrap();
        let events = StoreRunEvents::new(store.clone());
        let release = store.hold_next_write();
        let mut appends = Vec::new();
        let mut expected = Vec::new();
        for seq in 1..=2 {
            for n in 0..50 {
                let session = BindIdentity::new("/test", "broca", format!("s{n}"));
                let event = started(&session, seq);
                expected.push((event.session_ref.clone(), seq.to_string()));
                let wait = events.durable(&session, &format!("epoch-{n}"), seq, vec![event]);
                appends.push(wait.expect("the append waits for its events"));
            }
        }
        for append in &mut appends {
            assert_eq!(append.now_or_never(), None, "nothing is recorded yet");
        }
        drop(release);
        futures::future::join_all(appends).await;
        let commits = events.recorder.commits.load(Ordering::SeqCst);
        assert!(commits <= 2, "{commits} commits for a hundred appends");
        assert_eq!(drained(&store.inner), expected);
    }

    /// Batches that the store can't record stay, in order, and hold up no append: the publisher's
    /// next pass records them.
    #[tokio::test]
    async fn a_failed_recording_lets_the_appends_go_on_and_keeps_their_events() {
        use broca_module::store_run_events::RunEventSink;
        let store = HookedStore::new(SqliteStore::open_in_memory().unwrap());
        store.inner.enable_bus_events("box_test").unwrap();
        let events = StoreRunEvents::new(store.clone());
        let session = BindIdentity::new("/test", "broca", "s1");
        *store.refusal.lock().unwrap() = Some("the drive is full");
        let mut appends = Vec::new();
        for seq in 1..=3 {
            appends.extend(events.durable(&session, "epoch", seq, vec![started(&session, seq)]));
        }
        futures::future::join_all(appends).await;
        let recorded = broca_test_support::wait_until("the backlog is recorded", || {
            let recorded = events.recorder.record_waiting();
            std::future::ready(recorded.then_some(()).ok_or_else(|| "waiting".to_owned()))
        });
        recorded.await;
        let seqs: Vec<_> = drained(&store.inner)
            .into_iter()
            .map(|(_, seq)| seq)
            .collect();
        assert_eq!(seqs, ["1", "2", "3"]);
    }

    /// An append that comes behind a long backlog doesn't wait for all of it, and its batch is
    /// still recorded after the backlog.
    #[tokio::test]
    async fn an_append_does_not_wait_for_a_whole_backlog() {
        use broca_module::store_run_events::RunEventSink;
        let store = HookedStore::new(SqliteStore::open_in_memory().unwrap());
        let events = StoreRunEvents::new(store.clone());
        let session = BindIdentity::new("/test", "broca", "s1");
        let last = 2 * BATCHES_PER_COMMIT as u64 + 1;
        let hand_over = |seq| events.durable(&session, "epoch", seq, vec![started(&session, seq)]);
        hand_over(1).expect("the first finds no account").await;
        for seq in 2..last {
            assert!(
                hand_over(seq).is_none(),
                "without an account nothing is recorded"
            );
        }
        store.inner.enable_bus_events("box_test").unwrap();
        let release = store.hold_next_write();
        let recorder = Arc::clone(&events.recorder);
        let pass = tokio::task::spawn_blocking(move || recorder.record_waiting());
        broca_test_support::wait_until("the pass writes", || {
            let writes = store.hook.lock().unwrap().is_none();
            std::future::ready(writes.then_some(()).ok_or_else(|| "not yet".to_owned()))
        })
        .await;
        assert!(
            hand_over(last).is_none(),
            "the append would wait for the backlog"
        );
        drop(release);
        assert!(pass.await.unwrap(), "nothing is left waiting");
        let seqs: Vec<_> = drained(&store.inner)
            .into_iter()
            .map(|(_, seq)| seq.parse::<u64>().unwrap())
            .collect();
        assert_eq!(seqs, (1..=last).collect::<Vec<_>>());
    }

    /// Send state and route fact batches dropped at the waiting cap are counted in health, as
    /// run event batches are: the dropped batches existed only in memory, so a count is the
    /// only lasting sign of the loss.
    #[tokio::test]
    async fn dropped_send_state_and_route_fact_batches_are_counted_in_health() {
        use broca_module::{
            store_run_events::{RoutedRunEnd, RunEventSink},
            store_send_states::{SendStateChange, SendStateSink},
        };
        let events = StoreRunEvents::new(Arc::new(SqliteStore::open_in_memory().unwrap()));
        let session = BindIdentity::new("/test", "broca", "s1");
        // The account is never known here, so every batch waits; one more than the cap drops
        // the oldest of each kind.
        for seq in 0..=STORE_EVENTS_WAITING_CAP as u64 {
            SendStateSink::durable(
                &*events,
                &session,
                vec![SendStateChange {
                    sender: "prefrontal".into(),
                    notice: SendStateNotice {
                        v: 1,
                        session_ref: "session-ref".into(),
                        send_id: "send".into(),
                        seq,
                        state: "finished",
                    },
                }],
            );
            events.routed_ends(
                &session,
                vec![RoutedRunEnd {
                    event_id: format!("s1:{seq}"),
                    admission_id: "admission".into(),
                    run_id: "r1".into(),
                    reason: broca_protocol::RunFinishReason::Completed,
                }],
            );
        }
        let health = health();
        assert_eq!(health["bus_send_state_batches_dropped"], 1, "{health}");
        assert_eq!(health["bus_route_fact_batches_dropped"], 1, "{health}");
    }

    /// An opener that opens no session.
    struct Absent;

    #[async_trait]
    impl broca_module::registry::LineageOpener for Absent {
        fn store_slot(&self) -> &Arc<broca_module::store_open::StoreSlot> {
            static SLOT: OnceLock<Arc<broca_module::store_open::StoreSlot>> = OnceLock::new();
            SLOT.get_or_init(|| {
                Arc::new(broca_module::store_open::StoreSlot::awaiting_key(
                    std::path::Path::new("/nonexistent-broca-test-store"),
                    1,
                ))
            })
        }
        async fn open(
            &self,
            _: &BindIdentity,
            _: u64,
            _: broca_module::registry::RegistryHandle,
        ) -> Result<broca_module::registry::ActorHandle, broca_module::registry::OpenError>
        {
            Err(broca_module::registry::OpenError::Open(
                "this test opens no session".into(),
            ))
        }
    }

    /// A bus that acknowledges everything.
    struct Acknowledging;

    #[async_trait]
    impl BusPublisher for Acknowledging {
        async fn publish(
            &self,
            _: &broca_store::bus_events::Publication,
        ) -> Result<cortexkit_bus_trait::PublishReceipt, String> {
            Ok(cortexkit_bus_trait::PublishReceipt::new(1, false))
        }
    }

    #[async_trait]
    impl BusConnector for Acknowledging {
        async fn connect(&self) -> Result<BusConnection, String> {
            Ok(BusConnection {
                publisher: Arc::new(Acknowledging),
                account: AccountNames::derive("box_test").unwrap(),
                refresh_at_ms: u64::MAX,
            })
        }
    }

    /// The run index has one connection, and its writes wait for the drive. So the service uses it
    /// on blocking threads only: on the thread that carries its task, it would hold up every other
    /// task there.
    #[tokio::test]
    async fn the_service_uses_the_run_index_off_the_async_threads() {
        use broca_module::store_run_events::RunEventSink;
        let store = HookedStore::new(SqliteStore::open_in_memory().unwrap());
        let store_events = StoreRunEvents::new(store.clone());
        let session = BindIdentity::new("/test", "broca", "s1");
        let left = store_events.durable(&session, "epoch", 1, vec![started(&session, 1)]);
        left.expect("the first finds no account").await;
        let stop = CancellationToken::new();
        let service = Service {
            store: store.clone(),
            registry: LineageRegistry::new(Arc::new(Absent)),
            connector: Arc::new(Acknowledging),
            store_events,
            try_again: Arc::default(),
            stop: stop.clone(),
        }
        .spawn();
        // The runtime of this test has one thread, this one, and the service's task runs on it.
        broca_test_support::wait_until("the event is published", || {
            let used = store.used_on.lock().unwrap().clone();
            let published = used.iter().any(|(how, _)| *how == "acknowledge");
            std::future::ready(published.then_some(()).ok_or_else(|| format!("{used:?}")))
        })
        .await;
        stop.cancel();
        service.await.unwrap();
        let used = store.used_on.lock().unwrap().clone();
        for how in ["enable", "record", "prune", "select", "acknowledge"] {
            assert!(used.iter().any(|(used, _)| *used == how), "{how}: {used:?}");
        }
        let this = std::thread::current().id();
        assert!(used.iter().all(|(_, thread)| *thread != this), "{used:?}");
    }

    /// Refuses every connection until `open`.
    #[derive(Default)]
    struct Closed {
        open: std::sync::atomic::AtomicBool,
        connected: std::sync::atomic::AtomicBool,
        tries: std::sync::atomic::AtomicUsize,
    }

    #[async_trait]
    impl BusConnector for Closed {
        async fn connect(&self) -> Result<BusConnection, String> {
            self.tries.fetch_add(1, Ordering::SeqCst);
            if !self.open.load(Ordering::SeqCst) {
                return Err("closed".into());
            }
            self.connected.store(true, Ordering::SeqCst);
            Acknowledging.connect().await
        }
    }

    /// After a long outage the service tries once a minute. Turns that start before its next try
    /// aren't reported, so it connects at once when it's told that what it waited for is there.
    #[tokio::test(start_paused = true)]
    async fn the_service_connects_at_once_when_told_to_try_again() {
        let store = Arc::new(SqliteStore::open_in_memory().unwrap());
        let connector = Arc::new(Closed::default());
        let try_again = Arc::new(tokio::sync::Notify::new());
        let stop = CancellationToken::new();
        let service = Service {
            store: store.clone(),
            registry: LineageRegistry::new(Arc::new(Absent)),
            connector: connector.clone(),
            store_events: StoreRunEvents::new(store),
            try_again: try_again.clone(),
            stop: stop.clone(),
        }
        .spawn();
        // Its tries come after 1, 2, 4 seconds and so on, up to a minute.
        tokio::time::sleep(Duration::from_secs(200)).await;
        let tries = connector.tries.load(Ordering::SeqCst);
        connector.open.store(true, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_secs(2)).await;
        assert_eq!(connector.tries.load(Ordering::SeqCst), tries, "it waits");
        assert!(!connector.connected.load(Ordering::SeqCst));

        try_again.notify_one();
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(connector.connected.load(Ordering::SeqCst));
        stop.cancel();
        service.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn bus_progress_throttle_is_per_run_at_least_two_minutes() {
        let mut throttle = ProgressThrottle::default();
        let now = tokio::time::Instant::now();
        assert!(throttle.due("a", now));
        assert!(throttle.due("b", now));
        assert!(!throttle.due("a", now + Duration::from_secs(119)));
        assert!(throttle.due("a", now + Duration::from_secs(120)));
        assert!(!throttle.due("a", now + Duration::from_secs(121)));
    }

    /// A failed write says so in one fixed sentence, with the error as a field.
    #[test]
    fn a_failed_recording_warns_with_the_error_as_a_field() {
        let store = SqliteStore::open_in_memory().unwrap();
        store.enable_bus_events("box_test").unwrap();
        let store = HookedStore::new(store);
        *store.refusal.lock().unwrap() = Some("bus write failed");
        let events = StoreRunEvents::new(store);
        let session = BindIdentity::new("/test", "broca", "s1");
        let batch = RunEventBatch {
            session: session.clone(),
            epoch: "epoch".into(),
            events: vec![started(&session, 1)],
        };
        let mut waiting = events.recorder.waiting.lock().unwrap();
        waiting.run_events.push(batch, None);
        drop(waiting);
        let capture = broca_test_support::LogCapture::new();
        capture.in_scope(|| assert!(!events.recorder.record_waiting()));
        assert_eq!(
            events
                .recorder
                .waiting
                .lock()
                .unwrap()
                .run_events
                .batches
                .len(),
            1
        );
        let events: Vec<_> = capture
            .events()
            .into_iter()
            .filter(|event| event.target == "bus")
            .collect();
        assert_eq!(events.len(), 1, "{events:?}");
        assert_eq!(events[0].level, tracing::Level::WARN);
        assert_eq!(
            events[0].message(),
            "could not record waiting entries; retrying on the next pass"
        );
        assert!(events[0]
            .fields
            .get("error")
            .is_some_and(|e| e.contains("bus write failed")));
    }
}

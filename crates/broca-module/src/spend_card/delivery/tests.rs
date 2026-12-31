use std::collections::VecDeque;
use std::future::Future;
use std::path::{Path, PathBuf};

use broca_protocol::RunId;
use broca_records::session_storage::StorageClass;
use broca_session_store::{backend::SessionAddr, codec::Id128};
use broca_store::open_sqlite_writer;
use broca_test_support::EVENT_HANG_GUARD;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio::time::advance;

use super::*;
use crate::late_results_store::spending::{End, PrepareOutcome, SessionIdentity, Target};

mod local;
mod preparing;
mod recovery;
mod scanning;
mod sending;

#[derive(Debug)]
pub(super) enum Event {
    ScanComplete,
    ScanRetried(Instant),
    Retried(Withdrawal, Instant),
    Finished(Withdrawal),
    ConfirmationDrained(Withdrawal),
    PrepareStarted(Withdrawal),
    PrepareFinished(Withdrawal),
    PrepareIdle,
}

#[derive(Default)]
pub(super) struct Hooks {
    events: Mutex<Option<mpsc::UnboundedSender<Event>>>,
    page: Mutex<Option<PageHold>>,
    write: Mutex<Option<(WritePoint, Hold)>>,
    completed_scans: std::sync::atomic::AtomicUsize,
}

struct PageHold {
    first: bool,
    hold: Hold,
}

struct Hold {
    held: oneshot::Sender<()>,
    release: oneshot::Receiver<()>,
}

impl Hold {
    fn new() -> (Self, oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (held, reached) = oneshot::channel();
        let (resume, release) = oneshot::channel();
        (Self { held, release }, reached, resume)
    }

    async fn wait(self) {
        let _ = self.held.send(());
        let _ = self.release.await;
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum WritePoint {
    BeforeForget,
    AfterAcknowledge,
}

impl Hooks {
    pub(super) fn observe(&self, event: Event) {
        if matches!(event, Event::ScanComplete) {
            self.completed_scans.fetch_add(1, Ordering::Relaxed);
        }
        if let Some(events) = self.events.lock().unwrap().as_ref() {
            let _ = events.send(event);
        }
    }

    pub(super) async fn after_page(&self, first: bool, result: &Result<Page, Error>) {
        let hold = {
            let mut slot = self.page.lock().unwrap();
            if result.is_ok() && slot.as_ref().is_some_and(|hold| hold.first == first) {
                slot.take()
            } else {
                None
            }
        };
        if let Some(hold) = hold {
            hold.hold.wait().await;
        }
    }

    fn hold_page(&self, first: bool) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (hold, reached, resume) = Hold::new();
        let previous = self.page.lock().unwrap().replace(PageHold { first, hold });
        assert!(previous.is_none());
        (reached, resume)
    }

    fn hold_write(&self, point: WritePoint) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (hold, reached, resume) = Hold::new();
        assert!(self.write.lock().unwrap().replace((point, hold)).is_none());
        (reached, resume)
    }

    pub(super) async fn hold_write_at(&self, point: WritePoint) {
        let hold = {
            let mut slot = self.write.lock().unwrap();
            if slot.as_ref().is_some_and(|(target, _)| *target == point) {
                slot.take().map(|(_, hold)| hold)
            } else {
                None
            }
        };
        if let Some(hold) = hold {
            hold.wait().await;
        }
    }
}

// A live blocking task disables Tokio's idle auto-advance. The same task supplies a wall-clock
// hang guard, so asserting the absence of an early retry never relies on how fast SQLite runs.
struct Clock {
    _keep_paused: std::sync::mpsc::Sender<()>,
    alarm: CancellationToken,
}

impl Clock {
    async fn manual() -> Self {
        let (keep_paused, done) = std::sync::mpsc::channel();
        let (entered, started) = oneshot::channel();
        let alarm = CancellationToken::new();
        let task_alarm = alarm.clone();
        tokio::task::spawn_blocking(move || {
            let _ = entered.send(());
            if done.recv_timeout(EVENT_HANG_GUARD)
                == Err(std::sync::mpsc::RecvTimeoutError::Timeout)
            {
                task_alarm.cancel();
            }
        });
        started.await.unwrap();
        Self {
            _keep_paused: keep_paused,
            alarm,
        }
    }

    async fn wait<T>(&self, description: &str, event: impl Future<Output = T>) -> T {
        tokio::select! {
            value = event => value,
            _ = self.alarm.cancelled() => panic!("timed out waiting for {description}"),
        }
    }

    async fn reach(&self, due: Instant) {
        // Tokio's timer wheel rounds sub-millisecond deadlines up to the next tick.
        advance((due + Duration::from_millis(1)).duration_since(Instant::now())).await;
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum Kind {
    Send,
    Reconcile,
}

struct Call<T> {
    identity: Withdrawal,
    started: Instant,
    answer: oneshot::Sender<T>,
}

impl<T> Call<T> {
    fn answer(self, answer: T) {
        assert!(
            self.answer.send(answer).is_ok(),
            "attempt was dropped before its answer"
        );
    }
}

#[derive(Default)]
struct History {
    calls: HashMap<(Kind, Withdrawal), usize>,
    active: HashSet<Withdrawal>,
    peak: usize,
}

struct Fake {
    sends: mpsc::UnboundedSender<Call<SendOutcome>>,
    reconciliations: mpsc::UnboundedSender<Call<ReconcileOutcome>>,
    history: Mutex<History>,
    discarded: Mutex<HashSet<Withdrawal>>,
}

struct AttemptGuard<'a>(&'a Fake, &'a Withdrawal);

impl Drop for AttemptGuard<'_> {
    fn drop(&mut self) {
        assert!(self.0.history.lock().unwrap().active.remove(self.1));
    }
}

impl Fake {
    async fn call<T>(
        &self,
        kind: Kind,
        identity: &Withdrawal,
        calls: &mpsc::UnboundedSender<Call<T>>,
    ) -> T {
        {
            let mut history = self.history.lock().unwrap();
            assert!(
                history.active.insert(identity.clone()),
                "overlapping attempts for one identity"
            );
            *history.calls.entry((kind, identity.clone())).or_default() += 1;
            history.peak = history.peak.max(history.active.len());
        }
        let _attempt = AttemptGuard(self, identity);
        let (answer, response) = oneshot::channel();
        assert!(calls
            .send(Call {
                identity: identity.clone(),
                started: Instant::now(),
                answer
            })
            .is_ok());
        match response.await {
            Ok(answer) => answer,
            Err(_) => pending().await,
        }
    }
}

#[async_trait::async_trait]
impl Transport for Fake {
    async fn send(&self, withdrawal: &ConfirmedWithdrawal) -> SendOutcome {
        self.call(Kind::Send, withdrawal.withdrawal(), &self.sends)
            .await
    }
}

#[async_trait::async_trait]
impl Reconciliation for Fake {
    async fn reconcile(&self, withdrawal: &Withdrawal) -> ReconcileOutcome {
        self.call(Kind::Reconcile, withdrawal, &self.reconciliations)
            .await
    }

    fn discard(&self, withdrawal: &Withdrawal) {
        self.discarded.lock().unwrap().insert(withdrawal.clone());
    }
}

struct Rig<'a> {
    clock: &'a Clock,
    db: PathBuf,
    store: Arc<LateResultsStore>,
    controller: Arc<Controller>,
    fake: Arc<Fake>,
    sends: mpsc::UnboundedReceiver<Call<SendOutcome>>,
    reconciliations: mpsc::UnboundedReceiver<Call<ReconcileOutcome>>,
    events: mpsc::UnboundedReceiver<Event>,
    observed: VecDeque<Event>,
}

impl<'a> Rig<'a> {
    fn new(name: &str, clock: &'a Clock) -> Self {
        Self::new_with_prepare_deadline(name, clock, EVENT_HANG_GUARD)
    }

    fn new_with_prepare_deadline(name: &str, clock: &'a Clock, deadline: Duration) -> Self {
        let root = broca_test_support::scratch_root().join(format!("spending-delivery-{name}"));
        broca_owner_only::create_dir_all(&root).unwrap();
        Self::open_with_prepare_deadline(&root.join("late-results.db"), clock, deadline)
    }

    fn open(db: &Path, clock: &'a Clock) -> Self {
        Self::open_with_prepare_deadline(db, clock, EVENT_HANG_GUARD)
    }

    fn open_with_prepare_deadline(db: &Path, clock: &'a Clock, deadline: Duration) -> Self {
        let store = Arc::new(LateResultsStore::open(db).unwrap());
        let (send, sends) = mpsc::unbounded_channel();
        let (reconcile, reconciliations) = mpsc::unbounded_channel();
        let fake = Arc::new(Fake {
            sends: send,
            reconciliations: reconcile,
            history: Mutex::default(),
            discarded: Mutex::default(),
        });
        let controller = Arc::new(
            Controller::new(store.clone(), fake.clone(), fake.clone())
                .with_prepare_deadline_for_test(deadline),
        );
        let (observe, events) = mpsc::unbounded_channel();
        *controller.hooks.events.lock().unwrap() = Some(observe);
        Self {
            clock,
            db: db.to_owned(),
            store,
            controller,
            fake,
            sends,
            reconciliations,
            events,
            observed: VecDeque::new(),
        }
    }

    fn start(&self) -> Running {
        let stop = CancellationToken::new();
        let controller = self.controller.clone();
        let task_stop = stop.clone();
        let task = tokio::spawn(async move { controller.run(task_stop).await });
        Running { stop, task }
    }

    fn sql(&self, statements: &str) {
        open_sqlite_writer(&self.db, Default::default())
            .unwrap()
            .execute_batch(statements)
            .unwrap();
    }

    async fn prepare(&self, identity: &Withdrawal) -> Claim {
        match self.store.prepare(identity.clone()).await.unwrap() {
            PrepareOutcome::Prepared(claim) => claim,
            PrepareOutcome::AlreadyReady => panic!("expected a Prepared row"),
        }
    }

    async fn local_prepare(&self, identity: &Withdrawal) -> Prepared {
        self.clock
            .wait("local prepare", self.controller.prepare(identity.clone()))
            .await
            .unwrap()
    }

    async fn ready(&self, identity: &Withdrawal) {
        self.prepare(identity).await;
        self.store.confirm(identity.clone()).await.unwrap();
    }

    async fn rows(&self, state: State) -> Vec<ListedWithdrawal> {
        self.store
            .list(state, None, NonZeroU32::new(100).unwrap())
            .await
            .unwrap()
            .rows
    }

    async fn sent(&mut self, identity: &Withdrawal) -> Call<SendOutcome> {
        let call = self.clock.wait("send", self.sends.recv()).await.unwrap();
        assert_eq!(&call.identity, identity);
        call
    }

    async fn reconciled(&mut self, identity: &Withdrawal) -> Call<ReconcileOutcome> {
        let call = self
            .clock
            .wait("reconciliation", self.reconciliations.recv())
            .await
            .unwrap();
        assert_eq!(&call.identity, identity);
        call
    }

    async fn event<T>(&mut self, describe: &str, pick: impl Fn(&Event) -> Option<T>) -> T {
        if let Some((index, value)) = self
            .observed
            .iter()
            .enumerate()
            .find_map(|(index, event)| pick(event).map(|value| (index, value)))
        {
            self.observed.remove(index);
            return value;
        }
        self.clock
            .wait(describe, async {
                loop {
                    let event = self.events.recv().await.unwrap();
                    if let Some(value) = pick(&event) {
                        return value;
                    }
                    self.observed.push_back(event);
                }
            })
            .await
    }

    async fn scanned(&mut self) {
        self.event("complete scan", |event| {
            matches!(event, Event::ScanComplete).then_some(())
        })
        .await;
    }

    async fn scan_retry(&mut self) -> Instant {
        self.event("scan retry", |event| match event {
            Event::ScanRetried(due) => Some(*due),
            _ => None,
        })
        .await
    }

    async fn retry(&mut self, identity: &Withdrawal) -> Instant {
        self.event("retry", |event| match event {
            Event::Retried(id, due) if id == identity => Some(*due),
            _ => None,
        })
        .await
    }

    async fn finished(&mut self, identity: &Withdrawal) {
        self.event("completed identity", |event| match event {
            Event::Finished(id) if id == identity => Some(()),
            _ => None,
        })
        .await;
    }

    async fn drained(&mut self, identity: &Withdrawal) {
        self.event("drained local confirmation", |event| match event {
            Event::ConfirmationDrained(id) if id == identity => Some(()),
            _ => None,
        })
        .await;
    }

    fn calls(&self, kind: Kind, identity: &Withdrawal) -> usize {
        self.fake
            .history
            .lock()
            .unwrap()
            .calls
            .get(&(kind, identity.clone()))
            .copied()
            .unwrap_or(0)
    }
}

struct Running {
    stop: CancellationToken,
    task: JoinHandle<Result<(), Error>>,
}

impl Running {
    async fn stop(self, clock: &Clock) {
        self.stop.cancel();
        assert_eq!(clock.wait("driver stop", self.task).await.unwrap(), Ok(()));
    }
}

fn identity(request: &str) -> Withdrawal {
    Withdrawal::new(
        SessionIdentity {
            storage_class: StorageClass::Ordinary,
            address: SessionAddr("0123456789abcdef".to_owned()),
            session_id: Id128([12; 16]),
            incarnation: Id128([34; 16]),
        },
        RunId("run-1".to_owned()),
        End::Run {
            terminal_sequence: 42,
        },
        Target::Routing,
        request.to_owned(),
    )
    .unwrap()
}

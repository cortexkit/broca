//! Orders observations and turns their evidence into a process-wide trust decision.

use super::decision::TrustDecision;
use super::store::{DiskStore, LastTrust, SavedTrust, StoreWriter};
use super::*;

use fusiform_protocol::CatalogTrustState;
use tokio::sync::watch;

const SAVE_BUDGET: Duration = Duration::from_secs(3);

#[async_trait::async_trait]
trait Observe: Send + Sync {
    async fn observe(&self, started_at: Instant) -> TrustObservation;
}

#[async_trait::async_trait]
impl Observe for CatalogTrustSource {
    async fn observe(&self, started_at: Instant) -> TrustObservation {
        CatalogTrustSource::observe(self, started_at).await
    }
}

#[cfg(test)]
struct TestSource<F>(F);

#[cfg(test)]
#[async_trait::async_trait]
impl<F: Fn() -> TrustObservation + Send + Sync> Observe for TestSource<F> {
    async fn observe(&self, _: Instant) -> TrustObservation {
        (self.0)()
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct Ticket {
    generation: u64,
    started_at: Instant,
}

/// A decision is not a permanent permission. Check that it is still current at the point of use.
pub(crate) struct TrustCheck {
    pub decision: TrustDecision,
    /// Whether anything answered this check. A decision made without an answer rests on the saved
    /// state alone, as at the start of a computer whose Model Catalog isn't up yet.
    pub answered: bool,
    ticket: Ticket,
}

#[derive(Default)]
struct State {
    generation: u64,
    flight: Option<Ticket>,
    recent: Option<(Ticket, TrustObservation)>,
    saved: SavedTrust,
    save_revision: u64,
    corrupt_at_open: bool,
    confirm_after: u64,
    clear_withdrawal_after: Option<u64>,
}

impl State {
    fn next_ticket(&mut self, started_at: Instant) -> Ticket {
        self.generation += 1;
        Ticket {
            generation: self.generation,
            started_at,
        }
    }

    fn withdrawal_held(&self, durable: u64) -> bool {
        self.saved.remembered_withdrawal
            || self
                .clear_withdrawal_after
                .is_some_and(|revision| durable < revision)
    }

    fn observe(&mut self, ticket: Ticket, observation: TrustObservation, writer: &StoreWriter) {
        let durable = writer.durable_revision();
        let withdrawal_held = self.withdrawal_held(durable);
        let mut next = self.saved.clone();
        match &observation {
            TrustObservation::Record(record) => {
                next.ever_observed = true;
                match record.state {
                    CatalogTrustState::Withdrawn => {
                        next.remembered_withdrawal = true;
                        next.last_trust = LastTrust::Record(record.clone());
                        self.clear_withdrawal_after = None;
                    }
                    CatalogTrustState::Verified => {
                        next.remembered_withdrawal = false;
                        next.last_trust = LastTrust::Record(record.clone());
                        self.corrupt_at_open = false;
                        if withdrawal_held && next != self.saved {
                            self.clear_withdrawal_after = Some(ticket.generation);
                        }
                    }
                    CatalogTrustState::FirstReleasePending => {
                        // Pending decides the current check, but cannot undo a withdrawal or
                        // replace the outstanding write that would put that withdrawal on disk.
                        if !self.saved.remembered_withdrawal || self.save_revision <= durable {
                            next.last_trust = LastTrust::Record(record.clone());
                            next.remembered_withdrawal = withdrawal_held;
                            self.clear_withdrawal_after = None;
                        }
                    }
                }
            }
            TrustObservation::WithdrawalRefusal => {
                next.last_trust = LastTrust::WithdrawalRefusal;
                next.ever_observed = true;
                next.remembered_withdrawal = true;
                self.clear_withdrawal_after = None;
            }
            TrustObservation::Legacy
                if !withdrawal_held && !self.corrupt_at_open && !next.ever_observed =>
            {
                if !next.legacy_confirmed {
                    self.confirm_after = ticket.generation;
                    next.legacy_confirmed = true;
                }
            }
            TrustObservation::Legacy
            | TrustObservation::InvalidStatus
            | TrustObservation::NoAnswer => {}
        }
        if next != self.saved && (!self.corrupt_at_open || next.remembered_withdrawal) {
            self.save_revision = ticket.generation;
            writer.save(self.save_revision, next.clone());
        }
        self.saved = next;
        self.recent = Some((ticket, observation));
        self.flight = None;
    }

    fn decide(&self, observation: &TrustObservation, durable: u64) -> TrustDecision {
        let held = self.withdrawal_held(durable);
        match observation {
            TrustObservation::Record(record) => match record.state {
                CatalogTrustState::Verified if !held => TrustDecision::Verified(record.clone()),
                CatalogTrustState::Verified | CatalogTrustState::Withdrawn => {
                    TrustDecision::Withdrawn
                }
                CatalogTrustState::FirstReleasePending => TrustDecision::Pending,
            },
            TrustObservation::WithdrawalRefusal => TrustDecision::Withdrawn,
            TrustObservation::Legacy if held => TrustDecision::Withdrawn,
            TrustObservation::Legacy if !self.corrupt_at_open => TrustDecision::Legacy,
            TrustObservation::NoAnswer
                if !held
                    && !self.corrupt_at_open
                    && !self.saved.ever_observed
                    && self.saved.legacy_confirmed
                    && durable >= self.confirm_after =>
            {
                TrustDecision::SavedLegacy
            }
            TrustObservation::Legacy
            | TrustObservation::InvalidStatus
            | TrustObservation::NoAnswer => TrustDecision::Unreadable,
        }
    }
}

/// Shared by the serving process, independently of the model catalog copy and refresher.
pub struct CatalogTrustReader {
    state: Mutex<State>,
    source: OnceLock<Arc<dyn Observe>>,
    now: Box<dyn Fn() -> Instant + Send + Sync>,
    changed: watch::Sender<()>,
    writer: StoreWriter,
}

impl CatalogTrustReader {
    /// Opens the state saved under `state_root`, as a restart does.
    #[cfg(test)]
    pub(crate) fn with_test_source(
        state_root: &Path,
        observe: impl Fn() -> TrustObservation + Send + Sync + 'static,
    ) -> Arc<Self> {
        let disk = DiskStore::new(state_root.to_owned());
        let loaded = disk.load();
        let reader = Self::new(Arc::new(disk), loaded, Instant::now);
        reader.install_source(TestSource(observe));
        reader
    }

    /// Load after acquiring the serving process's state-root lock. Loading is read-only.
    pub async fn open_locked(state_root: &Path) -> Arc<Self> {
        let disk = Arc::new(DiskStore::new(state_root.to_owned()));
        let read_disk = disk.clone();
        let loaded = tokio::task::spawn_blocking(move || read_disk.load())
            .await
            .map_err(io::Error::other)
            .and_then(|loaded| loaded);
        Self::new(disk, loaded, Instant::now)
    }

    /// The connection is available later in startup than the state-root lock. Setting the
    /// source does not open a catalog route or check trust.
    pub fn attach_status(&self, connection: Arc<SubcConnection>, identity: BindIdentity) {
        self.install_source(CatalogTrustSource::new(connection, identity));
    }

    fn new(
        disk: Arc<DiskStore>,
        loaded: io::Result<SavedTrust>,
        now: impl Fn() -> Instant + Send + Sync + 'static,
    ) -> Arc<Self> {
        let mut state = State::default();
        match loaded {
            Ok(saved) => state.saved = saved,
            Err(error) => {
                state.corrupt_at_open = true;
                tracing::warn!(target: "catalog", %error, "could not load saved catalog trust state");
            }
        }
        Arc::new(Self {
            state: Mutex::new(state),
            source: OnceLock::new(),
            now: Box::new(now),
            changed: watch::channel(()).0,
            writer: StoreWriter::start(disk),
        })
    }

    fn install_source(&self, source: impl Observe + 'static) {
        assert!(
            self.source.set(Arc::new(source)).is_ok(),
            "catalog trust source already set"
        );
    }

    fn begin(self: &Arc<Self>) -> Ticket {
        let mut state = self.state.lock().unwrap();
        let now = (self.now)();
        if let Some((ticket, _)) = &state.recent {
            if now < ticket.started_at + CHECK_WINDOW {
                return *ticket;
            }
        }
        if let Some(ticket) = state.flight {
            if now < ticket.started_at + CHECK_WINDOW {
                return ticket;
            }
        }
        let ticket = state.next_ticket(now);
        state.recent = None;
        state.flight = Some(ticket);
        let reader = Arc::downgrade(self);
        let source = self.source.get().cloned();
        tokio::spawn(async move {
            let deadline = ticket.started_at + CHECK_WINDOW;
            let observation = match source {
                Some(source) => timeout_at(deadline, source.observe(ticket.started_at))
                    .await
                    .ok(),
                None => Some(TrustObservation::NoAnswer),
            };
            if let Some(reader) = reader.upgrade() {
                reader.finish(ticket, observation);
            }
        });
        ticket
    }

    fn finish(&self, ticket: Ticket, observation: Option<TrustObservation>) {
        let mut state = self.state.lock().unwrap();
        if state.flight != Some(ticket) {
            return;
        }
        state.flight = None;
        if (self.now)() < ticket.started_at + CHECK_WINDOW {
            if let Some(observation) = observation {
                state.observe(ticket, observation, &self.writer);
            }
        }
        self.changed.send_replace(());
    }

    /// A refusal by Model Catalog supersedes whatever read or permission was in flight.
    pub(crate) fn note_withdrawal(&self) {
        let mut state = self.state.lock().unwrap();
        let ticket = state.next_ticket((self.now)());
        state.observe(ticket, TrustObservation::WithdrawalRefusal, &self.writer);
        self.changed.send_replace(());
    }

    /// Share a source read, then wait for a withdrawal or its replacement to become durable.
    /// Timing out can refuse but can never confer a permission from an expired observation.
    pub(crate) async fn check(self: &Arc<Self>) -> TrustCheck {
        let mut changes = self.changed.subscribe();
        let mut saves = self.writer.completions();
        let ticket = self.begin();
        let deadline = (self.now)() + SAVE_BUDGET;
        loop {
            let until = {
                let state = self.state.lock().unwrap();
                let now = (self.now)();
                let durable = self.writer.durable_revision();
                if let Some((latest, observation)) = &state.recent {
                    let mut decision = state.decide(observation, durable);
                    if decision != TrustDecision::Withdrawn
                        && now >= latest.started_at + CHECK_WINDOW
                    {
                        decision = TrustDecision::Unreadable;
                    }
                    if decision != TrustDecision::Withdrawn
                        || state.save_revision <= durable
                        || now >= deadline
                    {
                        return TrustCheck {
                            decision,
                            answered: *observation != TrustObservation::NoAnswer,
                            ticket: *latest,
                        };
                    }
                    deadline
                } else if let Some(flight) = state
                    .flight
                    .filter(|flight| now < deadline && now < flight.started_at + CHECK_WINDOW)
                {
                    deadline.min(flight.started_at + CHECK_WINDOW)
                } else {
                    return TrustCheck {
                        decision: TrustDecision::Unreadable,
                        answered: false,
                        ticket,
                    };
                }
            };
            tokio::select! {
                _ = changes.changed() => {},
                _ = saves.changed() => {},
                () = sleep_until(until) => {},
            }
        }
    }

    /// No waiting: permission must still come from the newest unexpired observation.
    pub(crate) fn is_current(&self, check: &TrustCheck) -> bool {
        let state = self.state.lock().unwrap();
        state.recent.as_ref().is_some_and(|(ticket, observation)| {
            *ticket == check.ticket
                && (self.now)() < ticket.started_at + CHECK_WINDOW
                && state.decide(observation, self.writer.durable_revision()) == check.decision
        })
    }
}

#[cfg(test)]
mod tests;

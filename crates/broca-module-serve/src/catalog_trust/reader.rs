//! Orders observations and turns their evidence into a process-wide trust decision.

use super::decision::TrustDecision;
use super::store::{DiskStore, LastTrust, SavedTrust, StoreWriter};
use super::*;

use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};

use broca_core::clock::SleepAwareInstant;
use broca_module::LineageRegistry;
use fusiform_protocol::{CatalogTrustState, CatalogUse};
use tokio::sync::watch;

pub(super) const SAVE_BUDGET: Duration = Duration::from_secs(3);

/// A clock a test can hold still. While `held` is set, waits that would sleep towards an
/// instant of that clock wait on `wakes` instead, because real time would pass the instant
/// while the clock stood still and spin the loop. Never set outside tests.
pub(super) struct ClockHold {
    pub(super) held: AtomicBool,
    pub(super) wakes: watch::Sender<()>,
}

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

#[cfg(any(test, feature = "test-clock"))]
struct TestSource<F>(F);

#[cfg(any(test, feature = "test-clock"))]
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
    /// The same moment on a clock that counts sleep. The waits here stay with `started_at`: they
    /// limit how long this program works, and a sleeping computer doesn't.
    asked_at: SleepAwareInstant,
}

impl Ticket {
    /// Whether the computer has slept since the question was asked.
    fn slept(&self) -> bool {
        !self.asked_at.slept().is_zero()
    }
}

/// The trust id of the model list saved on this computer: `None` without a saved list, and
/// `Some(None)` for a list read from a Model Catalog that served no trust record.
type SavedListId = dyn Fn() -> Option<Option<String>> + Send + Sync;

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
    /// The newest generation when the last result was dropped. A check that began by then reads
    /// again.
    dropped: u64,
    saved: SavedTrust,
    save_revision: u64,
    confirm_after: u64,
    clear_withdrawal_after: Option<u64>,
    /// The save that marks this process open. No check starts until it is durable.
    open_revision: Option<u64>,
    /// The shutdown has begun, so nothing is checked or permitted any more.
    closing: bool,
    /// Work running under [`CatalogTrustReader::while_open`].
    active_reads: usize,
}

impl State {
    /// The state a start continues from. An unreadable store is not an empty one: it may have
    /// held a withdrawal, so it asks for the same proof as a crash does.
    fn opened(loaded: io::Result<SavedTrust>) -> Self {
        let mut saved = loaded.unwrap_or_else(|error| {
            tracing::warn!(target: "catalog", %error, "could not load saved catalog trust state");
            SavedTrust::after_unreadable_store()
        });
        saved.verification_required |= saved.process_open;
        Self {
            saved,
            ..Default::default()
        }
    }

    fn save(&mut self, revision: u64, next: SavedTrust, writer: &StoreWriter) {
        self.save_revision = revision;
        self.saved = next.clone();
        writer.save(revision, next);
    }

    fn next_ticket(&mut self, started_at: Instant) -> Ticket {
        self.generation += 1;
        Ticket {
            generation: self.generation,
            started_at,
            asked_at: SleepAwareInstant::now(),
        }
    }

    /// Drops what was read or asked before the computer last slept, so that the next check, and
    /// one that is waiting, reads again. Says whether there was anything.
    fn forget_before_sleep(&mut self) -> bool {
        let recent = self.recent.take_if(|(ticket, _)| ticket.slept());
        let flight = self.flight.take_if(|ticket| ticket.slept());
        let any = recent.is_some() || flight.is_some();
        if any {
            self.dropped = self.generation;
        }
        any
    }

    fn withdrawal_held(&self, durable: u64) -> bool {
        self.saved.remembered_withdrawal
            || self
                .clear_withdrawal_after
                .is_some_and(|revision| durable < revision)
    }

    fn observe(
        &mut self,
        ticket: Ticket,
        observation: TrustObservation,
        writer: &StoreWriter,
        saved_list: Option<&SavedListId>,
    ) {
        let durable = writer.durable_revision();
        let withdrawal_held = self.withdrawal_held(durable);
        let mut next = self.saved.clone();
        // Should anything still be observed after a clean shutdown was recorded, that record no
        // longer holds.
        next.process_open = true;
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
                        if permits_saved_list(record, saved_list) {
                            next.verification_required = false;
                        }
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
            // Saving a confirmation is harmless even while verification is required. Only a
            // verified record ends that requirement, and it sets `ever_observed`, after which no
            // saved confirmation permits offline use.
            TrustObservation::Legacy if !withdrawal_held && !next.ever_observed => {
                if !next.legacy_confirmed {
                    self.confirm_after = ticket.generation;
                    next.legacy_confirmed = true;
                }
            }
            TrustObservation::Legacy
            | TrustObservation::InvalidStatus
            | TrustObservation::NoAnswer => {}
        }
        if next != self.saved {
            self.save(ticket.generation, next, writer);
        }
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
            TrustObservation::Legacy if !self.saved.verification_required => TrustDecision::Legacy,
            TrustObservation::NoAnswer
                if !held
                    && !self.saved.verification_required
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

/// Whether `record` makes the saved list current. `permits` answers that only for a verified
/// record, so a caller need not check the state as well.
fn permits_saved_list(record: &CatalogTrust, saved_list: Option<&SavedListId>) -> bool {
    saved_list
        .and_then(|id| id())
        .is_some_and(|id| record.permits(id.as_deref()) == CatalogUse::Current)
}

#[cfg(any(test, feature = "test-clock"))]
type OnAnswer = dyn FnMut(&CatalogTrustReader) + Send;

/// Shared by the serving process, independently of the model catalog copy and refresher.
pub struct CatalogTrustReader {
    state: Mutex<State>,
    source: OnceLock<Arc<dyn Observe>>,
    saved_list: OnceLock<Box<SavedListId>>,
    now: Box<dyn Fn() -> Instant + Send + Sync>,
    clock_hold: Arc<ClockHold>,
    changed: watch::Sender<()>,
    writer: StoreWriter,
    /// Runs when a request's check has an answer that it hasn't used yet, so that a test can
    /// make the answer out of date at that moment.
    #[cfg(any(test, feature = "test-clock"))]
    pub(super) on_answer: Mutex<Option<Box<OnAnswer>>>,
    /// Replaces [`super::send_check::RUN_PATIENCE`], so that a test needn't wait that long.
    #[cfg(any(test, feature = "test-clock"))]
    pub(super) run_patience: Mutex<Option<Duration>>,
}

impl CatalogTrustReader {
    /// Opens the state saved under `state_root` as a restart does, with this process already
    /// marked open on disk.
    #[cfg(test)]
    pub(crate) fn with_test_source(
        state_root: &Path,
        observe: impl Fn() -> TrustObservation + Send + Sync + 'static,
    ) -> Arc<Self> {
        Self::with_test_clock(state_root, Instant::now, observe)
    }

    /// [`Self::with_test_source`], reading the time from `now`.
    #[cfg(test)]
    fn with_test_clock(
        state_root: &Path,
        now: impl Fn() -> Instant + Send + Sync + 'static,
        observe: impl Fn() -> TrustObservation + Send + Sync + 'static,
    ) -> Arc<Self> {
        let disk = DiskStore::new(state_root.to_owned());
        Self::already_marked(disk, now, TestSource(observe))
    }

    #[cfg(any(test, feature = "test-clock"))]
    pub(super) fn with_test_disk(
        disk: DiskStore,
        now: impl Fn() -> Instant + Send + Sync + 'static,
        observe: impl Fn() -> TrustObservation + Send + Sync + 'static,
        mark_open: bool,
    ) -> Arc<Self> {
        if mark_open {
            let loaded = disk.load();
            let reader = Self::new(Arc::new(disk), loaded, now);
            reader.install_source(TestSource(observe));
            reader
        } else {
            Self::already_marked(disk, now, TestSource(observe))
        }
    }

    #[cfg(any(test, feature = "test-clock"))]
    pub(super) fn clock_hold(&self) -> Arc<ClockHold> {
        self.clock_hold.clone()
    }

    #[cfg(any(test, feature = "test-clock"))]
    pub(super) async fn save_observed_for_test(&self) {
        let revision = self.state.lock().unwrap().save_revision;
        let mut saved = self.writer.completions();
        let _ = saved.wait_for(|saved| *saved >= revision).await.unwrap();
    }

    /// Waits until the newest state is on disk and no write of an older one still runs.
    #[cfg(any(test, feature = "test-clock"))]
    pub(super) async fn writes_ended_for_test(&self) {
        self.save_observed_for_test().await;
        let mut running = self.writer.running();
        let _ = running.wait_for(|writes| *writes == 0).await.unwrap();
    }

    /// A reader whose process-open marker is on disk before it starts, for tests that are not
    /// about writing the marker.
    #[cfg(any(test, feature = "test-clock"))]
    fn already_marked(
        disk: DiskStore,
        now: impl Fn() -> Instant + Send + Sync + 'static,
        source: impl Observe + 'static,
    ) -> Arc<Self> {
        let mut opened = State::opened(disk.load()).saved;
        let required = opened.verification_required;
        opened.process_open = true;
        disk.save_before_start(opened);
        let loaded = disk.load();
        let reader = Self::new(Arc::new(disk), loaded, now);
        {
            let mut state = reader.state.lock().unwrap();
            // The marker just loaded is this process's own, not one left by a crash.
            state.saved.verification_required = required;
            state.open_revision = Some(0);
        }
        assert!(reader.source.set(Arc::new(source)).is_ok());
        reader
    }

    /// Load after acquiring the serving process's state-root lock. Loading writes nothing, so a
    /// start that ends before trust is needed leaves no trace of an unclean shutdown.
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
    /// source marks the process open, but does not open a catalog route or check trust.
    pub fn attach_status(&self, connection: Arc<SubcConnection>, identity: BindIdentity) {
        self.install_source(CatalogTrustSource::new(connection, identity));
    }

    fn new(
        disk: Arc<DiskStore>,
        loaded: io::Result<SavedTrust>,
        now: impl Fn() -> Instant + Send + Sync + 'static,
    ) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(State::opened(loaded)),
            source: OnceLock::new(),
            saved_list: OnceLock::new(),
            now: Box::new(now),
            clock_hold: Arc::new(ClockHold {
                held: AtomicBool::new(false),
                wakes: watch::channel(()).0,
            }),
            changed: watch::channel(()).0,
            writer: StoreWriter::start(disk),
            #[cfg(any(test, feature = "test-clock"))]
            on_answer: Mutex::new(None),
            #[cfg(any(test, feature = "test-clock"))]
            run_patience: Mutex::new(None),
        })
    }

    fn install_source(&self, source: impl Observe + 'static) {
        assert!(
            self.source.set(Arc::new(source)).is_ok(),
            "catalog trust source already set"
        );
        let mut state = self.state.lock().unwrap();
        let revision = state.next_ticket((self.now)()).generation;
        let mut next = state.saved.clone();
        next.process_open = true;
        state.open_revision = Some(revision);
        state.save(revision, next, &self.writer);
    }

    /// Set how to read the id of the installed list, which is also the one saved on disk. A
    /// verified record that permits it ends the requirement left by an unclean shutdown.
    pub(crate) fn follow_saved_list(
        &self,
        id: impl Fn() -> Option<Option<String>> + Send + Sync + 'static,
    ) {
        assert!(
            self.saved_list.set(Box::new(id)).is_ok(),
            "catalog trust already follows a saved list"
        );
    }

    /// The state, without anything from before a sleep of the computer.
    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        let mut state = self.state.lock().unwrap();
        if state.forget_before_sleep() {
            self.changed.send_replace(());
        }
        state
    }

    fn saved_list(&self) -> Option<&SavedListId> {
        self.saved_list.get().map(|id| id.as_ref())
    }

    /// A list was just installed and saved. Judge it by the record in force if verification is
    /// still required, reading that record again when the last result has expired.
    pub(crate) fn saved_list_replaced(self: &Arc<Self>) {
        {
            let mut state = self.state();
            if !state.saved.verification_required {
                return;
            }
            let now = (self.now)();
            let permitted = state.recent.as_ref().is_some_and(|(ticket, observation)| {
                now < ticket.started_at + CHECK_WINDOW
                    && matches!(observation, TrustObservation::Record(record)
                        if permits_saved_list(record, self.saved_list()))
            });
            if permitted {
                let mut next = state.saved.clone();
                next.verification_required = false;
                let revision = state.next_ticket(now).generation;
                state.save(revision, next, &self.writer);
                return;
            }
        }
        self.begin();
    }

    /// The ticket of the read that answers a check now, starting one if needed. Reads only run
    /// between the durable process-open marker and the start of shutdown.
    fn begin(self: &Arc<Self>) -> Option<Ticket> {
        let mut state = self.state();
        let durable = self.writer.durable_revision();
        if state.closing || state.open_revision.is_none_or(|open| open > durable) {
            return None;
        }
        let now = (self.now)();
        if let Some((ticket, _)) = &state.recent {
            if now < ticket.started_at + CHECK_WINDOW {
                return Some(*ticket);
            }
        }
        if let Some(ticket) = state.flight {
            if now < ticket.started_at + CHECK_WINDOW {
                return Some(ticket);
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
        Some(ticket)
    }

    fn finish(&self, ticket: Ticket, observation: Option<TrustObservation>) {
        let mut state = self.state();
        if state.flight != Some(ticket) {
            return;
        }
        state.flight = None;
        if (self.now)() < ticket.started_at + CHECK_WINDOW {
            if let Some(observation) = observation {
                state.observe(ticket, observation, &self.writer, self.saved_list());
            }
        }
        self.changed.send_replace(());
    }

    /// A refusal by Model Catalog supersedes whatever read or permission was in flight.
    pub(crate) fn note_withdrawal(&self) {
        let mut state = self.state.lock().unwrap();
        let ticket = state.next_ticket((self.now)());
        let refusal = TrustObservation::WithdrawalRefusal;
        state.observe(ticket, refusal, &self.writer, self.saved_list());
        self.changed.send_replace(());
    }

    /// Whether the last thing known about the model list is its withdrawal, so that every request
    /// is refused until a verified list is seen. Asks nobody.
    pub(crate) fn list_withdrawn(&self) -> bool {
        let durable = self.writer.durable_revision();
        self.state.lock().unwrap().withdrawal_held(durable)
    }

    /// The next check reads the trust record again, because someone else says that the model list is
    /// withdrawn. That isn't an observation of the record, so what is remembered and saved stays as
    /// it is. A read that is still going on is new enough.
    pub(crate) fn forget_result(&self) {
        let mut state = self.state.lock().unwrap();
        if state.recent.take().is_some() {
            state.dropped = state.generation;
        }
        drop(state);
        self.changed.send_replace(());
    }

    fn clock_is_held(&self) -> bool {
        self.clock_hold.held.load(Ordering::SeqCst)
    }

    /// Wait until this process is durably marked open. Without that, a crash could lose a
    /// withdrawal that only this process saw, so there is no decision at all.
    async fn wait_until_open(&self, deadline: Instant) -> bool {
        let mut changes = self.changed.subscribe();
        let mut saves = self.writer.completions();
        let mut clock_wakes = self.clock_hold.wakes.subscribe();
        loop {
            let _ = clock_wakes.borrow_and_update();
            let held = self.clock_is_held();
            {
                let state = self.state.lock().unwrap();
                if state.closing {
                    return false;
                }
                let durable = self.writer.durable_revision();
                if state.open_revision.is_some_and(|open| open <= durable) {
                    return true;
                }
            }
            if (self.now)() >= deadline {
                return false;
            }
            tokio::select! {
                _ = changes.changed() => {},
                _ = saves.changed() => {},
                () = sleep_until(deadline), if !held => {},
                _ = clock_wakes.changed(), if held => {},
            }
        }
    }

    /// Share a source read, then wait for a withdrawal or its replacement to become durable.
    /// Timing out can refuse but can never confer a permission from an expired observation.
    pub(crate) async fn check(self: &Arc<Self>) -> TrustCheck {
        self.check_by(self.now() + SAVE_BUDGET, true).await
    }

    pub(super) fn now(&self) -> Instant {
        (self.now)()
    }

    /// [`Self::check`], waiting no longer than `deadline`. Keep-warm requests are optional, so
    /// they pass `false` for `wait_for_save` to skip instead of waiting for a withdrawal write.
    pub(super) async fn check_by(
        self: &Arc<Self>,
        deadline: Instant,
        wait_for_save: bool,
    ) -> TrustCheck {
        let mut changes = self.changed.subscribe();
        let mut saves = self.writer.completions();
        let mut clock_wakes = self.clock_hold.wakes.subscribe();
        let started_at = self.now();
        // No observation has generation 0, so this result never counts as current.
        let refused = TrustCheck {
            decision: TrustDecision::Unreadable,
            answered: false,
            ticket: Ticket {
                generation: 0,
                started_at,
                asked_at: SleepAwareInstant::now(),
            },
        };
        if !self.wait_until_open(deadline).await {
            return refused;
        }
        let Some(mut ticket) = self.begin() else {
            return refused;
        };
        let mut seen_withdrawal = None;
        loop {
            let _ = clock_wakes.borrow_and_update();
            let held = self.clock_is_held();
            let until = {
                let state = self.state();
                if state.closing {
                    return refused;
                }
                let now = (self.now)();
                let durable = self.writer.durable_revision();
                if let Some((latest, observation)) = &state.recent {
                    let decision = state.decide(observation, durable);
                    let expires = latest.started_at + CHECK_WINDOW;
                    if decision == TrustDecision::Withdrawn {
                        seen_withdrawal = Some(*latest);
                    }
                    let replaces_withdrawal = now < expires
                        && matches!(
                            decision,
                            TrustDecision::Pending | TrustDecision::Verified(_)
                        );
                    let Some(withdrawal) = seen_withdrawal.filter(|_| !replaces_withdrawal) else {
                        return TrustCheck {
                            decision: if now < expires {
                                decision
                            } else {
                                TrustDecision::Unreadable
                            },
                            answered: *observation != TrustObservation::NoAnswer,
                            ticket: *latest,
                        };
                    };
                    // A follow-up with no usable record cannot take back an observed withdrawal.
                    // Keep the refusal for this caller only; a fresh caller still judges its
                    // own observation. A fresh pending or durable verified record can replace it.
                    if !wait_for_save || state.save_revision <= durable || now >= deadline {
                        return withdrawal_check(withdrawal);
                    }
                    if now >= expires {
                        drop(state);
                        match self.begin() {
                            Some(next) => ticket = next,
                            None => return refused,
                        }
                        continue;
                    }
                    expires.min(deadline)
                } else if let Some(flight) = state
                    .flight
                    .filter(|flight| now < deadline && now < flight.started_at + CHECK_WINDOW)
                {
                    deadline.min(flight.started_at + CHECK_WINDOW)
                } else if now < deadline
                    && (ticket.generation <= state.dropped
                        || seen_withdrawal.is_some() && state.save_revision > durable)
                {
                    drop(state);
                    match self.begin() {
                        Some(next) => ticket = next,
                        None => return refused,
                    }
                    continue;
                } else {
                    return seen_withdrawal.map(withdrawal_check).unwrap_or(TrustCheck {
                        decision: TrustDecision::Unreadable,
                        answered: false,
                        ticket,
                    });
                }
            };
            tokio::select! {
                _ = changes.changed() => {},
                _ = saves.changed() => {},
                () = sleep_until(until), if !held => {},
                _ = clock_wakes.changed(), if held => {},
            }
        }
    }

    /// What the newest unexpired observation decides, and how much longer that may be used.
    pub(super) fn decision_now(&self) -> Option<(TrustDecision, Duration)> {
        let state = self.state();
        let (ticket, observation) = state.recent.as_ref().filter(|_| !state.closing)?;
        let expires = ticket.started_at + CHECK_WINDOW;
        let usable_for = expires.checked_duration_since((self.now)())?;
        let decision = state.decide(observation, self.writer.durable_revision());
        (!usable_for.is_zero()).then_some((decision, usable_for))
    }

    /// Tells of each newer observation.
    pub(super) fn changes(&self) -> watch::Receiver<()> {
        self.changed.subscribe()
    }

    /// Whether the shutdown has begun, after which no check is answered any more.
    pub(super) fn is_closing(&self) -> bool {
        self.state().closing
    }

    /// Waits until a check can have another answer than the last one, or until `deadline`.
    pub(super) async fn next_look(&self, changes: &mut watch::Receiver<()>, deadline: Instant) {
        let left = deadline.saturating_duration_since(self.now());
        let _ = tokio::time::timeout(left, self.outdated(changes)).await;
    }

    /// Waits until `changes` tells of a newer observation, or the newest one expires.
    pub(super) async fn outdated(&self, changes: &mut watch::Receiver<()>) {
        let expires = {
            let state = self.state();
            state.recent.as_ref().map_or(CHECK_WINDOW, |(ticket, _)| {
                (ticket.started_at + CHECK_WINDOW).saturating_duration_since((self.now)())
            })
        };
        tokio::select! {
            _ = changes.changed() => {}
            () = tokio::time::sleep(expires) => {}
        }
    }

    /// No waiting: permission must still come from the newest unexpired observation.
    pub(crate) fn is_current(&self, check: &TrustCheck) -> bool {
        let state = self.state();
        !state.closing
            && state.recent.as_ref().is_some_and(|(ticket, observation)| {
                *ticket == check.ticket
                    && (self.now)() < ticket.started_at + CHECK_WINDOW
                    && state.decide(observation, self.writer.durable_revision()) == check.decision
            })
    }

    /// Run work that may learn of a withdrawal, such as a catalog read. The shutdown stops the
    /// work, and does not record a clean stop until it has ended. `None` means that it was
    /// stopped or never began.
    pub(crate) async fn while_open<T>(&self, work: impl Future<Output = T>) -> Option<T> {
        let mut changes = self.changed.subscribe();
        let _active = ActiveRead::start(self)?;
        let closing = async {
            loop {
                let closing = self.state.lock().unwrap().closing;
                if closing || changes.changed().await.is_err() {
                    return;
                }
            }
        };
        tokio::select! {
            biased;
            () = closing => None,
            done = work => Some(done),
        }
    }

    /// Record a clean shutdown, so that the next start needs no verified record. Call this once
    /// `registry` has stopped: a stop that left sessions unsealed is not a clean one.
    ///
    /// Returns whether the stop was recorded. Otherwise the process stays marked open, as after
    /// a crash.
    pub async fn close_after(&self, registry: &LineageRegistry) -> bool {
        let admission_closed = registry
            .shutdown_report()
            .is_some_and(|report| report.complete);
        let closed = admission_closed && self.close().await;
        if !closed {
            tracing::warn!(target: "catalog", admission_closed,
                "catalog trust did not stop cleanly; the next start needs a verified model list");
        }
        closed
    }

    /// Stop every trust read, then clear the process-open marker if everything observed is
    /// durable and no write is still running. A file call that an earlier check abandoned is
    /// not waited for, because nothing takes its result.
    pub(crate) async fn close(&self) -> bool {
        let mut changes = self.changed.subscribe();
        let mut saves = self.writer.completions();
        let mut writes = self.writer.running();
        let deadline = Instant::now() + SAVE_BUDGET;
        self.state.lock().unwrap().closing = true;
        self.changed.send_replace(());
        let cleared = loop {
            {
                let mut state = self.state.lock().unwrap();
                if state.open_revision.is_none() {
                    // This process never marked itself open, so there is nothing to clear.
                    return true;
                }
                if state.flight.is_none()
                    && state.active_reads == 0
                    && state.save_revision <= self.writer.durable_revision()
                    && *writes.borrow_and_update() == 0
                {
                    let mut next = state.saved.clone();
                    next.process_open = false;
                    let revision = state.next_ticket((self.now)()).generation;
                    state.save(revision, next, &self.writer);
                    break revision;
                }
            }
            tokio::select! {
                _ = changes.changed() => {},
                _ = saves.changed() => {},
                _ = writes.changed() => {},
                () = sleep_until(deadline) => return false,
            }
        };
        timeout_at(deadline, saves.wait_for(|durable| *durable >= cleared))
            .await
            .is_ok_and(|saved| saved.is_ok())
    }
}

fn withdrawal_check(ticket: Ticket) -> TrustCheck {
    TrustCheck {
        decision: TrustDecision::Withdrawn,
        answered: true,
        ticket,
    }
}

/// Counts one piece of work under [`CatalogTrustReader::while_open`], also when it is dropped.
struct ActiveRead<'a>(&'a CatalogTrustReader);

impl<'a> ActiveRead<'a> {
    fn start(reader: &'a CatalogTrustReader) -> Option<Self> {
        let mut state = reader.state.lock().unwrap();
        if state.closing {
            return None;
        }
        state.active_reads += 1;
        Some(Self(reader))
    }
}

impl Drop for ActiveRead<'_> {
    fn drop(&mut self) {
        self.0.state.lock().unwrap().active_reads -= 1;
        self.0.changed.send_replace(());
    }
}

#[cfg(test)]
mod tests;

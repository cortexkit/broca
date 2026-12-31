//! Restart-safe dispatch of spending card withdrawals. Ordinary budget releases are separate.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::future::pending;
use std::num::NonZeroU32;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::future::{AbortHandle, Abortable, BoxFuture};
use futures::stream::{FuturesUnordered, StreamExt};
use tokio::sync::Notify;
use tokio::time::{sleep_until, timeout, Instant};
use tokio_util::sync::CancellationToken;

use crate::late_results_store::spending::{
    AcknowledgeOutcome, Claim, ConfirmedWithdrawal, Cursor, Error, ForgetOutcome, ListedWithdrawal,
    Page, PreparedSnapshot, State, Withdrawal,
};
use crate::late_results_store::LateResultsStore;

mod prepare;
pub use prepare::{PrepareError, Prepared};

const PAGE_SIZE: NonZeroU32 = NonZeroU32::new(32).unwrap();
const ATTEMPT_LIMIT: usize = 4;
const ATTEMPT_DEADLINE: Duration = Duration::from_secs(2);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SendOutcome {
    Answered,
    Unanswered,
}

#[async_trait::async_trait]
pub trait Transport: Send + Sync {
    /// Withdraw this exact card. An unanswered call can be repeated, including after a restart.
    async fn send(&self, withdrawal: &ConfirmedWithdrawal) -> SendOutcome;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReconcileOutcome {
    Confirmed,
    NotCommitted,
    /// The available evidence does not settle the outcome. Leave the row for the next start.
    Unresolved,
    /// The evidence could not be read yet. Retry in this process.
    Unknown,
}

#[async_trait::async_trait]
pub trait Reconciliation: Send + Sync {
    /// Check whether the exact run terminal record or session deletion named by a startup
    /// Prepared withdrawal committed. Use Unresolved for inconclusive evidence, or Unknown if
    /// the evidence could not be read yet. Absence of a session alone proves neither conclusion.
    ///
    /// The driver times out or drops only the call's future. If the evidence read can outlast
    /// the call, keep it running between calls. Joining repeated calls to that read, bounding
    /// the number of such reads and stopping them are the adapter's responsibility.
    async fn reconcile(&self, withdrawal: &Withdrawal) -> ReconcileOutcome;

    /// Recovery no longer needs evidence for this identity. A detached read must not retain an
    /// answer for it after a live confirmation or a superseding claim has taken over.
    fn discard(&self, _withdrawal: &Withdrawal) {}
}

/// Identifier-free status. Invalid scan results are counted for the last *complete* pass;
/// other counts accrue for the lifetime of the controller.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize)]
pub struct Counts {
    pub recovery_ran: bool,
    pub capture_invalid_rows: usize,
    pub last_scan_invalid_rows: usize,
    pub unresolved_reconciliations: usize,
    pub invalid_writes: usize,
    pub missing_at_promotion: usize,
    pub refused_acknowledgements: usize,
}

/// One dispatch loop over a shared store. The store arbitrates startup across controllers.
pub struct Controller {
    store: Arc<LateResultsStore>,
    transport: Arc<dyn Transport>,
    reconciliation: Arc<dyn Reconciliation>,
    snapshot: Mutex<Option<PreparedSnapshot>>,
    barrier_passed: AtomicBool,
    prepares: prepare::Prepares,
    #[cfg(test)]
    prepare_deadline: Duration,
    confirmations: Mutex<HashSet<Withdrawal>>,
    counts: Mutex<Counts>,
    dirty: AtomicBool,
    wake: Notify,
    #[cfg(test)]
    hooks: tests::Hooks,
}

impl Controller {
    pub fn new(
        store: Arc<LateResultsStore>,
        transport: Arc<dyn Transport>,
        reconciliation: Arc<dyn Reconciliation>,
    ) -> Self {
        Self {
            store,
            transport,
            reconciliation,
            snapshot: Mutex::default(),
            barrier_passed: AtomicBool::new(false),
            prepares: prepare::Prepares::default(),
            #[cfg(test)]
            prepare_deadline: prepare::PREPARE_DEADLINE,
            confirmations: Mutex::default(),
            counts: Mutex::default(),
            dirty: AtomicBool::new(false),
            wake: Notify::new(),
            #[cfg(test)]
            hooks: tests::Hooks::default(),
        }
    }

    #[cfg(test)]
    pub(crate) fn with_prepare_deadline_for_test(mut self, deadline: Duration) -> Self {
        self.prepare_deadline = deadline;
        self
    }

    /// Capture the startup Prepared set without calling either service. Call and await this
    /// before any actor can prepare, and run this same controller. An unavailable capture can
    /// be retried only before the driver starts. The store refuses a second successful capture or
    /// any capture after a run has started.
    pub async fn startup_barrier(&self) -> Result<(), Error> {
        let snapshot = self.store.capture_prepared().await?;
        self.counts.lock().unwrap().capture_invalid_rows = snapshot.invalid_rows;
        *self.snapshot.lock().unwrap() = Some(snapshot);
        self.barrier_passed.store(true, Ordering::Release);
        Ok(())
    }

    pub fn counts(&self) -> Counts {
        *self.counts.lock().unwrap()
    }

    #[cfg(test)]
    pub(crate) fn has_local_confirmation(&self, identity: &Withdrawal) -> bool {
        self.confirmations.lock().unwrap().contains(identity)
    }

    /// Request a full Ready scan, including when the loop has not started yet. Owners call this
    /// after confirming directly in the store. A local `Prepared::confirm` wakes the driver
    /// without requesting a scan.
    pub fn wake(&self) {
        self.dirty.store(true, Ordering::Release);
        self.wake.notify_one();
    }

    /// Run once per store. A run without this controller's successful barrier is Ready-only and
    /// must not be used for normal startup. Stop drops outstanding service calls and waits;
    /// an already dispatched synchronous SQL commit is not interrupted.
    pub async fn run(&self, stop: CancellationToken) -> Result<(), Error> {
        self.store.start_driver().await?;
        let snapshot = self.snapshot.lock().unwrap().take();
        self.counts.lock().unwrap().recovery_ran = snapshot.is_some();
        let mut driver = Driver::new(self);
        if let Some(snapshot) = snapshot {
            let now = Instant::now();
            for claim in snapshot.claims {
                driver.enqueue(now, Job::new(Work::Reconcile(claim)));
            }
        }
        driver.run(&stop).await;
        Ok(())
    }
}

#[derive(Clone, Copy)]
struct Retry(Duration);

impl Default for Retry {
    fn default() -> Self {
        Self(Duration::from_millis(100))
    }
}

impl Retry {
    fn next(&mut self) -> Instant {
        let due = Instant::now() + self.0;
        self.0 = (self.0 * 2).min(Duration::from_secs(60));
        due
    }
}

enum Work {
    Reconcile(Claim),
    Promote { identity: Withdrawal, local: bool },
    Forget(Claim),
    Send(ConfirmedWithdrawal),
    Acknowledge(ConfirmedWithdrawal),
}

impl Work {
    fn identity(&self) -> &Withdrawal {
        match self {
            Self::Reconcile(claim) | Self::Forget(claim) => claim.withdrawal(),
            Self::Promote { identity, .. } => identity,
            Self::Send(confirmed) | Self::Acknowledge(confirmed) => confirmed.withdrawal(),
        }
    }

    fn is_attempt(&self) -> bool {
        matches!(self, Self::Reconcile(_) | Self::Send(_))
    }

    fn kind(&self) -> WorkKind {
        match self {
            Self::Reconcile(_) | Self::Forget(_) => WorkKind::Recovery,
            Self::Promote { local: false, .. } => WorkKind::RecoveryPromotion,
            Self::Promote { local: true, .. } => WorkKind::LocalPromotion,
            Self::Send(_) | Self::Acknowledge(_) => WorkKind::Delivery,
        }
    }
}

struct Job {
    work: Work,
    retry: Retry,
}

impl Job {
    fn new(work: Work) -> Self {
        Self {
            work,
            retry: Retry::default(),
        }
    }
}

enum Step {
    Retry,
    Next(Work),
    Done,
    Unresolved { rescan: bool },
    Rescan,
    Acknowledged,
    RefusedAcknowledgement,
    InvalidWrite,
    MissingPromotion,
}

impl Work {
    async fn execute(&self, controller: &Controller) -> Step {
        let store = &controller.store;
        match self {
            Self::Reconcile(claim) => {
                match store.claim_is_current(claim.clone()).await {
                    Ok(true) => (),
                    Ok(false) => {
                        controller.reconciliation.discard(claim.withdrawal());
                        return Step::Rescan;
                    }
                    Err(error) => return failure(error),
                }
                let answer = timeout(
                    ATTEMPT_DEADLINE,
                    controller.reconciliation.reconcile(claim.withdrawal()),
                )
                .await
                .unwrap_or(ReconcileOutcome::Unknown);
                let current = store.claim_is_current(claim.clone()).await;
                match (answer, current) {
                    // Positive evidence belongs to the identity, not to the captured claim.
                    (ReconcileOutcome::Confirmed, _) => Step::Next(Self::Promote {
                        identity: claim.withdrawal().clone(),
                        local: false,
                    }),
                    // A concurrent promotion might already be Ready. Rescan instead of
                    // asking about an identity whose evidence did not settle the outcome.
                    (ReconcileOutcome::Unresolved, current) => Step::Unresolved {
                        rescan: matches!(current, Ok(false)),
                    },
                    (_, Ok(false)) => Step::Rescan,
                    // Retain the answer if the claim check itself was unavailable; Forget
                    // checks the claim again, without asking the reconciler for new evidence.
                    (ReconcileOutcome::NotCommitted, Ok(true) | Err(Error::Unavailable)) => {
                        Step::Next(Self::Forget(claim.clone()))
                    }
                    (_, Err(error)) => failure(error),
                    (ReconcileOutcome::Unknown, Ok(true)) => Step::Retry,
                }
            }
            Self::Send(confirmed) => {
                match timeout(ATTEMPT_DEADLINE, controller.transport.send(confirmed))
                    .await
                    .unwrap_or(SendOutcome::Unanswered)
                {
                    SendOutcome::Answered => Step::Next(Self::Acknowledge(confirmed.clone())),
                    SendOutcome::Unanswered => Step::Retry,
                }
            }
            Self::Promote { identity, .. } => match store.confirm(identity.clone()).await {
                Ok(confirmed) => Step::Next(Self::Send(confirmed)),
                Err(Error::Missing) => Step::MissingPromotion,
                Err(error) => failure(error),
            },
            Self::Forget(claim) => {
                // Recheck even on write retries; the store also checks inside the transaction.
                match store.claim_is_current(claim.clone()).await {
                    Ok(true) => (),
                    Ok(false) => return Step::Rescan,
                    Err(error) => return failure(error),
                }
                #[cfg(test)]
                controller
                    .hooks
                    .hold_write_at(tests::WritePoint::BeforeForget)
                    .await;
                match store.forget_uncommitted(claim.clone()).await {
                    Ok(ForgetOutcome::Forgotten) => Step::Done,
                    Ok(
                        ForgetOutcome::Absent
                        | ForgetOutcome::Superseded
                        | ForgetOutcome::AlreadyReady,
                    ) => Step::Rescan,
                    Err(error) => failure(error),
                }
            }
            Self::Acknowledge(confirmed) => {
                let result = store.acknowledge(confirmed.clone()).await;
                #[cfg(test)]
                controller
                    .hooks
                    .hold_write_at(tests::WritePoint::AfterAcknowledge)
                    .await;
                match result {
                    Ok(AcknowledgeOutcome::Acknowledged) => Step::Acknowledged,
                    Ok(AcknowledgeOutcome::RefusedPrepared) => Step::RefusedAcknowledgement,
                    Err(error) => failure(error),
                }
            }
        }
    }
}

fn failure(error: Error) -> Step {
    match error {
        Error::Unavailable => Step::Retry,
        Error::InvalidRow => Step::InvalidWrite,
        Error::Missing | Error::AlreadyCaptured | Error::DriverStarted => {
            unreachable!("store operation returned a result for a different operation")
        }
    }
}

// The serial orders equal deadlines and distinguishes a late completion from replacement work.
type Ticket = (Instant, u64);
type Completion = (Ticket, Job, Step);
type AttemptResult = Result<Completion, (Ticket, Withdrawal)>;

enum Location {
    AttemptDue,
    AttemptRunning(AbortHandle),
    Cancelling(Work),
    WriteDue,
    WriteRunning,
}

struct Tracking {
    ticket: Ticket,
    location: Location,
    kind: WorkKind,
    pending_confirmation: bool,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum WorkKind {
    Recovery,
    RecoveryPromotion,
    LocalPromotion,
    Delivery,
}

#[derive(Default)]
struct ScanPass {
    after: Option<Cursor>,
    invalid_rows: usize,
    // A read page can finish after a local acknowledgement has already removed its row.
    retired_acknowledgements: HashSet<Withdrawal>,
}

struct Driver<'a> {
    controller: &'a Controller,
    serial: u64,
    tracking: HashMap<Withdrawal, Tracking>,
    attempt_queue: BTreeMap<Ticket, Job>,
    attempts: FuturesUnordered<BoxFuture<'a, AttemptResult>>,
    write_queue: BTreeMap<Ticket, Job>,
    write: Option<BoxFuture<'a, Completion>>,
    scan_retry: Retry,
    scan_due: Option<Instant>,
    scan: Option<ScanPass>,
    page: Option<BoxFuture<'a, Result<Page, Error>>>,
}

impl<'a> Driver<'a> {
    fn new(controller: &'a Controller) -> Self {
        Self {
            controller,
            serial: 0,
            tracking: HashMap::new(),
            attempt_queue: BTreeMap::new(),
            attempts: FuturesUnordered::new(),
            write_queue: BTreeMap::new(),
            write: None,
            scan_retry: Retry::default(),
            scan_due: Some(Instant::now()),
            scan: None,
            page: None,
        }
    }

    fn enqueue(&mut self, due: Instant, job: Job) {
        let ticket = (due, self.serial);
        self.serial += 1;
        let is_attempt = job.work.is_attempt();
        let location = if is_attempt {
            Location::AttemptDue
        } else {
            Location::WriteDue
        };
        let current = self.tracking.entry(job.work.identity().clone());
        let current = current.or_insert_with(|| Tracking {
            ticket,
            location: Location::WriteDue,
            kind: job.work.kind(),
            pending_confirmation: false,
        });
        current.ticket = ticket;
        current.location = location;
        current.kind = job.work.kind();
        if is_attempt {
            self.attempt_queue.insert(ticket, job);
        } else {
            self.write_queue.insert(ticket, job);
        }
    }

    fn ready(&mut self, confirmed: ConfirmedWithdrawal) {
        let identity = confirmed.withdrawal();
        if self
            .scan
            .as_ref()
            .is_some_and(|pass| pass.retired_acknowledgements.contains(identity))
        {
            return;
        }
        self.replace_recovery(Work::Send(confirmed));
    }

    fn confirm(&mut self, identity: Withdrawal) {
        self.replace_recovery(Work::Promote {
            identity,
            local: true,
        });
    }

    fn drain_confirmations(&mut self) {
        let confirmations = std::mem::take(&mut *self.controller.confirmations.lock().unwrap());
        for identity in confirmations {
            #[cfg(test)]
            let observed = identity.clone();
            self.confirm(identity);
            #[cfg(test)]
            self.controller
                .hooks
                .observe(tests::Event::ConfirmationDrained(observed));
        }
    }

    fn replace_recovery(&mut self, replacement: Work) {
        let identity = replacement.identity();
        self.controller.reconciliation.discard(identity);
        let kind = replacement.kind();
        let local = kind == WorkKind::LocalPromotion;
        if let Some(tracked) = self.tracking.get_mut(identity) {
            if !(tracked.kind == WorkKind::Recovery
                || !local && tracked.kind == WorkKind::RecoveryPromotion)
            {
                // A local confirmation may still be needed after the acknowledgement, if another
                // writer has prepared the identity again. Keep one until the active work ends.
                tracked.pending_confirmation |= local;
                return;
            }
            // Supersede recovery without interrupting an already dispatched SQL write.
            match &tracked.location {
                Location::AttemptDue => {
                    self.attempt_queue.remove(&tracked.ticket);
                }
                Location::AttemptRunning(abort) => {
                    abort.abort();
                    // The abort handle only signals cancellation. Wait until polling
                    // the aborted attempt has actually dropped the reconciliation future.
                    tracked.location = Location::Cancelling(replacement);
                    tracked.kind = kind;
                    return;
                }
                Location::WriteDue => {
                    self.write_queue.remove(&tracked.ticket);
                }
                Location::WriteRunning => (),
                Location::Cancelling(_) => unreachable!("recovery has already been replaced"),
            }
        }
        self.enqueue(Instant::now(), Job::new(replacement));
    }

    fn complete(&mut self, (ticket, mut job, step): Completion) {
        let identity = job.work.identity();
        if !self
            .tracking
            .get(identity)
            .is_some_and(|t| t.ticket == ticket)
        {
            return;
        }
        let tracked = self.tracking.remove(identity).unwrap();
        let pending = tracked.pending_confirmation.then(|| identity.clone());
        #[cfg(test)]
        let finished = (!matches!(step, Step::Next(_) | Step::Retry)).then(|| identity.clone());
        match step {
            Step::Next(work) => self.enqueue(Instant::now(), Job::new(work)),
            Step::Retry => {
                let due = job.retry.next();
                #[cfg(test)]
                self.controller
                    .hooks
                    .observe(tests::Event::Retried(identity.clone(), due));
                self.enqueue(due, job);
            }
            Step::Rescan => self.controller.wake(),
            Step::Done => (),
            Step::Unresolved { rescan } => {
                self.controller
                    .counts
                    .lock()
                    .unwrap()
                    .unresolved_reconciliations += 1;
                if rescan {
                    self.controller.wake();
                }
            }
            Step::Acknowledged | Step::RefusedAcknowledgement | Step::InvalidWrite => {
                if matches!(job.work, Work::Acknowledge(_)) {
                    if let Some(pass) = &mut self.scan {
                        pass.retired_acknowledgements.insert(identity.clone());
                    }
                }
                let mut counts = self.controller.counts.lock().unwrap();
                match step {
                    Step::RefusedAcknowledgement => counts.refused_acknowledgements += 1,
                    Step::InvalidWrite => counts.invalid_writes += 1,
                    _ => (),
                }
            }
            Step::MissingPromotion => {
                self.controller.counts.lock().unwrap().missing_at_promotion += 1
            }
        }
        #[cfg(test)]
        if let Some(identity) = finished {
            self.controller
                .hooks
                .observe(tests::Event::Finished(identity));
        }
        if let Some(identity) = pending {
            self.confirm(identity);
        }
    }

    fn start_due(&mut self, now: Instant) {
        let controller = self.controller;
        while self.attempts.len() < ATTEMPT_LIMIT {
            let Some((ticket, job)) = pop_due(&mut self.attempt_queue, now) else {
                break;
            };
            let (abort, registration) = AbortHandle::new_pair();
            self.tracking.get_mut(job.work.identity()).unwrap().location =
                Location::AttemptRunning(abort);
            let identity = job.work.identity().clone();
            self.attempts.push(Box::pin(async move {
                Abortable::new(execute(controller, ticket, job), registration)
                    .await
                    .map_err(|_| (ticket, identity))
            }));
        }
        if self.write.is_none() {
            if let Some((ticket, job)) = pop_due(&mut self.write_queue, now) {
                self.tracking.get_mut(job.work.identity()).unwrap().location =
                    Location::WriteRunning;
                self.write = Some(Box::pin(execute(controller, ticket, job)));
            }
        }
        if self.page.is_some() {
            return;
        }
        if self.scan.is_none() {
            match self.scan_due {
                Some(due) if due > now => return,
                None if !controller.dirty.load(Ordering::Acquire) => return,
                _ => (),
            }
            // Only the start of a full pass consumes wakes. Wakes during a pass require
            // another pass; wakes during backoff join the already scheduled retry.
            controller.dirty.swap(false, Ordering::AcqRel);
            self.scan_due = None;
            self.scan = Some(ScanPass::default());
        }
        let after = self.scan.as_ref().unwrap().after.clone();
        self.page = Some(Box::pin(async move {
            #[cfg(test)]
            let first = after.is_none();
            let page = controller.store.list(State::Ready, after, PAGE_SIZE).await;
            #[cfg(test)]
            controller.hooks.after_page(first, &page).await;
            page
        }));
    }

    fn finish_page(&mut self, result: Result<Page, Error>) {
        self.page = None;
        let page = match result {
            Ok(page) => page,
            Err(Error::Unavailable) => {
                self.scan = None;
                let due = self.scan_retry.next();
                self.scan_due = Some(due);
                #[cfg(test)]
                self.controller
                    .hooks
                    .observe(tests::Event::ScanRetried(due));
                return;
            }
            Err(_) => unreachable!("list reports invalid rows in the page, not as errors"),
        };
        for row in page.rows {
            match row {
                ListedWithdrawal::Ready(confirmed) => self.ready(confirmed),
                ListedWithdrawal::Invalid => self.scan.as_mut().unwrap().invalid_rows += 1,
                ListedWithdrawal::Prepared(_) => unreachable!("page requested Ready only"),
            }
        }
        self.scan.as_mut().unwrap().after = page.next;
        if self.scan.as_ref().unwrap().after.is_none() {
            let pass = self.scan.take().unwrap();
            self.controller
                .counts
                .lock()
                .unwrap()
                .last_scan_invalid_rows = pass.invalid_rows;
            self.scan_retry = Retry::default();
            #[cfg(test)]
            self.controller.hooks.observe(tests::Event::ScanComplete);
        }
    }

    fn deadline(&self) -> Option<Instant> {
        let attempt = (self.attempts.len() < ATTEMPT_LIMIT)
            .then(|| first_due(&self.attempt_queue))
            .flatten();
        let write = self
            .write
            .is_none()
            .then(|| first_due(&self.write_queue))
            .flatten();
        [attempt, write, self.scan_due].into_iter().flatten().min()
    }

    fn finish_attempt(&mut self, result: AttemptResult) {
        match result {
            Ok(completion) => self.complete(completion),
            Err((ticket, identity)) => {
                let tracked = self
                    .tracking
                    .remove(&identity)
                    .expect("aborted recovery is tracked");
                debug_assert_eq!(tracked.ticket, ticket);
                let Location::Cancelling(replacement) = tracked.location else {
                    unreachable!("aborted recovery has no replacement")
                };
                self.enqueue(Instant::now(), Job::new(replacement));
                if tracked.pending_confirmation {
                    self.confirm(identity);
                }
            }
        }
    }

    async fn run(&mut self, stop: &CancellationToken) {
        while !stop.is_cancelled() {
            self.drain_confirmations();
            self.start_due(Instant::now());
            let deadline = self.deadline();
            tokio::select! {
                _ = stop.cancelled() => break,
                _ = self.controller.wake.notified() => (),
                _ = wait_until(deadline) => (),
                Some(result) = self.attempts.next(), if !self.attempts.is_empty() => {
                    self.finish_attempt(result);
                }
                result = async { self.write.as_mut().unwrap().await }, if self.write.is_some() => {
                    self.write = None;
                    self.complete(result);
                }
                result = async { self.page.as_mut().unwrap().await }, if self.page.is_some() => {
                    self.finish_page(result);
                }
            }
        }
    }
}

fn first_due(queue: &BTreeMap<Ticket, Job>) -> Option<Instant> {
    queue.first_key_value().map(|(ticket, _)| ticket.0)
}

fn pop_due(queue: &mut BTreeMap<Ticket, Job>, now: Instant) -> Option<(Ticket, Job)> {
    if first_due(queue)? <= now {
        queue.pop_first()
    } else {
        None
    }
}

async fn execute(controller: &Controller, ticket: Ticket, job: Job) -> Completion {
    let step = job.work.execute(controller).await;
    (ticket, job, step)
}

async fn wait_until(deadline: Option<Instant>) {
    match deadline {
        Some(due) => sleep_until(due).await,
        None => pending().await,
    }
}

#[cfg(test)]
mod tests;

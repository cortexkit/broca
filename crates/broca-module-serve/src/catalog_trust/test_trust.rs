//! A trust reader whose answers and clock a test sets, also for the tests of the serving program,
//! which see this library only as built with the `test-clock` feature.

use super::*;

use super::reader::{ClockHold, SAVE_BUDGET};
use super::store::DiskStore;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

/// Distinguishes a withdrawal write from the verified write that can end its hold.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum TestTrustSave {
    Withdrawal,
    Verified,
    Other,
}

type WriteHook = dyn Fn(TestTrustSave) -> io::Result<()> + Send + Sync;

pub struct TestTrust {
    pub reader: Arc<CatalogTrustReader>,
    answer: Arc<Mutex<TrustObservation>>,
    ahead_ms: Arc<AtomicU64>,
    held_at: Arc<Mutex<Option<Instant>>>,
    clock_hold: Arc<ClockHold>,
    reads: Arc<AtomicUsize>,
    writes: Arc<AtomicUsize>,
    before_write: Arc<Mutex<Option<Arc<WriteHook>>>>,
}

impl TestTrust {
    /// Opens the state saved under `state_root`. Every read finds `record` until
    /// [`Self::answer`] changes it.
    pub fn open(state_root: &Path, record: CatalogTrust) -> Self {
        Self::with_disk(DiskStore::new(state_root.to_owned()), record, None)
    }

    /// Starts with the real process-open write still to do. Fails that write (or its directory
    /// sync) until `fail` is cleared.
    pub fn opening(
        state_root: &Path,
        record: CatalogTrust,
        fail: Arc<AtomicBool>,
        at_sync: bool,
    ) -> Self {
        Self::with_disk(
            DiskStore::new(state_root.to_owned()),
            record,
            Some((fail, at_sync)),
        )
    }

    fn with_disk(
        mut disk: DiskStore,
        record: CatalogTrust,
        opening: Option<(Arc<AtomicBool>, bool)>,
    ) -> Self {
        let answer = Arc::new(Mutex::new(TrustObservation::Record(record)));
        let ahead_ms = Arc::new(AtomicU64::new(0));
        let held_at: Arc<Mutex<Option<Instant>>> = Arc::new(Mutex::new(None));
        let reads = Arc::new(AtomicUsize::new(0));
        let writes = Arc::new(AtomicUsize::new(0));
        let before_write: Arc<Mutex<Option<Arc<WriteHook>>>> = Default::default();
        disk.before_publish = Box::new({
            let (writes, hook, opening) = (writes.clone(), before_write.clone(), opening.clone());
            move |value| {
                writes.fetch_add(1, Ordering::SeqCst);
                if opening
                    .as_ref()
                    .is_some_and(|(fail, sync)| !sync && fail.load(Ordering::SeqCst))
                {
                    return Err(io::Error::other("injected process-open write failure"));
                }
                let hook = hook.lock().unwrap().clone();
                let kind = if value.remembered_withdrawal {
                    TestTrustSave::Withdrawal
                } else if matches!(&value.last_trust, store::LastTrust::Record(record)
                    if record.state == fusiform_protocol::CatalogTrustState::Verified)
                {
                    TestTrustSave::Verified
                } else {
                    TestTrustSave::Other
                };
                hook.map_or(Ok(()), |hook| hook(kind))
            }
        });
        if let Some((fail, true)) = &opening {
            let fail = fail.clone();
            disk.before_dir_sync = Box::new(move |_| {
                if fail.load(Ordering::SeqCst) {
                    Err(io::Error::other("injected process-open sync failure"))
                } else {
                    Ok(())
                }
            });
        }
        let (read, ahead, counted) = (answer.clone(), ahead_ms.clone(), reads.clone());
        let held_for_clock = held_at.clone();
        let reader = CatalogTrustReader::with_test_disk(
            disk,
            move || {
                let base = *held_for_clock.lock().unwrap();
                base.unwrap_or_else(Instant::now)
                    + Duration::from_millis(ahead.load(Ordering::SeqCst))
            },
            move || {
                counted.fetch_add(1, Ordering::SeqCst);
                read.lock().unwrap().clone()
            },
            opening.is_some(),
        );
        *reader.run_patience.lock().unwrap() = Some(SAVE_BUDGET);
        let clock_hold = reader.clock_hold();
        Self {
            reader,
            answer,
            ahead_ms,
            held_at,
            clock_hold,
            reads,
            writes,
            before_write,
        }
    }

    /// Has runs wait for an answer as long as the served program does. Otherwise a test's runs
    /// give up as early as a new send.
    #[cfg(test)]
    pub(super) fn with_full_patience(self) -> Self {
        *self.reader.run_patience.lock().unwrap() = None;
        self
    }

    /// Holds the clock where it stands, so that a check only times out when
    /// [`Self::advance_past_save_budget`] moves it, never from real time passing. Until then
    /// the reader waits for a wake rather than sleeping on real timers. [`Self::release_clock`]
    /// lets the clock run from real time again.
    pub fn hold_clock(&self) {
        let mut held = self.held_at.lock().unwrap();
        if held.is_none() {
            *held = Some(Instant::now());
        }
        drop(held);
        self.clock_hold.held.store(true, Ordering::SeqCst);
        self.clock_hold.wakes.send_replace(());
    }

    /// Lets the clock run from real time again (keeping any offset already added).
    pub fn release_clock(&self) {
        *self.held_at.lock().unwrap() = None;
        self.clock_hold.held.store(false, Ordering::SeqCst);
        self.clock_hold.wakes.send_replace(());
    }

    /// Moves the clock by `SAVE_BUDGET` and wakes the reader's waits.
    pub fn advance_past_save_budget(&self) {
        self.ahead_ms
            .fetch_add(SAVE_BUDGET.as_millis() as u64, Ordering::SeqCst);
        self.clock_hold.wakes.send_replace(());
    }

    /// Counts write attempts, not just completed changes to the store.
    pub fn writes(&self) -> usize {
        self.writes.load(Ordering::SeqCst)
    }

    pub fn before_save(
        &self,
        hook: impl Fn(TestTrustSave) -> io::Result<()> + Send + Sync + 'static,
    ) {
        *self.before_write.lock().unwrap() = Some(Arc::new(hook));
    }

    pub async fn saved(&self) {
        self.reader.save_observed_for_test().await;
    }

    /// Waits until nothing writes into the state root any more. Call it before removing that folder:
    /// what a check learned is saved in the background, after the check has its answer.
    pub async fn writes_ended(&self) {
        self.reader.writes_ended_for_test().await;
    }

    /// End the verification requirement only when a verified record permits the installed catalog.
    pub fn follow_installed_list(&self) {
        self.reader.follow_saved_list(|| {
            broca_catalog::catalog()
                .ok()
                .map(|catalog| catalog.trust_id().map(str::to_owned))
        });
    }

    /// How often the record was read so far. Checks within a second of a read share its answer.
    pub fn reads(&self) -> usize {
        self.reads.load(Ordering::SeqCst)
    }

    /// What reads find from now on: a record, or no answer from the file or the service. A
    /// permission given before stays usable until it expires.
    pub fn answer(&self, record: Option<CatalogTrust>) {
        *self.answer.lock().unwrap() =
            record.map_or(TrustObservation::NoAnswer, TrustObservation::Record);
    }

    /// Model Catalog answers and serves no trust record.
    pub fn answer_legacy(&self) {
        *self.answer.lock().unwrap() = TrustObservation::Legacy;
    }

    /// Ask for a new observation without moving the clock used by an outstanding wait.
    pub fn forget_permission(&self) {
        self.reader.forget_result();
    }

    /// Model Catalog refuses a read of its list as withdrawn, as a refresh would report it.
    pub fn refuse_as_withdrawn(&self) {
        self.reader.note_withdrawal();
    }

    /// Moves the reader's clock past the longest time one result may be used.
    pub fn expire_permission(&self) {
        let window = CHECK_WINDOW.as_millis() as u64;
        self.ahead_ms.fetch_add(window, Ordering::SeqCst);
        self.clock_hold.wakes.send_replace(());
    }

    /// Model Catalog refuses its list as withdrawn once the next request's check has its answer,
    /// before the check can use it.
    pub fn withdraw_at_next_answer(&self) {
        self.withdraw_after_answers(0);
    }

    /// The same, once `before` checks have been answered as usual.
    pub fn withdraw_after_answers(&self, before: usize) {
        let answered = AtomicUsize::new(0);
        self.at_next_answers(before + 1, move |reader| {
            if answered.fetch_add(1, Ordering::SeqCst) == before {
                reader.note_withdrawal();
            }
        });
    }

    /// The count of all checks answered from now on.
    pub fn count_checks(&self) -> Arc<AtomicUsize> {
        self.at_next_answers(0, |_| {})
    }

    /// Each of the next `times` answers expires before the check that asked can use it. Returns
    /// the count of all answers given from now on.
    #[cfg(test)]
    pub(super) fn expire_next_answers(&self, times: usize) -> Arc<AtomicUsize> {
        let ahead = self.ahead_ms.clone();
        self.at_next_answers(times, move |_| {
            ahead.fetch_add(CHECK_WINDOW.as_millis() as u64, Ordering::SeqCst);
        })
    }

    fn at_next_answers(
        &self,
        times: usize,
        change: impl Fn(&CatalogTrustReader) + Send + 'static,
    ) -> Arc<AtomicUsize> {
        let answers = Arc::new(AtomicUsize::new(0));
        let counted = answers.clone();
        *self.reader.on_answer.lock().unwrap() = Some(Box::new(move |reader| {
            if counted.fetch_add(1, Ordering::SeqCst) < times {
                change(reader);
            }
        }));
        answers
    }
}

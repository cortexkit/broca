//! A trust reader whose answers and clock a test sets, also for the tests of the serving program,
//! which see this library only as built with the `test-clock` feature.

use super::*;

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

pub struct TestTrust {
    pub reader: Arc<CatalogTrustReader>,
    answer: Arc<Mutex<TrustObservation>>,
    ahead_ms: Arc<AtomicU64>,
    reads: Arc<AtomicUsize>,
}

impl TestTrust {
    /// Opens the state saved under `state_root`. Every read finds `record` until
    /// [`Self::answer`] changes it.
    pub fn open(state_root: &Path, record: CatalogTrust) -> Self {
        let answer = Arc::new(Mutex::new(TrustObservation::Record(record)));
        let ahead_ms = Arc::new(AtomicU64::new(0));
        let reads = Arc::new(AtomicUsize::new(0));
        let (read, ahead, counted) = (answer.clone(), ahead_ms.clone(), reads.clone());
        let reader = CatalogTrustReader::with_test_clock(
            state_root,
            move || Instant::now() + Duration::from_millis(ahead.load(Ordering::SeqCst)),
            move || {
                counted.fetch_add(1, Ordering::SeqCst);
                read.lock().unwrap().clone()
            },
        );
        Self {
            reader,
            answer,
            ahead_ms,
            reads,
        }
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

    /// Model Catalog refuses a read of its list as withdrawn, as a refresh would report it.
    pub fn refuse_as_withdrawn(&self) {
        self.reader.note_withdrawal();
    }

    /// Moves the reader's clock past the longest time one result may be used.
    pub fn expire_permission(&self) {
        let window = CHECK_WINDOW.as_millis() as u64;
        self.ahead_ms.fetch_add(window, Ordering::SeqCst);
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

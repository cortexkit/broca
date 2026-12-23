//! A trust reader whose answers and clock a test sets, also for the tests of the serving program,
//! which see this library only as built with the `test-clock` feature.

use super::*;

use std::sync::atomic::{AtomicU64, Ordering};

pub struct TestTrust {
    pub reader: Arc<CatalogTrustReader>,
    answer: Arc<Mutex<TrustObservation>>,
    ahead_ms: Arc<AtomicU64>,
}

impl TestTrust {
    /// Opens the state saved under `state_root`. Every read finds `record` until
    /// [`Self::answer`] changes it.
    pub fn open(state_root: &Path, record: CatalogTrust) -> Self {
        let answer = Arc::new(Mutex::new(TrustObservation::Record(record)));
        let ahead_ms = Arc::new(AtomicU64::new(0));
        let (read, ahead) = (answer.clone(), ahead_ms.clone());
        let reader = CatalogTrustReader::with_test_clock(
            state_root,
            move || Instant::now() + Duration::from_millis(ahead.load(Ordering::SeqCst)),
            move || read.lock().unwrap().clone(),
        );
        Self {
            reader,
            answer,
            ahead_ms,
        }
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

    /// Moves the reader's clock past the longest time one result may be used.
    pub fn expire_permission(&self) {
        let window = CHECK_WINDOW.as_millis() as u64;
        self.ahead_ms.fetch_add(window, Ordering::SeqCst);
    }
}

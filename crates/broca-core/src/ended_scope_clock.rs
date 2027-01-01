//! Count only a continuous series of authoritative ended-scope answers.

#[derive(Clone, Copy)]
pub struct OwnerReadiness {
    pub synced: bool,
    pub configured: bool,
}

impl OwnerReadiness {
    /// An owner not configured for this service cannot sync later.
    pub fn confirms_end(self) -> bool {
        self.synced || !self.configured
    }
}

pub const END_WAIT_MS: u64 = 60_000;

pub struct EndedScopeClock<T> {
    since: Option<T>,
}

impl<T> Default for EndedScopeClock<T> {
    fn default() -> Self {
        Self { since: None }
    }
}

impl<T> EndedScopeClock<T> {
    /// Pass no readiness for an answer that does not attest an ended scope. A missing or
    /// provisional answer breaks the streak, so the next authoritative answer starts afresh.
    pub fn observe(
        &mut self,
        ended: Option<OwnerReadiness>,
        now: impl FnOnce() -> T,
    ) -> Option<&T> {
        if ended.is_some_and(OwnerReadiness::confirms_end) {
            self.since.get_or_insert_with(now);
        } else {
            self.since = None;
        }
        self.since.as_ref()
    }

    pub fn since(&self) -> Option<&T> {
        self.since.as_ref()
    }
}

#[test]
fn ended_scope_clock_restarts_after_a_provisional_or_missing_answer() {
    let synced = OwnerReadiness {
        synced: true,
        configured: true,
    };
    let unsynced = OwnerReadiness {
        synced: false,
        configured: true,
    };
    let absent = OwnerReadiness {
        synced: false,
        configured: false,
    };
    let mut time = EndedScopeClock::default();
    assert_eq!(time.observe(Some(synced), || 10), Some(&10));
    assert_eq!(time.observe(Some(absent), || 20), Some(&10));
    assert_eq!(time.observe(Some(unsynced), || 30), None);
    assert_eq!(time.observe(Some(absent), || 40), Some(&40));
    assert_eq!(time.observe(None, || 50), None);
    assert_eq!(time.observe(Some(synced), || 60), Some(&60));
}

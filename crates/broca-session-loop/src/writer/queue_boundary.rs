use std::collections::HashSet;
use std::sync::{Arc, Mutex, MutexGuard};

/// In-memory evidence about one boundary's collected queue entries.
pub struct QueueBoundary(pub(crate) Arc<Mutex<QueueBoundaryState>>);

pub(crate) struct QueueBoundaryState {
    pub(crate) selected: bool,
    pub(crate) refusal_mode: bool,
    pub(crate) live: HashSet<String>,
}

impl QueueBoundary {
    pub(crate) fn new(selected: bool, refusal_mode: bool, submission_ids: &[&str]) -> Self {
        Self(Arc::new(Mutex::new(QueueBoundaryState {
            selected,
            refusal_mode,
            live: submission_ids.iter().map(|id| (*id).to_owned()).collect(),
        })))
    }

    pub(crate) fn state(&self) -> MutexGuard<'_, QueueBoundaryState> {
        self.0.lock().expect("queue boundary state")
    }
}

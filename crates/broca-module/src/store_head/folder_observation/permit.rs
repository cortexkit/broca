use super::{BindState, Kernel, Lifetime, Refusal};
use crate::store_head::folder_claim::Claim;
use broca_store::session_folder::FolderRevision;

/// A checked start that cannot yet be seen in a head. Dropping before the append
/// is safe; dropping after a possible append requires reopening from the log.
pub(crate) struct StartPermit {
    lifetime: Lifetime,
    epoch: u64,
    generation: u64,
    append_unresolved: bool,
    confirmation: Option<(Kernel, FolderRevision)>,
}

impl StartPermit {
    pub(super) fn insert(lifetime: Lifetime, state: &mut BindState, epoch: u64) -> Self {
        *state.starts.entry(epoch).or_default() += 1;
        Self {
            lifetime,
            epoch,
            generation: state.generation,
            append_unresolved: false,
            confirmation: None,
        }
    }

    pub(crate) fn confirm_folderless(&mut self, kernel: Kernel, revision: FolderRevision) {
        self.confirmation = Some((kernel, revision));
    }

    pub(crate) fn epoch(&self) -> u64 {
        self.epoch
    }

    pub(crate) fn before_append(&mut self) -> Result<(), Refusal> {
        let state = self
            .lifetime
            .shared
            .fence
            .state
            .lock()
            .expect("folder bind lock poisoned");
        if state.retired || state.generation != self.generation || state.uncertain {
            return Err(Refusal::Retry);
        }
        self.append_unresolved = true;
        Ok(())
    }

    pub(crate) fn applied(mut self) {
        self.append_unresolved = false;
        if let Some((kernel, revision)) = self.confirmation.take() {
            crate::store_open::blocking::section(&mut || {
                let mut state = self
                    .lifetime
                    .shared
                    .fence
                    .state
                    .lock()
                    .expect("folder bind lock poisoned");
                if state.generation == self.generation
                    && !state.retired
                    && !state.heard_folder()
                    && kernel
                        .store
                        .confirm_folderless_start(&self.lifetime.identity, revision)
                        .is_err()
                {
                    state.fail(false);
                }
            });
        }
    }

    pub(crate) fn append_refused(&mut self) {
        self.append_unresolved = false;
    }
}

impl Drop for StartPermit {
    fn drop(&mut self) {
        let fence = &self.lifetime.shared.fence;
        let mut state = fence.state.lock().expect("folder bind lock poisoned");
        let count = state
            .starts
            .get_mut(&self.epoch)
            .expect("registered start permit");
        *count -= 1;
        if *count == 0 {
            state.starts.remove(&self.epoch);
        }
        state.uncertain |= self.append_unresolved;
    }
}

impl Claim {
    pub(crate) fn reopened(&self) {
        let mut state = self.fence.state.lock().expect("folder bind lock poisoned");
        state.uncertain = false;
    }
    pub(crate) fn older_start_pending(&self, epoch: u64) -> Result<bool, Refusal> {
        let mut state = self.fence.state.lock().expect("folder bind lock poisoned");
        use std::sync::atomic::Ordering;
        let pending = self.fence.in_flight.load(Ordering::Acquire);
        state.absorb_abandoned(&self.fence);
        if pending != 0 || state.uncertain || state.retired || state.failure.is_some() {
            return Err(Refusal::Retry);
        }
        Ok(state.starts.range(..epoch).next().is_some())
    }
}

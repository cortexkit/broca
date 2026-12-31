use super::{Inner, LineageRegistry, RegistryHandle};

/// Accept and start selected turns together. With the switch off, older queued replacements
/// still occupy their place in line but cannot start or join a run.
pub(crate) const SELECTED_TURN_ENABLED: bool = false;

impl LineageRegistry {
    #[cfg(all(debug_assertions, feature = "test-clock"))]
    #[doc(hidden)]
    pub fn enable_selected_turns_for_test(&self) {
        self.inner
            .selected_turns
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }

    pub(crate) fn runs_selected_turns(&self) -> bool {
        self.inner.runs_selected_turns()
    }
}

impl RegistryHandle {
    pub(crate) fn runs_selected_turns(&self) -> bool {
        self.inner.runs_selected_turns()
    }
}

impl Inner {
    fn runs_selected_turns(&self) -> bool {
        #[cfg(all(debug_assertions, feature = "test-clock"))]
        if self
            .selected_turns
            .load(std::sync::atomic::Ordering::Relaxed)
        {
            return true;
        }
        SELECTED_TURN_ENABLED
    }
}

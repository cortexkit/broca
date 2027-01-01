use super::{Inner, LineageRegistry, RegistryHandle};

/// Accept and start selected turns together. With the switch off, older queued replacements
/// still occupy their place in line but cannot start or join a run. Their format,
/// record-fields/v32, was first read by the public version 0.4.304.
const SELECTED_TURN_ENABLED: bool = true;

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
        selected_turn_enabled()
    }
}

/// Whether this process starts a turn on the model chosen for a message that is sent again. A test
/// can start one that only reads such messages, as the version before this one does.
pub(crate) fn selected_turn_enabled() -> bool {
    #[cfg(all(debug_assertions, feature = "test-hooks"))]
    if let Some(on) = std::env::var_os("BROCA_TEST_HOOKS_SELECTED_TURN_V1") {
        return on == "1";
    }
    SELECTED_TURN_ENABLED
}

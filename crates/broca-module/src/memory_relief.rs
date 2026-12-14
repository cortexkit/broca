const MIN_FREED_BYTES: u64 = 8 * 1024 * 1024;

/// Mark a large free for the next allocator relief tick, without running relief here.
pub(crate) fn note_large_free(bytes: u64) {
    if bytes >= MIN_FREED_BYTES {
        broca_memory_relief::note_freed();
        #[cfg(test)]
        TEST_GATE.with(broca_memory_relief::ReliefGate::note_freed);
    }
}

/// Keep this field after the counted owner so that the owner drops before the notification.
pub(crate) struct AfterFree(u64);

impl AfterFree {
    pub(crate) fn new(bytes: u64) -> Self {
        Self(bytes)
    }

    pub(crate) fn bytes(&self) -> u64 {
        self.0
    }

    pub(crate) fn set_bytes(&mut self, bytes: u64) {
        self.0 = bytes;
    }
}

impl Drop for AfterFree {
    fn drop(&mut self) {
        note_large_free(self.0);
    }
}

#[cfg(test)]
thread_local! {
    // Test ticks use a separate gate per test thread and supply their own monotonic time.
    pub(crate) static TEST_GATE: broca_memory_relief::ReliefGate =
        const { broca_memory_relief::ReliefGate::new(broca_memory_relief::MIN_INTERVAL) };
}

//! Giving freed heap pages back to the system from async code.

/// Call after freeing something large: gives its pages back now, or leaves them to the module's
/// periodic hook when the last release was too recent.
pub(crate) async fn give_back_freed() {
    broca_memory_relief::note_freed();
    #[cfg(test)]
    GIVEN_BACK.with(|times| times.set(times.get() + 1));
    release_if_due().await;
}

#[cfg(test)]
thread_local! {
    /// How often a test's thread called [`give_back_freed`]. The gate behind it is shared by the
    /// whole process, so a test can't tell from it what its own code did.
    pub(crate) static GIVEN_BACK: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
}

/// Runs [`broca_memory_relief::release_if_due`] on a thread that may block: with a large heap the
/// allocator's walk takes long enough to hold up an async worker.
pub async fn release_if_due() {
    if let Ok(Some(released)) =
        tokio::task::spawn_blocking(broca_memory_relief::release_if_due).await
    {
        tracing::info!(target: "lifecycle", "returned freed heap pages: {released:?}");
    }
}

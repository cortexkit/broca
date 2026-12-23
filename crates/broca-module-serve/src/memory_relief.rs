//! Giving freed heap pages back to the system from async code.

/// Call after freeing something large: gives its pages back now, or leaves them to the module's
/// periodic hook when the last release was too recent.
pub(crate) async fn give_back_freed() {
    broca_memory_relief::note_freed();
    #[cfg(test)]
    GIVEN_BACK.with(|times| times.set(times.get() + 1));
    release_if_due().await;
}

/// Call after freeing something large that outlived the async work it was for: the module's
/// periodic hook gives its pages back.
pub(crate) fn note_late_free() {
    broca_memory_relief::note_freed();
    #[cfg(test)]
    LATE_FREES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
}

#[cfg(test)]
thread_local! {
    /// How often a test's thread called [`give_back_freed`]. The gate behind it is shared by the
    /// whole process, so a test can't tell from it what its own code did.
    pub(crate) static GIVEN_BACK: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
}

/// How often anything in this process called [`note_late_free`], which runs on other threads than
/// the test's.
#[cfg(test)]
pub(crate) static LATE_FREES: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

/// Runs [`broca_memory_relief::release_if_due`] on a thread that may block: with a large heap the
/// allocator's walk takes long enough to hold up an async worker.
pub async fn release_if_due() {
    if let Ok(Some(released)) =
        tokio::task::spawn_blocking(broca_memory_relief::release_if_due).await
    {
        tracing::info!(
            target: "lifecycle",
            released = ?released,
            "returned freed heap pages",
        )
    }
}

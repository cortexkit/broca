//! Whether this computer has a network at all, for whoever counts how long something failed.

/// Answers for the whole process. Asking may take a few seconds, and it never blocks a thread.
#[async_trait::async_trait]
pub trait NetworkCheck: Send + Sync {
    /// Whether there is a network, for something that failed at `failed_at`.
    async fn is_there(&self, failed_at: tokio::time::Instant) -> bool;
}

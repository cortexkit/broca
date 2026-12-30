//! The clock the attempt loop waits on. Tests can make its waits virtual.

use super::*;

/// Where the attempt loop waits between sends and reads how long it has been retrying.
///
/// A wait counts the time that the computer sleeps, because the provider or the network was given
/// that time too. How long a step has been retrying is measured without it: the limits on that are
/// for a computer that tries. Tests can switch one provider to virtual waits, which
/// return at once and are counted as elapsed retry time, so a schedule worth minutes of waiting
/// runs in milliseconds against a real HTTP server. (Tokio's paused clock cannot do this: while an
/// attempt waits on socket IO the runtime looks idle and jumps straight to the header timeout.)
#[derive(Clone, Default)]
pub(super) struct RetryClock {
    // Tests can measure a long attempt without advancing socket or retry deadlines.
    #[cfg(test)]
    pub(super) virtual_attempt_elapsed: Option<Duration>,
    #[cfg(any(test, feature = "test-harness"))]
    pub(super) virtual_waits: Option<Arc<std::sync::Mutex<Vec<Duration>>>>,
    #[cfg(test)]
    pub(super) virtual_retry_attempts:
        Option<Arc<std::sync::Mutex<std::collections::VecDeque<Duration>>>>,
    #[cfg(test)]
    pub(super) virtual_wait_overhead: Option<Duration>,
}

/// A point on a [`RetryClock`] from which retry time is measured.
#[derive(Clone, Copy)]
pub(super) struct RetryMark {
    pub(super) at: Instant,
    #[cfg(test)]
    pub(super) virtual_at: Option<Instant>,
    #[cfg(any(test, feature = "test-harness"))]
    pub(super) virtual_waits_before: usize,
}

impl RetryClock {
    pub(super) fn attempt_elapsed(&self, mark: RetryMark) -> Duration {
        #[cfg(test)]
        if let Some(attempts) = &self.virtual_retry_attempts {
            let elapsed = attempts
                .lock()
                .unwrap()
                .pop_front()
                .expect("scripted attempt clock");
            attempt_test_hooks::advance(elapsed);
            return elapsed;
        }
        self.elapsed_since(mark)
    }

    pub(super) fn mark(&self) -> RetryMark {
        RetryMark {
            at: Instant::now(),
            #[cfg(test)]
            virtual_at: attempt_test_hooks::virtual_now(),
            #[cfg(any(test, feature = "test-harness"))]
            virtual_waits_before: self
                .virtual_waits
                .as_ref()
                .map_or(0, |waits| waits.lock().unwrap().len()),
        }
    }

    pub(super) fn elapsed_since(&self, mark: RetryMark) -> Duration {
        #[cfg(test)]
        if let Some(at) = mark.virtual_at {
            return attempt_test_hooks::deadline_now().duration_since(at);
        }
        let elapsed = mark.at.elapsed();
        #[cfg(test)]
        let elapsed = self.virtual_wait_overhead.unwrap_or(elapsed);
        #[cfg(any(test, feature = "test-harness"))]
        if let Some(waits) = &self.virtual_waits {
            let waited: Duration = waits.lock().unwrap()[mark.virtual_waits_before..]
                .iter()
                .sum();
            return elapsed + waited;
        }
        elapsed
    }

    pub(super) async fn sleep(&self, delay: Duration) {
        #[cfg(test)]
        let delay = attempt_test_hooks::delay(delay);
        #[cfg(test)]
        attempt_test_hooks::record(attempt_test_hooks::Event::Wait(delay));
        // Even with no virtual waits, so that release admission rejects any linked test-harness
        // transport. A field, because every program carries the list of its log sentences.
        #[cfg(feature = "test-harness")]
        tracing::info!(
            marker = "BROCA_TEST_HARNESS_VIRTUAL_RETRY_WAITS_V1",
            "a test waits"
        );
        #[cfg(any(test, feature = "test-harness"))]
        if let Some(waits) = &self.virtual_waits {
            waits.lock().unwrap().push(delay);
            #[cfg(test)]
            attempt_test_hooks::advance(delay);
            tokio::task::yield_now().await;
            return;
        }
        broca_core::clock::sleep(delay).await;
    }
}

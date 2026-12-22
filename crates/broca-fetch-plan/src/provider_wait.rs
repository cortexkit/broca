//! One log line for a wait on a provider that got long. Admission and the start of a run both ask
//! providers for their catalogs and give up at a deadline. Without this line, a message that waited
//! seconds for one of them looks like any other slow message: nothing says which provider it
//! waited for.

use std::collections::BTreeMap;
use std::sync::{LazyLock, Mutex};
use std::time::Duration;

use tokio::time::Instant;

/// A wait this long is reported. A provider answers its catalog from memory, in milliseconds.
const LONG_WAIT: Duration = Duration::from_secs(1);

/// At most one line per provider in this time, however many sessions wait for it.
const REPORT_EVERY: Duration = Duration::from_secs(60);

/// The most providers whose last line is remembered. Their names come from callers' plans, so
/// they need a bound; past it, a provider not reported lately gets no line until one is forgotten.
const PROVIDERS_REMEMBERED: usize = 256;

static REPORTED: LazyLock<Mutex<BTreeMap<String, Instant>>> = LazyLock::new(Mutex::default);

/// Reports the wait of `elapsed` for `provider` to answer `operation`, when it was long and the
/// provider wasn't reported in the last minute. `during` names what waited, and `outcome` how the
/// wait ended: `answered`, `failed` or `unfinished`.
pub fn observe(
    provider: &str,
    operation: &'static str,
    during: &'static str,
    elapsed: Duration,
    outcome: &'static str,
) {
    if elapsed < LONG_WAIT || !due(&REPORTED, provider, Instant::now()) {
        return;
    }
    // A provider's error may carry private data, so the line says only how the wait ended.
    tracing::warn!(
        target: "provider_wait",
        provider,
        operation,
        during,
        outcome,
        elapsed_ms = u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX),
        "waited long for a provider's answer"
    );
}

/// Whether `provider` is due a line at `now`, noting that it got one.
fn due(reported: &Mutex<BTreeMap<String, Instant>>, provider: &str, now: Instant) -> bool {
    let mut reported = reported
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let recent = |at: &Instant| now.saturating_duration_since(*at) < REPORT_EVERY;
    if reported.get(provider).is_some_and(recent) {
        return false;
    }
    if reported.len() >= PROVIDERS_REMEMBERED {
        reported.retain(|_, at| recent(at));
        if reported.len() >= PROVIDERS_REMEMBERED {
            return false;
        }
    }
    reported.insert(provider.to_owned(), now);
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn a_provider_gets_one_line_a_minute_and_the_memory_of_them_is_bounded() {
        let reported = Mutex::default();
        assert!(due(&reported, "slow", Instant::now()));
        tokio::time::advance(REPORT_EVERY - Duration::from_millis(1)).await;
        assert!(!due(&reported, "slow", Instant::now()));
        assert!(due(&reported, "other", Instant::now()));
        tokio::time::advance(Duration::from_millis(1)).await;
        assert!(due(&reported, "slow", Instant::now()));

        for n in 0..2 * PROVIDERS_REMEMBERED {
            due(&reported, &format!("provider-{n}"), Instant::now());
        }
        assert_eq!(reported.lock().unwrap().len(), PROVIDERS_REMEMBERED);
        assert!(!due(&reported, "one more", Instant::now()));
        tokio::time::advance(REPORT_EVERY).await;
        assert!(
            due(&reported, "one more", Instant::now()),
            "a minute later the old ones are forgotten"
        );
        assert_eq!(reported.lock().unwrap().len(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn only_a_long_wait_is_reported_with_what_was_waited_for() {
        let capture = broca_test_support::LogCapture::new();
        capture.in_scope(|| {
            let quick = LONG_WAIT - Duration::from_millis(1);
            observe("wait-quick", "tool.catalog", "admission", quick, "answered");
            for _ in 0..2 {
                observe(
                    "wait-long",
                    "tool.catalog",
                    "run_start",
                    Duration::from_millis(5_026),
                    "unfinished",
                );
            }
        });
        let events: Vec<_> = capture
            .events()
            .into_iter()
            .filter(|event| event.target == "provider_wait")
            .collect();
        assert_eq!(events.len(), 1, "{events:?}");
        let fields = &events[0].fields;
        for (name, value) in [
            ("provider", "wait-long"),
            ("operation", "tool.catalog"),
            ("during", "run_start"),
            ("outcome", "unfinished"),
            ("elapsed_ms", "5026"),
        ] {
            assert_eq!(fields[name], value, "{name}");
        }
    }
}

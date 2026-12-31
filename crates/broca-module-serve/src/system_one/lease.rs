//! Whether a routed request may still go out on the account that routing gave it, asked right
//! before the send.
//!
//! The loop that polls a request renews the lease of its account on a timer. That timer stands
//! still while the computer sleeps, and an adapter can wait for its credential or for the model
//! list after the loop last looked at the lease. So the adapter asks once more when it is about to
//! send, by the time of day, which goes on during a sleep. When the renewal is due by then, the
//! request waits until the loop has renewed the lease, or stays here if that failed.

use std::sync::Arc;

use async_trait::async_trait;
use broca_core::provider::BeforeAttempt;
use broca_protocol::error::{ErrorClass, ProviderError};
use tokio::sync::{watch, Notify};

type Clock = Arc<dyn Fn() -> i64 + Send + Sync>;

/// The lease of one run, shared between the loop that renews it and the adapter that sends.
pub(super) struct Lease {
    known: watch::Sender<Known>,
    renewal_wanted: Arc<Notify>,
    clock: Clock,
}

/// What the loop last said of the lease.
#[derive(Clone, Copy)]
struct Known {
    renew_at_ms: u64,
    failed: bool,
}

impl Lease {
    /// A lease that lets nothing out until [`Self::tell`] says until when it holds.
    pub(super) fn new(clock: Clock) -> Self {
        Self {
            known: watch::Sender::new(Known {
                renew_at_ms: 0,
                failed: false,
            }),
            renewal_wanted: Arc::default(),
            clock,
        }
    }

    /// The check for this run's adapter: `list` when there is one, and then the lease.
    pub(super) fn check(&self, list: Option<Arc<dyn BeforeAttempt>>) -> Arc<dyn BeforeAttempt> {
        Arc::new(LeaseCheck {
            list,
            known: self.known.subscribe(),
            renewal_wanted: self.renewal_wanted.clone(),
            clock: self.clock.clone(),
        })
    }

    /// Says when the renewal is due, or that it failed. A request that waits looks again, even if
    /// nothing changed.
    pub(super) fn tell(&self, renew_at_ms: u64, failed: bool) {
        self.known.send_replace(Known {
            renew_at_ms,
            failed,
        });
    }

    /// Ends when a request waits for the renewal, or did since this was last awaited.
    pub(super) async fn renewal_wanted(&self) {
        self.renewal_wanted.notified().await;
    }
}

struct LeaseCheck {
    list: Option<Arc<dyn BeforeAttempt>>,
    known: watch::Receiver<Known>,
    renewal_wanted: Arc<Notify>,
    clock: Clock,
}

#[async_trait]
impl BeforeAttempt for LeaseCheck {
    async fn check(&self) -> Result<(), ProviderError> {
        let mut known = self.known.clone();
        loop {
            // The list may take a while to answer, and its yes is good for a moment only. So the
            // lease comes after it, and after a wait for the renewal the list is asked again.
            if let Some(list) = &self.list {
                list.check().await?;
            }
            let lease = *known.borrow_and_update();
            if lease.failed {
                return Err(not_renewed());
            }
            let now_ms = (self.clock)().max(0) as u64;
            if now_ms < lease.renew_at_ms {
                return Ok(());
            }
            self.renewal_wanted.notify_one();
            if known.changed().await.is_err() {
                return Err(not_renewed());
            }
        }
    }
}

fn not_renewed() -> ProviderError {
    ProviderError {
        class: ErrorClass::Transient,
        message: "The account's lease was not renewed. The request was not sent.".into(),
        status: None,
        retry_after_secs: None,
        provider_code: None,
        cause: None,
        provider_subcode: None,
        refusal: None,
        resets_at_ms: None,
        resets_at_source: None,
        limit_window: None,
        account_ref: None,
        credential_id: None,
        affordable_max_tokens: None,
        provider_details: None,
        account_continue: None,
        media_failure: None,
        pool_reset: None,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};

    use super::*;

    /// A model list that takes until `ends_ms` to say yes.
    struct SlowList {
        asked: Arc<AtomicUsize>,
        now: Arc<AtomicI64>,
        ends_ms: i64,
    }

    #[async_trait]
    impl BeforeAttempt for SlowList {
        async fn check(&self) -> Result<(), ProviderError> {
            self.asked.fetch_add(1, Ordering::SeqCst);
            tokio::task::yield_now().await;
            self.now.fetch_max(self.ends_ms, Ordering::SeqCst);
            Ok(())
        }
    }

    /// The renewal comes due while the list is read. The request waits for it, and asks the list
    /// again before it goes out, or stays here when the renewal fails.
    #[tokio::test]
    async fn a_renewal_that_comes_due_during_the_list_check_is_waited_for() {
        for failed in [false, true] {
            let now = Arc::new(AtomicI64::new(1_000));
            let clock = now.clone();
            let lease = Lease::new(Arc::new(move || clock.load(Ordering::SeqCst)));
            lease.tell(2_000, false);
            let asked = Arc::new(AtomicUsize::new(0));
            let check = lease.check(Some(Arc::new(SlowList {
                asked: asked.clone(),
                now: now.clone(),
                ends_ms: 2_000,
            })));
            let request = check.check();
            tokio::pin!(request);
            tokio::select! {
                biased;
                answer = &mut request => panic!("nobody renewed the lease: {answer:?}"),
                () = lease.renewal_wanted() => {}
            }
            assert_eq!(asked.load(Ordering::SeqCst), 1);

            lease.tell(if failed { 2_000 } else { 3_000 }, failed);
            assert_eq!(request.await.is_err(), failed);
            assert_eq!(asked.load(Ordering::SeqCst), 2);
        }
    }
}

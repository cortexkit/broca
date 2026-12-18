//! The watch consumer against scripted watches: which endings reopen, with what backoff, and
//! what each does to the charge basis. Time is tokio's paused clock.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;

use broca_core::ChargeBasis::SubscriptionIncluded;
use tokio::sync::mpsc;
use tokio::time::Instant;

use super::*;
use crate::listing_basis::tests::{sample_listing, sample_notice};

const PLAN: &str = "apikey:openai:charge-basis-plan";

/// A watch whose events the test sends. With none left it waits, as a quiet watch does.
struct Feed {
    events: mpsc::UnboundedReceiver<ScopedWatchEvent>,
    dropped: Arc<AtomicBool>,
}

#[async_trait]
impl ScopedWatchFeed for Feed {
    async fn next(&mut self) -> ScopedWatchEvent {
        match self.events.recv().await {
            Some(event) => event,
            None => std::future::pending().await,
        }
    }
}

impl Drop for Feed {
    fn drop(&mut self) {
        self.dropped.store(true, Ordering::SeqCst);
    }
}

/// A feed that delivers `events` in order, and the flag its drop sets.
fn feed(events: Vec<ScopedWatchEvent>) -> (Feed, Arc<AtomicBool>) {
    let (sender, receiver) = mpsc::unbounded_channel();
    for event in events {
        sender.send(event).unwrap();
    }
    // Keep the sender alive so the feed waits after its script.
    std::mem::forget(sender);
    let dropped = Arc::new(AtomicBool::new(false));
    (
        Feed {
            events: receiver,
            dropped: Arc::clone(&dropped),
        },
        dropped,
    )
}

/// Each open takes the next scripted result; an open past the script waits forever.
#[derive(Default)]
struct Script {
    opens: Mutex<VecDeque<Result<Feed, VaultError>>>,
    opened_at: Mutex<Vec<Instant>>,
}

impl Script {
    fn new(opens: Vec<Result<Feed, VaultError>>) -> Arc<Self> {
        Arc::new(Self {
            opens: Mutex::new(opens.into()),
            opened_at: Mutex::default(),
        })
    }

    fn opened_at(&self) -> Vec<Instant> {
        self.opened_at.lock().unwrap().clone()
    }
}

#[async_trait]
impl ScopedWatchSource for Script {
    async fn open(&self) -> Result<Box<dyn ScopedWatchFeed>, VaultError> {
        self.opened_at.lock().unwrap().push(Instant::now());
        let next = self.opens.lock().unwrap().pop_front();
        match next {
            Some(opened) => opened.map(|feed| Box::new(feed) as Box<dyn ScopedWatchFeed>),
            None => std::future::pending().await,
        }
    }
}

fn listed(cache: &ListingCache, name: &str) {
    let ticket = cache.list_ticket();
    cache.store_listed(ticket, sample_listing(name));
}

async fn follow(script: &Arc<Script>, listing: &Arc<ListingCache>) {
    follow_scoped_watch(
        script.clone(),
        Arc::clone(listing),
        CancellationToken::new(),
    )
    .await;
}

#[tokio::test(start_paused = true)]
async fn a_refused_watch_invalidates_the_basis_and_is_never_reopened() {
    let listing = Arc::new(ListingCache::default());
    listed(&listing, "saved_copy");
    let (watch, dropped) = feed(vec![
        ScopedWatchEvent::Notice(sample_notice("watch_before_copy")),
        ScopedWatchEvent::Refused(VaultError::NotFound),
    ]);
    let script = Script::new(vec![Ok(watch)]);
    follow(&script, &listing).await;
    assert_eq!(script.opened_at().len(), 1, "a refusal is final");
    assert!(
        dropped.load(Ordering::SeqCst),
        "the refused watch is closed"
    );
    listed(&listing, "saved_copy");
    assert_eq!(
        listing.charge_basis(PLAN),
        Some(SubscriptionIncluded),
        "a polled listing after the refusal counts while fresh"
    );
}

#[tokio::test(start_paused = true)]
async fn an_old_vault_keeps_only_the_fresh_polled_listing() {
    let listing = Arc::new(ListingCache::default());
    listed(&listing, "saved_copy");
    let (watch, dropped) = feed(vec![ScopedWatchEvent::Unsupported]);
    let script = Script::new(vec![Ok(watch)]);
    follow(&script, &listing).await;
    assert_eq!(script.opened_at().len(), 1, "unknown_method is not retried");
    assert!(dropped.load(Ordering::SeqCst));
    assert_eq!(listing.charge_basis(PLAN), Some(SubscriptionIncluded));
    tokio::time::advance(crate::account_routing::LISTING_MAX_AGE).await;
    assert_eq!(
        listing.charge_basis(PLAN),
        None,
        "without a watch, a listing counts only while fresh"
    );
}

#[tokio::test(start_paused = true)]
async fn ended_and_lost_watches_invalidate_and_reopen_with_a_growing_backoff() {
    let listing = Arc::new(ListingCache::default());
    let (first, first_dropped) = feed(vec![
        ScopedWatchEvent::Notice(sample_notice("watch_before_copy")),
        ScopedWatchEvent::Ended,
    ]);
    let (second, second_dropped) = feed(vec![ScopedWatchEvent::Lost("route gone".into())]);
    let (third, third_dropped) = feed(vec![]);
    let script = Script::new(vec![
        Ok(first),
        Ok(second),
        Err(VaultError::Transport("vault not catalog-live".into())),
        Ok(third),
    ]);
    let task = tokio::spawn(follow_scoped_watch(
        script.clone(),
        Arc::clone(&listing),
        CancellationToken::new(),
    ));
    // Settle each step, then list as the woken refresher would: the next ending invalidates.
    tokio::task::yield_now().await;
    listed(&listing, "saved_copy");
    tokio::time::sleep(Duration::from_secs(10)).await;
    let opened = script.opened_at();
    assert_eq!(opened.len(), 4, "every ending but the last reopened");
    let waits: Vec<_> = opened.windows(2).map(|pair| pair[1] - pair[0]).collect();
    assert_eq!(
        waits,
        [
            Duration::from_millis(500),
            Duration::from_secs(1),
            Duration::from_secs(2)
        ],
        "half a second after a watch that delivered, doubling while none does"
    );
    assert!(first_dropped.load(Ordering::SeqCst) && second_dropped.load(Ordering::SeqCst));
    assert!(
        !third_dropped.load(Ordering::SeqCst),
        "the open watch is held"
    );
    assert_eq!(
        listing.charge_basis(PLAN),
        None,
        "the lost watch invalidated"
    );
    assert_eq!(listing.refresh_due_in(), Duration::ZERO);
    task.abort();
}

#[tokio::test(start_paused = true)]
async fn stopping_closes_the_open_watch_and_ends_the_task() {
    let listing = Arc::new(ListingCache::default());
    let (watch, dropped) = feed(vec![ScopedWatchEvent::Notice(sample_notice(
        "watch_before_copy",
    ))]);
    let script = Script::new(vec![Ok(watch)]);
    let stopping = CancellationToken::new();
    let task = tokio::spawn(follow_scoped_watch(
        script.clone(),
        Arc::clone(&listing),
        stopping.clone(),
    ));
    tokio::task::yield_now().await;
    assert!(!dropped.load(Ordering::SeqCst));
    stopping.cancel();
    tokio::time::timeout(Duration::from_secs(1), task)
        .await
        .expect("the task ends at once")
        .unwrap();
    assert!(dropped.load(Ordering::SeqCst));

    // Stopping while an open is still waiting also ends the task.
    let stopping = CancellationToken::new();
    let task = tokio::spawn(follow_scoped_watch(
        Script::new(vec![]),
        Arc::clone(&listing),
        stopping.clone(),
    ));
    tokio::task::yield_now().await;
    stopping.cancel();
    tokio::time::timeout(Duration::from_secs(1), task)
        .await
        .expect("the task ends at once")
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_process_without_a_consumer_identity_never_watches() {
    let listing = Arc::new(ListingCache::default());
    let script = Script::new(vec![Err(VaultError::NoConsumerIdentity {
        credential_id: "(every credential: auth.watch_scoped)".into(),
    })]);
    follow(&script, &listing).await;
    assert_eq!(script.opened_at().len(), 1);
}

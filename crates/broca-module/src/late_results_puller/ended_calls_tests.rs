//! The one read of a feed after ordinary calls ended, and what a round over a long feed costs.

use super::*;
use broca_core::tool_plane::LateResultsIntake as _;
use broca_test_support::alloc::Counting;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

/// A provider whose feed keeps its entries until they are acknowledged, as a real one does.
#[derive(Default)]
struct Provider {
    entries: Mutex<Vec<(u64, LateEntry)>>,
    /// The number of its newest entry, which stays when the entry goes.
    newest: AtomicUsize,
    pulls: AtomicUsize,
    /// How many of the next reads find it unreachable.
    unreachable: AtomicUsize,
    /// The entries and bytes it served.
    served: Mutex<(usize, usize)>,
    /// Reads that run now, and the most that ever ran at once.
    active: Mutex<(usize, usize)>,
    /// While set, a read waits for `go`.
    held_up: AtomicBool,
    go: tokio::sync::Notify,
    /// Where an entry must have its receipt before it is acknowledged.
    receipts: std::sync::OnceLock<Arc<LateResultsStore>>,
    /// Serves each page through its JSON text, as the connection does.
    as_json: bool,
}

impl Provider {
    /// `count` answers of ordinary calls, each with a text of `bytes`.
    fn with(count: usize, bytes: usize) -> Self {
        let provider = Self::default();
        provider.answered(count, bytes);
        provider
    }

    fn answered(&self, count: usize, bytes: usize) {
        let mut entries = self.entries.lock().unwrap();
        let first = self.newest.fetch_add(count, Ordering::SeqCst) as u64;
        let text = "x".repeat(bytes);
        entries.extend((1..=count as u64).map(|n| {
            let seq = first + n;
            let entry = entry(kinds::RESULT, &format!("ended:{seq}"), &format!("ev-{seq}"))
                .with_result(json!({"content": [{"type": "text", "text": text}]}));
            (seq, entry)
        }));
    }

    fn left(&self) -> usize {
        self.entries.lock().unwrap().len()
    }

    fn pulls(&self) -> usize {
        self.pulls.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl LateResultsFeed for Provider {
    async fn pull(
        &self,
        _: &str,
        since: Option<&Cursor>,
        limit: Option<u32>,
    ) -> Result<FeedReply, FeedError> {
        self.pulls.fetch_add(1, Ordering::SeqCst);
        let fails = |left: usize| left.checked_sub(1);
        let order = Ordering::SeqCst;
        if self.unreachable.try_update(order, order, fails).is_ok() {
            return Err(FeedError::Retryable("reconnecting".into()));
        }
        {
            let mut active = self.active.lock().unwrap();
            active.0 += 1;
            active.1 = active.1.max(active.0);
        }
        if self.held_up.load(Ordering::SeqCst) {
            self.go.notified().await;
        }
        self.active.lock().unwrap().0 -= 1;
        let since = since.map_or(0, |cursor| cursor.seq);
        let limit = limit.expect("a read names its limit") as usize;
        let entries = self.entries.lock().unwrap();
        let mut waiting = entries.iter().filter(|(seq, _)| *seq > since);
        let page: Vec<_> = waiting.by_ref().take(limit).cloned().collect();
        let more = waiting.next().is_some();
        let seq = page.last().map_or(since, |(seq, _)| *seq);
        let mut page: Vec<LateEntry> = page.into_iter().map(|(_, entry)| entry).collect();
        if self.as_json {
            let text = serde_json::to_vec(&page).unwrap();
            let mut served = self.served.lock().unwrap();
            *served = (served.0 + page.len(), served.1 + text.len());
            page = serde_json::from_slice(&text).unwrap();
        }
        Ok(reply(page, seq, more))
    }

    async fn ack(&self, module: &str, through: &Cursor) -> Result<(), FeedError> {
        self.entries.lock().unwrap().retain(|(seq, entry)| {
            let acked = *seq <= through.seq;
            if let Some(store) = self.receipts.get().filter(|_| acked) {
                let receipt = store.receipt(&entry.intake_key(module)).unwrap();
                assert_eq!(receipt, Some(Disposition::NoOp), "entry {seq}");
            }
            !acked
        });
        Ok(())
    }
}

struct Ended {
    rig: Rig,
    provider: Arc<Provider>,
    intake: Arc<LateResultsIntake>,
}

impl Ended {
    async fn new(name: &str, provider: Provider) -> Self {
        let rig = Rig::new(name, None, Vec::new()).await;
        let provider = Arc::new(provider);
        let intake = LateResultsIntake::new(
            rig.store.clone(),
            "broca",
            rig.delivery.clone(),
            provider.clone(),
        );
        intake.set_session_store(rig.runtime.clone());
        Self {
            rig,
            provider,
            intake,
        }
    }

    /// A call to `module` that was answered on the call itself, up to the end of its batch.
    async fn call_ends(&self, module: &str) {
        let bind = session("ended");
        let call = registration("ended:1", module, &bind);
        self.rig.store.register_group(&[call]).await.unwrap();
        let ended = [(module.to_owned(), "ended:1".to_owned())];
        self.rig.store.prune_inline(&ended).await.unwrap();
    }

    async fn quiet(&self) {
        broca_test_support::wait_until("no feed is being read", || async {
            match self.intake.running().as_slice() {
                [] => Ok(()),
                running => Err(format!("{running:?}")),
            }
        })
        .await;
    }

    async fn round(&self, puller: &Puller) {
        self.intake
            .pull_round("tools", puller, &mut HashMap::new())
            .await
            .unwrap();
    }

    async fn minute(&self) {
        tokio::time::pause();
        tokio::time::advance(ENDED_CALLS_INTERVAL).await;
        tokio::time::resume();
    }
}

/// The answers are read and acknowledged once, although no call is held. After that nothing asks
/// the provider again until another call ends.
#[tokio::test]
async fn the_answers_of_ordinary_calls_are_acknowledged_while_nothing_is_held() {
    let ended = Ended::new("ended-ack", Provider::with(300, 10)).await;
    ended.call_ends("tools").await;
    ended.intake.read_after_ended_calls();
    ended.quiet().await;
    assert_eq!((ended.provider.left(), ended.provider.pulls()), (0, 3));

    for _ in 0..5 {
        ended.minute().await;
        ended.intake.read_after_ended_calls();
        assert!(ended.intake.running().is_empty());
    }
    assert_eq!(ended.provider.pulls(), 3);

    ended.provider.answered(1, 10);
    ended.call_ends("tools").await;
    ended.intake.read_after_ended_calls();
    ended.quiet().await;
    assert_eq!((ended.provider.left(), ended.provider.pulls()), (0, 4));
}

/// While a rebuild still misses chats, a feed is read for another reason, and its answers are held
/// back because no known call has them. No call is held, so nothing goes on reading the feed. Once
/// the rebuild is over it is read again by itself, and the answers are acknowledged.
#[tokio::test]
async fn answers_that_a_rebuild_held_back_are_read_again_once_it_is_over() {
    let ended = Ended::new("ended-rebuilding", Provider::with(3, 10)).await;
    ended.intake.set_rebuilding(true);
    ended.intake.wake_puller("tools");
    ended.quiet().await;
    assert_eq!((ended.provider.left(), ended.provider.pulls()), (3, 1));

    ended.intake.read_after_ended_calls();
    assert!(ended.intake.running().is_empty(), "not before the end");
    ended.intake.set_rebuilding(false);
    ended.intake.read_after_ended_calls();
    ended.quiet().await;
    assert_eq!((ended.provider.left(), ended.provider.pulls()), (0, 2));
}

/// The provider can't be reached for the one read. The answers are read a minute later, although no
/// further call ends, and then nothing asks again.
#[tokio::test]
async fn a_failed_read_after_ended_calls_is_made_again_a_minute_later() {
    let ended = Ended::new("ended-unreachable", Provider::with(3, 10)).await;
    ended.provider.unreachable.store(1, Ordering::SeqCst);
    ended.call_ends("tools").await;
    ended.intake.read_after_ended_calls();
    ended.quiet().await;
    assert_eq!((ended.provider.left(), ended.provider.pulls()), (3, 1));

    ended.intake.read_after_ended_calls();
    assert!(ended.intake.running().is_empty(), "not within the minute");
    ended.minute().await;
    ended.intake.read_after_ended_calls();
    ended.quiet().await;
    assert_eq!((ended.provider.left(), ended.provider.pulls()), (0, 2));

    ended.minute().await;
    ended.intake.read_after_ended_calls();
    assert!(ended.intake.running().is_empty());
    assert_eq!(ended.provider.pulls(), 2);
}

/// Neither old entries nor a call that still runs is a reason to read: only a call that ended is.
#[tokio::test]
async fn no_feed_is_read_when_no_call_ended() {
    let ended = Ended::new("ended-idle", Provider::with(3, 10)).await;
    ended.intake.read_after_ended_calls();
    let bind = session("running");
    register_more(
        &ended.rig.store,
        &[registration("running:1", "tools", &bind)],
    )
    .await;
    ended.minute().await;
    ended.intake.read_after_ended_calls();
    assert!(ended.intake.running().is_empty());
    assert_eq!((ended.provider.left(), ended.provider.pulls()), (3, 0));
}

/// Calls that end within a minute of the last read wait for the next one.
#[tokio::test]
async fn feeds_are_read_for_ended_calls_once_a_minute() {
    let ended = Ended::new("ended-minute", Provider::with(1, 10)).await;
    ended.call_ends("tools").await;
    ended.intake.read_after_ended_calls();
    ended.quiet().await;
    for _ in 0..3 {
        ended.provider.answered(1, 10);
        ended.call_ends("tools").await;
        ended.intake.read_after_ended_calls();
        assert!(ended.intake.running().is_empty());
    }
    assert_eq!((ended.provider.left(), ended.provider.pulls()), (3, 1));
    ended.minute().await;
    ended.intake.read_after_ended_calls();
    ended.quiet().await;
    assert_eq!((ended.provider.left(), ended.provider.pulls()), (0, 2));
}

/// While a read is still going on, no second one of the same provider starts. The call that ended
/// meanwhile isn't forgotten.
#[tokio::test]
async fn a_provider_is_never_read_twice_at_once() {
    let ended = Ended::new("ended-once", Provider::with(1, 10)).await;
    ended.provider.held_up.store(true, Ordering::SeqCst);
    ended.call_ends("tools").await;
    ended.intake.read_after_ended_calls();
    broca_test_support::wait_until("the first read", || async {
        match ended.provider.pulls() {
            1 => Ok(()),
            other => Err(other.to_string()),
        }
    })
    .await;
    ended.call_ends("tools").await;
    for _ in 0..3 {
        ended.minute().await;
        ended.intake.read_after_ended_calls();
        tokio::task::yield_now().await;
    }
    assert_eq!(ended.provider.pulls(), 1);
    ended.provider.held_up.store(false, Ordering::SeqCst);
    ended.provider.go.notify_one();
    ended.quiet().await;
    ended.provider.answered(1, 10);
    ended.minute().await;
    ended.intake.read_after_ended_calls();
    ended.quiet().await;
    assert_eq!((ended.provider.left(), ended.provider.pulls()), (0, 2));
    assert_eq!(*ended.provider.active.lock().unwrap(), (0, 1));
}

/// A process that drains for a restart, or stops, begins no read.
#[tokio::test]
async fn no_feed_is_read_for_ended_calls_during_a_drain_or_after_the_stop() {
    for stops in [false, true] {
        let ended = Ended::new("ended-drain", Provider::with(1, 10)).await;
        let opener = crate::opener::DefaultOpener::new(
            Arc::new(broca_core::FileLeaseStore::new(
                ended.rig.root.join("leases"),
            )),
            Arc::new(NoRuns),
            Arc::new(crate::store_open::StoreSlot::loaded(
                ended.rig.runtime.clone(),
            )),
        );
        let registry = Arc::new(crate::LineageRegistry::new(Arc::new(opener)));
        ended.intake.set_registry(registry.clone());
        if stops {
            registry.begin_stop();
        } else {
            registry.begin_accepting_drain(u64::MAX);
        }
        ended.call_ends("tools").await;
        ended.intake.read_after_ended_calls();
        assert!(ended.intake.running().is_empty());
        assert_eq!((ended.provider.left(), ended.provider.pulls()), (1, 0));
    }
}

/// The receipts of a page's entries are written together, so that a long feed doesn't flush the
/// disk for every entry, and every entry has its receipt when it is acknowledged.
#[tokio::test]
async fn a_page_writes_its_receipts_once_and_before_it_is_acknowledged() {
    use crate::late_results_store::boot_io;
    let ended = Ended::new("ended-receipts", Provider::with(300, 10)).await;
    let set = ended.provider.receipts.set(ended.rig.store.clone());
    assert!(set.is_ok());
    let before = boot_io::counts().receipt_writes;
    ended.round(&Puller::new()).await;
    assert_eq!((ended.provider.left(), ended.provider.pulls()), (0, 3));
    assert_eq!(boot_io::counts().receipt_writes - before, 3);
}

/// However long the feed is, one page of it is in memory at a time, also when an entry in the
/// middle of a page can't be settled and the entries before it are read once more.
#[tokio::test]
async fn one_page_of_a_long_feed_is_in_memory_at_a_time() {
    const TEXT: usize = 10_000;
    for unsettled in [false, true] {
        let provider = Provider::with(4 * FEED_PAGE_SIZE as usize, TEXT);
        let ended = Ended::new("ended-page", provider).await;
        if unsettled {
            // A call whose run is still open and that has neither an answer nor a hold yet.
            let bind = dispatching_bind("ended-page-open", "ended:100", &ended.rig).await;
            let call = registration("ended:100", "tools", &bind);
            register_more(&ended.rig.store, &[call]).await;
        }
        let puller = Puller::new();
        let counting = Counting::start();
        ended.round(&puller).await;
        let peak = counting.read().peak as usize;
        drop(counting);
        let page = FEED_PAGE_SIZE as usize * TEXT;
        assert!(peak >= page, "the measurement missed the pages: {peak}");
        assert!(peak < page * 3 / 2, "{peak} bytes for pages of {page}");
        let left = if unsettled {
            4 * FEED_PAGE_SIZE as usize - 99
        } else {
            0
        };
        assert_eq!(ended.provider.left(), left);
    }
}

/// Prints what a round over a feed costs, first when all of it can be acknowledged, then when an
/// unsettled entry at its head holds the acknowledgement, so that every round reads all of it.
#[tokio::test]
#[ignore = "a measurement"]
async fn the_cost_of_a_round_over_a_long_feed() {
    for bytes in [2_000, 45_000, 50_000] {
        for count in [100, 1_000] {
            let provider = Provider {
                as_json: true,
                ..Provider::with(count, bytes)
            };
            let ended = Ended::new("ended-cost", provider).await;
            let puller = Puller::new();
            let started = std::time::Instant::now();
            ended.round(&puller).await;
            println!(
                "first    entries={count} bytes={bytes} ms={} left={}",
                started.elapsed().as_millis(),
                ended.provider.left()
            );
            ended.provider.answered(count, bytes);
            // The first of the new entries is the one that can't be settled.
            let open = format!("ended:{}", count + 1);
            let bind = dispatching_bind("ended-cost-open", &open, &ended.rig).await;
            let call = registration(&open, "tools", &bind);
            register_more(&ended.rig.store, std::slice::from_ref(&call)).await;
            for round in 0..3 {
                *ended.provider.served.lock().unwrap() = (0, 0);
                let pulls = ended.provider.pulls();
                let started = std::time::Instant::now();
                ended.round(&puller).await;
                let took = started.elapsed();
                let served = *ended.provider.served.lock().unwrap();
                println!(
                    "held up  entries={count} bytes={bytes} round={round} pulls={} read={} read_bytes={} ms={}",
                    ended.provider.pulls() - pulls, served.0, served.1, took.as_millis()
                );
            }
            // The call ends: everything can be acknowledged.
            ended
                .rig
                .store
                .remove_calls(&[("tools".into(), call.call_key)])
                .unwrap();
            *ended.provider.served.lock().unwrap() = (0, 0);
            let started = std::time::Instant::now();
            ended.round(&puller).await;
            let took = started.elapsed();
            let served = *ended.provider.served.lock().unwrap();
            println!(
                "settles  entries={count} bytes={bytes} read={} read_bytes={} ms={} left={}",
                served.0,
                served.1,
                took.as_millis(),
                ended.provider.left()
            );
        }
    }
}

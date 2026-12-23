//! A refresh that runs out of time while its work still holds the list's thread.

use super::*;

/// Lets other tasks run until `reached`. Paused time stands still while a thread works for the
/// runtime, so a timer can't guard this wait.
async fn yield_until(reached: impl Fn() -> bool) {
    while !reached() {
        tokio::task::yield_now().await;
    }
}

/// The first refresh runs out of time while its install waits for another writer. The second
/// can't get the thread, and ends at its own limit. Neither result is ever installed, both give
/// back the memory of the page they read, and the third refresh works.
#[tokio::test(start_paused = true)]
async fn an_abandoned_install_costs_the_next_refresh_no_more_than_its_own_time() {
    let given_back = || crate::memory_relief::GIVEN_BACK.with(std::cell::Cell::get);
    let late = || crate::memory_relief::LATE_FREES.load(Ordering::Relaxed);
    let old = OldCopy::install();
    let a = verified(5);
    let page = |version: i64| {
        Ok(serde_json::to_value(marked_response(version, 10 + version, &a)).unwrap())
    };
    let route = scripted_route(vec![
        page(7),
        Ok(wrapped_refusal("no_coverage")),
        page(8),
        page(9),
        Ok(wrapped_refusal("no_coverage")),
    ]);
    let record = a.clone();
    let poller = trusted_poller(&old.dir, route.clone(), old.cache.clone(), move || {
        TrustObservation::Record(record.clone())
    });
    let begun = || {
        let thread = poller.list_thread.get();
        thread.map_or(0, |thread| thread.begun.load(Ordering::Relaxed))
    };
    let cache_users = Arc::strong_count(&old.cache);
    let writer = WriterLock::hold(&old.cache);

    let first = tokio::spawn({
        let poller = poller.clone();
        async move { poller.poll_background().await }
    });
    // The page, then the install, which now waits for the writer lock.
    yield_until(|| begun() == 2).await;
    tokio::time::advance(BACKGROUND_REFRESH_BUDGET).await;
    assert_eq!(first.await.unwrap(), Err(PollError::TimedOut));
    yield_until(|| given_back() == 1).await;

    let started = Instant::now();
    let second = tokio::spawn({
        let poller = poller.clone();
        async move { poller.poll().await }
    });
    yield_until(|| route.arguments.lock().unwrap().len() == 3).await;
    tokio::time::advance(REQUESTED_REFRESH_BUDGET).await;
    assert_eq!(second.await.unwrap(), Err(PollError::WaitTimedOut));
    assert_eq!(started.elapsed(), REQUESTED_REFRESH_BUDGET);
    yield_until(|| given_back() == 2).await;
    old.assert_untouched("two refreshes ran out of time");

    let late_before = late();
    writer.release();
    wait_until_sync("the abandoned install to end", || {
        let users = Arc::strong_count(&old.cache);
        if users == cache_users && late() > late_before {
            Ok(())
        } else {
            Err(format!("{users} users of the cache, not {cache_users}"))
        }
    });
    old.assert_untouched("the abandoned install ended");
    assert!(!old.new_copy_is_staged() && !old.floor_is_raised());

    poller.poll().await.unwrap();
    assert_eq!(begun(), 4, "the second refresh's page was never decoded");
    for snapshot in old.live_and_reopened() {
        assert_eq!(snapshot.catalog_version(), 9);
    }
    yield_until(|| given_back() == 3).await;
}

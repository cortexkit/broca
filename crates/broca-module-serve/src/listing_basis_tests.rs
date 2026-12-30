//! The charge-basis snapshot: what each row answers, and which listings may answer at all.
//! Time is tokio's paused clock, so ages are advanced, never slept.

use super::*;
use broca_core::ChargeBasis::{MeteredApi, SubscriptionIncluded};
use broca_subc::vault::ScopedCredential;

/// claustrum's charge-basis v1 sample, the same copy broca-subc's decoder tests read.
const SAMPLE: &str =
    include_str!("../../broca-subc/tests/fixtures/claustrum_charge_basis_v1_scoped.json");

const OVERRIDE: &str = "apikey:openai:charge-basis-override";
const PLAN: &str = "apikey:openai:charge-basis-plan";
const METHOD: &str = "apikey:openai:charge-basis-method";
const UNKNOWN: &str = "apikey:fixture-provider:charge-basis-unknown";

fn sample() -> serde_json::Value {
    serde_json::from_str(SAMPLE).unwrap()
}

/// A sample listing, decoded as a `credential.list_scoped` result.
pub(crate) fn sample_listing(name: &str) -> ScopedList {
    serde_json::from_value(sample()[name]["result"].clone()).unwrap()
}

pub(crate) fn sample_notice(name: &str) -> WatchNotice {
    WatchNotice::decode(&serde_json::to_vec(&sample()[name]).unwrap()).unwrap()
}

/// `saved_copy` with the plan row turned metered by an operator override, under a new view:
/// what the vault lists after the change the late listing in these tests predates.
fn metered_listing() -> ScopedList {
    let mut listing = sample_listing("saved_copy");
    let row = listing
        .credentials
        .iter_mut()
        .find(|row| row.id == PLAN)
        .unwrap();
    row.charge_basis = Some("metered_api".into());
    row.charge_basis_source = Some("override".into());
    listing.view = "metered-view".into();
    listing
}

fn notice(epoch: &str, seq: u64, view: &str) -> WatchNotice {
    let keys = sample_notice("watch_before_copy").keys;
    WatchNotice::decode(
        serde_json::json!({"kind": "changed", "epoch": epoch, "seq": seq, "view": view, "keys": keys})
            .to_string()
            .as_bytes(),
    )
    .unwrap()
}

fn listed(cache: &ListingCache, listing: ScopedList) {
    let ticket = cache.list_ticket();
    cache.store_listed(ticket, listing);
}

/// `saved_copy` with an end time on the plan row and the metered override row.
fn ending_listing(plan_until_ms: u64, metered_until_ms: u64) -> ScopedList {
    let mut listing = sample_listing("saved_copy");
    for row in &mut listing.credentials {
        if row.id == PLAN {
            row.charge_basis_until_ms = Some(plan_until_ms);
        } else if row.id == OVERRIDE {
            row.charge_basis_until_ms = Some(metered_until_ms);
        }
    }
    listing
}

/// A plan answer whose end time has passed is unknown, so the sign-in gets its spending check
/// and model tools refuse it; one still running keeps its exemption. A metered answer stays
/// metered past its end time. Read on the default clock, which keeps real time.
#[tokio::test(start_paused = true)]
async fn an_expired_plan_answer_is_unknown_and_an_unexpired_one_still_exempts() {
    let expired = ListingCache::default();
    listed(&expired, ending_listing(1_000, 1_000));
    assert_eq!(expired.charge_basis(PLAN), None, "the plan ended in 1970");
    assert_eq!(expired.charge_basis(OVERRIDE), Some(MeteredApi));
    assert_eq!(
        expired.charge_basis(METHOD),
        Some(SubscriptionIncluded),
        "a plan answer without an end time is unaffected"
    );

    let running = ListingCache::default();
    listed(&running, ending_listing(u64::MAX, u64::MAX));
    assert_eq!(running.charge_basis(PLAN), Some(SubscriptionIncluded));
    assert_eq!(running.charge_basis(OVERRIDE), Some(MeteredApi));
}

/// The end time is compared with the clock the module hands over, not the wall clock: the
/// same snapshot exempts before the end time and stops exempting at it.
#[cfg(feature = "test-clock")]
#[tokio::test(start_paused = true)]
async fn a_plan_answer_ends_on_the_modules_clock() {
    const UNTIL_MS: u64 = 1_800_000_000_000;
    let root = broca_test_support::scratch_root().join(format!(
        "listing-basis-clock-{}-{}",
        std::process::id(),
        line!()
    ));
    std::fs::create_dir_all(&root).unwrap();
    let set_now = |now_ms: u64| {
        std::fs::write(
            root.join("test-clock"),
            serde_json::json!({ "now_ms": now_ms }).to_string(),
        )
        .unwrap();
    };
    set_now(UNTIL_MS - 1);
    let clock = broca_core::Clock::for_state_root(&root).unwrap();
    let cache = ListingCache::default();
    cache.use_clock(clock.clone());
    listed(&cache, ending_listing(UNTIL_MS, UNTIL_MS));
    assert_eq!(cache.charge_basis(PLAN), Some(SubscriptionIncluded));

    set_now(UNTIL_MS);
    clock.refresh().unwrap();
    assert_eq!(cache.charge_basis(PLAN), None, "ended at its end time");
    assert_eq!(cache.charge_basis(OVERRIDE), Some(MeteredApi));
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test(start_paused = true)]
async fn two_keys_of_one_provider_answer_their_own_basis_and_odd_rows_answer_unknown() {
    let cache = ListingCache::default();
    listed(&cache, sample_listing("saved_copy"));
    assert_eq!(cache.charge_basis(OVERRIDE), Some(MeteredApi));
    assert_eq!(cache.charge_basis(PLAN), Some(SubscriptionIncluded));
    assert_eq!(cache.charge_basis(UNKNOWN), None, "no pair sent");
    assert_eq!(
        cache.charge_basis("apikey:openai"),
        None,
        "ids match exactly"
    );
    assert_eq!(cache.charge_basis("apikey:openai:charge-basis-plan "), None);

    listed(&cache, sample_listing("no_copy"));
    assert_eq!(cache.charge_basis(OVERRIDE), Some(MeteredApi));
    assert_eq!(
        cache.charge_basis(PLAN),
        None,
        "without a saved copy the plan row is unknown"
    );
}

#[tokio::test(start_paused = true)]
async fn a_duplicated_or_incoherent_row_is_unknown_without_touching_the_others() {
    let cache = ListingCache::default();
    let mut listing = sample_listing("saved_copy");
    let mut twin: ScopedCredential = listing
        .credentials
        .iter()
        .find(|row| row.id == METHOD)
        .unwrap()
        .clone();
    twin.charge_basis = Some("metered_api".into());
    listing.credentials.push(twin);
    let oauth = listing
        .credentials
        .iter_mut()
        .find(|row| row.id == PLAN)
        .unwrap();
    oauth.auth_method = Some("oauth".into());
    oauth.charge_basis_source = Some("override".into());
    listed(&cache, listing);
    assert_eq!(cache.charge_basis(METHOD), None, "two rows share the id");
    assert_eq!(
        cache.charge_basis(PLAN),
        None,
        "an override on a sign-in is not trusted"
    );
    assert_eq!(cache.charge_basis(OVERRIDE), Some(MeteredApi));
}

#[tokio::test(start_paused = true)]
async fn a_listing_answers_for_sixty_seconds_from_its_start_and_is_due_again_at_forty_five() {
    let cache = ListingCache::default();
    let ticket = cache.list_ticket();
    tokio::time::advance(Duration::from_secs(5)).await;
    cache.store_listed(ticket, sample_listing("saved_copy"));
    assert_eq!(cache.refresh_due_in(), Duration::from_secs(40));
    tokio::time::advance(Duration::from_secs(40)).await;
    assert_eq!(
        cache.refresh_due_in(),
        Duration::ZERO,
        "45 s after the list started"
    );
    assert_eq!(cache.charge_basis(PLAN), Some(SubscriptionIncluded));
    tokio::time::advance(Duration::from_millis(14_999)).await;
    assert_eq!(cache.charge_basis(PLAN), Some(SubscriptionIncluded));
    tokio::time::advance(Duration::from_millis(1)).await;
    assert_eq!(
        cache.charge_basis(PLAN),
        None,
        "a listing never answers past LISTING_MAX_AGE from its start, as during an outage"
    );
    assert!(
        cache.get().is_some(),
        "account routing keeps its last-good rows"
    );
}

/// A listing from before a sleep, and one whose answer arrives after it, are as old as the clock on
/// the wall says: neither says how a sign-in is billed. Account routing keeps the rows and asks for
/// new ones, and the refresher is asked at once.
#[cfg(feature = "test-clock")]
#[tokio::test(start_paused = true)]
async fn a_listing_from_before_a_sleep_says_nothing_about_billing() {
    let night = Duration::from_secs(8 * 60 * 60);
    let cache = ListingCache::default();
    listed(&cache, sample_listing("saved_copy"));
    let straddling = cache.list_ticket();
    assert_eq!(cache.charge_basis(PLAN), Some(SubscriptionIncluded));

    broca_core::clock::pretend_sleep(night);
    assert_eq!(cache.charge_basis(PLAN), None);
    assert!(cache.get().is_some_and(|(_, stale)| stale));
    assert_eq!(cache.refresh_due_in(), Duration::ZERO);
    tokio::time::timeout(Duration::from_secs(1), cache.listing_wanted())
        .await
        .expect("the refresher is woken");

    cache.store_listed(straddling, sample_listing("saved_copy"));
    assert_eq!(cache.charge_basis(PLAN), None);
    listed(&cache, sample_listing("saved_copy"));
    assert_eq!(cache.charge_basis(PLAN), Some(SubscriptionIncluded));
}

/// The watch's first notice, a change with the same keys, a newer listing than the notice, and
/// a sequence gap or a new epoch.
#[tokio::test(start_paused = true)]
async fn watch_notices_invalidate_on_a_changed_view_or_a_discontinuity_only() {
    let cache = ListingCache::default();
    let mut tracker = WatchTracker::default();
    tracker.opened();
    listed(&cache, sample_listing("no_copy"));
    assert_eq!(cache.charge_basis(OVERRIDE), Some(MeteredApi));

    // The first notice of every watch is a discontinuity: anything listed before it is
    // superseded, even with the same view.
    let first = sample_notice("watch_before_copy");
    assert_eq!(first.view, sample_listing("no_copy").view);
    cache.observe_watch_notice(&mut tracker, &first);
    assert_eq!(cache.charge_basis(OVERRIDE), None);
    assert_eq!(cache.refresh_due_in(), Duration::ZERO);
    listed(&cache, sample_listing("no_copy"));
    assert_eq!(cache.charge_basis(OVERRIDE), Some(MeteredApi));
    assert_eq!(cache.charge_basis(PLAN), None);

    // The vault changed a basis and the listing read it before the notice arrived: the notice
    // names the view already held, so nothing is invalidated and nothing wedges.
    listed(&cache, sample_listing("saved_copy"));
    let after_copy = sample_notice("watch_after_copy");
    assert_eq!(after_copy.keys, first.keys, "the same keys digest");
    cache.observe_watch_notice(&mut tracker, &after_copy);
    assert_eq!(cache.charge_basis(PLAN), Some(SubscriptionIncluded));
    assert!(!cache.refresh_due_in().is_zero(), "nothing to read again");

    // A changed view with the same keys (the plan claim expiring) supersedes it.
    cache.observe_watch_notice(&mut tracker, &sample_notice("watch_at_expiry"));
    assert_eq!(cache.charge_basis(PLAN), None);
    assert_eq!(cache.refresh_due_in(), Duration::ZERO);
    let mut expired = sample_listing("saved_copy");
    expired.view = sample_notice("watch_at_expiry").view;
    listed(&cache, expired);
    assert_eq!(cache.charge_basis(PLAN), Some(SubscriptionIncluded));

    // A gap in the sequence, or a new epoch with the held view, still supersedes it.
    let view = sample_notice("watch_at_expiry").view;
    let epoch = sample_notice("watch_at_expiry").epoch;
    cache.observe_watch_notice(&mut tracker, &notice(&epoch, 5, &view));
    assert_eq!(cache.charge_basis(PLAN), None, "seq 4 was never seen");
    let mut reread = sample_listing("saved_copy");
    reread.view = view.clone();
    listed(&cache, reread.clone());
    cache.observe_watch_notice(&mut tracker, &notice(&epoch, 6, &view));
    assert_eq!(
        cache.charge_basis(PLAN),
        Some(SubscriptionIncluded),
        "seq 6 follows 5"
    );
    cache.observe_watch_notice(&mut tracker, &notice("restarted", 7, &view));
    assert_eq!(cache.charge_basis(PLAN), None, "a restarted vault");
}

/// A listing that started before an invalidation completes after it, and after the listing
/// that read the change: it updates account routing's rows as any completion does, but it
/// cannot put back the basis the change replaced.
#[tokio::test(start_paused = true)]
async fn a_listing_started_before_a_change_never_restores_the_old_basis() {
    let cache = ListingCache::default();
    listed(&cache, sample_listing("saved_copy"));
    assert_eq!(cache.charge_basis(PLAN), Some(SubscriptionIncluded));

    let old = cache.list_ticket();
    cache.invalidate_charge_basis();
    assert_eq!(cache.charge_basis(PLAN), None);
    // The listing that started after the change arrives first.
    let new = cache.list_ticket();
    cache.store_listed(new, metered_listing());
    assert_eq!(cache.charge_basis(PLAN), Some(MeteredApi));
    cache.store_listed(old, sample_listing("saved_copy"));
    assert_eq!(cache.charge_basis(PLAN), Some(MeteredApi));
    assert_eq!(
        cache.get().unwrap().0.view,
        sample_listing("saved_copy").view
    );

    // With only the old listing arrived, nothing is known.
    let cache = ListingCache::default();
    let old = cache.list_ticket();
    cache.invalidate_charge_basis();
    cache.store_listed(old, sample_listing("saved_copy"));
    assert_eq!(cache.charge_basis(PLAN), None);
    assert_eq!(
        cache.refresh_due_in(),
        Duration::ZERO,
        "a current listing is still wanted"
    );

    // Among listings no invalidation separates, the later start wins whatever the order.
    let cache = ListingCache::default();
    let first = cache.list_ticket();
    let second = cache.list_ticket();
    cache.store_listed(second, metered_listing());
    cache.store_listed(first, sample_listing("saved_copy"));
    assert_eq!(cache.charge_basis(PLAN), Some(MeteredApi));
}

/// A list call that hangs while the vault changes: lookups and notices go on without waiting
/// for it, the refresher is asked for a new listing, and the hung call's late answer does not
/// erase the change that listing read.
#[tokio::test(start_paused = true)]
async fn a_blocked_listing_holds_nothing_up_and_cannot_erase_a_later_change() {
    let cache = Arc::new(ListingCache::default());
    listed(&cache, sample_listing("saved_copy"));
    let (answer, answered) = tokio::sync::oneshot::channel::<ScopedList>();
    let blocked = tokio::spawn({
        let cache = Arc::clone(&cache);
        async move {
            assert!(cache.begin_refresh());
            let ticket = cache.list_ticket();
            let listing = answered.await.unwrap();
            cache.store_listed(ticket, listing);
            cache.end_refresh();
        }
    });
    tokio::task::yield_now().await;
    assert!(!cache.begin_refresh(), "the blocked call holds the refresh");

    let wanted = tokio::spawn({
        let cache = Arc::clone(&cache);
        async move { cache.listing_wanted().await }
    });
    let mut tracker = WatchTracker::default();
    tracker.opened();
    cache.observe_watch_notice(&mut tracker, &sample_notice("watch_before_copy"));
    tokio::time::timeout(Duration::from_secs(1), wanted)
        .await
        .expect("the refresher is woken at once")
        .unwrap();
    assert_eq!(
        cache.charge_basis(PLAN),
        None,
        "answered at once, while the call hangs"
    );
    cache.observe_watch_notice(&mut tracker, &sample_notice("watch_after_copy"));

    // The change is read by a listing that started after the notice.
    listed(&cache, metered_listing());
    assert_eq!(cache.charge_basis(PLAN), Some(MeteredApi));

    answer.send(sample_listing("saved_copy")).unwrap();
    blocked.await.unwrap();
    assert_eq!(
        cache.charge_basis(PLAN),
        Some(MeteredApi),
        "the late answer erased nothing"
    );
}

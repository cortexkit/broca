//! A decision that Routing admitted has its own spending reservation. The batch caller's
//! reservation is not ours to release.

use super::*;
use crate::system_one::budget_tests::{Says, Tracker};

pub(super) fn attach(rig: &mut RoutedRig) -> Arc<Tracker> {
    let tracker = Tracker::new(Says::Allow);
    Arc::get_mut(&mut rig.service).unwrap().spend_budget = Some(tracker.clone());
    *rig.router.budget_hold.lock().unwrap() = Some("batch-hold");
    tracker
}

#[tokio::test]
async fn a_routed_batch_returns_its_hold_once_and_a_replay_returns_nothing() {
    let mut rig = routed_rig(true, true);
    let tracker = attach(&mut rig);
    for item in ["one", "two"] {
        rig.provider
            .script(item, vec![Script::Answer(answered(Some(10)))]);
    }
    let request = routed_request(&["one", "two"]);
    let first = call(&rig, &request).await.unwrap();
    assert_eq!(tracker.released(), ["batch-hold"]);
    let replay = call(&rig, &request).await.unwrap();
    assert_eq!(first.get(), replay.get());
    assert_eq!(rig.provider.calls("one"), 1);
    assert_eq!(rig.provider.calls("two"), 1);
    assert_eq!(tracker.released(), ["batch-hold"]);
}

/// Another spending service can use the same number for a hold of its own, so a hold waits for the
/// service that issued it, also after a restart.
#[tokio::test]
async fn a_routed_batch_returns_its_hold_only_to_the_service_that_issued_it() {
    let root =
        broca_test_support::scratch_root().join(format!("routed-issuer-{}", std::process::id()));
    broca_owner_only::create_dir_all(&root).unwrap();
    let path = root.join("system-one.db");
    let router = Router::new(true, true);
    *router.budget_hold.lock().unwrap() = Some("batch-hold");
    *router.hold_owner.lock().unwrap() = Some("other-tracker");
    let open = |tracker: &Arc<Tracker>| {
        let store = Arc::new(SystemOneStore::open(&path).unwrap());
        let mut rig = routed_rig_with_store(store, router.clone());
        Arc::get_mut(&mut rig.service).unwrap().spend_budget = Some(tracker.clone());
        rig
    };
    let pending = |rig: &RoutedRig| {
        let row = rig.store.routing(STORE_ROLE, "routed").unwrap().unwrap();
        row.pending
    };

    let replacement = Tracker::new(Says::Allow);
    {
        let rig = open(&replacement);
        rig.provider
            .script("one", vec![Script::Answer(answered(Some(10)))]);
        call(&rig, &routed_request(&["one"])).await.unwrap();
        assert!(pending(&rig));
    }
    {
        let rig = open(&replacement);
        rig.service.recover_routing().await.unwrap();
        assert!(pending(&rig));
        assert!(replacement.released().is_empty());
    }
    let issuer = Tracker::named(Says::Allow, "other-tracker");
    let rig = open(&issuer);
    rig.service.recover_routing().await.unwrap();
    assert_eq!(issuer.released(), ["batch-hold"]);
    assert!(!pending(&rig));
    assert!(replacement.released().is_empty());
    drop(rig);
    broca_test_support::remove_rig_dir(&root);
}

#[tokio::test]
async fn a_routed_batch_retries_a_lost_release_after_reopen_without_resending() {
    let root =
        broca_test_support::scratch_root().join(format!("routed-release-{}", std::process::id()));
    broca_owner_only::create_dir_all(&root).unwrap();
    let path = root.join("system-one.db");
    let router = Router::new(true, true);
    let open = || {
        routed_rig_with_store(
            Arc::new(SystemOneStore::open(&path).unwrap()),
            router.clone(),
        )
    };
    let request = routed_request(&["one"]);
    let first = {
        let mut rig = open();
        let tracker = Tracker::new(Says::NotInstalled);
        Arc::get_mut(&mut rig.service).unwrap().spend_budget = Some(tracker.clone());
        *rig.router.budget_hold.lock().unwrap() = Some("batch-hold");
        rig.provider
            .script("one", vec![Script::Answer(answered(Some(10)))]);
        let answer = call(&rig, &request).await.unwrap();
        assert_eq!(tracker.released(), ["batch-hold"]);
        assert!(
            rig.store
                .routing(STORE_ROLE, "routed")
                .unwrap()
                .unwrap()
                .pending
        );
        assert!(!rig.router.pin_held.load(Ordering::SeqCst));
        answer
    };
    let mut rig = open();
    let tracker = attach(&mut rig);
    rig.service.recover_routing().await.unwrap();
    assert_eq!(tracker.released(), ["batch-hold"]);
    assert!(
        !rig.store
            .routing(STORE_ROLE, "routed")
            .unwrap()
            .unwrap()
            .pending
    );
    rig.service.recover_routing().await.unwrap();
    let replay = call(&rig, &request).await.unwrap();
    assert_eq!(replay.get(), first.get());
    assert_eq!(rig.provider.calls("one"), 0);
    assert_eq!(tracker.released(), ["batch-hold"]);
    drop(rig);
    broca_test_support::remove_rig_dir(&root);
}

/// A batch can be almost a week old when its caller retries its last item. The content
/// expires on the original date even though the last reservation is still new.
#[tokio::test(start_paused = true)]
async fn a_recent_reservation_survives_the_expiry_of_the_batch_not_its_contents() {
    let _clock = ManualClock::new();
    let mut rig = routed_rig(true, true);
    let tracker = attach(&mut rig);
    let request = routed_request(&["paid", "missing"]);
    rig.provider
        .script("paid", vec![Script::Answer(answered(Some(10)))]);
    rig.provider.script("missing", vec![Script::Unconnected]);
    call(&rig, &request).await.unwrap();
    assert_eq!(tracker.released(), ["batch-hold"]);
    tokio::time::advance(std::time::Duration::from_millis(
        broca_store::system_one::RETENTION_MS as u64 - 60_000,
    ))
    .await;
    *rig.router.budget_hold.lock().unwrap() = Some("retry-hold");
    tracker.say(Says::NotInstalled);
    rig.provider
        .script("missing", vec![Script::Answer(answered(Some(7)))]);
    call(&rig, &request).await.unwrap();
    assert_eq!(rig.provider.calls("paid"), 1);
    assert_eq!(tracker.released(), ["batch-hold", "retry-hold"]);

    tokio::time::advance(std::time::Duration::from_secs(61)).await;
    rig.service.recover_routing().await.unwrap();
    let batch = rig.store.lookup(STORE_ROLE, "routed").unwrap().unwrap();
    assert!(batch.outcomes.is_empty() && batch.identity == "{}");
    let archive = rig.store.routing(STORE_ROLE, "routed").unwrap().unwrap();
    assert!(archive.pending && archive.runs.contains("retry-hold"));
    assert!(!archive.runs.contains("batch-hold"));
    tracker.say(Says::Allow);
    rig.service.recover_routing().await.unwrap();
    assert!(rig.store.lookup(STORE_ROLE, "routed").unwrap().is_none());
    assert_eq!(
        tracker.released(),
        ["batch-hold", "retry-hold", "retry-hold", "retry-hold"]
    );
}

use super::*;
use crate::store_actor::differential::held::harness_freeze::{freeze, seed, thaw};

#[tokio::test]
async fn harness_freeze_held_result_replays_from_the_provider_after_thaw() {
    let original = Side::new(
        true,
        Cipher::None,
        vec![crate::store_actor::tests::read_step("m1")],
    )
    .await;
    original.send().await;
    original.idle().await;
    let frozen = original.restarted().await;
    seed(&frozen, &[freeze()]).await;
    frozen.registry.actor_for(&frozen.key).await.unwrap();
    frozen.idle().await;
    let rig = Intake::new(&frozen).await;
    let before = position(&frozen).await;
    broca_test_support::wait_for("retryable frozen late delivery", rig.tick(), || {
        "the frozen run must refuse the wake without waiting for the batch sync".into()
    })
    .await;
    assert!(rig.feed.acks.lock().unwrap().is_empty());
    assert!(rig.delivery.calls.load(Ordering::SeqCst) > 0);
    assert!(frozen.executor.provider.inner.calls().is_empty());
    assert_eq!(
        position(&frozen).await,
        before,
        "no recovery writes on delivery"
    );
    assert!(frozen.registry.stop_and_seal().await);

    let reopened = frozen.restarted().await;
    let pinned = Intake::with_feed(
        &reopened,
        rig.key.clone(),
        rig.store.clone(),
        rig.feed.clone(),
    );
    broca_test_support::wait_for(
        "retryable delivery after a cold frozen open",
        pinned.tick(),
        || "the held run is still frozen".into(),
    )
    .await;
    assert!(pinned.feed.acks.lock().unwrap().is_empty());
    assert!(pinned.delivery.calls.load(Ordering::SeqCst) > 0);
    assert!(reopened.executor.provider.inner.calls().is_empty());
    assert!(reopened.registry.stop_and_seal().await);

    // The restarted executor has fresh slots. The original, unacknowledged feed entry is
    // the only copy delivered to the batch after thaw.
    let thawed = reopened.restarted().await;
    seed(&thawed, &[thaw()]).await;
    let released = Intake::with_feed(
        &thawed,
        rig.key.clone(),
        rig.store.clone(),
        rig.feed.clone(),
    );
    broca_test_support::wait_for("provider replay after thaw", released.tick(), || {
        "the now-unfrozen batch must sync the original held answer".into()
    })
    .await;
    thawed.idle().await;
    let (end, calls) = terminal(&thawed).await;
    assert_eq!(end, "completed");
    assert_eq!(
        calls.len(),
        1,
        "duplicate feed events cannot write a second terminal"
    );
    assert_eq!(released.feed.acks.lock().unwrap().len(), 1);
    assert_eq!(released.delivery.calls.load(Ordering::SeqCst), 1);
    assert_eq!(thawed.executor.provider.inner.calls().len(), 1);
    assert_eq!(
        thawed.executor.tools.0.load(Ordering::SeqCst),
        1,
        "no redispatch"
    );
    assert!(thawed.registry.stop_and_seal().await);
    assert!(original.registry.stop_and_seal().await);
}

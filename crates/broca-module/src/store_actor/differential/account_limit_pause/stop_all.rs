//! An account limit that ends while everything the session runs is being stopped.

use super::*;
use crate::store_actor::stop_all_tests::hold;

#[tokio::test]
async fn a_limit_that_ends_during_a_stop_lets_the_run_go_on_after_it() {
    let side = Side::new(true).await;
    let provider = &side.executor.provider;
    provider.quota_calls.store(0, Ordering::SeqCst);
    side.send("r0", broca_protocol::Delivery::Queue).await;
    provider.release_success.notify_one();
    side.wait_state("r0", "completed").await;
    side.idle().await;
    provider.quota_calls.store(2, Ordering::SeqCst);
    side.paused().await;
    let held = hold(&side.registry, &side.key, "r0").await;
    side.set_time(RESET);
    // The run would go on within milliseconds without the stop.
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(side.state("r1").await["state"], "paused");
    assert_eq!(provider.calls.load(Ordering::SeqCst), 2);
    drop(held);
    side.calls(3).await;
    provider.release_success.notify_one();
    side.wait_state("r1", "completed").await;
    side.idle().await;
    side.stop().await;
}

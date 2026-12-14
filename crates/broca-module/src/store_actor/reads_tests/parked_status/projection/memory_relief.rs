use super::{
    closed_run, closed_run_with_view_cap, loads, run, send, write_status_fixture, StoreReadReply,
    StoreReadRequest,
};
use crate::memory_relief::TEST_GATE;
use crate::store_reads::{CachedBytes, ViewCache};
use broca_memory_relief::{release_freed_memory, MIN_INTERVAL};

const MIB: u64 = 1024 * 1024;
const MINUTE_MS: u64 = MIN_INTERVAL.as_millis() as u64;

fn claim_tick(now_ms: u64) -> bool {
    TEST_GATE.with(|gate| gate.claim_due(now_ms))
}

#[tokio::test]
async fn only_the_last_reader_of_a_large_closed_view_triggers_relief() {
    let m = closed_run().await;
    let runtime = m.runtime();
    let small = runtime.current_view(&m.key).await.unwrap().unwrap();
    assert!(small.loaded_bytes() < 8 * MIB);
    drop(small);
    assert!(!claim_tick(0), "a small view must not schedule relief");

    write_status_fixture(&m, 1_500).await;
    let large = runtime.current_view(&m.key).await.unwrap().unwrap();
    assert!(large.loaded_bytes() >= 8 * MIB);
    assert_eq!(runtime.views().memory(|_| 0).entries, 0, "evicted over cap");
    let last_reader = large.clone();
    drop(large);
    assert!(!claim_tick(MINUTE_MS), "the view still has a reader");

    drop(last_reader);
    let released = claim_tick(2 * MINUTE_MS).then(release_freed_memory);
    assert!(
        released.is_some(),
        "the last drop schedules allocator relief"
    );
    assert!(!claim_tick(3 * MINUTE_MS), "nothing else was freed");
}

#[tokio::test]
#[ignore = "synthetic 40k-message relief cadence measurement"]
async fn closed_mixed_reads_40k_relief_cadence() {
    let m = closed_run_with_view_cap(ViewCache::MAX_BYTES).await;
    let runtime = m.runtime();
    let written = write_status_fixture(&m, 40_000).await;
    let before = loads(&m);
    assert!(!claim_tick(0), "fixture setup must not schedule relief");

    let mut due_minutes = Vec::new();
    for minute in 1..=10 {
        for read in 0..10 {
            match (minute, read) {
                (3, 0) => assert!(matches!(
                    m.served(&StoreReadRequest::AuthorizationChecks).await,
                    StoreReadReply::AuthorizationChecks(Ok(_))
                )),
                (4 | 6 | 8 | 10, 0) => {
                    let view = runtime
                        .current_view_for(&m.key, "measurement")
                        .await
                        .unwrap()
                        .unwrap();
                    assert!(view.loaded_bytes() > ViewCache::MAX_BYTES);
                }
                (_, read) if read % 2 == 0 => {
                    assert!(matches!(
                        m.served(&run("run-0005")).await,
                        StoreReadReply::RunStatusReply(Ok(_))
                    ));
                }
                _ => assert!(matches!(
                    m.served(&send("final", "final", None)).await,
                    StoreReadReply::SendStatus(Ok(_))
                )),
            }
        }
        if claim_tick(minute * MINUTE_MS) {
            due_minutes.push(minute);
        }
    }
    assert_eq!(
        loads(&m) - before,
        4,
        "only the explicit full-view reads load views"
    );
    println!(
        "{} messages, {} synthetic records; 100 reads, {} of 10 minute ticks due: {due_minutes:?}",
        written.messages,
        written.records,
        due_minutes.len()
    );
}

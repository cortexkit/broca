//! What a clock that jumped far ahead does to a session that is open, or that somebody opens.

use super::*;
use crate::actor::LineageStatus;

/// Seeds the session `key`, whose policy ended long ago by the computer's clock, in a state root
/// that last believed a clock of 1970.
async fn seed_due(rig: &Rig, key: &BindIdentity) {
    let records = [
        store_start("r1", Some(SECONDS), STARTED_MS),
        store_end("r1", ENDED_MS),
        store_billed("r1"),
    ];
    rig.seed(key, &records, false).await;
    jumped(rig);
}

/// The clock was last believed in 1970, so it is decades ahead now.
fn jumped(rig: &Rig) {
    std::fs::write(clock_file(rig), format!(r#"{{"believed_ms":{ENDED_MS}}}"#)).unwrap();
}

fn clock_file(rig: &Rig) -> PathBuf {
    rig.ephemeral().join("retention-clock.json")
}

async fn runs(rig: &Rig, key: &BindIdentity) -> Vec<String> {
    let Some(view) = rig.runtime.current_view(key).await.unwrap() else {
        return Vec::new();
    };
    let records = view.records_from(0).await.unwrap();
    let runs = records.into_iter().filter_map(|(_, record)| match record {
        Record::RunStart(start) => Some(start.run_id),
        _ => None,
    });
    runs.collect()
}

/// A due session that somebody uses while the clock is wrong is there as before and stays open.
/// Once the clock can be believed it goes.
#[tokio::test]
async fn an_open_session_outlives_a_clock_that_jumped() {
    let rig = Rig::new("clock-open", Duration::from_secs(600)).await;
    let key = rig.key("due");
    seed_due(&rig, &key).await;
    assert!(
        rig.registry.check_expired(&key, None).await.is_ok(),
        "nobody hears that the session is gone"
    );
    rig.open_for_retained_send(&key).await;
    assert_eq!(runs(&rig, &key).await, ["r1"], "the opening deleted it");
    // An actor that leaves gives its place up in a moment, so it is looked at for a while.
    for _ in 0..10 {
        let status = rig.registry.route_status(&key).await.unwrap();
        assert_eq!(status, LineageStatus::Idle);
        assert!(rig.registry.open_sessions().contains(&key));
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(runs(&rig, &key).await, ["r1"], "the open session went");

    std::fs::remove_file(clock_file(&rig)).unwrap();
    // The actor looks at its deadline after each command.
    let _ = rig.registry.route_status(&key).await;
    broca_test_support::wait_until("a believed clock deletes the session", || {
        std::future::ready(if rig.holds(&key) {
            Err("it is still there".to_owned())
        } else {
            Ok(())
        })
    })
    .await;
}

/// Whoever holds a session's lease deletes it by a clock that can be believed, or because its owner
/// released it, which no clock decides.
#[tokio::test]
async fn under_its_lease_only_a_released_session_goes_by_a_clock_that_jumped() {
    let rig = Rig::new("clock-lease", Duration::from_secs(600)).await;
    let (due, released) = (rig.key("due"), rig.key("released"));
    seed_due(&rig, &due).await;
    let release = Record::Retention(broca_session_store::record::Retention {
        event: broca_session_store::record::RetentionEvent::Released,
        at_ms: ENDED_MS,
        policy: None,
    });
    let records = [
        store_start("r1", Some(SECONDS), STARTED_MS),
        store_end("r1", ENDED_MS),
        store_billed("r1"),
        release,
    ];
    rig.seed(&released, &records, false).await;
    let now_ms = rig.service.clock.now_ms();
    for (key, goes) in [(&due, false), (&released, true)] {
        let _lease = rig.service.lease(key).unwrap();
        let deleted = rig
            .service
            .delete_store_under_lease(&rig.runtime, key, now_ms);
        assert_eq!(deleted.await, Ok(goes));
        assert_eq!(rig.holds(key), !goes);
    }
}

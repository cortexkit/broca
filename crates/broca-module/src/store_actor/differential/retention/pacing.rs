use super::*;
use broca_core::SessionRefIndex;
use broca_records::session_storage::StorageClass;
use broca_session_store::{backend::SessionAddr, expired, keys};
use cortexkit_role_llm_runner::session_retention::Keep;
use std::{future::Future, task::Poll};

/// Keep the paused Tokio clock from advancing while the registry does real disk I/O.
async fn at_current_tick<T>(description: &str, operation: impl Future<Output = T>) -> T {
    let deadline = std::time::Instant::now() + broca_test_support::EVENT_HANG_GUARD;
    let mut operation = std::pin::pin!(operation);
    loop {
        if let Poll::Ready(value) = futures::poll!(operation.as_mut()) {
            return value;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "waiting for {description}"
        );
        tokio::task::yield_now().await;
    }
}

#[tokio::test]
async fn forgetting_paces_a_busy_runner_without_delaying_sends_or_sweeps() {
    let gate = Arc::new(Notify::new());
    let mut rig = retained(Cipher::None, TTL, Some(gate.clone())).await;
    let db = rig.module.dir.join("run-index.db");
    let store = broca_store::SqliteStore::open(&db).unwrap();
    let inventory = broca_store::SessionInventory::open(&db).unwrap();
    let registry = rig.module.registry.clone();
    registry.complete_part_names().await;
    let address = broca_core::session_addr;
    let mut candidates = ["old one", "old two"].map(|session| {
        BindIdentity::new(
            &rig.module.key.project_root,
            &rig.module.key.harness,
            session,
        )
    });
    candidates.sort_by_key(broca_core::session_addr);
    let [first, second] = candidates;
    let root = StorageClass::Ephemeral.store_root(&rig.module.dir);
    for key in [&rig.module.key, &first, &second] {
        store.record_session(&address(key), key).unwrap();
    }
    for key in [&first, &second] {
        expired::write(
            &root,
            &SessionAddr(address(key)),
            &keys::random_id(),
            expired::Marker {
                format: 1,
                triple: crate::store_open::triple(key),
                expired_at_ms: NOW - 31 * 24 * 60 * 60 * 1000,
                seq: 0,
                next_tag: 1,
                next_notice_seq: 1,
                runs: vec![],
                history_version: None,
                policy_deleted: None,
                released_at_ms: None,
            },
            Cipher::None,
            rig.runtime.deployment(),
        )
        .unwrap();
    }
    assert!(matches!(
        rig.send_kept("busy", Keep::forever(), Some(owner())).await,
        SendOutcome::Active { .. }
    ));
    broca_test_support::wait_until("the gated model turn is in flight", || async {
        (registry.slot_counts().runs_in_flight == 1)
            .then_some(())
            .ok_or_else(|| "turn not counted".to_owned())
    })
    .await;

    tokio::time::pause();
    let started = tokio::time::Instant::now();
    let named = |key: &BindIdentity| inventory.identity_at(&address(key)).unwrap().is_some();
    at_current_tick(
        "a full sweep to return without waiting for forgetting",
        registry.sweep_once(NOW),
    )
    .await
    .unwrap();
    at_current_tick("the first name to be forgotten during a run", async {
        while named(&first) {
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert!(named(&second));

    rig.module.key = first;
    let send = at_current_tick(
        "the just-forgotten address to accept a send during the pause",
        rig.send_kept("new", Keep::forever(), Some(owner())),
    )
    .await;
    assert!(matches!(send, SendOutcome::Active { .. }), "{send:?}");
    at_current_tick(
        "a second sweep to return during the pause",
        registry.sweep_once(NOW),
    )
    .await
    .unwrap();
    assert_eq!(tokio::time::Instant::now(), started);
    assert!(named(&second));
    tokio::time::advance(Duration::from_millis(99)).await;
    assert!(named(&second));
    tokio::time::advance(Duration::from_millis(2)).await;
    at_current_tick("the second name to be forgotten after 100 ms", async {
        while named(&second) {
            tokio::task::yield_now().await;
        }
    })
    .await;

    tokio::time::resume();
    gate.notify_waiters();
    rig.stop().await;
}

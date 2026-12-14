use super::*;
use crate::closed_view_load;

#[tokio::test]
async fn a_stored_view_can_finish_while_retention_with_its_lease_waits_to_load() {
    let _capacity_test = closed_view_load::CAPACITY_TEST.lock().await;
    let rig = Rig::new("load-with-lease", Duration::from_secs(600)).await;
    let key = rig.key("idle");
    rig.seed(
        &key,
        &[
            store_start("r1", Some(SECONDS), STARTED_MS),
            store_end("r1", ENDED_MS),
            store_billed("r1"),
        ],
        false,
    )
    .await;
    let leases = FileLeaseStore::new(rig.root.join("leases"));
    let _lease =
        broca_core::LeaseStore::acquire(&leases, &broca_core::lease_key_for(&key)).unwrap();
    let addr = addr(&key);
    let other_load = closed_view_load::acquire("other", "test").await;
    let read = closed_view_load::acquire(&addr.0, "test").await;
    let mut deletion =
        std::pin::pin!(rig
            .service
            .delete_store_under_lease(&rig.runtime, &key, DEADLINE_MS));
    assert!(futures::poll!(&mut deletion).is_pending());

    // The view build admitted before deletion reads the same session without needing its lease.
    let view = broca_test_support::wait_for(
        "the admitted read to finish under the held deletion lease",
        read.load(Session::view(
            rig.runtime.backend(StorageClass::Ephemeral),
            addr,
            &triple(&key),
            rig.runtime.deployment(),
        )),
        || "retention is queued for one of the two load slots".into(),
    )
    .await
    .unwrap();
    assert_eq!(view.address(), &super::addr(&key));
    assert!(
        broca_test_support::wait_for("retention to load and delete", deletion, || {
            "the stored view is built and its slot should be free".into()
        })
        .await
        .unwrap()
    );
    assert!(!rig.holds(&key));
    drop(other_load);
}

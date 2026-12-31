use super::{policy::rows, *};

#[tokio::test]
async fn real_busy_file_lease_refuses_without_writing() {
    let rig = Rig::new("closed-bind-busy-file-lease", Duration::from_secs(600)).await;
    let key = rig.key("closed");
    let stamp = stamped("owner");
    seed_kept(&rig, &key, &stamp, &old(false)).await;
    let auth = bind(&rig.registry, &key, &stamp).await;
    let before = auth.stored().unwrap().position();
    let leases = FileLeaseStore::new(rig.root.join("leases"));
    let lease = broca_core::LeaseStore::acquire(&leases, &broca_core::lease_key_for(&key)).unwrap();
    assert_eq!(
        submit(&rig.registry, auth, &stamp, linked("changed"))
            .await
            .err(),
        Some(OwnerPayerReply::NotAccepted)
    );
    let probes = rig.runtime.closed_payer_test.take_probes();
    assert!(probes.contains(&Probe::Gate));
    assert!(!probes.contains(&Probe::Lease));
    assert!(!rig.registry.closed_payer_gate_held_for_test(&key));
    assert_eq!(position(&rig, CLASS, &key).await, before);
    drop(lease);
    assert_released(&rig.registry, &key);
    open_and_stop(&rig.registry, &key).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn a_real_opening_slot_refuses_even_while_gate_and_lease_are_free() {
    let rig = Rig::new("closed-bind-opening-before-lease", Duration::from_secs(600)).await;
    let key = rig.key("closed");
    let stamp = stamped("owner");
    let binding = old(false);
    seed_kept(&rig, &key, &stamp, &binding).await;
    let auth = bind(&rig.registry, &key, &stamp).await;
    let before = auth.stored().unwrap().position();
    let (at_opening, open_now) = held_cut(&rig, Probe::OpeningClaimed);
    let registry = rig.registry.clone();
    let opening_key = key.clone();
    let opening = tokio::spawn(async move { registry.actor_for(&opening_key).await });
    bounded(at_opening).await.unwrap();
    assert_eq!(rig.registry.slot_counts().opening, 1);
    assert_released(&rig.registry, &key);
    assert_eq!(
        submit(&rig.registry, auth, &stamp, linked("changed"))
            .await
            .err(),
        Some(OwnerPayerReply::NotAccepted)
    );
    assert_eq!(position(&rig, CLASS, &key).await, before);
    assert_eq!(rig.registry.slot_counts().opening, 1);
    open_now.send(()).unwrap();
    bounded(opening).await.unwrap().unwrap();
    assert!(
        rig.registry
            .stop_and_seal_with_budget(Duration::ZERO, EVENT_HANG_GUARD)
            .await
    );
    assert_eq!(rows(&rig, CLASS, &key).await.0, vec![binding]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn simultaneous_matching_and_changed_contenders_refuse_and_retry() {
    for first_changes in [false, true] {
        let rig = Rig::new(
            "closed-bind-contending-observations",
            Duration::from_secs(600),
        )
        .await;
        let key = rig.key("closed");
        let stamp = stamped("owner");
        let binding = old(false);
        seed(&rig, CLASS, &key, &stamp, Some(binding.clone()), None).await;
        let (_, opens) = rows(&rig, CLASS, &key).await;
        let first = bind(&rig.registry, &key, &stamp).await;
        let before = first.stored().unwrap().position();
        let next_match = bind(&rig.registry, &key, &stamp).await;
        let next_change = bind(&rig.registry, &key, &stamp).await;
        let (held, resume) = held_cut(&rig, Probe::LogEnd);
        let registry = rig.registry.clone();
        let first_stamp = stamp.clone();
        let first_payer = if first_changes {
            linked("changed")
        } else {
            ordinary()
        };
        let winner =
            tokio::spawn(async move { submit(&registry, first, &first_stamp, first_payer).await });
        bounded(held).await.unwrap();
        assert_held(&rig.registry, &key);
        for (next, payer) in [(next_match, ordinary()), (next_change, linked("changed"))] {
            assert_eq!(
                bounded(submit(&rig.registry, next, &stamp, payer))
                    .await
                    .err(),
                Some(OwnerPayerReply::NotAccepted)
            );
            assert_eq!(position(&rig, CLASS, &key).await, before);
        }
        let probes = rig.runtime.closed_payer_test.take_probes();
        for event in [Probe::Gate, Probe::Lease] {
            assert_eq!(probes.iter().filter(|&&probe| probe == event).count(), 1);
        }
        resume.send(()).unwrap();
        let proof = bounded(winner).await.unwrap().unwrap();
        let status = if first_changes {
            OwnerPayerReply::Locked
        } else {
            OwnerPayerReply::Matched
        };
        publish(&rig.registry, proof, status).await;
        let auth = bind(&rig.registry, &key, &stamp).await;
        let retry = submit(&rig.registry, auth, &stamp, linked("changed"))
            .await
            .unwrap();
        publish(&rig.registry, retry, OwnerPayerReply::Locked).await;
        let locked = binding.locked_copy().unwrap();
        assert_eq!(
            rows(&rig, CLASS, &key).await,
            (vec![binding, locked], opens + 1)
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn ordinary_open_and_repair_each_queue_until_the_observation_releases_its_lease() {
    for repair_first in [false, true] {
        let rig = Rig::new("closed-bind-release-order", Duration::from_secs(600)).await;
        let key = rig.key("closed");
        let stamp = stamped("owner");
        let binding = old(false);
        seed_kept(&rig, &key, &stamp, &binding).await;
        let auth = bind(&rig.registry, &key, &stamp).await;
        let proof = submit(&rig.registry, auth, &stamp, ordinary())
            .await
            .unwrap();
        let (dropping, drop_now) = held_cut(&rig, Probe::ReleaseLease);
        let (_, receipt) = rig.registry.publish_closed_bind(proof, || ()).unwrap();
        bounded(dropping).await.unwrap();
        assert_held(&rig.registry, &key);
        let registry = rig.registry.clone();
        let queued_key = key.clone();
        let queued = tokio::spawn(async move {
            if repair_first {
                registry
                    .repair_damaged(&queued_key)
                    .await
                    .unwrap_or_else(|_| panic!("repair refused"));
            } else {
                registry.actor_for(&queued_key).await.unwrap();
            }
        });
        broca_test_support::wait_until("the open or repair to wait for the cut gate", || async {
            let users = rig.registry.cut_gate_users_for_test(&key);
            if users == 2 {
                Ok(())
            } else {
                Err(format!("cut gate has {users} users"))
            }
        })
        .await;
        assert!(!queued.is_finished());
        assert_held(&rig.registry, &key);
        drop_now.send(()).unwrap();
        bounded(receipt.wait()).await.unwrap();
        bounded(queued).await.unwrap();
        if repair_first {
            assert!(!rig.registry.repair_in_flight(&key));
        }
        open_and_stop(&rig.registry, &key).await;
        open_and_stop(&no_retention(&rig).await, &key).await;
        assert_eq!(rows(&rig, CLASS, &key).await.0, vec![binding]);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn panic_with_a_live_writer_refuses_and_releases_both_guards() {
    let rig = Rig::new("closed-bind-writer-panic", Duration::from_secs(600)).await;
    let key = rig.key("closed");
    let stamp = stamped("owner");
    let binding = old(false);
    seed_kept(&rig, &key, &stamp, &binding).await;
    let (_, opens) = rows(&rig, CLASS, &key).await;
    let auth = bind(&rig.registry, &key, &stamp).await;
    rig.runtime.closed_payer_test.cut(Probe::CloseWriter, || {
        panic!("panic before closing the live writer")
    });
    assert_eq!(
        bounded(submit(&rig.registry, auth, &stamp, linked("changed")))
            .await
            .err(),
        Some(OwnerPayerReply::LocalFailure)
    );
    assert_released(&rig.registry, &key);
    let probes = rig.runtime.closed_payer_test.take_probes();
    assert!(probes.contains(&Probe::SnapshotConfirmed));
    let lock = binding.locked_copy().unwrap();
    assert_eq!(
        rows(&rig, CLASS, &key).await,
        (vec![binding, lock], opens + 1)
    );
    open_and_stop(&rig.registry, &key).await;
}

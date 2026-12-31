use super::*;
use crate::serve::ServeHandler;

#[tokio::test]
async fn closed_bind_operation_expiry_and_projection_cost_match_ordinary_admission() {
    let rig = Rig::new("closed-bind-expiry-cost", Duration::from_secs(600)).await;
    let scope = stamped("owner");
    let now = rig.service.clock.now_ms();
    let ordinary_key = rig.key("ordinary-admission");
    let closed_key = rig.key("closed-admission");
    let mut records = vec![Record::BillingBinding(old(false))];
    records.extend(episode("first", Some(&scope), Some(SECONDS), now));
    for key in [&ordinary_key, &closed_key] {
        rig.seed(key, &records, false).await;
    }
    for cold in [true, false] {
        rig.runtime.closed_payer_test.take_probes();
        let before = reads(&rig);
        assert!(rig
            .registry
            .bind_adoption_refusal(&ordinary_key, Some(&scope.scope.owner), &scope)
            .await
            .unwrap()
            .is_none());
        let ordinary_cost = (
            delta(before, reads(&rig)),
            rig.runtime.closed_payer_test.take_probes(),
        );
        let before = reads(&rig);
        let closed = bind(&rig.registry, &closed_key, &scope).await;
        assert_eq!(closed.read(), ClosedOwnerRead::SameOwner);
        let closed_cost = (
            delta(before, reads(&rig)),
            rig.runtime.closed_payer_test.take_probes(),
        );
        assert_eq!(
            closed_cost, ordinary_cost,
            "ordinary and closed bind, cold={cold}"
        );
        let count = |p| closed_cost.1.iter().filter(|&&event| event == p).count();
        assert_eq!(count(Probe::ProjectionSlot), usize::from(cold));
        assert_eq!(count(Probe::ExpirySlot), usize::from(cold));
        assert_eq!(count(Probe::ExpiryLogEnd), 2);
        assert_eq!(
            count(Probe::AuthorizationFallback) + count(Probe::ExpiryFallback),
            0
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn closed_bind_operation_lock_sync_does_not_hold_closed_view_slot() {
    let _capacity_test = crate::closed_view_load::CAPACITY_TEST.lock().await;
    let rig = Rig::new("closed-bind-sync-slots", Duration::from_secs(600)).await;
    let scope = stamped("owner");
    let key = rig.key("lock");
    seed(&rig, CLASS, &key, &scope, Some(old(false)), None).await;
    let auth = bind(&rig.registry, &key, &scope).await;
    let (arrive, arrived) = tokio::sync::oneshot::channel();
    let (release, released) = std::sync::mpsc::channel();
    let root = CLASS.store_root(&rig.root);
    before_next_log_sync_for_test(root.clone(), move || {
        // WriterOpened syncs first. Only the next barrier carries the new payer record.
        before_next_log_sync_for_test(root, move || {
            arrive.send(()).unwrap();
            released
                .recv_timeout(EVENT_HANG_GUARD)
                .map_err(io::Error::other)
        });
        Ok(())
    });
    let registry = rig.registry.clone();
    let waiter =
        tokio::spawn(async move { submit(&registry, auth, &scope, linked("changed")).await });
    tokio::time::timeout(EVENT_HANG_GUARD, arrived)
        .await
        .unwrap()
        .unwrap();
    assert_held(&rig.registry, &key);
    let slots = tokio::time::timeout(EVENT_HANG_GUARD, async {
        let mut slots = Vec::new();
        for _ in 0..crate::closed_view_load::MAX_BUILDS {
            slots.push(crate::closed_view_load::acquire("", "test").await);
        }
        slots
    })
    .await
    .expect("both view slots are free during the payer barrier");
    release.send(()).unwrap();
    let ready = waiter.await.unwrap().unwrap();
    publish(&rig.registry, ready, OwnerPayerReply::Locked).await;
    drop(slots);
}

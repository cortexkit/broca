use broca_session_store::backend::before_next_log_sync_for_test;

use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_full_mailbox_decides_without_waiting_for_capacity_or_submitting() {
    let rig = Rig::new("full-mailbox").await;
    let original = incumbent(true);
    rig.seed(Some(&stored_scope()), std::slice::from_ref(&original), &[])
        .await;
    rig.open().await;

    let dispatch = Arc::new(TestPause::default());
    let mut ingress = Ingress::new(&rig);
    ingress.declare(TestTiming {
        // The test times out before a bind that wrongly waits for mailbox capacity can expire.
        window: Some(EVENT_HANG_GUARD + LONG_WINDOW),
        before_dispatch: Some(dispatch.clone()),
        ..TestTiming::default()
    });
    ingress.bind(1, Input::owner(&rig, stamp("changed"))).await;
    guarded(dispatch.reached.notified()).await;
    let own_dispatch = Arc::new(TestPause::default());
    let mut own = Ingress::new(&rig);
    own.declare(TestTiming {
        window: Some(EVENT_HANG_GUARD + LONG_WINDOW),
        before_dispatch: Some(own_dispatch.clone()),
        ..TestTiming::default()
    });
    own.bind(3, Input::owner(&rig, ordinary("incumbent"))).await;
    guarded(own_dispatch.reached.notified()).await;

    let barrier = Arc::new(HeldRead::default());
    let release = barrier.arm();
    let store = StorageClass::Ordinary.store_root(&rig.root);
    before_next_log_sync_for_test(store, {
        let barrier = barrier.clone();
        move || {
            barrier.wait();
            Ok(())
        }
    });
    let mut control = Ingress::new(&rig);
    control.declare(TestTiming::default());
    control.bind(2, Input::owner(&rig, stamp("changed"))).await;
    guarded(barrier.reached.notified()).await;

    let OwnerPayerTargetSlot::Open(target) = rig.registry.capture_owner_payer_target(&rig.key)
    else {
        panic!("the actor's slot did not stay open at the barrier");
    };
    let live = stamp("incumbent");
    let presented = super::super::super::to_bind_scope(&live, Some(&owner()));
    let mut queued = 0;
    for _ in 0..1024 {
        let evidence = broca_subc::subc_plane::observe_owner_bind_payer(
            &presented.scope,
            Some(&live),
            true,
            Instant::now() + LONG_WINDOW,
        );
        match target.try_observe_owner_payer(
            &rig.registry,
            presented.scope.owner.clone(),
            presented.clone(),
            evidence,
        ) {
            Ok(waiter) => {
                queued += 1;
                drop(waiter);
            }
            Err(OwnerPayerReply::NotAccepted) => break,
            Err(other) => panic!("could not fill actor mailbox: {other:?}"),
        }
    }
    assert!(
        (1..1024).contains(&queued),
        "the held actor's queue did not become full"
    );
    dispatch.release.notify_one();
    ingress.check(1, true, 0, Reply::Transient).await;
    assert!(control.written.try_recv().is_err());
    // A scope that pays for itself gets its route also while the chat is that busy.
    own_dispatch.release.notify_one();
    own.check(3, true, 0, Reply::Ack).await;
    release.send(()).unwrap();
    control.check(2, true, 1, Reply::Ack).await;
    rig.records(&[original.clone(), original.locked_copy().unwrap()])
        .await;
}

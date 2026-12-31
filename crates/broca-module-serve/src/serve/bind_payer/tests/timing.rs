use std::sync::atomic::Ordering;

use super::*;

#[tokio::test]
async fn slot_opening_during_address_resolution_is_observed() {
    let rig = Rig::new("resolving").await;
    let original = incumbent(true);
    rig.seed(Some(&stored_scope()), std::slice::from_ref(&original), &[])
        .await;
    let mut ingress = Ingress::new(&rig);
    ingress.declare(TestTiming::default());
    let resolve = rig.resolver.address.arm();
    ingress.bind(1, Input::owner(&rig, stamp("changed"))).await;
    guarded(rig.resolver.address.reached.notified()).await;
    assert_eq!(rig.registry.slot_state(&rig.key), None);
    rig.open().await;
    resolve.send(()).unwrap();
    ingress.check(1, true, 1, Reply::Ack).await;
    rig.records(&[original.clone(), original.locked_copy().unwrap()])
        .await;
}

#[tokio::test]
async fn expired_closed_owner_bind_refuses_instead_of_dispatching_to_a_later_actor() {
    let rig = Rig::new("missing").await;
    let original = incumbent(true);
    rig.seed(Some(&stored_scope()), std::slice::from_ref(&original), &[])
        .await;
    let mut ingress = Ingress::new(&rig);
    let captured = Arc::new(TestPause::default());
    ingress.declare(TestTiming {
        after_capture: Some(captured.clone()),
        window: Some(Duration::ZERO),
        ..TestTiming::default()
    });
    let mut expired = stamp("changed");
    expired.expires_at_ms = Some(1);
    ingress.bind(1, Input::owner(&rig, expired)).await;
    guarded(captured.reached.notified()).await;
    assert_eq!(rig.registry.slot_state(&rig.key), None);
    rig.open().await;
    captured.release.notify_one();
    ingress.check(1, true, 0, Reply::Transient).await;
    rig.records(&[original]).await;
}

#[tokio::test]
async fn pre_dispatch_replacement_never_receives_the_stale_observation() {
    let rig = Rig::new("replace-actor").await;
    let original = incumbent(true);
    rig.seed(Some(&stored_scope()), std::slice::from_ref(&original), &[])
        .await;
    let old = rig.open().await;
    let mut ingress = Ingress::new(&rig);
    let dispatch = Arc::new(TestPause::default());
    ingress.declare(TestTiming {
        before_dispatch: Some(dispatch.clone()),
        ..TestTiming::default()
    });
    ingress.bind(1, Input::owner(&rig, stamp("changed"))).await;
    guarded(dispatch.reached.notified()).await;
    rig.retire().await;
    assert_ne!(rig.open().await.gen, old.gen);
    dispatch.release.notify_one();
    ingress.check(1, true, 0, Reply::Transient).await;
    rig.records(&[original]).await;
}

#[tokio::test]
async fn closing_slot_refuses_at_capture_and_at_dispatch_for_either_owner() {
    let closing = Arc::new(TestPause::default());
    let rig = Rig::with_pauses("closing", None, Some(closing.clone())).await;
    let original = incumbent(true);
    rig.seed(Some(&stored_scope()), std::slice::from_ref(&original), &[])
        .await;
    rig.open().await;
    let dispatch = Arc::new(TestPause::default());
    let mut ingress = Ingress::new(&rig);
    ingress.declare(TestTiming {
        before_dispatch: Some(dispatch.clone()),
        ..TestTiming::default()
    });
    ingress.bind(1, Input::owner(&rig, stamp("changed"))).await;
    guarded(dispatch.reached.notified()).await;
    let registry = rig.registry.clone();
    let key = rig.key.clone();
    let retire = tokio::spawn(async move {
        registry
            .lock_move_sessions_with_mode(&[key], false, CutLockMode::Mutate)
            .await
    });
    guarded(closing.reached.notified()).await;
    assert_eq!(rig.registry.slot_state(&rig.key), Some("closing"));
    dispatch.release.notify_one();
    ingress.check(1, true, 0, Reply::Transient).await;
    ingress.bind(2, Input::owner(&rig, stamp("changed"))).await;
    ingress.check(2, true, 0, Reply::Transient).await;
    for (corr, expiry) in [(3, None), (4, Some(1))] {
        let mut app = different_owner(stamp("changed"));
        app.expires_at_ms = expiry;
        ingress.bind(corr, Input::other(&rig, app)).await;
        ingress.check(corr, true, 0, Reply::Transient).await;
    }
    closing.release.notify_one();
    let cut = guarded(retire).await.unwrap().unwrap();
    assert!(cut.holds_tenure(&rig.key));
    drop(cut);
    rig.records(&[original]).await;
}

#[tokio::test]
async fn replacement_before_dispatch_submits_nothing_and_keeps_its_pending_entry() {
    let rig = Rig::new("replace-before").await;
    let original = incumbent(true);
    rig.seed(Some(&stored_scope()), std::slice::from_ref(&original), &[])
        .await;
    rig.open().await;
    let mut ingress = Ingress::new(&rig);
    let dispatch = Arc::new(TestPause::default());
    ingress.declare(TestTiming {
        before_dispatch: Some(dispatch.clone()),
        ..TestTiming::default()
    });
    ingress.bind(1, Input::owner(&rig, stamp("changed"))).await;
    guarded(dispatch.reached.notified()).await;
    let replacement = rig.resolver.address.arm();
    ingress
        .bind(2, Input::owner(&rig, stamp("incumbent")))
        .await;
    guarded(rig.resolver.address.reached.notified()).await;
    dispatch.release.notify_one();
    ingress.check(1, true, 0, Reply::Silent).await;
    assert_eq!(ingress.routes.pending_binds[&7].0, 2);
    replacement.send(()).unwrap();
    ingress.check(2, true, 1, Reply::Ack).await;
    rig.records(&[original]).await;
}

#[tokio::test]
async fn replacement_after_acceptance_is_silent_and_does_not_undo_the_lock() {
    let rig = Rig::new("replace-after").await;
    let original = incumbent(true);
    rig.seed(Some(&stored_scope()), std::slice::from_ref(&original), &[])
        .await;
    rig.open().await;
    let mut ingress = Ingress::new(&rig);
    let result = Arc::new(TestPause::default());
    ingress.declare(TestTiming {
        before_result: Some(result.clone()),
        ..TestTiming::default()
    });
    ingress.bind(1, Input::owner(&rig, stamp("changed"))).await;
    guarded(result.reached.notified()).await;
    let replacement = rig.resolver.address.arm();
    ingress
        .bind(2, Input::owner(&rig, stamp("incumbent")))
        .await;
    guarded(rig.resolver.address.reached.notified()).await;
    result.release.notify_one();
    ingress.check(1, true, 1, Reply::Silent).await;
    assert_eq!(ingress.routes.pending_binds[&7].0, 2);
    replacement.send(()).unwrap();
    ingress.check(2, true, 1, Reply::Ack).await;
    rig.records(&[original.clone(), original.locked_copy().unwrap()])
        .await;
}

#[tokio::test]
async fn an_old_address_refusal_after_replacement_is_silent() {
    let rig = Rig::new("address-refusal").await;
    let original = incumbent(true);
    rig.seed(Some(&stored_scope()), std::slice::from_ref(&original), &[])
        .await;
    rig.open().await;
    let mut ingress = Ingress::new(&rig);
    ingress.declare(TestTiming {
        window: Some(Duration::ZERO),
        ..TestTiming::default()
    });
    rig.resolver.refuse_address.store(true, Ordering::Relaxed);
    ingress.bind(1, Input::owner(&rig, stamp("changed"))).await;
    ingress.check(1, true, 0, Reply::OrdinaryError).await;
    ingress.declare(TestTiming::default());
    rig.resolver.refuse_address.store(true, Ordering::Relaxed);
    let old = rig.resolver.address.arm();
    ingress.bind(2, Input::owner(&rig, stamp("changed"))).await;
    guarded(rig.resolver.address.reached.notified()).await;
    let replacement = rig.resolver.address.arm();
    ingress
        .bind(3, Input::owner(&rig, stamp("incumbent")))
        .await;
    guarded(rig.resolver.address.reached.notified()).await;
    old.send(()).unwrap();
    ingress.check(2, true, 0, Reply::Silent).await;
    assert_eq!(ingress.routes.pending_binds[&7].0, 3);
    replacement.send(()).unwrap();
    ingress.check(3, true, 1, Reply::Ack).await;
    rig.records(&[original]).await;
}

#[tokio::test]
async fn even_a_successful_result_cannot_acknowledge_after_the_slot_changes() {
    let rig = Rig::new("result-stale").await;
    let original = incumbent(true);
    rig.seed(Some(&stored_scope()), std::slice::from_ref(&original), &[])
        .await;
    rig.open().await;
    let mut ingress = Ingress::new(&rig);
    let result = Arc::new(TestPause::default());
    ingress.declare(TestTiming {
        before_result: Some(result.clone()),
        ..TestTiming::default()
    });
    ingress.bind(1, Input::owner(&rig, stamp("changed"))).await;
    guarded(result.reached.notified()).await;
    rig.retire().await;
    rig.open().await;
    result.release.notify_one();
    ingress.check(1, true, 1, Reply::Transient).await;
    rig.records(&[original.clone(), original.locked_copy().unwrap()])
        .await;
}

#[tokio::test]
async fn expired_window_refuses_before_submission_and_after_a_successful_result() {
    let rig = Rig::new("window").await;
    let original = incumbent(true);
    rig.seed(Some(&stored_scope()), std::slice::from_ref(&original), &[])
        .await;
    rig.open().await;
    let mut ingress = Ingress::new(&rig);
    ingress.declare(TestTiming {
        window: Some(Duration::ZERO),
        ..TestTiming::default()
    });
    ingress.bind(1, Input::owner(&rig, stamp("changed"))).await;
    ingress.check(1, true, 0, Reply::Transient).await;

    let result = Arc::new(TestPause::default());
    ingress.declare(TestTiming {
        before_result: Some(result.clone()),
        ..TestTiming::default()
    });
    ingress.bind(2, Input::owner(&rig, stamp("changed"))).await;
    guarded(result.reached.notified()).await;
    tokio::time::pause();
    tokio::time::advance(LONG_WINDOW).await;
    result.release.notify_one();
    ingress.check(2, true, 1, Reply::Transient).await;
    tokio::time::resume();
    rig.records(&[original.clone(), original.locked_copy().unwrap()])
        .await;
}

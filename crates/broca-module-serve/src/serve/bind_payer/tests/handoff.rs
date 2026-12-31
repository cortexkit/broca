use super::super::super::{CancellationToken, SubscriptionSlot};
use super::*;

#[tokio::test]
async fn failed_closed_release_restores_the_exact_old_route_and_keeps_its_streams() {
    let rig = Rig::new("closed-handoff-old-route").await;
    rig.seed(Some(&stored_scope()), &[incumbent(true)], &[])
        .await;
    let mut ingress = Ingress::new(&rig);
    ingress.declare(TestTiming::default());

    let mut old = Input::owner(&rig, stamp("incumbent"));
    old.session.push_str("-previous");
    ingress.bind(1, old).await;
    ingress.check(1, true, 0, Reply::Ack).await;
    let old_identity = ingress.routes.by_channel[&7].1.clone();
    let agent_data = CancellationToken::new();
    ingress
        .routes
        .agent_data_cancel
        .insert(7, agent_data.clone());
    let subscription = Arc::new(SubscriptionSlot {
        route: CancellationToken::new(),
        current: Mutex::new(None),
    });
    let stream = subscription.replace();
    ingress
        .routes
        .subscribe_cancel
        .insert(7, subscription.clone());

    ingress
        .bind(2, Input::owner(&rig, stamp("incumbent")))
        .await;
    let mut completed = ingress.joined().await;
    assert_eq!(
        completed.payer.closed.as_ref().unwrap().payer_status(),
        Some(OwnerPayerReply::Matched)
    );
    completed.payer.fail_closed_release = true;
    ingress.finish(completed).await;
    ingress.check_reply(2, Reply::Transient).await;
    let (epoch, identity, _) = &ingress.routes.by_channel[&7];
    assert_eq!((*epoch, identity), (1, &old_identity));
    assert_ne!(*identity, rig.key);
    assert!(Arc::ptr_eq(
        &ingress.routes.subscribe_cancel[&7],
        &subscription
    ));
    assert!(!agent_data.is_cancelled() && !stream.is_cancelled());

    ingress
        .bind(3, Input::owner(&rig, stamp("incumbent")))
        .await;
    ingress.check(3, true, 1, Reply::Ack).await;
    assert_eq!(ingress.routes.by_channel[&7].1, rig.key);
    assert!(agent_data.is_cancelled() && stream.is_cancelled());
}

#[tokio::test]
async fn failed_closed_release_removes_a_fresh_route_and_refuses_the_bind() {
    let rig = Rig::new("closed-handoff-fresh-route").await;
    rig.seed(Some(&stored_scope()), &[incumbent(true)], &[])
        .await;
    let mut ingress = Ingress::new(&rig);
    ingress.declare(TestTiming::default());
    assert!(!ingress.routes.by_channel.contains_key(&7));
    ingress
        .bind(1, Input::owner(&rig, stamp("incumbent")))
        .await;
    let mut completed = ingress.joined().await;
    assert_eq!(
        completed.payer.closed.as_ref().unwrap().payer_status(),
        Some(OwnerPayerReply::Matched)
    );
    completed.payer.fail_closed_release = true;
    ingress.finish(completed).await;
    ingress.check_reply(1, Reply::Transient).await;
    assert!(!ingress.routes.by_channel.contains_key(&7));
    rig.records(&[incumbent(true)]).await;
}

#[tokio::test]
async fn cancelled_closed_bind_does_not_dispatch_recovery() {
    recovery_not_dispatched("cancel").await;
}

#[tokio::test]
async fn expired_closed_bind_does_not_dispatch_recovery() {
    for expiry in ["window", "stamp"] {
        recovery_not_dispatched(expiry).await;
    }
}

async fn recovery_not_dispatched(reason: &str) {
    use broca_session_store::codec::Id128;
    use broca_session_store::record::{ChangeIntent, ChangeKind};

    let rig = Rig::new(&format!("closed-before-recovery-{reason}")).await;
    rig.seed(
        Some(&stored_scope()),
        &[incumbent(true)],
        &[Record::ChangeIntent(ChangeIntent {
            change: Id128([42; 16]),
            kind: ChangeKind::LedgerSeal,
            cut: None,
        })],
    )
    .await;
    let before = rig.position().await;
    let dispatch = Arc::new(TestPause::default());
    let mut ingress = Ingress::new(&rig);
    ingress.declare(TestTiming {
        before_dispatch: Some(dispatch.clone()),
        ..TestTiming::default()
    });
    let mut payer = stamp("changed");
    if reason == "stamp" {
        payer.expires_at_ms = Some(1);
    }
    ingress.bind(1, Input::owner(&rig, payer)).await;
    guarded(dispatch.reached.notified()).await;
    if reason == "cancel" {
        ingress.routes.pending_binds[&7].1.cancel();
    } else if reason == "window" {
        tokio::time::pause();
        tokio::time::advance(LONG_WINDOW).await;
        tokio::time::resume();
    }
    dispatch.release.notify_one();
    let completed = ingress.joined().await;
    assert_eq!(
        completed.payer.recovery_starts, 0,
        "{reason} bind dispatched a repair open"
    );
    ingress.finish(completed).await;
    ingress
        .check_reply(
            1,
            if reason == "cancel" {
                Reply::Silent
            } else {
                Reply::Transient
            },
        )
        .await;
    assert!(ingress.routes.by_channel.is_empty());
    assert!(rig.registry.slot_state(&rig.key).is_none());
    assert_eq!(rig.position().await, before);
}

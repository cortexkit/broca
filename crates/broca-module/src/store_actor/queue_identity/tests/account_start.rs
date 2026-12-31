use tokio::sync::Notify;

use super::{
    account_alarm::{
        dispatches,
        expiry::{expiring, only_follower_started, EXPIRES, FOLLOWER},
    },
    *,
};

mod blocked;

const FIRST: &str = "sub-first";

fn hold(inner: &Routed) -> Arc<Notify> {
    let gate = Arc::new(Notify::new());
    *inner.hold.lock().unwrap() = Some(gate.clone());
    gate
}

fn grant(inner: &Routed, gate: &Notify) {
    *inner.hold.lock().unwrap() = None;
    gate.notify_one();
}

pub(super) fn registry(fixture: &Fixture, inner: Arc<Routed>) -> crate::registry::LineageRegistry {
    let opener = crate::opener::DefaultOpener::new(
        Arc::new(broca_core::FileLeaseStore::new(fixture.root.join("leases"))),
        inner,
        Arc::new(crate::store_open::StoreSlot::awaiting_key(
            std::path::Path::new("/nonexistent-broca-test-store"),
            1,
        )),
    );
    crate::registry::LineageRegistry::new(Arc::new(opener))
}

#[tokio::test]
async fn account_start_grants_at_or_after_expiry_cannot_write_the_start_batch() {
    for offered_at in [EXPIRES, EXPIRES + 1] {
        let fixture = Fixture::new("account-start-expiry");
        let (inner, mut actor) = fixture.actor(vec![], &["follower"], None, false).await;
        let replay = enable_replay(&mut actor, inner.clone());
        let answer = hold(&inner);
        expiring(&mut actor, None).await;
        let serving = serve(&fixture, inner.clone(), actor);
        dispatches(&replay, &[FIRST]).await;
        assert_eq!(serving.asked_runs(), ["first"]);
        fixture.time(offered_at);
        assert_eq!(serving.asked_runs(), ["first"]);

        grant(&inner, &answer);
        dispatches(&replay, &[FIRST, FOLLOWER]).await;
        assert_eq!(
            serving.asked(),
            [("first".into(), START), ("follower".into(), offered_at)]
        );
        only_follower_started(&serving.close().await).await;
    }
}

#[tokio::test]
async fn account_start_rechecks_expiry_and_drain_after_the_writer_is_held() {
    use broca_session_loop::shared::Request;

    for drain in [false, true] {
        let fixture = Fixture::new("account-held-start");
        let (inner, mut actor) = fixture.actor(vec![], &["answer"], None, false).await;
        enable_replay(&mut actor, inner.clone());
        let registry = registry(&fixture, inner);
        actor.registry = Some(registry.handle());
        enqueue(
            &mut actor,
            FIRST,
            true,
            Some(json!({"modes":["idle_start"],"expires_at_ms": EXPIRES})),
            false,
        )
        .await;
        actor.drain().await;
        // The executor asks to hold the writer while it assigns sequence numbers. Delay only
        // the answer to that request so the gate changes before the start batch arrives.
        let (reply, queued_start) = loop {
            let active = actor.run.as_mut().expect("a queued attempt");
            match active.link.next().await.expect("the start hold") {
                Request::Hold {
                    reply,
                    queued_start,
                } => break (reply, queued_start),
                other => actor.serve_request(other).await,
            }
        };
        let before = actor.session.next_seq();
        let (send, receive) = tokio::sync::oneshot::channel();
        assert!(queued_start.is_some());
        tokio::join!(
            actor.serve_request(Request::Hold {
                reply: send,
                queued_start
            }),
            async {
                let held = receive.await.unwrap().unwrap();
                if drain {
                    registry.begin_accepting_drain(u64::MAX);
                } else {
                    fixture.time(EXPIRES);
                }
                assert!(reply.send(Ok(held)).is_ok());
            }
        );
        assert_eq!(
            actor.session.next_seq(),
            before,
            "late start, drain={drain}"
        );
        assert_eq!(
            actor
                .run
                .as_ref()
                .unwrap()
                .account_attempt
                .unwrap()
                .gate_refused_start,
            drain
        );
        actor.run_to_end().await;
        assert_eq!(actor.is_queued(FIRST), drain);
        assert!(started_and_ended(&actor.session).await.0.is_empty());
    }
}

#[tokio::test]
async fn account_start_refused_during_accepting_drain_stays_queued_until_reopen() {
    for saved in [false, true] {
        let fixture = Fixture::new("account-start-drain");
        let (inner, mut actor) = fixture.actor(vec![], &[], None, false).await;
        let replay = enable_replay(&mut actor, inner.clone());
        let registry = registry(&fixture, inner.clone());
        actor.registry = Some(registry.handle());
        let answer = hold(&inner);
        enqueue(&mut actor, FIRST, true, None, false).await;
        actor.append_own(question(FIRST)).await.unwrap();
        if saved {
            actor.append_own(account_wait(FIRST)).await.unwrap();
        }
        actor.drain().await;
        if saved {
            actor.wake_queued_send().await;
        }
        dispatches(&replay, &[FIRST]).await;
        registry.begin_accepting_drain(u64::MAX);
        let before = actor.session.next_seq();

        grant(&inner, &answer);
        actor.run_to_end().await;
        assert_eq!(actor.session.next_seq(), before);
        assert_eq!(
            actor.queued_opted_in(FIRST).unwrap().account_wait.is_some(),
            saved
        );
        assert_eq!(actor.queued_send_alarm_holds_open(), saved);
        assert_eq!(actor.queued_send_deadline(), None);
        assert!(matches!(
            actor.held_queued_send,
            Some(HeldQueuedSend::Gated(_))
        ));
        actor.session.close().await.unwrap();

        let (inner, mut reopened) = fixture.actor(vec![], &["answer"], None, true).await;
        let replay = enable_replay(&mut reopened, inner.clone());
        let serving = serve(&fixture, inner, reopened);
        dispatches(&replay, &[FIRST]).await;
        let (starts, ends) = started_and_ended(&serving.close().await).await;
        assert_eq!(starts, ["first"]);
        assert!(ends.is_empty());
    }
}

#[tokio::test]
async fn account_start_uses_the_gate_refusal_even_when_the_gate_is_already_over() {
    let fixture = Fixture::new("account-start-gate-lift");
    let (inner, mut actor) = fixture.actor(vec![], &["answer"], None, false).await;
    let replay = enable_replay(&mut actor, inner.clone());
    let answer = hold(&inner);
    enqueue(&mut actor, FIRST, true, None, false).await;
    actor.append_own(question(FIRST)).await.unwrap();
    actor.append_own(account_wait(FIRST)).await.unwrap();
    actor.drain().await;
    actor.wake_queued_send().await;
    dispatches(&replay, &[FIRST]).await;
    let stop = actor.stop_alls.hold_for_test();
    let before = actor.session.next_seq();
    grant(&inner, &answer);

    broca_test_support::wait_for(
        "the writer refuses the granted start while Stop everything holds the queue",
        async {
            loop {
                let active = actor.run.as_mut().unwrap();
                let request = active.link.next().await.expect("the start write");
                actor.serve_request(request).await;
                if actor
                    .run
                    .as_ref()
                    .unwrap()
                    .account_attempt
                    .unwrap()
                    .gate_refused_start
                {
                    break;
                }
            }
        },
        || "the executor has been granted".into(),
    )
    .await;
    drop(stop);
    super::super::super::stop_all::over(&mut actor.stop_alls).await;
    actor.stop_all_over().await;
    assert!(!actor.account_queue_blocked());
    actor.run_to_end().await;
    assert_eq!(actor.session.next_seq(), before);
    assert_eq!(actor.queued_send_deadline(), Some(START));
    assert_eq!(
        *replay.submissions.lock().unwrap(),
        [SubmissionId(FIRST.into())]
    );

    actor.wake_queued_send().await;
    actor.run_to_end().await;
    assert_eq!(
        *replay.submissions.lock().unwrap(),
        [SubmissionId(FIRST.into()), SubmissionId(FIRST.into())]
    );
    let (starts, ends) = started_and_ended(&actor.session).await;
    assert_eq!(starts, ["first"]);
    assert!(ends.is_empty());
}

#[tokio::test]
async fn account_start_typed_refusal_while_the_gate_is_closed_keeps_its_classification() {
    let fixture = Fixture::new("account-start-typed-while-draining");
    let (inner, mut actor) = fixture
        .actor(
            vec![Some(super::super::super::saved_reset_wait_tests::refused(
                "account_hold",
                json!({}),
            ))],
            &[],
            None,
            false,
        )
        .await;
    let replay = enable_replay(&mut actor, inner.clone());
    let registry = registry(&fixture, inner.clone());
    actor.registry = Some(registry.handle());
    let answer = hold(&inner);
    enqueue(&mut actor, FIRST, true, None, false).await;
    actor.drain().await;
    dispatches(&replay, &[FIRST]).await;
    registry.begin_accepting_drain(u64::MAX);
    grant(&inner, &answer);
    actor.run_to_end().await;
    let saved = actor
        .queued_opted_in(FIRST)
        .unwrap()
        .account_wait
        .as_ref()
        .unwrap();
    assert_eq!(saved.reason, AccountWaitReason::RoutingHold);
    assert_eq!(saved.next_ms, None);
    assert!(started_and_ended(&actor.session).await.0.is_empty());
}

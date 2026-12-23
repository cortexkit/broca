use super::*;
use crate::actor::WarmOutcome;
use broca_session_store::record::{HarnessFrozen, HarnessThawed};

/// A frozen chat's cache is left to expire: the timer that comes due sends nothing, nothing arms
/// it again, and a caller's own warm is refused. Neither writes to the ledger, which the move
/// already read. After the thaw the same chat warms as before.
#[tokio::test]
async fn harness_freeze_ends_the_idle_warm_and_refuses_an_asked_for_one() {
    let cipher = Cipher::None;
    let side = super::super::super::side(cipher).await;
    let clock = Arc::new(AtomicU64::new(crate::actor::epoch_ms()));
    let executor = Arc::new(Warming {
        clock: Some(clock.clone()),
        ..Default::default()
    });
    let history = converted("finished-head");
    let mut actor = head(&side, cipher, executor.clone(), history, clock.clone()).await;
    let registry = side.registry.handle();
    actor.arm_idle_warm().await;
    let due = registry.idle_warm_due_ms(&bind()).expect("a warm is due");

    let frozen = HarnessFrozen {
        move_id: "move-one".into(),
        request_key: "freeze-one".into(),
    };
    actor
        .append_own(Record::HarnessFrozen(frozen))
        .await
        .unwrap();
    let position = actor.session.next_seq();
    clock.store(due, Ordering::SeqCst);
    let outcome = warm(&mut actor).await;
    assert!(
        matches!(&outcome, WarmOutcome::Error(reason) if reason == "session_moving"),
        "{outcome:?}"
    );
    assert!(!registry.has_idle_warm(&bind()));
    actor.arm_idle_warm().await;
    assert!(!registry.has_idle_warm(&bind()), "nothing arms it again");

    let (reply, answer) = tokio::sync::oneshot::channel();
    actor.warm(None, reply, false).await;
    assert!(actor.warm.is_none(), "no request is on its way");
    let outcome = answer.await.unwrap();
    assert!(
        matches!(&outcome, WarmOutcome::Error(reason) if reason.starts_with("session_moving: ")),
        "{outcome:?}"
    );
    assert!(executor.sent.lock().unwrap().is_empty());
    assert_eq!(actor.session.next_seq(), position, "nothing was written");

    let thawed = HarnessThawed {
        move_id: "move-one".into(),
        request_key: "abort-one".into(),
    };
    actor
        .append_own(Record::HarnessThawed(thawed))
        .await
        .unwrap();
    assert!(matches!(warm(&mut actor).await, WarmOutcome::Warmed(_)));
    assert_eq!(executor.sent.lock().unwrap().len(), 1);
    side.registry.stop_and_seal().await;
}

/// A process that opens a frozen chat arms no warm-up for it. When the move is called off, the
/// chat gets its next one at once: nobody has to speak first, and the cache doesn't expire.
#[tokio::test]
async fn harness_freeze_lifted_after_a_restart_lets_the_chat_keep_its_cache_warm_again() {
    let cipher = Cipher::None;
    let side = super::super::super::side(cipher).await;
    let clock = Arc::new(AtomicU64::new(crate::actor::epoch_ms()));
    let executor = Arc::new(Warming::default());
    let mut history = converted("finished-head");
    history.records.push(Record::HarnessFrozen(HarnessFrozen {
        move_id: "move-one".into(),
        request_key: "freeze-one".into(),
    }));
    let mut actor = head(&side, cipher, executor, history, clock).await;
    let registry = side.registry.handle();
    // What an open does.
    actor.arm_idle_warm().await;
    assert!(!registry.has_idle_warm(&bind()));

    assert_eq!(actor.thaw(abort_one()).await, Ok(true));
    actor.go_on_after_thaw().await;
    let sent = actor.session.operations().last_cache_send.as_ref();
    let due = sent.unwrap().sent_at_ms + 3_570_000;
    assert_eq!(registry.idle_warm_due_ms(&bind()), Some(due));
    side.registry.stop_and_seal().await;
}

fn abort_one() -> crate::harness_move::AbortRequest {
    crate::harness_move::AbortRequest {
        move_id: "move-one".into(),
        request_key: "abort-one".into(),
    }
}

fn freeze_one() -> cortexkit_role_llm_runner::sealed::FreezeRequest {
    cortexkit_role_llm_runner::sealed::FreezeRequest::new("move-one", "freeze-one")
}

/// The freeze stops the warm-up that was due. When the move is called off, the chat gets it back
/// at once, due when it was before: nobody has to speak first, and the cache doesn't expire.
#[tokio::test]
async fn harness_freeze_gives_the_stopped_warm_back_when_the_move_is_aborted() {
    let cipher = Cipher::None;
    let side = super::super::super::side(cipher).await;
    let clock = Arc::new(AtomicU64::new(crate::actor::epoch_ms()));
    let executor = Arc::new(Warming::default());
    let history = converted("finished-head");
    let mut actor = head(&side, cipher, executor, history, clock).await;
    let registry = side.registry.handle();
    actor.arm_idle_warm().await;
    let due = registry.idle_warm_due_ms(&bind()).expect("a warm is due");

    assert!(actor.freeze_for_move(freeze_one()).await.unwrap().idle);
    actor.arm_idle_warm().await;
    assert!(!registry.has_idle_warm(&bind()), "nothing arms it again");

    assert_eq!(actor.thaw(abort_one()).await, Ok(true));
    actor.go_on_after_thaw().await;
    assert_eq!(registry.idle_warm_due_ms(&bind()), Some(due));
    side.registry.stop_and_seal().await;
}

/// The chat's own warm-up was on its way to the provider when the freeze came. It is recorded when
/// it ends, but it doesn't set the next one, as it would without the freeze.
#[tokio::test]
async fn harness_freeze_lets_no_warm_that_was_on_its_way_set_the_next_one() {
    let cipher = Cipher::None;
    let side = super::super::super::side(cipher).await;
    let clock = Arc::new(AtomicU64::new(crate::actor::epoch_ms()));
    let (started, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let executor = Arc::new(Warming {
        clock: Some(clock.clone()),
        gate: Some((started.clone(), release.clone())),
        ..Default::default()
    });
    let history = converted("finished-head");
    let mut actor = head(&side, cipher, executor, history, clock.clone()).await;
    let registry = side.registry.handle();
    actor.arm_idle_warm().await;
    let due = registry.idle_warm_due_ms(&bind()).expect("a warm is due");
    clock.store(due, Ordering::SeqCst);

    let (reply, answer) = tokio::sync::oneshot::channel();
    actor.warm(None, reply, true).await;
    finish_media(&mut actor).await;
    broca_test_support::wait_for("the warm is on its way", started.notified(), || {
        "it was never sent".into()
    })
    .await;
    assert!(!actor.freeze_for_move(freeze_one()).await.unwrap().idle);
    release.notify_one();
    let sent = (&mut actor.warm.as_mut().unwrap().task).await;
    actor.finish_warm(sent).await;
    let outcome = answer.await.unwrap();
    assert!(matches!(outcome, WarmOutcome::Warmed(_)), "{outcome:?}");
    assert!(!registry.has_idle_warm(&bind()));

    assert_eq!(actor.thaw(abort_one()).await, Ok(true));
    actor.go_on_after_thaw().await;
    assert_eq!(registry.idle_warm_due_ms(&bind()), Some(due + 3_570_000));
    side.registry.stop_and_seal().await;
}

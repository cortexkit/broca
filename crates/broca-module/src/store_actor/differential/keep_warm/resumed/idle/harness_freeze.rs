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

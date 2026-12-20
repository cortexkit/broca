use super::*;
use crate::actor::LineageCmd;
use broca_session_store::backend::{LocalBackend, SessionAddr};
use broca_session_store::record::{HarnessFrozen, HarnessThawed, Record};

mod saved;

pub(super) fn freeze() -> Record {
    Record::HarnessFrozen(HarnessFrozen {
        move_id: "move-one".into(),
        request_key: "freeze-one".into(),
    })
}

pub(super) fn thaw() -> Record {
    Record::HarnessThawed(HarnessThawed {
        move_id: "move-one".into(),
        request_key: "abort-one".into(),
    })
}

pub(super) async fn thaw_parked(side: &Side, actor: &crate::registry::ActorHandle) {
    let (reply, result) = tokio::sync::oneshot::channel();
    assert!(actor
        .send(LineageCmd::HarnessTransitionForTest {
            record: Box::new(thaw()),
            reply
        })
        .await
        .is_ok());
    result.await.unwrap().unwrap();
    assert_eq!(side.registry.slot_state(&side.key), Some("open"));
}

/// Append at the crash boundary, before the replacement actor takes the writer lease.
pub(super) async fn seed(side: &Side, records: &[Record]) {
    let mut session = load_at_crash(side).await;
    Writer::append(&mut session, records, true).await.unwrap();
    session.close().await.unwrap();
}

pub(super) async fn load_at_crash(side: &Side) -> Session<LocalBackend> {
    assert!(side.registry.slot_state(&side.key).is_none());
    let runtime = side.registry.store_runtime().unwrap();
    let class = runtime.class_of(&side.key).unwrap().unwrap();
    Session::load(
        runtime.backend(class),
        SessionAddr(broca_core::session_addr(&side.key)),
        &crate::store_open::triple(&side.key),
        runtime.deployment(),
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn harness_freeze_held_interrupt_needs_a_recorded_cancel_to_end_the_pause() {
    use broca_session_store::record::{CancelPoint, CancelRequest};
    let source = Side::new(
        true,
        Cipher::None,
        vec![crate::store_actor::tests::read_step("m1")],
    )
    .await;
    source.send().await;
    source.idle().await;
    let frozen = source.restarted().await;
    frozen.seed_queued_interrupt().await;
    seed(&frozen, &[freeze()]).await;
    frozen.idle().await;
    assert_eq!(
        frozen.status().await["held_calls"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert_eq!(frozen.pending().await, ["sub-i1"]);
    assert!(frozen.executor.provider.inner.calls().is_empty());
    assert!(frozen.registry.stop_and_seal().await);

    // At a held handoff, the interrupt can have written its cancel with the queued send.
    let cancelled = frozen.restarted().await;
    seed(
        &cancelled,
        &[Record::CancelRequest(CancelRequest {
            run_id: "r1".into(),
            at: CancelPoint::Now,
        })],
    )
    .await;
    cancelled.idle().await;
    assert_eq!(cancelled.status().await["state"], "cancelled");
    assert!(cancelled.pending().await.is_empty());
    assert_eq!(
        cancelled.executor.provider.inner.calls().len(),
        1,
        "only the interrupt's new run"
    );
    assert_eq!(
        cancelled.executor.tools.0.load(Ordering::SeqCst),
        1,
        "the held call was never dispatched again"
    );
    assert!(cancelled.registry.stop_and_seal().await);
    assert!(source.registry.stop_and_seal().await);
}

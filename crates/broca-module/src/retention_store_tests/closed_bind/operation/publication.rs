use std::sync::atomic::AtomicBool;

use tokio::sync::oneshot;
use tokio::time::timeout;

use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn closed_bind_operation_failed_alias_open_still_prevents_a_stale_payer_lock() {
    let rig = Rig::new(
        "closed-bind-alias-before-acceptance",
        Duration::from_secs(600),
    )
    .await;
    let key = rig.key("closed");
    let alias = BindIdentity::new(key.project_root.join("."), &key.harness, &key.session);
    assert_eq!(key, alias);
    assert_ne!(addr(&key), addr(&alias));
    let stamp = stamped("owner");
    seed(&rig, CLASS, &key, &stamp, Some(old(false)), None).await;
    let auth = bind(&rig.registry, &key, &stamp).await;
    let at = auth.stored().unwrap().position();
    let witness = observe(&rig.registry, &key);
    let (at_length, finish_read) = held_cut(&rig, Probe::LogEnd);
    let registry = rig.registry.clone();
    let task =
        tokio::spawn(async move { submit(&registry, auth, &stamp, linked("changed")).await });
    timeout(EVENT_HANG_GUARD, at_length).await.unwrap().unwrap();
    assert_held(&rig.registry, &key);
    // The alias has no head. Its ordinary opener claims and clears Opening without leaving
    // an actor for a slot-only check to find at acceptance.
    assert!(timeout(EVENT_HANG_GUARD, rig.registry.actor_for(&alias))
        .await
        .unwrap()
        .is_err());
    assert!(rig.registry.slot_state(&key).is_none());
    assert!(!witness.is_current(&rig.registry));
    finish_read.send(()).unwrap();
    let result = timeout(EVENT_HANG_GUARD, task).await.unwrap().unwrap();
    assert_eq!(
        result.err(),
        Some(OwnerPayerReply::NotAccepted),
        "the stale owner must not record a lock after an alias opener owned the slot"
    );
    assert_eq!(position(&rig, CLASS, &key).await, at);
    assert_released(&rig.registry, &key);
}

pub(super) async fn live_confirmation(
    rig: &Rig,
    key: &BindIdentity,
) -> (ClosedBindPublication, CancellationToken) {
    confirmation_with_window(rig, key, EVENT_HANG_GUARD).await
}

async fn confirmation_with_window(
    rig: &Rig,
    key: &BindIdentity,
    window: Duration,
) -> (ClosedBindPublication, CancellationToken) {
    let stamp = stamped("owner");
    seed_kept(rig, key, &stamp, &old(false)).await;
    let auth = bind(&rig.registry, key, &stamp).await;
    let cancel = CancellationToken::new();
    let cmd = request(&auth, &stamp, ordinary(), window);
    let ready = rig
        .registry
        .observe_closed_owner_payer(auth, cmd, None, cancel.clone())
        .await
        .unwrap();
    assert_eq!(ready.payer_status(), Some(OwnerPayerReply::Matched));
    assert_held(&rig.registry, key);
    (ready, cancel)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn closed_bind_operation_released_proof_cannot_publish_over_a_new_lease_owner() {
    let rig = Rig::new(
        "closed-bind-released-before-claim",
        Duration::from_secs(600),
    )
    .await;
    let key = rig.key("closed");
    let (ready, cancel) = live_confirmation(&rig, &key).await;
    let (claiming, resume) = held_cut(&rig, Probe::BeforeProofClaim);
    let (released, dropped) = oneshot::channel();
    rig.runtime
        .closed_payer_test
        .cut(Probe::ProofGuardsReleased, move || {
            released.send(()).unwrap()
        });
    let inserted = Arc::new(AtomicBool::new(false));
    let did_insert = inserted.clone();
    let registry = rig.registry.clone();
    let publication = tokio::task::spawn_blocking(move || {
        registry.publish_closed_bind(ready, || did_insert.store(true, Ordering::SeqCst))
    });
    // The publisher has passed the liveness checks, but has not claimed the proof.
    timeout(EVENT_HANG_GUARD, claiming).await.unwrap().unwrap();
    cancel.cancel();
    timeout(EVENT_HANG_GUARD, dropped).await.unwrap().unwrap();
    assert!(!rig.registry.closed_payer_gate_held_for_test(&key));
    let next = rig
        .registry
        .try_recovery_lease(&key)
        .expect("another writer can now own the lease");
    resume.send(()).unwrap();
    let result = timeout(EVENT_HANG_GUARD, publication)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        result.err(),
        Some(OwnerPayerReply::NotAccepted),
        "an old payer proof cannot publish over the next lease owner"
    );
    assert!(!inserted.load(Ordering::SeqCst));
    drop(next);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn closed_bind_operation_claim_keeps_the_next_lease_owner_out_until_route_insertion() {
    let rig = Rig::new(
        "closed-bind-claimed-during-cancel",
        Duration::from_secs(600),
    )
    .await;
    let key = rig.key("closed");
    let (ready, cancel) = live_confirmation(&rig, &key).await;
    let (yielded, worker_free) = oneshot::channel();
    rig.runtime
        .closed_payer_test
        .cut(Probe::BeforeProofRelease, move || {
            // On this single-worker runtime, this task runs only after the releasing task hands
            // the worker back, either while waiting for the claim or while dropping the lease.
            tokio::spawn(async move {
                let _ = yielded.send(());
            });
        });
    let dropping = Arc::new(AtomicBool::new(false));
    let release_started = dropping.clone();
    rig.runtime
        .closed_payer_test
        .cut(Probe::DroppingProofGuards, move || {
            release_started.store(true, Ordering::SeqCst);
        });
    let (inserting, claimed) = oneshot::channel();
    let (finish, insert_now) = std::sync::mpsc::channel();
    let registry = rig.registry.clone();
    let publication = tokio::task::spawn_blocking(move || {
        registry.publish_closed_bind(ready, || {
            inserting.send(()).unwrap();
            insert_now.recv_timeout(EVENT_HANG_GUARD).unwrap();
            23
        })
    });
    timeout(EVENT_HANG_GUARD, claimed).await.unwrap().unwrap();
    cancel.cancel();
    timeout(EVENT_HANG_GUARD, worker_free)
        .await
        .unwrap()
        .unwrap();
    let dropping_during_insert = dropping.load(Ordering::SeqCst);
    let gate_held = rig.registry.closed_payer_gate_held_for_test(&key);
    let next = rig.registry.try_recovery_lease(&key);
    finish.send(()).unwrap();
    let (replaced, release) = timeout(EVENT_HANG_GUARD, publication)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(replaced, 23);
    timeout(EVENT_HANG_GUARD, release.wait())
        .await
        .unwrap()
        .unwrap();
    assert!(!dropping_during_insert && gate_held && next.is_none(), "a second payer writer must not take tenure while the first proof is still inserting its route");
    assert_released(&rig.registry, &key);
}

#[tokio::test]
async fn a_cancelled_claim_refuses_even_while_the_task_still_owns_both_guards() {
    let rig = Rig::new("closed-bind-cancel-before-claim", Duration::from_secs(600)).await;
    let key = rig.key("closed");
    let (ready, cancel) = live_confirmation(&rig, &key).await;
    // No yield on this runtime: the owned task cannot process cancellation before the call.
    cancel.cancel();
    assert_held(&rig.registry, &key);
    assert_eq!(
        rig.registry
            .publish_closed_bind(ready, || panic!("cancelled publication"))
            .err(),
        Some(OwnerPayerReply::NotAccepted)
    );
    wait_for_guards(&rig, &key).await;
    open_and_stop(&rig.registry, &key).await;
}

#[tokio::test(start_paused = true)]
async fn an_unclaimed_proof_releases_at_its_deadline_or_cancellation_without_the_consumer() {
    for expire in [false, true] {
        let rig = Rig::new("closed-bind-unclaimed-proof", Duration::from_secs(600)).await;
        let key = rig.key("closed");
        let window = Duration::from_secs(1);
        let (ready, cancel) = confirmation_with_window(&rig, &key, window).await;
        if expire {
            tokio::time::advance(window).await;
        } else {
            cancel.cancel();
        }
        wait_for_guards(&rig, &key).await;
        // The unconsumed claim must not block an ordinary open.
        bounded(rig.registry.actor_for(&key)).await.unwrap();
        assert_eq!(
            rig.registry
                .publish_closed_bind(ready, || panic!("unlive publication"))
                .err(),
            Some(OwnerPayerReply::NotAccepted)
        );
        assert!(
            rig.registry
                .stop_and_seal_with_budget(Duration::ZERO, EVENT_HANG_GUARD)
                .await
        );
    }
}

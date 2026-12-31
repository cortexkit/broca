use std::sync::Arc;

use broca_core::payer_observation::PayerObservationKind;
use broca_protocol::{ScopeKind, SessionScope};
use broca_session_store::backend::{MemoryBackend, SessionAddr};
use broca_session_store::keys::DeploymentKey;
use broca_session_store::session::Session;
use tokio::sync::{broadcast, mpsc};

use super::super::tests::NeverOpener;
use super::*;
use crate::session_cmd::LineageCmd;

fn key() -> LineageKey {
    LineageKey::new("/fixture", "runner", "s1")
}

fn mailbox(gen: u64, session_id: Option<Id128>) -> (ActorHandle, mpsc::Receiver<LineageCmd>) {
    let (tx, rx) = mpsc::channel(1);
    (
        ActorHandle {
            gen,
            tx,
            session_id,
            run_in_flight: Arc::default(),
            first_episode: Arc::default(),
        },
        rx,
    )
}

fn install(registry: &LineageRegistry, key: &LineageKey, slot: Entry) {
    registry
        .inner
        .slots
        .lock()
        .unwrap()
        .insert(key.clone(), slot);
}

fn publish(registry: &LineageRegistry, key: &LineageKey, handle: ActorHandle) {
    install(
        registry,
        key,
        Entry::Open {
            gen: handle.gen,
            handle,
        },
    );
}

fn closed_target(registry: &LineageRegistry, key: &LineageKey) -> ClosedOwnerPayerTarget {
    let ClosedOwnerPayerSlot::Closed(target) = registry.capture_closed_owner_payer_target(key)
    else {
        panic!("expected a closed candidate");
    };
    target
}

#[test]
fn closed_witness_outlives_neither_a_slot_lifetime_nor_its_last_bind() {
    let registry = LineageRegistry::new(Arc::new(NeverOpener));
    let key = LineageKey::new("/fixture/project", "runner", "s1");
    let alias = LineageKey::new("/fixture//project", "runner", "s1");
    let unrelated = LineageKey::new("/fixture/project", "runner", "s2");
    assert_eq!(key, alias);
    let count = || registry.inner.slots.lock().unwrap().witnesses_kept();
    let first = closed_target(&registry, &key);
    let second = closed_target(&registry, &alias);
    assert_eq!(count(), 1);
    assert!(first.is_current(&registry) && second.is_current(&registry));
    drop(second);
    assert_eq!(count(), 1);
    let other_registry = LineageRegistry::new(Arc::new(NeverOpener));
    assert!(!first.is_current(&other_registry));

    let (other, _commands) = mailbox(1, None);
    publish(&registry, &unrelated, other);
    registry.handle().finalize_exit(&unrelated, 1);
    assert!(first.is_current(&registry));

    let (actor, _commands) = mailbox(2, Some(Id128([2; 16])));
    publish(&registry, &alias, actor);
    assert!(!first.is_current(&registry));
    assert_eq!(count(), 0);
    let close = registry.handle().begin_close(&alias, 2).unwrap();
    let closing = closed_target(&registry, &key);
    assert!(closing.was_closing());
    assert!(!closing.is_current(&registry));
    registry.handle().finalize_exit(&alias, 2);
    assert_eq!(registry.slot_state(&key), Some("closing"));
    close.commit();
    assert_eq!(registry.slot_state(&key), None);
    assert!(!first.is_current(&registry) && !closing.is_current(&registry));

    let current = closed_target(&registry, &key);
    drop(first);
    assert!(current.is_current(&registry));
    assert_eq!(count(), 1);
    drop(current);
    assert_eq!(count(), 0);
}

#[test]
fn closed_witness_stays_invalid_after_abandoned_and_unexpected_slot_exits() {
    use super::super::OpenGuard;

    let registry = LineageRegistry::new(Arc::new(NeverOpener));
    let key = key();
    for (gen, exit) in [(1, "normal"), (2, "cancelled"), (3, "unexpected")] {
        let captured = closed_target(&registry, &key);
        let (ready, _) = broadcast::channel(1);
        install(
            &registry,
            &key,
            Entry::Opening {
                gen,
                creates: false,
                ready: ready.clone(),
            },
        );
        assert_eq!(registry.slot_state(&key), Some("opening"));
        assert!(!captured.is_current(&registry));
        let guard = OpenGuard::new(registry.inner.clone(), key.clone(), gen, ready);
        match exit {
            "normal" => {
                assert!(registry.handle().begin_close(&key, gen + 1).is_none());
                let close = registry.handle().begin_close(&key, gen).unwrap();
                drop(guard);
                assert_eq!(registry.slot_state(&key), Some("closing"));
                close.commit();
            }
            "cancelled" => drop(guard),
            _ => {
                registry.handle().finalize_exit(&key, gen + 1);
                assert_eq!(registry.slot_state(&key), Some("opening"));
                registry.handle().finalize_exit(&key, gen);
                drop(guard);
            }
        }
        assert_eq!(registry.slot_state(&key), None);
        assert!(!captured.is_current(&registry));
        assert!(closed_target(&registry, &key).is_current(&registry));
    }
}

async fn physical_session_id(key: &LineageKey) -> Id128 {
    let session = Session::create(
        MemoryBackend::default(),
        SessionAddr(broca_core::session_addr(key)),
        crate::store_open::triple(key),
        &DeploymentKey::new(1, &[7; 32]),
        false,
    )
    .await
    .unwrap();
    session.head().session_id
}

fn attempt(
    target: &OwnerPayerTarget,
    registry: &LineageRegistry,
) -> Result<oneshot::Receiver<OwnerPayerReply>, OwnerPayerReply> {
    let principal = BindPrincipal::Reserved {
        module_id: "fixture-owner".into(),
    };
    let scope = SessionScope {
        owner: principal.clone(),
        scope_ref: "fixture-scope".into(),
        scope_epoch: 1,
        flow_id: None,
        sender: None,
        agent_id: None,
        run_id: None,
        agent_id_frozen: false,
    };
    let observation = PayerObservation::from_service(
        scope.clone(),
        tokio::time::Instant::now() + broca_test_support::EVENT_HANG_GUARD,
        PayerObservationKind::Unverified,
    );
    let presented = BindScope {
        scope,
        kind: ScopeKind::Worker,
        parent: None,
        parent_state: None,
        owner_authorized: false,
    };
    target.try_observe_owner_payer(registry, principal, presented, observation)
}

#[test]
fn capture_distinguishes_absent_busy_and_identityless_slots() {
    let registry = LineageRegistry::new(Arc::new(NeverOpener));
    let key = key();
    assert!(matches!(
        registry.capture_owner_payer_target(&key),
        OwnerPayerTargetSlot::Missing
    ));
    assert_eq!(registry.slot_state(&key), None);

    let (ready, _) = broadcast::channel(1);
    install(
        &registry,
        &key,
        Entry::Opening {
            gen: 1,
            creates: false,
            ready,
        },
    );
    assert!(matches!(
        registry.capture_owner_payer_target(&key),
        OwnerPayerTargetSlot::Unavailable
    ));
    assert_eq!(registry.slot_state(&key), Some("opening"));

    let (done, _) = broadcast::channel(1);
    install(&registry, &key, Entry::Closing { gen: 1, done });
    assert!(matches!(
        registry.capture_owner_payer_target(&key),
        OwnerPayerTargetSlot::Unavailable
    ));
    assert_eq!(registry.slot_state(&key), Some("closing"));

    let (handle, mut commands) = mailbox(2, None);
    publish(&registry, &key, handle);
    assert!(matches!(
        registry.capture_owner_payer_target(&key),
        OwnerPayerTargetSlot::Unavailable
    ));
    assert_eq!(registry.slot_state(&key), Some("open"));
    assert!(matches!(
        commands.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
}

#[tokio::test]
async fn target_rejects_stale_generation_replacement_channel_and_closing_slot() {
    let registry = LineageRegistry::new(Arc::new(NeverOpener));
    let key = key();
    let id = physical_session_id(&key).await;
    let (handle, mut original) = mailbox(1, Some(id));
    publish(&registry, &key, handle.clone());
    let OwnerPayerTargetSlot::Open(target) = registry.capture_owner_payer_target(&key) else {
        panic!("the session has an open target");
    };
    assert!(target.is_current(&registry));

    // Test generation independently of channel identity.
    publish(&registry, &key, ActorHandle { gen: 2, ..handle });
    assert!(!target.is_current(&registry));
    assert!(matches!(
        attempt(&target, &registry),
        Err(OwnerPayerReply::NotAccepted)
    ));
    assert!(matches!(
        original.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));

    // Even the same generation and physical ID cannot substitute a different mailbox.
    let (replacement, mut other) = mailbox(1, Some(id));
    publish(&registry, &key, replacement);
    assert!(!target.is_current(&registry));
    assert!(matches!(
        attempt(&target, &registry),
        Err(OwnerPayerReply::NotAccepted)
    ));
    assert!(matches!(
        original.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    assert!(matches!(
        other.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));

    let (done, _) = broadcast::channel(1);
    install(&registry, &key, Entry::Closing { gen: 1, done });
    assert!(!target.is_current(&registry));
    assert!(matches!(
        attempt(&target, &registry),
        Err(OwnerPayerReply::NotAccepted)
    ));
    assert!(matches!(
        original.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    assert_eq!(registry.slot_state(&key), Some("closing"));
}

#[tokio::test]
async fn target_uses_exact_storage_triple_even_when_paths_compare_equal() {
    let registry = LineageRegistry::new(Arc::new(NeverOpener));
    let bound = LineageKey::new("/fixture/project", "runner", "s1");
    let alias = LineageKey::new("/fixture//project", "runner", "s1");
    assert_eq!(
        bound, alias,
        "the aliases must collide in the registry lookup"
    );
    assert_ne!(
        broca_core::session_addr(&bound),
        broca_core::session_addr(&alias)
    );

    let id = physical_session_id(&bound).await;
    let (handle, mut commands) = mailbox(1, Some(id));
    publish(&registry, &bound, handle.clone());
    assert!(matches!(
        registry.capture_owner_payer_target(&alias),
        OwnerPayerTargetSlot::Unavailable
    ));
    assert!(matches!(
        commands.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));

    let OwnerPayerTargetSlot::Open(target) = registry.capture_owner_payer_target(&bound) else {
        panic!("the exact storage triple has an open target");
    };
    assert!(target.is_current(&registry));
    let answer = attempt(&target, &registry).expect("the exact target accepts one submission");
    let Ok(LineageCmd::ObserveOwnerPayer { request, reply }) = commands.try_recv() else {
        panic!("one observation was queued");
    };
    assert_eq!(
        request.identity.project_root.as_os_str(),
        bound.project_root.as_os_str()
    );
    reply.send(OwnerPayerReply::Matched).unwrap();
    assert_eq!(answer.await.unwrap(), OwnerPayerReply::Matched);

    // Keep generation and mailbox fixed to isolate the change in storage triple spelling.
    registry.inner.slots.lock().unwrap().remove(&bound);
    publish(&registry, &alias, handle);
    assert!(!target.is_current(&registry));
    assert!(matches!(
        attempt(&target, &registry),
        Err(OwnerPayerReply::NotAccepted)
    ));
    assert!(matches!(
        commands.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
}

#[tokio::test]
async fn target_refuses_full_queue_and_open_slot_with_a_closed_mailbox() {
    let registry = LineageRegistry::new(Arc::new(NeverOpener));
    let key = key();
    let id = physical_session_id(&key).await;
    let (handle, mut commands) = mailbox(1, Some(id));
    publish(&registry, &key, handle.clone());
    let OwnerPayerTargetSlot::Open(target) = registry.capture_owner_payer_target(&key) else {
        panic!("the session has an open target");
    };

    let (reply, _) = oneshot::channel();
    assert!(handle.tx.try_send(LineageCmd::Status { reply }).is_ok());
    assert!(target.is_current(&registry));
    assert!(matches!(
        attempt(&target, &registry),
        Err(OwnerPayerReply::NotAccepted)
    ));
    assert!(matches!(commands.try_recv(), Ok(LineageCmd::Status { .. })));
    assert!(matches!(
        commands.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));

    let accepted = attempt(&target, &registry).expect("one command was accepted");
    let Ok(LineageCmd::ObserveOwnerPayer { request, reply }) = commands.try_recv() else {
        panic!("the accepted observation was queued");
    };
    assert_eq!(request.session_id, id);
    assert_eq!(request.identity, key);
    assert!(matches!(
        commands.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    commands.close();

    // A reply already in flight cannot justify an acknowledgement after the mailbox closes.
    reply.send(OwnerPayerReply::Matched).unwrap();
    assert_eq!(accepted.await.unwrap(), OwnerPayerReply::Matched);
    assert_eq!(registry.slot_state(&key), Some("open"));
    assert!(!target.is_current(&registry));
    assert!(matches!(
        attempt(&target, &registry),
        Err(OwnerPayerReply::NotAccepted)
    ));
    assert!(matches!(
        commands.try_recv(),
        Err(mpsc::error::TryRecvError::Disconnected)
    ));
}

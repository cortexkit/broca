use super::*;
use broca_records::session_storage::StorageClass;

async fn seeded_chats(classes: &[StorageClass]) -> (std::path::PathBuf, Vec<BindIdentity>) {
    let reboot_root = scratch_dir();
    std::fs::create_dir_all(&reboot_root).unwrap();
    let mut keys = Vec::new();
    for (i, &class) in classes.iter().enumerate() {
        let key = BindIdentity::new(
            reboot_root.join("project"),
            "restart-cut",
            format!("chat-{i}"),
        );
        let original = encrypted_rig(
            scratch_dir(),
            key.clone(),
            Cutting::new(1, Vec::new(), Vec::new()).on_seal(OnSeal::HandsOver),
        )
        .await;
        original.send_and_hang(request("hello")).await;
        original.stop().await;
        // The real actor seeds each encrypted pause in an ordinary store. Place the closed
        // store, including its setup parts and marker, at the root the next boot will find it in.
        std::fs::rename(
            StorageClass::Ordinary.store_root(&original.dir),
            class.store_root(&reboot_root),
        )
        .unwrap();
        keys.push(key);
    }
    (reboot_root, keys)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_durable_chat_resumes_while_a_later_class_inventory_is_blocked() {
    let (dir, keys) = seeded_chats(&[StorageClass::Durable]).await;
    let rig = encrypted_rig(
        dir,
        keys[0].clone(),
        Cutting::new(0, Vec::new(), whole_answer()),
    )
    .await;
    rig.registry.enable_restart_resumes();
    let reached = CancellationToken::new();
    let (release, latch) = std::sync::mpsc::channel::<()>();
    let latch = std::sync::Mutex::new(latch);
    let at_gate = reached.clone();
    assert!(rig
        .registry
        .store_runtime()
        .unwrap()
        .recovery_inventory_read_hook
        .set(Box::new(move |class| {
            if class == StorageClass::Ordinary {
                at_gate.cancel();
                let _ = latch.lock().unwrap().recv();
            }
            Ok(())
        }))
        .is_ok());

    let registry = rig.registry.clone();
    let sweep = tokio::spawn(async move { registry.recover_store_crash_orphans().await.unwrap() });
    broca_test_support::wait_for(
        "the later class inventory gate",
        reached.cancelled(),
        || "ordinary inventory was never started".into(),
    )
    .await;
    broca_test_support::wait_until(
        "durable chat to complete before ordinary inventory returns",
        || async {
            let view = rig.view().await;
            let run = view.operations.run.as_ref().unwrap();
            (run.finished == Some(broca_protocol::RunFinishReason::Completed))
                .then_some(())
                .ok_or_else(|| {
                    format!(
                        "durable chat: paused={:?}, end={:?}",
                        run.paused, run.finished
                    )
                })
        },
    )
    .await;
    release.send(()).unwrap();
    assert_eq!(sweep.await.unwrap().recovered, 1);
    rig.stop().await;
}

#[tokio::test]
async fn a_class_listing_failure_does_not_discard_healthy_recovery_results() {
    let (dir, keys) = seeded_chats(&[StorageClass::Durable]).await;
    let rig = encrypted_rig(
        dir,
        keys[0].clone(),
        Cutting::new(0, Vec::new(), whole_answer()),
    )
    .await;
    rig.registry.enable_restart_resumes();
    let ordinary = StorageClass::Ordinary.store_root(&rig.dir);
    assert!(rig
        .registry
        .store_runtime()
        .unwrap()
        .recovery_inventory_read_hook
        .set(Box::new(|class| {
            if class == StorageClass::Ordinary {
                Err(std::io::Error::other("injected inventory read failure"))
            } else {
                Ok(())
            }
        }))
        .is_ok());

    let sweep = rig.registry.recover_store_crash_orphans().await;
    rig.ended().await;
    rig.stop().await;
    let sweep = sweep.expect("the durable chat's successful recovery must be returned");
    assert_eq!(sweep.recovered, 1);
    assert!(sweep.inventory_failed);
    assert!(
        sweep
            .failed
            .iter()
            .any(|error| error.contains("list ordinary store sessions")),
        "{sweep:?}"
    );
    assert!(!ordinary.join("recovery-candidates/complete").exists());
    assert!(StorageClass::Durable
        .store_root(&rig.dir)
        .join("recovery-candidates/complete")
        .exists());
}

#[tokio::test]
async fn the_sweep_keeps_a_settled_marker_while_a_writer_holds_the_lease() {
    use crate::store_open::{recovery, recovery_index};
    use broca_core::{lease_key_for, LeaseStore};
    use broca_session_store::backend::SessionAddr;

    let dir = scratch_dir();
    let key = BindIdentity::new(dir.join("project"), "restart-cut", "settled-marker");
    let rig = encrypted_rig(
        dir,
        key.clone(),
        Cutting::new(0, Vec::new(), whole_answer()),
    )
    .await;
    assert!(matches!(
        rig.send(request("hello")).await,
        SendOutcome::Active { .. }
    ));
    rig.ended().await;
    rig.stop().await;
    let reboot = encrypted_rig(
        rig.snapshot_dir(false),
        key.clone(),
        Cutting::new(0, Vec::new(), Vec::new()),
    )
    .await;
    let root = StorageClass::Ordinary.store_root(&reboot.dir);
    let addr = SessionAddr(broca_core::session_addr(&key));
    recovery::register_candidate(&root, &addr).unwrap();
    recovery_index::prepare_complete_for_test(&root).unwrap();

    let leases = FileLeaseStore::new(reboot.dir.join("leases"));
    let lease = leases.acquire(&lease_key_for(&key)).unwrap();
    reboot.registry.recover_store_crash_orphans().await.unwrap();
    assert!(
        recovery_index::registered_for_test(&root, &addr),
        "a settled snapshot cannot retire the marker while a writer owns the lease"
    );
    drop(lease);

    let sweep = reboot.registry.recover_store_crash_orphans().await.unwrap();
    assert_eq!(sweep.retired, 1);
    assert!(!recovery_index::registered_for_test(&root, &addr));
    reboot.stop().await;
}

#[tokio::test]
async fn recovery_slots_are_shared_across_roots_and_actor_waits_leave_load_slots_free() {
    use broca_session_store::backend::SessionAddr;
    let _capacity_test = crate::closed_view_load::CAPACITY_TEST.lock().await;
    let (dir, keys) = seeded_chats(&StorageClass::ALL).await;
    let gates = [&keys[0], &keys[1]].map(|key| {
        Arc::new(ResumeGate {
            key: key.clone(),
            at: BlockAt::Admission,
            reached: CancellationToken::new(),
            release: Notify::new(),
        })
    });
    let mut provider = Cutting::new(
        0,
        Vec::new(),
        [whole_answer(), whole_answer(), whole_answer()].concat(),
    );
    provider.resume_gates.extend(gates.iter().cloned());
    let rig = encrypted_rig(dir, keys[2].clone(), provider).await;
    let runtime = rig.registry.store_runtime().unwrap();
    rig.registry.enable_restart_resumes();
    let registry = rig.registry.clone();
    let sweep = tokio::spawn(async move { registry.recover_store_crash_orphans().await.unwrap() });
    for gate in &gates {
        broca_test_support::wait_for(
            "an occupied recovery slot",
            gate.reached.cancelled(),
            || format!("{} did not reach restart admission", gate.key.session),
        )
        .await;
    }
    let third = &keys[2];
    broca_test_support::wait_for(
        "both closed-view permits while restart admission waits",
        async {
            let _first = crate::closed_view_load::acquire("synthetic-first", "test").await;
            let _second = crate::closed_view_load::acquire("synthetic-second", "test").await;
        },
        || "a recovery actor held a disk-load permit".into(),
    )
    .await;
    let view = crate::closed_view_load::view(
        runtime.backend(StorageClass::Ephemeral),
        &SessionAddr(broca_core::session_addr(third)),
        &crate::store_open::triple(third),
        runtime.deployment(),
        "test.closed_read",
    )
    .await
    .unwrap();
    assert_eq!(
        view.operations.run.as_ref().unwrap().paused,
        Some(broca_protocol::PauseReason::Restart)
    );
    assert!(
        rig.registry.slot_state(third).is_none(),
        "two other roots occupy the shared recovery window"
    );
    drop(view);

    gates[0].release.notify_one();
    rig.ended().await;
    let blocked = runtime.current_view(&keys[1]).await.unwrap().unwrap();
    assert_eq!(
        blocked.operations.run.as_ref().unwrap().paused,
        Some(broca_protocol::PauseReason::Restart)
    );
    gates[1].release.notify_one();
    assert_eq!(sweep.await.unwrap().recovered, 3);
    rig.stop().await;
}

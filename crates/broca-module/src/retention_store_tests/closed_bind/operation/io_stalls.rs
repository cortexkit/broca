use super::{policy::rows, *};

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn closed_bind_operation_stalled_guarded_head_read_does_not_accept() {
    stalled_call("guarded-head", Probe::BeforeHeadRead).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn closed_bind_operation_stalled_full_load_outlives_the_waiter_and_can_be_retried() {
    stalled_call("full-load", Probe::LoadWriter).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn closed_bind_operation_stalled_closing_claim_outlives_the_waiter() {
    stalled_call("closing-claim", Probe::CloseWriter).await;
}

async fn stalled_call(name: &str, cut: Probe) {
    let rig = Rig::new(name, Duration::from_secs(600)).await;
    let key = rig.key("closed");
    let stamp = stamped("owner");
    let binding = old(false);
    seed(&rig, CLASS, &key, &stamp, Some(binding.clone()), None).await;
    let (_, opens) = rows(&rig, CLASS, &key).await;
    let auth = bind(&rig.registry, &key, &stamp).await;
    let at = auth.stored().unwrap().position();
    let head_path = head_file(&rig, CLASS, &key);
    let log_path = log_file(&rig, CLASS, &key, at.log);
    let head_before = std::fs::read(&head_path).unwrap();
    let log_before = std::fs::read(&log_path).unwrap();
    let syncs = sync_counter(&rig, CLASS);
    rig.runtime.closed_payer_test.take_probes();
    // The hook blocks the calling thread at the I/O call, not the async task at an await.
    let (arrived, release) = held_cut(&rig, cut);
    let (dropping, finish_drop) = held_cut(&rig, Probe::ReleaseLease);
    let registry = rig.registry.clone();
    let cmd = request(&auth, &stamp, linked("changed"), Duration::from_secs(1));
    let waiter = tokio::spawn(async move {
        registry
            .observe_closed_owner_payer(auth, cmd, None, CancellationToken::new())
            .await
    });
    tokio::time::timeout(EVENT_HANG_GUARD, arrived)
        .await
        .unwrap()
        .unwrap();
    assert!(
        !waiter.is_finished(),
        "the cut must hold before the window expires"
    );
    assert_held(&rig.registry, &key);
    if cut == Probe::CloseWriter {
        assert_eq!(syncs.load(Ordering::Relaxed), 2);
        assert!(rig
            .runtime
            .closed_payer_test
            .take_probes()
            .contains(&Probe::SnapshotConfirmed));
    } else {
        assert_eq!(syncs.load(Ordering::Relaxed), 0);
        assert_eq!(std::fs::read(&head_path).unwrap(), head_before);
        assert_eq!(std::fs::read(&log_path).unwrap(), log_before);
    }

    // Both an unrelated task and the waiter must run on the only runtime worker while the
    // blocking cut is still held. A hang guard on the test thread bounds either failure.
    tokio::time::timeout(EVENT_HANG_GUARD, tokio::spawn(async {}))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        tokio::time::timeout(EVENT_HANG_GUARD, waiter)
            .await
            .unwrap()
            .unwrap()
            .err(),
        Some(OwnerPayerReply::NotAccepted)
    );
    let registry = rig.registry.clone();
    let stop = tokio::spawn(async move {
        registry
            .stop_and_seal_with_budget(Duration::ZERO, Duration::from_millis(25))
            .await
    });
    assert!(!tokio::time::timeout(EVENT_HANG_GUARD, stop)
        .await
        .unwrap()
        .unwrap());
    assert_held(&rig.registry, &key);
    release.send(()).unwrap();
    tokio::time::timeout(EVENT_HANG_GUARD, dropping)
        .await
        .unwrap()
        .unwrap();
    assert_held(&rig.registry, &key);
    finish_drop.send(()).unwrap();
    assert!(
        rig.registry
            .stop_and_seal_with_budget(Duration::ZERO, EVENT_HANG_GUARD)
            .await
    );
    assert_released(&rig.registry, &key);

    if cut == Probe::BeforeHeadRead {
        let probes = rig.runtime.closed_payer_test.take_probes();
        assert!(!probes.contains(&Probe::TailView));
        assert!(!probes.contains(&Probe::LoadWriter));
        assert_eq!(syncs.load(Ordering::Relaxed), 0);
        assert_eq!(std::fs::read(&head_path).unwrap(), head_before);
        assert_eq!(std::fs::read(&log_path).unwrap(), log_before);
        assert_eq!(rows(&rig, CLASS, &key).await, (vec![binding], opens));
    } else {
        assert_eq!(syncs.load(Ordering::Relaxed), 2);
        let expected = (
            vec![binding.clone(), binding.locked_copy().unwrap()],
            opens + 1,
        );
        assert_eq!(rows(&rig, CLASS, &key).await, expected);
        if cut == Probe::LoadWriter {
            // The old registry stopped during the load. A fresh one can confirm its stored cut.
            let registry = no_retention(&rig).await;
            let auth = bind(&registry, &key, &stamp).await;
            let ready = submit(&registry, auth, &stamp, ordinary()).await.unwrap();
            publish(&registry, ready, OwnerPayerReply::Locked).await;
            assert_eq!(syncs.load(Ordering::Relaxed), 3);
            assert_eq!(rows(&rig, CLASS, &key).await, expected);
        }
    }
}

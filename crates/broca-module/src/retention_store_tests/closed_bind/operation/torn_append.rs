use std::sync::atomic::AtomicU64;

use broca_session_store::backend::fill_disk_for_next_append_for_test;

use super::{policy::rows, *};

#[tokio::test]
async fn closed_bind_operation_partial_lock_write_is_never_truncated_on_retry() {
    torn_append(false).await;
}

#[tokio::test]
async fn closed_bind_operation_partial_closing_claim_leaves_one_synced_lock_and_no_ack() {
    torn_append(true).await;
}

async fn torn_append(closing_claim: bool) {
    let name = if closing_claim {
        "torn-claim"
    } else {
        "torn-lock"
    };
    let rig = Rig::new(name, Duration::from_secs(600)).await;
    let key = rig.key("closed");
    let stamp = stamped("owner");
    let binding = old(false);
    seed(&rig, CLASS, &key, &stamp, Some(binding.clone()), None).await;
    let (_, opens) = rows(&rig, CLASS, &key).await;
    let auth = bind(&rig.registry, &key, &stamp).await;
    let at = auth.stored().unwrap().position();
    let root = CLASS.store_root(&rig.root);
    let log_path = log_file(&rig, CLASS, &key, at.log);
    let complete = Arc::new(AtomicU64::new(0));
    let end = complete.clone();
    let log = log_path.clone();
    let arm_partial_append = move || {
        end.store(std::fs::metadata(log)?.len(), Ordering::Relaxed);
        fill_disk_for_next_append_for_test();
        Ok(())
    };
    // The disk-full hook is thread local. On this current-thread runtime the same thread runs
    // the sync cut and the next append. Arming inside sync skips the current append's check.
    before_next_log_sync_for_test(root.clone(), move || {
        if closing_claim {
            before_next_log_sync_for_test(root, arm_partial_append);
            Ok(())
        } else {
            arm_partial_append()
        }
    });
    rig.runtime.closed_payer_test.take_probes();
    assert_eq!(
        submit(&rig.registry, auth, &stamp, linked("changed"))
            .await
            .err(),
        Some(OwnerPayerReply::LocalFailure)
    );
    let probes = rig.runtime.closed_payer_test.take_probes();
    assert!(probes.contains(&Probe::CloseWriter));
    assert_eq!(probes.contains(&Probe::SnapshotConfirmed), closing_claim);
    if closing_claim {
        let confirmed = probes
            .iter()
            .position(|&e| e == Probe::SnapshotConfirmed)
            .unwrap();
        let close = probes
            .iter()
            .position(|&e| e == Probe::CloseWriter)
            .unwrap();
        assert!(
            confirmed < close,
            "the writer snapshot must confirm before the claim fails"
        );
    }
    assert_released(&rig.registry, &key);
    let physical = position(&rig, CLASS, &key).await;
    let complete = complete.load(Ordering::Relaxed);
    assert!(
        at.len < complete && complete < physical.len,
        "the faulty append must leave a suffix"
    );
    let view = Session::view(
        rig.runtime.backend(CLASS),
        addr(&key),
        &triple(&key),
        &deployment(),
    )
    .await
    .unwrap();
    assert_eq!(view.open_log(), (physical.log, complete));
    let mut payer_rows = vec![binding.clone()];
    if closing_claim {
        payer_rows.push(binding.locked_copy().unwrap());
    }
    assert_eq!(
        rows(&rig, CLASS, &key).await,
        (payer_rows.clone(), opens + 1)
    );

    let head_path = head_file(&rig, CLASS, &key);
    let torn_head = std::fs::read(&head_path).unwrap();
    let torn_log = std::fs::read(&log_path).unwrap();
    for kind in [linked("changed"), linked("changed"), ordinary()] {
        let auth = bind(&rig.registry, &key, &stamp).await;
        assert_eq!(
            auth.read(),
            ClosedOwnerRead::Unavailable(ClosedOwnerUnavailable::RepairDependent)
        );
        let stored = auth.stored().unwrap();
        assert_eq!(stored.binding(), payer_rows.last());
        assert_eq!(stored.position(), physical);
        assert!(!stored.complete_tail());
        rig.runtime.closed_payer_test.take_probes();
        assert_eq!(
            submit(&rig.registry, auth, &stamp, kind).await.err(),
            Some(OwnerPayerReply::Refused)
        );
        let probes = rig.runtime.closed_payer_test.take_probes();
        assert!(!probes.contains(&Probe::LoadWriter) && !probes.contains(&Probe::EmptyAppend));
        assert_released(&rig.registry, &key);
        assert_eq!(std::fs::read(&head_path).unwrap(), torn_head);
        assert_eq!(std::fs::read(&log_path).unwrap(), torn_log);
    }
    assert_eq!(rows(&rig, CLASS, &key).await, (payer_rows, opens + 1));
}

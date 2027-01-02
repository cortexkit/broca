use std::io::Write;

use super::*;

#[tokio::test]
async fn closed_bind_operation_never_confirms_a_match_after_the_real_log_sync_fails() {
    let rig = Rig::new("closed-match-failed-sync", Duration::from_secs(600)).await;
    let key = rig.key("matched");
    let stamp = stamped("owner");
    seed(&rig, CLASS, &key, &stamp, Some(old(false)), None).await;
    let at = position(&rig, CLASS, &key).await;
    let head = std::fs::read(head_file(&rig, CLASS, &key)).unwrap();
    let auth = bind(&rig.registry, &key, &stamp).await;

    let syncs = Arc::new(AtomicUsize::new(0));
    let count = syncs.clone();
    before_next_log_sync_for_test(CLASS.store_root(&rig.root), move || {
        count.fetch_add(1, Ordering::Relaxed);
        Err(io::Error::other("empty append log sync failed"))
    });
    let result = submit(&rig.registry, auth, &stamp, ordinary()).await;
    assert_eq!(syncs.load(Ordering::Relaxed), 1);
    assert_eq!(
        result.err(),
        Some(OwnerPayerReply::LocalFailure),
        "readable payer bytes without a successful sync cannot grant a route"
    );
    assert_released(&rig.registry, &key);
    assert_eq!(position(&rig, CLASS, &key).await, at);
    assert_eq!(std::fs::read(head_file(&rig, CLASS, &key)).unwrap(), head);

    let auth = bind(&rig.registry, &key, &stamp).await;
    let ready = submit(&rig.registry, auth, &stamp, ordinary())
        .await
        .unwrap();
    publish(&rig.registry, ready, OwnerPayerReply::Matched).await;
    assert_eq!(position(&rig, CLASS, &key).await, at);
}

#[tokio::test]
async fn closed_bind_operation_head_floor_at_cached_position_cannot_acknowledge_unlocked_payer() {
    let rig = Rig::new("closed-cached-head-floor", Duration::from_secs(600)).await;
    let key = rig.key("head-locked-after-projection");
    let stamp = stamped("owner");
    seed(&rig, CLASS, &key, &stamp, Some(old(false)), None).await;
    drop(bind(&rig.registry, &key, &stamp).await);
    let auth = bind(&rig.registry, &key, &stamp).await;
    let stored = auth.stored().unwrap();
    let at = stored.position();
    assert_eq!(stored.binding(), Some(&old(false)));

    // Broca would advance the head version. Simulate an out-of-band replacement that leaves
    // the version prefix untouched but sets the authenticated head's billing_uncertain flag.
    let backend = rig.runtime.backend(CLASS);
    let (sealed, version) = backend.read_head(&addr(&key)).await.unwrap().unwrap();
    let (mut head, cipher) = head::open(&sealed, &deployment()).unwrap();
    head.billing_uncertain = Some(true);
    let path = head_file(&rig, CLASS, &key);
    let bytes = std::fs::read(&path).unwrap();
    let mut rewritten = bytes.strip_suffix(sealed.as_slice()).unwrap().to_vec();
    rewritten.extend(head::seal(&head, &cipher));
    std::fs::write(&path, &rewritten).unwrap();
    assert_eq!(version, at.version);
    assert_eq!(position(&rig, CLASS, &key).await, at);
    let view = Session::view(backend, addr(&key), &triple(&key), &deployment())
        .await
        .unwrap();
    assert!(view
        .operations
        .owner
        .billing_binding()
        .is_some_and(BillingBinding::changed));

    rig.runtime.closed_payer_test.take_probes();
    let result = submit(&rig.registry, auth, &stamp, ordinary()).await;
    assert_eq!(
        result.err(),
        Some(OwnerPayerReply::Refused),
        "an unlocked projection cannot confirm a head that now restricts spending"
    );
    let probes = rig.runtime.closed_payer_test.take_probes();
    assert!(probes.contains(&Probe::LogEnd));
    assert!(!probes.contains(&Probe::EmptyAppend));
    assert_released(&rig.registry, &key);
    assert_eq!(std::fs::read(&path).unwrap(), rewritten);
    assert_eq!(position(&rig, CLASS, &key).await, at);
}

#[tokio::test]
async fn closed_bind_operation_refuses_a_readable_payer_lock_whose_own_sync_failed() {
    let rig = Rig::new("closed-lock-failed-own-sync", Duration::from_secs(600)).await;
    let key = rig.key("lock");
    let stamp = stamped("owner");
    seed(&rig, CLASS, &key, &stamp, Some(old(false)), None).await;
    let auth = bind(&rig.registry, &key, &stamp).await;
    let root = CLASS.store_root(&rig.root);
    let syncs = Arc::new(AtomicUsize::new(0));
    let count = syncs.clone();
    before_next_log_sync_for_test(root.clone(), move || {
        count.fetch_add(1, Ordering::Relaxed);
        // The first barrier opens the writer. Interrupt only the payer record's own barrier.
        before_next_log_sync_for_test(root, move || {
            count.fetch_add(1, Ordering::Relaxed);
            Err(io::Error::other("payer record log sync failed"))
        });
        Ok(())
    });

    let result = submit(&rig.registry, auth, &stamp, linked("changed")).await;
    assert_eq!(
        syncs.load(Ordering::Relaxed),
        2,
        "the payer record must reach its own backend sync"
    );
    assert_eq!(
        result.err(),
        Some(OwnerPayerReply::LocalFailure),
        "readable bytes are not a durable lock without the payer barrier"
    );
    assert_released(&rig.registry, &key);
    let view = Session::view(
        rig.runtime.backend(CLASS),
        addr(&key),
        &triple(&key),
        &deployment(),
    )
    .await
    .unwrap();
    assert!(view
        .operations
        .owner
        .billing_binding()
        .is_some_and(BillingBinding::changed));
}

#[tokio::test]
async fn closed_bind_operation_does_not_open_writer_for_a_chat_due_during_tail_proof() {
    let rig = Rig::new("closed-lock-due-in-tail-proof", Duration::from_secs(600)).await;
    let key = rig.key("due-after-acceptance");
    let stamp = stamped("owner");
    let class = StorageClass::Ephemeral;
    let control = rig.root.join("test-clock");
    std::fs::write(&control, format!(r#"{{"now_ms":{ENDED_MS}}}"#)).unwrap();
    rig.service.clock.refresh().unwrap();
    seed(&rig, class, &key, &stamp, Some(old(false)), None).await;
    let auth = bind(&rig.registry, &key, &stamp).await;
    let stored = auth.stored().unwrap();
    assert!(matches!(
        stored.deadline(),
        RetentionDeadline::At {
            at_ms: DEADLINE_MS,
            released: false
        }
    ));
    assert_eq!(stored.retention_clock_believed(), None);
    let at = stored.position();
    let head_path = head_file(&rig, class, &key);
    let head = std::fs::read(&head_path).unwrap();

    let clock = rig.service.clock.clone();
    rig.runtime.closed_payer_test.cut(Probe::TailView, move || {
        std::fs::write(&control, format!(r#"{{"now_ms":{DEADLINE_MS}}}"#)).unwrap();
        clock.refresh().unwrap();
    });
    rig.runtime.closed_payer_test.take_probes();
    let result = submit(&rig.registry, auth, &stamp, linked("changed")).await;
    assert_eq!(rig.service.clock.now_ms(), DEADLINE_MS);
    assert_eq!(
        result.err(),
        Some(OwnerPayerReply::Expired {
            expired_at_ms: DEADLINE_MS,
        }),
        "a chat that became due during the proof must report expiry"
    );
    let probes = rig.runtime.closed_payer_test.take_probes();
    assert!(probes.contains(&Probe::TailView));
    assert!(!probes.contains(&Probe::LoadWriter));
    assert_eq!(std::fs::read(head_path).unwrap(), head);
    assert_eq!(position(&rig, class, &key).await, at);
    assert_released(&rig.registry, &key);
}

#[tokio::test]
async fn closed_bind_operation_does_not_overwrite_bytes_beyond_its_pinned_payer_cut() {
    let rig = Rig::new("closed-lock-tail-grew", Duration::from_secs(600)).await;
    let key = rig.key("tail-grew-during-proof");
    let stamp = stamped("owner");
    seed(&rig, CLASS, &key, &stamp, Some(old(false)), None).await;
    let auth = bind(&rig.registry, &key, &stamp).await;
    let at = auth.stored().unwrap().position();
    let head_path = head_file(&rig, CLASS, &key);
    let head = std::fs::read(&head_path).unwrap();
    let log_path = CLASS
        .store_root(&rig.root)
        .join("logs")
        .join(addr(&key).0)
        .join(broca_session_store::codec::hex(&at.log.0));
    let mut expected = std::fs::read(&log_path).unwrap();
    let extra = [0xA5];
    expected.extend(extra);

    let log = log_path.clone();
    rig.runtime.closed_payer_test.cut(Probe::TailView, move || {
        // Simulate external bytes appearing after acceptance. The pinned view reads only the
        // old prefix; an ordinary writer load would truncate this incomplete suffix.
        std::fs::OpenOptions::new()
            .append(true)
            .open(log)
            .unwrap()
            .write_all(&extra)
            .unwrap();
    });
    rig.runtime.closed_payer_test.take_probes();
    let result = submit(&rig.registry, auth, &stamp, linked("changed")).await;
    assert_eq!(
        result.err(),
        Some(OwnerPayerReply::Refused),
        "a lock planned from a stale payer cut must not open and truncate the log"
    );
    assert!(!rig
        .runtime
        .closed_payer_test
        .take_probes()
        .contains(&Probe::LoadWriter));
    assert_eq!(std::fs::read(head_path).unwrap(), head);
    assert_eq!(std::fs::read(log_path).unwrap(), expected);
    assert_released(&rig.registry, &key);
}

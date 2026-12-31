use broca_session_loop::writer::Writer;

use super::{policy::rows, *};

#[tokio::test]
async fn closed_bind_operation_retries_a_readable_first_binding_only_after_confirmation() {
    retry_readable_payer_row(false).await;
}

#[tokio::test]
async fn closed_bind_operation_retries_a_readable_lock_with_the_original_ordinary_payer() {
    retry_readable_payer_row(true).await;
}

async fn retry_readable_payer_row(lock: bool) {
    let name = if lock { "lock" } else { "first-binding" };
    let rig = Rig::new(name, Duration::from_secs(600)).await;
    let stamp = stamped("owner");
    let ordinary_binding = BillingBinding::initial(
        false,
        Some("presented".into()),
        Some("another-project".into()),
        1,
    )
    .unwrap();
    let expected = if lock {
        ordinary_binding.locked_copy().unwrap()
    } else {
        ordinary_binding.clone()
    };
    for warm in [false, true] {
        let key = rig.key(if warm { "warm" } else { "cold" });
        seed(&rig, CLASS, &key, &stamp, None, None).await;
        let (initial, initial_opens) = rows(&rig, CLASS, &key).await;
        assert!(initial.is_empty());
        if lock {
            let auth = bind(&rig.registry, &key, &stamp).await;
            let ready = submit(&rig.registry, auth, &stamp, ordinary())
                .await
                .unwrap();
            publish(&rig.registry, ready, OwnerPayerReply::Matched).await;
        }

        let auth = bind(&rig.registry, &key, &stamp).await;
        let position_before = auth.stored().unwrap().position();
        let root = CLASS.store_root(&rig.root);
        let cuts = Arc::new(AtomicUsize::new(0));
        let hit = cuts.clone();
        before_next_log_sync_for_test(root.clone(), move || {
            hit.fetch_add(1, Ordering::Relaxed);
            // WriterOpened syncs first. The next sync sees the complete payer row on disk.
            before_next_log_sync_for_test(root, move || {
                hit.fetch_add(1, Ordering::Relaxed);
                Err(io::Error::other("payer row sync failed"))
            });
            Ok(())
        });
        let payer = if lock { linked("changed") } else { ordinary() };
        assert_eq!(
            submit(&rig.registry, auth, &stamp, payer).await.err(),
            Some(OwnerPayerReply::LocalFailure)
        );
        assert_eq!(cuts.load(Ordering::Relaxed), 2);
        assert_released(&rig.registry, &key);
        let failed_at = position(&rig, CLASS, &key).await;
        assert_ne!(failed_at.version, position_before.version);
        let expected_rows = if lock {
            vec![ordinary_binding.clone(), expected.clone()]
        } else {
            vec![expected.clone()]
        };
        let expected_opens = initial_opens + 1 + usize::from(lock);
        assert_eq!(
            rows(&rig, CLASS, &key).await,
            (expected_rows.clone(), expected_opens)
        );
        let head_path = head_file(&rig, CLASS, &key);
        let log_path = log_file(&rig, CLASS, &key, failed_at.log);
        let head_bytes = std::fs::read(&head_path).unwrap();
        let log_bytes = std::fs::read(&log_path).unwrap();

        if warm {
            drop(bind(&rig.registry, &key, &stamp).await);
        }
        let auth = read_retry(&rig, &key, &stamp, warm, &expected).await;
        let hits = Arc::new(AtomicUsize::new(0));
        let hit = hits.clone();
        before_next_log_sync_for_test(CLASS.store_root(&rig.root), move || {
            hit.fetch_add(1, Ordering::Relaxed);
            Err(io::Error::other("empty retry sync failed"))
        });
        assert_eq!(
            submit(&rig.registry, auth, &stamp, ordinary()).await.err(),
            Some(OwnerPayerReply::LocalFailure)
        );
        assert_eq!(hits.load(Ordering::Relaxed), 1);
        assert_confirmation_only(&rig);
        assert_released(&rig.registry, &key);
        assert_eq!(std::fs::read(&head_path).unwrap(), head_bytes);
        assert_eq!(std::fs::read(&log_path).unwrap(), log_bytes);

        // The failed confirmation itself warmed the cache. Use another runtime over the same
        // bytes to exercise successful confirmation straight from a cold projection as well.
        let cold;
        let retry = if warm {
            &rig
        } else {
            let mut reopened =
                Rig::at(rig.root.clone(), Duration::from_secs(600), Arc::new(NoRuns)).await;
            reopened.borrowed_root = true;
            cold = reopened;
            &cold
        };
        let auth = read_retry(retry, &key, &stamp, warm, &expected).await;
        let hits = Arc::new(AtomicUsize::new(0));
        let hit = hits.clone();
        before_next_log_sync_for_test(CLASS.store_root(&rig.root), move || {
            hit.fetch_add(1, Ordering::Relaxed);
            Ok(())
        });
        let ready = submit(&retry.registry, auth, &stamp, ordinary())
            .await
            .unwrap();
        let status = if lock {
            OwnerPayerReply::Locked
        } else {
            OwnerPayerReply::Matched
        };
        publish(&retry.registry, ready, status).await;
        assert_eq!(hits.load(Ordering::Relaxed), 1);
        assert_confirmation_only(retry);
        assert_released(&retry.registry, &key);
        assert_eq!(std::fs::read(&head_path).unwrap(), head_bytes);
        assert_eq!(std::fs::read(&log_path).unwrap(), log_bytes);
        assert_eq!(
            rows(&rig, CLASS, &key).await,
            (expected_rows, expected_opens)
        );

        // Opening a writer can sync its own records, so compare only after both retry cuts.
        assert_loaded_binding(&rig, &key, &expected).await;
    }
}

async fn read_retry(
    rig: &Rig,
    key: &BindIdentity,
    stamp: &BindScope,
    warm: bool,
    expected: &BillingBinding,
) -> ClosedBindAuthorization {
    rig.runtime.closed_payer_test.take_probes();
    let before = reads(rig);
    let auth = bind(&rig.registry, key, stamp).await;
    assert_eq!(auth.read(), ClosedOwnerRead::SameOwner);
    assert_eq!(auth.stored().unwrap().binding(), Some(expected));
    assert_eq!(delta(before, reads(rig)).1, usize::from(!warm));
    let probes = rig.runtime.closed_payer_test.take_probes();
    assert_eq!(probes.contains(&Probe::ProjectionSlot), !warm);
    assert!(!probes.contains(&Probe::AuthorizationFallback));
    auth
}

fn assert_confirmation_only(rig: &Rig) {
    let probes = rig.runtime.closed_payer_test.take_probes();
    assert_eq!(
        probes.iter().filter(|&&e| e == Probe::EmptyAppend).count(),
        1
    );
    for forbidden in [
        Probe::WriteSlot,
        Probe::TailView,
        Probe::LoadWriter,
        Probe::CloseWriter,
    ] {
        assert!(!probes.contains(&forbidden), "unexpected {forbidden:?}");
    }
}

async fn assert_loaded_binding(rig: &Rig, key: &BindIdentity, expected: &BillingBinding) {
    let loaded = Session::load(
        rig.runtime.backend(CLASS),
        addr(key),
        &triple(key),
        &deployment(),
    )
    .await
    .unwrap();
    assert_eq!(
        loaded.writer_snapshot().await.unwrap().binding.as_ref(),
        Some(expected)
    );
    loaded.close().await.unwrap();
}

#[tokio::test]
async fn closed_bind_operation_head_floor_agrees_with_a_loaded_writer() {
    let rig = Rig::new("closed-bind-loaded-head-floor", Duration::from_secs(600)).await;
    let key = rig.key("uncertain-head");
    let stamp = stamped("owner");
    let binding = old(false);
    seed(&rig, CLASS, &key, &stamp, Some(binding.clone()), None).await;
    alter_head(&rig, CLASS, &key, |head| {
        head.billing_uncertain = Some(true)
    })
    .await;
    let expected = binding.locked_copy().unwrap();
    let (records, _) = rows(&rig, CLASS, &key).await;
    assert_eq!(records, [binding], "only the head marks the payer locked");
    for warm in [false, true] {
        let auth = read_retry(&rig, &key, &stamp, warm, &expected).await;
        let ready = submit(&rig.registry, auth, &stamp, ordinary())
            .await
            .unwrap();
        publish(&rig.registry, ready, OwnerPayerReply::Locked).await;
        assert_confirmation_only(&rig);
    }
    assert_loaded_binding(&rig, &key, &expected).await;
}

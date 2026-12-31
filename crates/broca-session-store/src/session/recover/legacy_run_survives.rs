use super::*;

cipher_tests!(billing_gap_only_run_start_authenticates);

fn billing_gap_only_run_start_authenticates(cipher: Cipher) {
    let mut kept = Vec::new();
    for barrier in [false, true] {
        let store = MemoryBackend::default();
        let lock = binding(false, None, None, true);
        let (at, middle, end) = block_on(async {
            let mut session = create(&store, cipher).await;
            assert_eq!(session.operations.owner.episodes, 0);
            let (log, at) = session.open_log();
            assert_eq!(session.encoder.synced_through(), at);
            session
                .append(&[start("legacy"), lock.clone()], barrier)
                .await
                .unwrap();
            assert_binding(&session.operations.owner, &lock);
            let end = session.open_log().1;
            let len = store.read_log(&addr(), &log, at..at + 4).await.unwrap();
            let middle = at + 4 + u64::from(u32::from_le_bytes(len.try_into().unwrap()));
            (at, middle, end)
        });
        // Only the lock is unreadable. Keep RunStart and the file length intact.
        // Nothing later in the log says whether the last sync completed.
        damage(&store, end - 1, cipher);
        let debris = ledger_debris(&store, cipher);
        assert_eq!(debris.durable_bound, at);
        assert!(debris.torn_tail.is_none());
        assert_eq!(debris.regions.len(), 1);
        assert_eq!(debris.regions[0].bytes, middle..end);
        assert_eq!(debris.regions[0].ledger, Lost::CantProve);
        let harvested = debris
            .harvested
            .iter()
            .filter(|frame| frame.at >= at)
            .collect::<Vec<_>>();
        assert_eq!(harvested.len(), 1);
        assert_eq!(harvested[0].at, at);
        assert!(matches!(harvested[0].record, Some(Record::RunStart(_))));

        for display_facts in [false, true] {
            let copy = store.snapshot();
            assert!(matches!(
                load(&copy, cipher),
                Err(SessionError::NeedsRecovery)
            ));
            let Recovery::Recovered(repaired) = repair(&copy, cipher, display_facts).unwrap()
            else {
                panic!("expected repair to classify authenticated ledger debris");
            };
            assert!(repaired.loss_aware);
            let session = load(&copy, cipher).unwrap();
            assert_eq!(session.operations.owner.episodes, 1);
            let owner = &session.operations.owner;
            let survived = owner.billing_binding().is_some();
            if survived {
                assert_binding(owner, &lock);
            }
            kept.push((barrier, display_facts, survived));
        }
    }
    assert!(kept.iter().all(|(_, _, survived)| *survived),
        "legacy RunStart reopened without its lock (sync returned, display facts, lock present): {kept:?}");
}

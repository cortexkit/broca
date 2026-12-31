use super::*;

cipher_tests!(
    billing_gap_restore_fallback,
    billing_gap_restore_open_log_cut
);

fn assert_latch_present(root: &Path, cipher: Cipher, context: &str) {
    block_on(async {
        let backend = LocalBackend::new(root);
        // The fast path used for closed chats must see the same permanent
        // spending restriction as a full writer, even before a new record.
        let projected = StoredLedger::project_at(
            &backend,
            addr(),
            &triple(),
            &deployment(cipher),
            None,
            Some,
            &[],
        )
        .await
        .unwrap()
        .unwrap();
        assert_binding(&projected.operations().owner, &named_link(true));
        let session = Session::load(&backend, addr(), &triple(), &deployment(cipher))
            .await
            .unwrap();
        let owner = &session.operations.owner;
        let changed = owner.billing_binding().map(|binding| binding.changed());
        assert_eq!(changed, Some(true), "{context}");
        assert_binding(owner, &named_link(true));
    });
}

fn billing_gap_restore_fallback(cipher: Cipher) {
    let live = Root::new("fallback-live");
    let backend = LocalBackend::new(&live.0);
    let key = deployment(cipher);
    let (walk, before_latch, current) = block_on(async {
        let mut session = Session::create(&backend, addr(), triple(), &key, false)
            .await
            .unwrap();
        session
            .append(
                &[
                    named_link(false),
                    start("a", Vec::new()),
                    input("a", text("before the latch")),
                    end("a"),
                ],
                true,
            )
            .await
            .unwrap();
        let before_latch = session.head_version();
        let walk = Walk::list(&live.0);
        // The permanent spending restriction goes in a later log. The backup
        // lists neither that log nor a checkpoint containing the restriction.
        session.seal(None, 100).await.unwrap();
        session.append(&[named_link(true)], true).await.unwrap();
        assert_binding(&session.operations.owner, &named_link(true));
        session.seal(None, 200).await.unwrap();
        let current = session.head_version();
        session.close().await.unwrap();
        (walk, before_latch, current)
    });
    let control = Root::new("fallback-complete");
    Walk::list(&live.0).restore_into(&control.0);
    assert_eq!(
        restore_at(&control.0, cipher),
        Restored::Kept { version: current }
    );
    assert_latch_present(&control.0, cipher, "healthy post-latch cut");

    let copy = Root::new("fallback-incomplete");
    walk.restore_into(&copy.0);
    assert!(matches!(
        load(&copy.0, cipher),
        Err(SessionError::Backend(
            crate::backend::BackendError::NoSuchLog
        ))
    ));
    assert_eq!(
        restore_at(&copy.0, cipher),
        Restored::Repaired {
            from: current,
            to: before_latch,
            written: Some(current + 1),
            cut: None,
        }
    );
    assert_latch_present(
        &copy.0,
        cipher,
        "rollback to pre-latch version reopened without the synced latch",
    );
}

fn billing_gap_restore_open_log_cut(cipher: Cipher) {
    let live = Root::new("prefix-live");
    let backend = LocalBackend::new(&live.0);
    let key = deployment(cipher);
    let (walk, log, at, seq, version) = block_on(async {
        let mut session = Session::create(&backend, addr(), triple(), &key, false)
            .await
            .unwrap();
        session
            .append(&[named_link(false), start("a", Vec::new())], true)
            .await
            .unwrap();
        let walk = Walk::list(&live.0);
        let (log, at) = session.open_log();
        let (seq, _) = session
            .append_input_media(
                &[input("a", photo("before the latch", b"medium"))],
                vec![image_bytes(b"medium")],
                true,
            )
            .await
            .unwrap();
        session
            .append(&[end("a"), named_link(true)], true)
            .await
            .unwrap();
        assert_binding(&session.operations.owner, &named_link(true));
        let version = session.head_version();
        session.close().await.unwrap();
        (walk, log, at, seq, version)
    });
    let copy = Root::new("prefix-incomplete");
    walk.restore_into(&copy.0);
    let path = Path::new("logs").join(&addr().0).join(hex(&log.0));
    let copied = std::fs::read(copy.0.join(&path)).unwrap();
    let Restored::Repaired {
        from,
        to,
        written: Some(written),
        cut: Some(cut),
    } = restore_at(&copy.0, cipher)
    else {
        panic!("open-log restore did not cut at the missing medium");
    };
    assert_eq!((from, to, written), (version, version, version + 1));
    assert_eq!(
        (cut.log, cut.first_cut, cut.record, cut.at),
        (log, seq, seq, at)
    );
    assert!(cut.lacking.starts_with("medium "));
    assert_eq!(std::fs::read(&cut.sidecar).unwrap(), copied[at as usize..]);
    assert_eq!(
        std::fs::read(copy.0.join(path)).unwrap(),
        copied[..at as usize]
    );
    assert_latch_present(
        &copy.0,
        cipher,
        "prefix restore reopened without the later synced latch",
    );
}

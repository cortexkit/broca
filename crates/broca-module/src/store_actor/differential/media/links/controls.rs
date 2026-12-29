use super::*;
use crate::uploads::test_pause::{Phase, PAUSE};

cipher_tests!(
    upload_links_pass_move_refusals,
    upload_links_do_not_log_receipts,
    upload_links_do_not_cross_chat_parts,
    upload_links_hide_runtime_faults_after_authorization,
    upload_links_refuse_a_damaged_cold_view
);

async fn upload_links_pass_move_refusals(cipher: Cipher) {
    use broca_session_store::session::moves;

    for archived in [false, true] {
        for operation in OPERATIONS {
            for foreign in [false, true] {
                let store = side(Vec::new(), cipher).await;
                std::fs::write(origin(&store), ORIGIN).unwrap();
                let png = bytes_of(PNG);
                let writer = plant(
                    &store,
                    &store.key,
                    &core(),
                    Acceptance::Direct,
                    vec![entry(TAG, &png, "image/jpeg")],
                    inspect_media(&png, "").unwrap(),
                    &png,
                )
                .await;
                let version = writer.position().version;
                let addr = writer.address().clone();
                writer.close().await.unwrap();
                let runtime = store.registry.store_runtime().unwrap();
                let backend = runtime.backend(StorageClass::Ordinary);
                moves::freeze(
                    &backend,
                    &addr,
                    version,
                    "fixture-cut",
                    runtime.deployment(),
                )
                .await
                .unwrap();
                operation.assert_linked(
                    operation.call(&store.registry, &store.key, ID).await,
                    ID,
                    &png,
                    "image/jpeg",
                );
                if foreign {
                    let other =
                        BindIdentity::new(&store.key.project_root, &store.key.harness, "other");
                    staged_ref(&store, &other, &png, u64::MAX, true);
                }
                if matches!(operation, Operation::Status) {
                    let send = route_fixture_send(&store, &store.registry, &store.key, ID).await;
                    assert!(
                        matches!(send, Err(crate::registry::OpenError::SessionMoving { cut_id }) if cut_id == "fixture-cut")
                    );
                }
                let reached = Arc::new(tokio::sync::Notify::new());
                let resume = Arc::new(tokio::sync::Notify::new());
                let mut pending = std::pin::pin!(PAUSE.scope(
                    vec![(Phase::AfterStaging, reached.clone(), resume.clone())],
                    operation.call(&store.registry, &store.key, ID),
                ));
                tokio::select! {
                    _ = reached.notified() => {},
                    result = pending.as_mut() => panic!("the link read did not pause: {result:?}"),
                }
                if archived {
                    moves::release_to_archive(
                        &backend,
                        &addr,
                        "fixture-cut",
                        "fixture-archive",
                        runtime.deployment(),
                    )
                    .await
                    .unwrap();
                } else {
                    moves::release(
                        &backend,
                        &addr,
                        "fixture-cut",
                        "fixture-holder",
                        Some("fixture-box"),
                        runtime.deployment(),
                    )
                    .await
                    .unwrap();
                }
                resume.notify_one();
                let reply = pending.await;
                if archived {
                    assert!(
                        matches!(reply, Err(ServeError::SessionArchived { archive }) if archive == "fixture-archive")
                    );
                } else {
                    assert!(
                        matches!(reply, Err(ServeError::SessionMoved { holder }) if holder.as_deref() == Some("fixture-box"))
                    );
                }
                if matches!(operation, Operation::Status) {
                    let send = route_fixture_send(&store, &store.registry, &store.key, ID).await;
                    if archived {
                        assert!(
                            matches!(send, Err(crate::registry::OpenError::SessionArchived { archive }) if archive == "fixture-archive")
                        );
                    } else {
                        assert!(
                            matches!(send, Err(crate::registry::OpenError::SessionMoved { holder }) if holder.as_deref() == Some("fixture-box"))
                        );
                    }
                }
            }
        }
    }
}

async fn upload_links_do_not_log_receipts(cipher: Cipher) {
    let store = side(Vec::new(), cipher).await;
    std::fs::write(origin(&store), ORIGIN).unwrap();
    let png = bytes_of(PNG);
    let marker = "PRIVATE-RECEIPT-TEXT";
    let malformed = json!({"tag": TAG, "sha256": marker, "bytes": png.len(), "mime": "image/jpeg"});
    let writer = plant(
        &store,
        &store.key,
        &core(),
        Acceptance::Direct,
        vec![malformed],
        inspect_media(&png, "").unwrap(),
        &png,
    )
    .await;
    let writer = seal_and_reopen(&store, writer).await;
    let (result, logs) =
        broca_test_support::capture_logs(Operation::Commit.call(&writer, &store.key, ID)).await;
    assert_upload_error(result, ID, "unknown_upload", None);
    assert!(logs
        .iter()
        .any(|log| log.message() == "refused a stored upload link"));
    assert!(logs.iter().any(
        |log| log.message() == "refused an upload request" && log.fields["error"].contains(ID)
    ));
    let logged = format!("{logs:?}");
    assert!(!logged.contains(TAG));
    assert!(!logged.contains(marker));
    assert!(!logged.contains(&digest(&png)));
}

async fn upload_links_do_not_cross_chat_parts(cipher: Cipher) {
    use broca_session_store::head::{EarlierPart, SessionBeginning, SessionStart};

    let store = side(Vec::new(), cipher).await;
    std::fs::write(origin(&store), ORIGIN).unwrap();
    let png = bytes_of(PNG);
    let reference = inspect_media(&png, "").unwrap();
    let mut first = plant(
        &store,
        &store.key,
        &core(),
        Acceptance::Direct,
        vec![entry(TAG, &png, "image/jpeg")],
        reference.clone(),
        &png,
    )
    .await;
    first
        .append(
            &cold_read::input(
                2,
                vec![ContentBlock::Text {
                    text: "cut here".into(),
                }],
            ),
            true,
        )
        .await
        .unwrap();
    first
        .seal_at_entry(2, &Default::default(), 1_000)
        .await
        .unwrap()
        .expect("the first message is sealed");
    let part = first
        .sealed_part()
        .await
        .unwrap()
        .expect("the first part has sealed media");
    first.close().await.unwrap();
    let runtime = store.registry.store_runtime().unwrap();
    let later = BindIdentity::new(&store.key.project_root, &store.key.harness, "later-part");
    let staged = Session::create(
        LocalBackend::new(store.dir.join("part-stage")),
        SessionAddr(broca_core::session_addr(&later)),
        crate::store_open::triple(&later),
        runtime.deployment(),
        false,
    )
    .await
    .unwrap();
    let mut writer = staged
        .stage_replacement(
            runtime.backend(StorageClass::Ordinary),
            1,
            Some(SessionBeginning {
                start: SessionStart {
                    first_ordinal: part.through.ordinal + 1,
                    tag_before: part.through.tag_checkpoint,
                },
                earlier: vec![EarlierPart {
                    store: "broca".into(),
                    part,
                }],
            }),
        )
        .await
        .unwrap();
    let Record::RunStart(mut start) = cold_read::start() else {
        unreachable!()
    };
    let owner = core();
    let broca_protocol::SendScope::Stamped(stamped) = head_scope(owner.clone()) else {
        unreachable!()
    };
    start.seeded = None;
    start.principal = Some(json!(owner));
    start.scope = Some(json!(stamped.scope));
    writer
        .append(&[Record::RunStart(start), end()], true)
        .await
        .unwrap();
    for operation in OPERATIONS {
        operation.assert_gone(
            operation.call(&store.registry, &later, ID).await,
            ID,
            "unknown_upload",
        );
    }
    let found = ServeHandler::media_read(
        &store.registry,
        &later,
        json!({"sha256": reference.sha256, "offset": 0, "length": 1}),
    )
    .await
    .unwrap();
    assert_eq!(
        found["data"],
        base64(&png[..1]),
        "ordinary media reads may use the earlier part"
    );
    writer.close().await.unwrap();
    assert_link_not_sendable(&store, &later).await;

    let other = BindIdentity::new(&store.key.project_root, &store.key.harness, "other-chat");
    let fork =
        crate::fork_answer::fork_session(&store.key, "fork-0123456789abcdef0123456789abcdef");
    for key in [other, fork] {
        plant(
            &store,
            &key,
            &core(),
            Acceptance::Direct,
            Vec::new(),
            reference.clone(),
            &png,
        )
        .await
        .close()
        .await
        .unwrap();
        for operation in OPERATIONS {
            operation.assert_gone(
                operation.call(&store.registry, &key, ID).await,
                ID,
                "unknown_upload",
            );
        }
        assert_link_not_sendable(&store, &key).await;
    }
}

async fn assert_link_not_sendable(store: &Side, key: &BindIdentity) {
    let runtime = store.registry.store_runtime().unwrap();
    let before = runtime.current_view(key).await.unwrap().unwrap().next_seq();
    for expiry in [None, Some(0)] {
        let metadata =
            expiry.map(|expires| staged_ref(store, &store.key, &bytes_of(PNG), expires, true));
        let outcome = route_fixture_send(store, &store.registry, key, ID)
            .await
            .unwrap();
        assert!(
            matches!(outcome, SendOutcome::Upload(ref error) if error.code == "unknown_upload" && error.subject == ID),
            "{outcome:?}"
        );
        if let Some(metadata) = metadata {
            std::fs::remove_file(metadata).unwrap();
        }
    }
    let view = runtime.current_view(key).await.unwrap().unwrap();
    assert_only_writer_reopened(&view, before).await;
}

async fn upload_links_hide_runtime_faults_after_authorization(cipher: Cipher) {
    use std::sync::atomic::Ordering::Relaxed;

    let store = side(Vec::new(), cipher).await;
    std::fs::write(origin(&store), ORIGIN).unwrap();
    let png = bytes_of(PNG);
    plant(
        &store,
        &store.key,
        &core(),
        Acceptance::Direct,
        vec![entry(TAG, &png, "image/jpeg")],
        inspect_media(&png, "").unwrap(),
        &png,
    )
    .await
    .close()
    .await
    .unwrap();
    let runtime = store.registry.store_runtime().unwrap();
    let opener = Arc::new(SwitchingOpener {
        slot: Arc::new(crate::store_open::StoreSlot::loaded(runtime.clone())),
        holder: std::sync::Mutex::new(runtime.clone()),
        move_checks: Default::default(),
        holder_error: Default::default(),
        move_error: Default::default(),
    });
    let registry = LineageRegistry::new(opener.clone());
    for operation in OPERATIONS {
        opener.holder_error.store(true, Relaxed);
        let denied = operation
            .call_as(&registry, &store.key, ID, &stranger())
            .await;
        assert!(
            matches!(denied, Err(ServeError::ScopeRefused(_))),
            "{denied:?}"
        );
        opener.holder_error.store(true, Relaxed);
        assert_upload_error(
            operation.call(&registry, &store.key, ID).await,
            ID,
            "upload_store_failed",
            None,
        );

        for fail_holder in [true, false] {
            let reached = Arc::new(tokio::sync::Notify::new());
            let resume = Arc::new(tokio::sync::Notify::new());
            let mut pending = std::pin::pin!(PAUSE.scope(
                vec![(Phase::AfterLink, reached.clone(), resume.clone())],
                operation.call(&registry, &store.key, ID),
            ));
            tokio::select! {
                _ = reached.notified() => {},
                result = pending.as_mut() => panic!("the first link result did not pause: {result:?}"),
            }
            if fail_holder {
                opener.holder_error.store(true, Relaxed);
            } else {
                runtime.settled_runs().forget_media(
                    &broca_core::session_addr(&store.key),
                    crate::store_status::ForgetMediaReason::Retention,
                );
                opener.move_error.store(true, Relaxed);
            }
            resume.notify_one();
            assert_upload_error(pending.await, ID, "upload_store_failed", None);
            assert!(!opener.holder_error.load(Relaxed));
            assert!(!opener.move_error.load(Relaxed));
        }
    }
}

async fn upload_links_refuse_a_damaged_cold_view(cipher: Cipher) {
    for operation in OPERATIONS {
        let store = side(Vec::new(), cipher).await;
        std::fs::write(origin(&store), ORIGIN).unwrap();
        let png = bytes_of(PNG);
        let writer = plant(
            &store,
            &store.key,
            &core(),
            Acceptance::Direct,
            vec![entry(TAG, &png, "image/jpeg")],
            inspect_media(&png, "").unwrap(),
            &png,
        )
        .await;
        let addr = writer.address().clone();
        let version = writer.position().version;
        writer.close().await.unwrap();
        let reached = Arc::new(tokio::sync::Notify::new());
        let resume = Arc::new(tokio::sync::Notify::new());
        let mut pending = std::pin::pin!(PAUSE.scope(
            vec![(Phase::AfterStaging, reached.clone(), resume.clone())],
            operation.call(&store.registry, &store.key, ID),
        ));
        tokio::select! {
            _ = reached.notified() => {},
            result = pending.as_mut() => panic!("authorization did not finish before staging: {result:?}"),
        }
        let runtime = store.registry.store_runtime().unwrap();
        runtime
            .backend(StorageClass::Ordinary)
            .write_head(&addr, b"unreadable head", Some(version), version + 1)
            .await
            .unwrap();
        resume.notify_one();
        assert_upload_error(pending.await, ID, "upload_store_failed", None);
        assert!(store.registry.open_handle(&store.key).is_none());
    }
}

use broca_records::session_storage::StorageClass;
use broca_session_store::backend::SessionBackend;

use super::*;

cipher_tests!(
    upload_acceptance_stays_in_its_chat_and_namespace,
    upload_acceptance_uses_another_verified_copy,
    upload_acceptance_depends_on_the_surviving_log,
);

async fn accepted(side: &Side, run: &str, upload: &Upload) {
    let reply = side.send(run, photo(run, &[&upload.id])).await;
    assert!(matches!(reply, SendOutcome::Active { .. }), "{reply:?}");
    side.idle().await;
}

async fn unknown(side: &Side, key: &BindIdentity, id: &str) {
    lifetime::assert_unknown(&side.registry, key, id).await;
}

async fn upload_acceptance_stays_in_its_chat_and_namespace(cipher: Cipher) {
    let mut store = Rendered::new(true, three_texts(), false, cipher).await;
    let original = Upload::staged(&store.side, PNG, "image/jpeg");
    let unused = Upload::staged(&store.side, PNG, "image/jpeg");
    accepted(&store.side, "origin chat", &original).await;
    original.remove_staging(&store.side);
    unused.remove_staging(&store.side);
    let key = store.side.key.clone();
    unknown(&store.side, &key, &unused.id).await;

    // The other chat really stores the same digest, but accepted a different upload ID.
    store.side.key = BindIdentity::new(&key.project_root, &key.harness, "other-chat");
    let other = Upload::staged(&store.side, PNG, "image/jpeg");
    accepted(&store.side, "other chat", &other).await;
    other.remove_staging(&store.side);
    other.assert_reader_replies(&store.side).await;
    unknown(&store.side, &store.side.key, &original.id).await;
    store.side.key = key;

    let machine = Rendered::new(true, three_texts(), false, cipher).await;
    let local = Upload::staged(&machine.side, PNG, "image/jpeg");
    accepted(&machine.side, "elsewhere", &local).await;
    let namespace = links::origin(&store.side);
    let original_origin = std::fs::read(&namespace).unwrap();
    let other_origin = std::fs::read(links::origin(&machine.side)).unwrap();
    assert_ne!(original_origin, other_origin);
    let before = receipts(&records(&store.side).await);
    assert!(matches!(before.as_slice(), [(_, Owner::Start, _)]));
    std::fs::write(&namespace, other_origin).unwrap();
    let store = store.restarted(true, three_texts()).await;
    assert_eq!(receipts(&records(&store.side).await), before);
    unknown(&store.side, &store.side.key, &original.id).await;
    std::fs::write(&namespace, original_origin).unwrap();
    original.assert_reader_replies(&store.side).await;

    // Replace the chat without changing its address or the machine's namespace.
    let runtime = store.side.registry.store_runtime().unwrap();
    let prior = runtime
        .current_view(&store.side.key)
        .await
        .unwrap()
        .unwrap();
    let addr = prior.address().clone();
    let version = prior.position().version;
    drop(prior);
    runtime
        .backend(StorageClass::Ordinary)
        .delete_session(&addr, version)
        .await
        .unwrap();
    runtime
        .settled_runs()
        .forget_media(&addr.0, crate::store_status::ForgetMediaReason::Retention);
    let replacement = Upload::staged(&store.side, PNG, "image/jpeg");
    accepted(&store.side, "replacement", &replacement).await;
    replacement.remove_staging(&store.side);
    replacement.assert_reader_replies(&store.side).await;
    unknown(&store.side, &store.side.key, &original.id).await;
}

async fn upload_acceptance_uses_another_verified_copy(cipher: Cipher) {
    let mut store = Rendered::new(true, three_texts(), true, cipher).await;
    use lifetime::{render_executor, RefuseAdmission};
    async fn refuse_at_placement(store: &mut Rendered, upload: &Upload, suffix: &str) {
        store.side.gate = Some(Arc::new(tokio::sync::Notify::new()));
        store.side.registry = registry_with_executor(
            &store.side.dir,
            Arc::new(RefuseAdmission(render_executor(store, three_texts()))),
            None,
            store.side.cipher,
        )
        .await;
        let busy = format!("busy-{suffix}");
        assert!(matches!(
            store.side.send(&busy, text("wait here")).await,
            SendOutcome::Active { .. }
        ));
        let run = format!("refuse-admission-{suffix}");
        let reply = store.side.send(&run, photo(&run, &[&upload.id])).await;
        let SendOutcome::Pending { submission_id, .. } = reply else {
            panic!("expected a queue acceptance for {run}: {reply:?}");
        };
        store.side.release_to_idle().await;
        assert!(records(&store.side).await.iter().any(|(_, row)| matches!(row,
            Record::Retraction(end) if end.submission_id == submission_id.0 && end.failure.is_some())));
    }
    let upload = Upload::staged(&store.side, PNG, "image/jpeg");
    // Refusal retains the acceptance and its bytes, but leaves no placed message that could
    // keep the first alias in the conversation window after seal.
    refuse_at_placement(&mut store, &upload, "first").await;
    upload.remove_staging(&store.side);
    let mut store = lifetime::sealed(store).await;
    let second = Upload::staged(&store.side, PNG, "image/gif");
    refuse_at_placement(&mut store, &second, "second").await;
    second.remove_staging(&store.side);
    let store = store.restarted(true, three_texts()).await;
    let runtime = store.side.registry.store_runtime().unwrap();
    let view = runtime
        .current_view(&store.side.key)
        .await
        .unwrap()
        .unwrap();
    let sha256 = digest(&upload.bytes);
    let copies = view.stored_media_copies(&sha256).await.unwrap();
    assert_eq!(copies.len(), 2);
    let preferred = view
        .open_log_medium(&sha256)
        .unwrap()
        .stored_object()
        .unwrap();
    assert!(copies.iter().any(|copy| copy.object == preferred));
    drop(view);
    std::fs::remove_file(links::object_file(&store.side, preferred.seq)).unwrap();
    upload.assert_reader_replies(&store.side).await;

    // The fallback is usable in a real send; the preferred alias remains missing.
    accepted(&store.side, "fallback image", &upload).await;
    assert_rendered(&store, "fallback image", &[&upload]);
    let store = store.restarted(true, three_texts()).await;
    let mut paths = Vec::new();
    media_files(&store.side.dir, &mut paths);
    assert!(!paths.is_empty());
    for path in paths {
        std::fs::remove_file(path).unwrap();
    }
    let before = store.sent();
    let prior = receipts(&records(&store.side).await);
    let reply = store
        .side
        .send(
            "no-copy",
            photo("must not send a caption alone", &[&upload.id]),
        )
        .await;
    assert!(
        matches!(reply, SendOutcome::Upload(error) if error.code == "upload_gone" && error.subject == upload.id)
    );
    assert_eq!(store.sent(), before);
    assert_eq!(receipts(&records(&store.side).await), prior);
}

async fn upload_acceptance_depends_on_the_surviving_log(cipher: Cipher) {
    use super::super::crash_cuts::{boundaries, snapshot};

    let store = Rendered::new(true, three_texts(), false, cipher).await;
    let keeps = Upload::staged(&store.side, PNG, "image/png");
    let loses = Upload::staged(&store.side, PNG, "image/jpeg");
    accepted(&store.side, "kept", &keeps).await;
    let key = &store.side.key;
    let (path, _) = boundaries(&store.side.dir, key, cipher).await;
    let before = std::fs::metadata(store.side.dir.join(&path)).unwrap().len();
    accepted(&store.side, "lost", &loses).await;
    let (after_path, _) = boundaries(&store.side.dir, key, cipher).await;
    assert_eq!(after_path, path, "both sends are in the same WAL");
    keeps.remove_staging(&store.side);
    loses.remove_staging(&store.side);
    keeps.assert_reader_replies(&store.side).await;
    loses.assert_reader_replies(&store.side).await;

    let crash = snapshot(&store.side.dir);
    let log = std::fs::OpenOptions::new()
        .write(true)
        .open(crash.0.join(path))
        .unwrap();
    assert!(log.metadata().unwrap().len() > before);
    log.set_len(before).unwrap();
    drop(log);
    let cold = registry(
        &crash.0,
        None,
        three_texts(),
        None,
        &Sent::default(),
        None,
        cipher,
    )
    .await;
    for op in links::OPERATIONS {
        op.assert_linked(
            op.call(&cold, key, &keeps.id).await,
            &keeps.id,
            &keeps.bytes,
            keeps.mime,
        );
    }
    lifetime::assert_unknown(&cold, key, &loses.id).await;
}

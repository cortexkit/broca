use super::*;

const ARRIVAL: &str = "dddddddddddddddddddddddddddddddd";
const LOCAL_MESSAGE: &str = "real local work after restoring the old backup";

#[derive(Clone, Copy, Debug)]
enum Backup {
    Unused,
    LedgerOnly,
    WrittenHere,
    MidMove,
    OccupiedAbortVersion,
}

fn occupied_abort_version(working: &Path, addr: &SessionAddr) {
    let class = class_root(working);
    let backend = LocalBackend::new(&class);
    let (_, version) = backend.read_stored_head(addr).unwrap().unwrap();
    let next = version.checked_add(1).unwrap();
    let versions = class.join("heads").join(&addr.0).join("v");
    let path = versions.join(next.to_string());
    assert!(!path.exists());
    std::fs::write(path, b"occupied; not an authenticated head").unwrap();
    assert!(backend.head_versions(addr).unwrap().contains(&next));
}

async fn compare(cipher: Cipher, case: Backup) {
    let key = || replacement_key(cipher);
    let door = Arc::new(FakeDoor::default());
    let source = rig(root("arrival-source"), door.clone(), key()).await;
    let receiver = rig(root("arrival-move-to"), door.clone(), key()).await;
    let session = chat("backup-arrival");
    let addr = address(&session);
    seed(&source, &session, true).await;

    let backup = root("arrival-backup");
    let during = matches!(case, Backup::MidMove | Backup::OccupiedAbortVersion);
    if !during {
        copy_durable(&source.root, &backup);
        assert_eq!(
            residence(&backup, &addr, &key()).await,
            Residence::Local(())
        );
    }
    let mut origin = Wire::new(&source, entorhinal(), true).await;
    let mut moved_to = Wire::new(&receiver, entorhinal(), true).await;
    let first = source.params(CUT, std::slice::from_ref(&session));
    origin.call("prepare", first.clone()).await.unwrap();
    if during {
        copy_durable(&source.root, &backup);
        assert_eq!(
            residence(&backup, &addr, &key()).await,
            Residence::Moving(CUT.into()),
        );
    }
    let working = root("arrival-working");
    copy_durable(&backup, &working);
    if matches!(case, Backup::OccupiedAbortVersion) {
        occupied_abort_version(&working, &addr);
    }
    let working_before = snapshot(&class_root(&working));
    let backup_before = snapshot(&backup);
    let (prepared, completed) = prepare_copy(&working, &addr, key()).await;
    assert_eq!(snapshot(&backup), backup_before);
    let outcome = prepared.chats[&addr].outcome;
    if matches!(case, Backup::OccupiedAbortVersion) {
        assert_eq!(outcome, Outcome::Fenced);
        assert_eq!(snapshot(&class_root(&working)), working_before);
    }
    if matches!(outcome, Outcome::Fenced) {
        assert!(during);
        assert!(completed.is_empty());
        assert_eq!(
            residence(&working, &addr, &key()).await,
            Residence::Moving(CUT.into())
        );
    } else {
        assert!(matches!(outcome, Outcome::Kept { .. }));
        assert_eq!(completed, std::slice::from_ref(&addr));
        assert_eq!(
            residence(&working, &address(&session), &key()).await,
            Residence::Local(())
        );
    }

    // Complete the original move, then make a new incoming cut from its new home.
    origin.call("export", first.clone()).await.unwrap();
    door.seal(CUT);
    moved_to.call("import", first.clone()).await.unwrap();
    moved_to.call("activate", first.clone()).await.unwrap();
    origin
        .call(
            "release",
            json!({"cutId": CUT, "refs": first["refs"], "holder": "laptop"}),
        )
        .await
        .unwrap();
    assert!(matches!(
        residence(&source.root, &address(&session), &key()).await,
        Residence::Moved(_)
    ));
    receiver.extend(&session).await;

    if matches!(case, Backup::LedgerOnly) {
        let replacement = rig(working.clone(), door.clone(), key()).await;
        replacement.extend(&session).await;
    }
    if matches!(case, Backup::WrittenHere) {
        let mut writer = calls::restart(working.clone(), &session, cipher).await;
        calls::send_after_restart(&mut writer, &session, LOCAL_MESSAGE).await;
        assert!(writer.registry().stop_and_seal().await);
    }
    let replacement = rig(working, door.clone(), key()).await;
    if matches!(case, Backup::WrittenHere) {
        // A separate store and wire reopen the file; a successful send acknowledgement is not proof.
        let mut reader = Wire::new(&replacement, Value::Null, false).await;
        reader.bind_session(&session).await;
        let page = reader.management("session.read", json!({})).await.unwrap();
        assert!(page["messages"].as_array().unwrap().iter().any(|entry| {
            let message = &entry["message"];
            message["role"] == "user" && message["content"][0]["text"] == LOCAL_MESSAGE
        }));
    }
    let mut here = Wire::new(&replacement, entorhinal(), true).await;
    let incoming = receiver.params(ARRIVAL, std::slice::from_ref(&session));
    moved_to.call("prepare", incoming.clone()).await.unwrap();
    moved_to.call("export", incoming.clone()).await.unwrap();
    door.seal(ARRIVAL);

    let stream = contract::stream_ref(
        incoming["refs"][0]["ref_kind"].as_str().unwrap(),
        incoming["refs"][0]["ref"].as_str().unwrap(),
    );
    let local = || StorageClass::ALL.map(|class| snapshot(&class.store_root(&replacement.root)));
    let incoming_files = || snapshot(&class_root(&receiver.root));
    let sealed = || door.sealed_at(ARRIVAL, &stream);
    let stage = || snapshot(&replacement.staged(ARRIVAL, &session));
    let before = (local(), incoming_files(), sealed(), stage());
    assert!(!replacement.stored(&session).is_empty());
    assert!(!before.2.is_empty());
    assert_eq!(
        before.3, None,
        "there is no staged session before either operation"
    );

    let diverged = here.call("diverged", incoming.clone()).await;
    let after_diverged = (local(), incoming_files(), sealed(), stage());
    let import = here.call("import", incoming.clone()).await;
    let after_import = (local(), incoming_files(), sealed(), stage());
    println!(
        "cipher={cipher:?} case={case:?} preparation={outcome:?} diverged={} import={}",
        json!(diverged),
        json!(import),
    );
    assert!(
        before == after_diverged,
        "diverged changed a stored or staged copy"
    );
    let state = &diverged.as_ref().unwrap()["refs"][0]["state"];
    if matches!(case, Backup::Unused | Backup::MidMove) {
        assert_eq!(state, "at_cut");
        import.unwrap();
        assert!(
            before.0 == after_import.0 && before.1 == after_import.1 && before.2 == after_import.2
        );
        assert!(after_import.3.is_some());
        here.call("activate", incoming).await.unwrap();
        let current = view(&replacement.root, &session, &key()).await;
        let sent = view(&receiver.root, &session, &key()).await;
        assert_eq!(current.next_seq(), sent.next_seq());
        assert!(restore_boundaries(&current).await.is_empty());
        assert_eq!(
            residence(&replacement.root, &addr, &key()).await,
            Residence::Local(())
        );
        assert!(before.1 == incoming_files() && before.2 == sealed());
    } else {
        assert_eq!(state, if during { "unknown" } else { "advanced" });
        let refusal = serde_json::to_value(import.unwrap_err()).unwrap();
        assert_eq!(
            refusal["code"],
            if during { "busy" } else { "local_advanced" }
        );
        assert!(
            before == after_import,
            "a refused import changed a stored or staged copy"
        );
    }
    assert_eq!(snapshot(&backup), backup_before);
}

async fn compare_controls(cipher: Cipher) {
    for case in [
        Backup::Unused,
        Backup::LedgerOnly,
        Backup::WrittenHere,
        Backup::MidMove,
        Backup::OccupiedAbortVersion,
    ] {
        compare(cipher, case).await;
    }
}

#[tokio::test]
async fn private_plain_arrival_comparisons() {
    compare_controls(Cipher::None).await;
}

#[tokio::test]
async fn private_encrypted_arrival_comparisons() {
    compare_controls(Cipher::XChaCha20Poly1305).await;
}

use super::*;
use broca_module::cut_state::{CutState, CutStore};
use broca_store::session_folder::{FolderHistory, FolderIdentity, FolderRead, FolderWrite};
use rusqlite::Connection;

fn writer(rig: &Rig) -> Connection {
    Connection::open(rig.root.join("run-index.db")).unwrap()
}

fn intent(rig: &Rig) -> Option<String> {
    let path = CutStore::new(&rig.root).path(CUT);
    let state: CutState = broca_records::move_fence::read_json(&path)
        .unwrap()
        .unwrap();
    state.intent.map(|intent| intent.op)
}

fn head(rig: &Rig, bind: &BindIdentity) -> Option<Vec<u8>> {
    LocalBackend::new(StorageClass::Durable.store_root(&rig.root))
        .read_stored_head(&SessionAddr(broca_core::session_addr(bind)))
        .unwrap()
        .map(|(bytes, _)| bytes)
}

fn retired(rig: &Rig, identity: &FolderIdentity) {
    let FolderRead::Present(row) = folder_evidence::read(rig, identity) else {
        panic!("expected retired evidence");
    };
    assert_eq!(row.value.minimum_epoch, 17);
    assert_eq!(row.value.history, FolderHistory::Had);
    assert!(row.value.stamp.is_none());
}

async fn exported(rig: &Rig, chats: &[BindIdentity]) -> (Wire, Value) {
    for chat in chats {
        seed(rig, chat, true).await;
    }
    let params = rig.params(CUT, chats);
    let mut mover = Wire::new(rig, entorhinal(), true).await;
    mover.call("prepare", params.clone()).await.unwrap();
    mover.call("export", params.clone()).await.unwrap();
    rig.door.seal(CUT);
    (mover, params)
}

#[tokio::test]
async fn folder_retirement_malformed_second_chat_leaves_each_cut_pending_and_replays() {
    for (op, boot) in [
        ("release", false),
        ("activate", false),
        ("release", true),
        ("activate", true),
    ] {
        let door = Arc::new(FakeDoor::default());
        let source = Rig::new("folder-malformed-source", door.clone()).await;
        let chats = [source.session("first"), source.session("second")];
        let (from, mut params) = exported(&source, &chats).await;
        let (rig, mut mover) = if op == "release" {
            params["holder"] = json!("receiver");
            (source, from)
        } else {
            let receiver = Rig::new("folder-malformed-receiver", door).await;
            let mut to = Wire::new(&receiver, entorhinal(), true).await;
            to.call("import", params.clone()).await.unwrap();
            (receiver, to)
        };
        assert!(!rig
            .index
            .check_copy(&rig.root.join("run-index.db"))
            .unwrap());
        let unrelated = rig.session("unrelated");
        seed(&rig, &unrelated, true).await;
        let other = folder_evidence::plant(&rig, &unrelated);
        let other_before = folder_evidence::read(&rig, &other);
        let first = folder_evidence::plant(&rig, &chats[0]);
        let second = folder_evidence::plant(&rig, &chats[1]);
        let second_addr = broca_core::session_addr(&chats[1]);
        writer(&rig)
            .execute(
                "UPDATE session_folder_observations SET stamp_epoch = x'ffee' WHERE address = ?1",
                [&second_addr],
            )
            .unwrap();
        let first_before = head(&rig, &chats[0]);
        let second_before = head(&rig, &chats[1]);

        let refused = mover.call(op, params.clone()).await.unwrap_err();
        let operation = if op == "release" {
            contract::Op::Release
        } else {
            contract::Op::Activate
        };
        let (code, detail) = if contract::errors::may_refuse(
            operation,
            &contract::errors::RefusalCode::ParticipantFailed,
        ) {
            (
                "participant_failed",
                json!({"reason":"folder_observation_retirement_refused"}),
            )
        } else {
            ("unavailable", Value::Null)
        };
        assert_eq!(refused["code"], code);
        assert_eq!(refused["detail"], detail);
        assert_eq!(
            refused["message"],
            "Folder observation does not permit retirement."
        );
        assert_ne!(head(&rig, &chats[0]), first_before);
        assert_eq!(head(&rig, &chats[1]), second_before);
        assert_eq!(folder_evidence::read(&rig, &first), FolderRead::Absent);
        assert_eq!(folder_evidence::read(&rig, &second), FolderRead::Unreadable);
        assert_eq!(intent(&rig).as_deref(), Some(op));
        let mut abort = params.clone();
        abort.as_object_mut().unwrap().remove("holder");
        let refused_abort = mover.call("abort", abort).await.unwrap_err();
        assert_eq!(refused_abort["message"], "another cut operation is pending");
        assert_eq!(intent(&rig).as_deref(), Some(op));

        let clear = |rig: &Rig| {
            assert!(matches!(
                rig.index
                    .invalidate_folder_observation(&second_addr, &chats[1]),
                Ok(FolderWrite::Applied(_))
            ));
        };
        let rig = if boot {
            drop(mover);
            let rig = rig.reopen().await;
            assert!(!rig
                .index
                .check_copy(&rig.root.join("run-index.db"))
                .unwrap());
            rig.service.reconcile_boot().await.unwrap();
            assert_eq!(head(&rig, &chats[1]), second_before);
            assert_eq!(intent(&rig).as_deref(), Some(op));
            let mut reader = Wire::new(&rig, Value::Null, false).await;
            reader.bind_session(&unrelated).await;
            reader.management("session.read", json!({})).await.unwrap();
            clear(&rig);
            let rig = rig.reopen().await;
            assert!(!rig
                .index
                .check_copy(&rig.root.join("run-index.db"))
                .unwrap());
            rig.service.reconcile_boot().await.unwrap();
            rig
        } else {
            clear(&rig);
            mover.call(op, params).await.unwrap();
            rig
        };
        assert!(intent(&rig).is_none());
        assert_ne!(head(&rig, &chats[1]), second_before);
        assert_eq!(folder_evidence::read(&rig, &second), FolderRead::Absent);
        assert_eq!(folder_evidence::read(&rig, &other), other_before);
    }
}

#[tokio::test]
async fn folder_retirement_storage_refusals_do_not_change_either_head() {
    let door = Arc::new(FakeDoor::default());
    let source = Rig::new("folder-storage-source", door.clone()).await;
    let chat = source.session("chat");
    let (mut from, params) = exported(&source, std::slice::from_ref(&chat)).await;
    let release = json!({"cutId": CUT, "refs": params["refs"], "holder": "receiver"});
    let db = writer(&source);
    assert!(!db.query_row("SELECT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'session_folder_observations')", [], |row| row.get::<_, bool>(0)).unwrap());
    db.execute_batch("BEGIN IMMEDIATE").unwrap();
    let before = head(&source, &chat);
    let error = assert_code(from.call("release", release.clone()).await, "unavailable");
    assert_eq!(
        error["message"],
        "Folder observation retirement could not be stored."
    );
    assert_eq!(error["detail"], Value::Null);
    assert_eq!(head(&source, &chat), before);
    db.execute_batch("ROLLBACK").unwrap();
    from.call("release", release).await.unwrap();

    let receiver = Rig::new("folder-storage-receiver", door).await;
    let mut to = Wire::new(&receiver, entorhinal(), true).await;
    to.call("import", params.clone()).await.unwrap();
    let identity = folder_evidence::plant(&receiver, &chat);
    let before = folder_evidence::read(&receiver, &identity);
    let db = writer(&receiver);
    db.execute_batch("CREATE TRIGGER reject_update BEFORE UPDATE ON session_folder_observations BEGIN SELECT RAISE(ABORT, 'synthetic secret from SQLite'); END;").unwrap();
    let error = assert_code(to.call("activate", params.clone()).await, "unavailable");
    assert_eq!(
        error["message"],
        "Folder observation retirement could not be stored."
    );
    assert_eq!(error["detail"], Value::Null);
    assert!(head(&receiver, &chat).is_none());
    assert_eq!(folder_evidence::read(&receiver, &identity), before);
    db.execute_batch("DROP TRIGGER reject_update").unwrap();
    to.call("activate", params).await.unwrap();
    assert_eq!(
        folder_evidence::read(&receiver, &identity),
        FolderRead::Absent
    );
}

#[tokio::test]
async fn folder_retirement_final_delete_failure_does_not_fail_a_move() {
    let door = Arc::new(FakeDoor::default());
    let source = Rig::new("folder-cleanup-source", door.clone()).await;
    let receiver = Rig::new("folder-cleanup-receiver", door).await;
    let chat = source.session("chat");
    let (mut from, params) = exported(&source, std::slice::from_ref(&chat)).await;
    let release = json!({"cutId": CUT, "refs": params["refs"], "holder": "receiver"});
    let mut to = Wire::new(&receiver, entorhinal(), true).await;
    to.call("import", params.clone()).await.unwrap();
    let source_row = folder_evidence::plant(&source, &chat);
    let receiver_row = folder_evidence::plant(&receiver, &chat);
    for rig in [&source, &receiver] {
        writer(rig).execute_batch("CREATE TRIGGER reject_delete BEFORE DELETE ON session_folder_observations BEGIN SELECT RAISE(ABORT, 'synthetic secret from SQLite'); END;").unwrap();
        let summary = rig
            .root
            .join("restart-cache/sealed-summaries")
            .join(broca_core::session_addr(&chat));
        broca_owner_only::create_dir_all(summary.parent().unwrap()).unwrap();
        std::fs::write(summary, b"summary").unwrap();
    }
    let source_before = head(&source, &chat);
    from.call("release", release).await.unwrap();
    assert_ne!(head(&source, &chat), source_before);
    to.call("activate", params).await.unwrap();
    assert!(head(&receiver, &chat).is_some());
    assert!(source.fence(&chat).with_extension("moved").exists());
    assert!(!source.fence(&chat).with_extension("moving").exists());
    receiver.registry.check_move(&chat, true).unwrap();
    for (rig, row) in [(&source, &source_row), (&receiver, &receiver_row)] {
        assert!(intent(rig).is_none());
        assert!(!rig
            .root
            .join("restart-cache/sealed-summaries")
            .join(broca_core::session_addr(&chat))
            .exists());
        retired(rig, row);
    }
}

#[cfg(feature = "test-clock")]
#[tokio::test]
async fn folder_retirement_uncertain_head_rename_evicts_media_and_replays() {
    let door = Arc::new(FakeDoor::default());
    let source = Rig::new("folder-sync-source", door.clone()).await;
    let receiver = Rig::new("folder-sync-receiver", door.clone()).await;
    let chat = source.session("chat");
    let (_, params) = exported(&source, std::slice::from_ref(&chat)).await;
    let mut to = Wire::new(&receiver, entorhinal(), true).await;
    to.call("import", params.clone()).await.unwrap();

    // Warm media from an exact copy of the incoming head, keeping the real import's staged
    // files in place so activation still takes the rename branch.
    let addr = SessionAddr(broca_core::session_addr(&chat));
    let runtime = receiver.registry.store_runtime().unwrap();
    let stream = door
        .streams
        .lock()
        .unwrap()
        .values()
        .next()
        .unwrap()
        .clone();
    let export = moves::Export::decode(
        moves::last_export(&stream).unwrap(),
        &addr,
        runtime.deployment(),
    )
    .unwrap();
    let staged = receiver.root.join("warm-media-fixture");
    let store = StorageClass::Durable.store_root(&receiver.root);
    export
        .stage(&staged, &addr, runtime.deployment())
        .await
        .unwrap();
    export
        .activate(&staged, &store, &addr, runtime.deployment(), &receiver.root)
        .unwrap();
    media_miss(&receiver, &chat).await;
    assert_eq!(
        receiver
            .registry
            .memory_report()
            .await
            .media_indices
            .unwrap()
            .entries,
        1
    );
    drop(runtime);

    let identity = folder_evidence::plant(&receiver, &chat);
    moves::stops::fail_next_head_sync(&receiver.root);
    let error = assert_code(to.call("activate", params.clone()).await, "unavailable");
    assert!(
        error["message"]
            .as_str()
            .unwrap()
            .contains("activated head directory sync failed"),
        "{error}"
    );
    assert!(head(&receiver, &chat).is_some());
    assert_eq!(
        receiver
            .registry
            .memory_report()
            .await
            .media_indices
            .unwrap()
            .entries,
        0
    );
    assert_eq!(intent(&receiver).as_deref(), Some("activate"));
    retired(&receiver, &identity);
    drop(to);
    let root = receiver.root.clone();
    drop(receiver);

    let receiver = rig(root, door, deployment_key()).await;
    retired(&receiver, &identity);
    let mut to = Wire::new(&receiver, entorhinal(), true).await;
    to.call("activate", params).await.unwrap();
    assert!(intent(&receiver).is_none());
    assert_eq!(
        folder_evidence::read(&receiver, &identity),
        FolderRead::Absent
    );
}

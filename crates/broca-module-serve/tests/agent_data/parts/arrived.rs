//! What a computer does with the parts of a chat that came to it.
use super::source::deletes;
#[cfg(feature = "test-clock")]
use super::whole::{carry, known};
use super::*;
use broca_session_store::record::{Retention, RetentionEvent};
use cortexkit_role_llm_runner::session_retention::{Keep, RetentionPolicy};

#[tokio::test]
async fn an_arriving_part_is_left_in_the_history_of_its_arriving_head() {
    use broca_session_store::{backend::SessionBackend, codec::Id128, head, keys::Cipher};

    for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
        for history in [None, Some(Id128([46; 16]))] {
            let door = Arc::new(FakeDoor::default());
            let source = rig(
                root("part-history-source"),
                door.clone(),
                deployment_key().creating(cipher),
            )
            .await;
            let target = rig(
                root("part-history-target"),
                door.clone(),
                deployment_key().creating(cipher),
            )
            .await;
            let chat = switched_once(&source).await;
            let address = addr(&chat.lived);
            let history_hex = history.map(|id| hex(&id.0));
            let legacy = left::read_left(&source.root, &address.0).unwrap().unwrap();
            let mark = legacy.with_history(history_hex.as_deref());
            if history.is_some() {
                let backend = store(&source);
                let deployment = deployment_key();
                let (stored, version) = backend.read_stored_head(&address).unwrap().unwrap();
                let (mut head, encryption) = head::open(&stored, &deployment).unwrap();
                head.history_identity = history;
                let feature = broca_records::floor::REPLACED_HISTORY_FEATURE;
                head.features.push(feature.into());
                head.features.sort_unstable();
                backend.require_features(&[feature]).unwrap();
                backend
                    .write_head(
                        &address,
                        &head::seal(&head, &encryption),
                        Some(version),
                        version + 1,
                    )
                    .await
                    .unwrap();
                left::remove_left(&source.root, &address.0).unwrap();
                left::write_left(&source.root, &address.0, &mark).unwrap();
            }
            let runtime = source.registry.store_runtime().unwrap();
            let refs = [part_ref(&chat.lived), session_ref(&chat.now)];
            for (reference, session) in refs.iter().zip([&chat.lived, &chat.now]) {
                let bytes = part::export(&runtime, session).await.unwrap();
                door.plant(
                    BACK,
                    &contract::stream_ref(&reference.ref_kind, &reference.r#ref),
                    bytes,
                );
            }
            let params = json!({"cutId": BACK, "refs": refs});
            let mut receiver = Wire::new(&target, entorhinal(), true).await;
            receiver.call("import", params.clone()).await.unwrap();
            receiver.call("activate", params).await.unwrap();
            assert_eq!(
                left::read_history(&target.root, &address.0, history_hex.as_deref()).unwrap(),
                Some(mark)
            );
            assert_eq!(
                left::left_path(&target.root, &address.0).exists(),
                history.is_none()
            );
            assert!(matches!(
                target.registry.check_move(&chat.lived, false),
                Err(OpenError::SessionLeft)
            ));
        }
    }
}

/// An older copy of a session, from before its chat went on in another one, doesn't start it
/// again where it was left.
#[tokio::test]
async fn an_older_copy_does_not_start_a_session_that_was_left_here() {
    let chat = switched("part-older-copy").await;
    let named = session_ref(&chat.lived);
    let older = chat.door.sealed_at(CUT, &named.r#ref);
    chat.door.plant(BACK, &named.r#ref, older);
    let kept = || {
        let mark = left::read_left(&chat.away.root, &addr(&chat.lived).0).unwrap();
        (chat.away.stored(&chat.lived), mark)
    };
    let before = kept();
    assert!(before.1.is_some());
    let mut to = Wire::new(&chat.away, entorhinal(), true).await;
    let params = json!({"cutId": BACK, "refs": [named]});
    let refusal = assert_code(to.call("import", params).await, "participant_failed");
    assert_eq!(refusal["detail"]["reason"], "sealed_history_not_carried");
    assert_eq!(kept(), before);
    assert!(!chat.away.staged(BACK, &chat.lived).exists());
}

/// A part never runs and never comes due, whatever its own records say of recovery, routing or
/// how long it is kept.
#[tokio::test]
async fn a_part_that_arrived_waits_for_nothing() {
    let chat = switched("part-waits-for-nothing").await;
    // Its first send asked for it to be kept for a day.
    let policy = RetentionPolicy::new(Keep::days(1), 0, true, false);
    let policy = Record::Retention(Retention {
        event: RetentionEvent::Set,
        at_ms: 1,
        policy: Some(serde_json::to_value(policy).unwrap()),
    });
    for session in [&chat.lived, &chat.between, &chat.now] {
        let mut writer = open(&chat.away, session).await;
        writer
            .append(std::slice::from_ref(&policy), true)
            .await
            .unwrap();
        writer.close().await.unwrap();
    }
    let params = chat.seal().await;
    let home = &chat.home;
    let mut to = Wire::new(home, entorhinal(), true).await;
    to.call("import", params.clone()).await.unwrap();
    to.call("activate", params).await.unwrap();
    let marks = |session: &BindIdentity| -> Vec<&str> {
        let root = StorageClass::Durable.store_root(&home.root);
        let named = |kind: &&str| root.join(kind).join(addr(session).0).exists();
        ["recovery-candidates", "moved-here", "retained"]
            .into_iter()
            .filter(named)
            .collect()
    };
    assert_eq!(
        marks(&chat.now),
        ["recovery-candidates", "moved-here", "retained"]
    );
    deletes(home);
    for session in [&chat.lived, &chat.between] {
        assert_eq!(marks(session), Vec::<&str>::new());
    }
    let before = [&chat.lived, &chat.between].map(|session| home.stored(session));
    // The chat itself comes due by that policy, and is all that does.
    assert_eq!(home.registry.sweep_once(u64::MAX / 2).await.unwrap(), 1);
    assert!(!holds(home, &chat.now));
    let after = [&chat.lived, &chat.between].map(|session| home.stored(session));
    assert_eq!(after, before);
}

/// A session stays in the storage root it was created in, on every computer. So one that is here
/// in another root is another session or damage. Taking the part in as well would leave a session
/// with a head in each of two roots, which nothing opens any more.
#[tokio::test]
async fn a_part_in_another_storage_root_is_refused() {
    let chat = switched("part-other-root").await;
    let params = chat.seal().await;
    let only = json!({"cutId": BACK, "refs": [params["refs"][1]]});
    keep_in(&chat.home, &chat.lived, StorageClass::Ordinary);
    assert_differs(&refused(&chat, &only, "participant_failed").await);
}

/// While a move from here still copies the part, no other one puts anything in its place.
#[tokio::test]
async fn a_part_that_another_move_copies_from_here_is_not_replaced() {
    let chat = switched("part-comes-while-held").await;
    let home = &chat.home;
    chat.seal().await;
    let mut wire = Wire::new(home, entorhinal(), true).await;
    let only = |cut: &str| json!({"cutId": cut, "refs": [part_ref(&chat.lived)]});
    wire.call("import", only(BACK)).await.unwrap();
    wire.call("activate", only(BACK)).await.unwrap();

    // The same part comes from a computer where another chat kept it.
    let stream = stream_of(&chat, &chat.lived);
    let again = "11112222333344441111222233334444";
    chat.door
        .plant(again, &stream, chat.door.sealed_at(BACK, &stream));
    let before = home.stored(&chat.lived);
    let staged = home.staged(again, &chat.lived);
    for (op, leaving) in [
        ("import", "55556666777788885555666677778888"),
        ("activate", "9999aaaabbbbcccc9999aaaabbbbcccc"),
    ] {
        wire.call("prepare", only(leaving)).await.unwrap();
        let refusal = assert_code(wire.call(op, only(again)).await, "busy");
        let named = &refusal["detail"]["refs"][0];
        assert_eq!(named["reason_code"], "moving", "{op}");
        assert_eq!(named["ref_kind"], "broca-sealed-part", "{op}");
        assert_eq!(staged.exists(), op == "activate");
        assert_eq!(home.stored(&chat.lived), before, "{op}");
        wire.call("abort", only(leaving)).await.unwrap();
        wire.call(op, only(again)).await.unwrap();
    }
}

#[tokio::test]
async fn folder_retirement_guards_a_part_before_finishing_the_previous_deletion() {
    use broca_store::session_folder::FolderRead;

    let chat = switched("folder-retirement-part").await;
    chat.seal().await;
    let rig = &chat.home;
    let session = &chat.lived;
    let mut mover = Wire::new(rig, entorhinal(), true).await;
    let request = json!({"cutId": BACK, "refs": [part_ref(session)]});
    mover.call("import", request.clone()).await.unwrap();
    let evidence = folder_evidence::plant(rig, session);
    let before = folder_evidence::read(rig, &evidence);
    // The part arrives in the durable root, but an interrupted deletion in any root has
    // to finish before publishing the new head.
    let deleting = StorageClass::Ephemeral
        .store_root(&rig.root)
        .join("heads")
        .join(addr(session).0)
        .join("head.deleting");
    broca_owner_only::create_dir_all(deleting.parent().unwrap()).unwrap();
    std::fs::write(&deleting, b"unfinished deletion").unwrap();
    let db = rusqlite::Connection::open(rig.root.join("run-index.db")).unwrap();
    db.execute_batch("CREATE TRIGGER reject_update BEFORE UPDATE ON session_folder_observations BEGIN SELECT RAISE(ABORT, 'synthetic rejected update'); END;").unwrap();

    let error = assert_code(mover.call("activate", request.clone()).await, "unavailable");
    assert_eq!(
        error["message"],
        "Folder observation retirement could not be stored."
    );
    assert_eq!(folder_evidence::read(rig, &evidence), before);
    assert!(deleting.is_file());

    db.execute_batch("DROP TRIGGER reject_update").unwrap();
    mover.call("activate", request).await.unwrap();
    assert!(!deleting.exists());
    assert!(holds(rig, session));
    assert_eq!(folder_evidence::read(rig, &evidence), FolderRead::Absent);
}

/// A chat whose third part is in the store of another module, and that part.
#[cfg(feature = "test-clock")]
async fn with_their_part(chat: &Switched) -> (BindIdentity, EarlierPart) {
    let away = &chat.away;
    let start = first_start(&open(away, &chat.lived).await).await;
    // Written here like any session, and then moved to where the other module keeps its own.
    let theirs = away.session("theirs");
    go_on(away, &theirs, &chat.parts).await;
    for text in ["seventh", "eighth", "ninth"] {
        say(away, &theirs, &start, text, false).await;
    }
    let mut part = leave(away, &theirs).await;
    part.store = THEIR_STORE.into();
    let own = StorageClass::Durable.store_root(&away.root);
    for (path, bytes) in away.stored(&theirs) {
        let to = away
            .root
            .join(THEIR_STORE)
            .join(path.strip_prefix(&own).unwrap());
        std::fs::create_dir_all(to.parent().unwrap()).unwrap();
        std::fs::write(to, bytes).unwrap();
        std::fs::remove_file(path).unwrap();
    }
    left::remove_left(&away.root, &addr(&theirs).0).unwrap();
    let mut parts = chat.parts.clone();
    parts.push(part.clone());
    let last = away.session("last");
    go_on(away, &last, &parts).await;
    say(away, &last, &start, "ninth", false).await;
    known(away, &last);
    (last, part)
}

/// The modules of a chat put their parts in place in any order. For ten minutes after the chat
/// arrived, a part that isn't there may be on its way, and is read as soon as it is.
#[cfg(feature = "test-clock")]
#[tokio::test]
async fn a_part_that_is_still_on_its_way_is_not_said_to_be_gone() {
    use broca_module::serve::ServeError;
    use broca_session_store::session::PartError;
    let chat = switched("part-on-its-way").await;
    let (now, part) = with_their_part(&chat).await;
    let read = async |rig: &Rig| {
        let from = Some(part.part.first);
        let mut page = SessionReadRequest::new(now.clone(), from, Some(1));
        page.include_sealed = true;
        match rig.registry.read(page).await {
            Ok(page) => Ok(serde_json::to_value(&page.messages).unwrap()),
            Err(ServeError::SealedPartUnreadable { reason, .. }) => Err(reason),
            Err(error) => panic!("{error}"),
        }
    };
    let folder = |rig: &Rig| rig.root.join(THEIR_STORE);
    // A chat that never moved is told at once. The folder is moved before anything opens its files.
    let aside = chat.away.root.join("aside");
    std::fs::rename(folder(&chat.away), &aside).unwrap();
    assert_eq!(read(&chat.away).await, Err(PartError::Missing));
    std::fs::rename(&aside, folder(&chat.away)).unwrap();
    let opened = read(&chat.away).await.unwrap();
    assert!(opened.to_string().contains("seventh"), "{opened}");

    let parts = [&chat.lived, &chat.between];
    let locator = &part.part.locator;
    let others = json!([{"ref_kind": "thalamus-sealed-part", "ref": locator}]);
    carry(&chat.away, &chat.home, BACK, &now, parts, others).await;
    let clock = chat.home.root.join("test-clock");
    let home = chat.home.reopen().await;
    for rig in [&chat.home, &home] {
        assert_eq!(read(rig).await, Err(PartError::Io));
        for (offset_ms, reason) in [(9 * 60_000, PartError::Io), (601_000, PartError::Missing)] {
            std::fs::write(&clock, json!({"offset_ms": offset_ms}).to_string()).unwrap();
            assert_eq!(read(rig).await, Err(reason), "{offset_ms}");
        }
        std::fs::remove_file(&clock).unwrap();
        assert_eq!(read(rig).await, Err(PartError::Io));
    }
    // The own parts are read all the while, and the other one from the moment it is there.
    let first = SessionReadRequest::new(now.clone(), Some(1), Some(1));
    home.registry.read(first).await.unwrap();
    copy_tree(&folder(&chat.away), &folder(&home));
    assert_eq!(read(&home).await.unwrap(), opened);
    std::fs::write(&clock, json!({"offset_ms": 601_000}).to_string()).unwrap();
    assert_eq!(read(&home).await.unwrap(), opened);
}

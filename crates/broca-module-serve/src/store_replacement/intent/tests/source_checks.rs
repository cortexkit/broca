use std::collections::BTreeSet;

use super::*;

#[tokio::test]
async fn every_old_class_node_is_synced_before_the_receipt_even_after_a_removal() {
    let rig = Rig::new();
    write(&rig.live().join("files/nested/kept"), b"kept");
    let discarded = rig.live().join("files/empty-after-removal/discarded");
    write(&discarded, b"discarded");
    rig.place(Vec::new());
    fs::remove_file(discarded).unwrap();
    let lock = rig.lock();
    let evidence = Evidence::new(&lock, RUN).unwrap();
    let candidate = prepare(&lock, &evidence).await;
    let old = StorageClass::Durable.store_root(evidence.root());
    let expected = [
        "",
        "files",
        "files/nested",
        "files/nested/kept",
        "files/empty-after-removal",
    ]
    .map(|name| {
        if name.is_empty() {
            old.clone()
        } else {
            old.join(name)
        }
    });
    let candidate_root = candidate.path().to_path_buf();
    let mut synced = BTreeSet::new();
    let mut candidate_synced = false;
    let result = observing(
        move |event| {
            match event {
                Event::Synced(path) if path.starts_with(&old) => {
                    synced.insert(path.to_path_buf());
                }
                Event::Synced(path) if path == candidate_root => candidate_synced = true,
                Event::Receipt => {
                    assert_eq!(synced, BTreeSet::from(expected.clone()));
                    assert!(candidate_synced);
                    return Err(STOPPED);
                }
                _ => (),
            }
            Ok(())
        },
        || record_intent(&evidence, &candidate, |_| Ok(())),
    );
    assert_eq!(result.err(), Some(STOPPED));
    assert!(matches!(
        rig.receipt(&evidence).exchange,
        ExchangeState::Exchanging(_)
    ));
    assert!(matches!(
        evidence.read_journal().unwrap().unwrap().phase,
        JournalPhase::Placed
    ));
    rig.pending_markers(&evidence);
}

#[tokio::test]
async fn changing_a_candidate_log_head_or_required_setup_needs_a_fresh_copy() {
    for changed in ["log", "head", "setup"] {
        let rig = Rig::new();
        let (address, setup) = rig.incoming_chat().await;
        rig.place(vec![address.clone()]);
        let lock = rig.lock();
        let evidence = Evidence::new(&lock, RUN).unwrap();
        let candidate = prepare(&lock, &evidence).await;
        let selected = |root: &Path| match changed {
            "log" => fs::read_dir(root.join("logs").join(&address.0))
                .unwrap()
                .map(|entry| entry.unwrap().path())
                .find(|path| path.is_file() && fs::metadata(path).unwrap().len() > 0)
                .unwrap(),
            "head" => root.join("heads").join(&address.0).join("head"),
            _ => root.join(&setup),
        };
        let path = selected(candidate.path());
        after_class_syncs(
            &evidence,
            move || {
                if changed == "head" {
                    fs::remove_file(&path).unwrap();
                } else {
                    fs::write(&path, b"changed").unwrap();
                }
            },
            || assert_before_intent(&rig, &evidence, &candidate, STOPPED),
        );
        let fresh = prepare(&lock, &evidence).await;
        assert!(!candidate.path().exists());
        let bytes = fs::read(selected(fresh.path())).unwrap();
        assert!(!bytes.is_empty());
        assert_ne!(bytes, b"changed");
        assert_eq!(
            fs::read(fresh.path().join(&setup)).unwrap(),
            fs::read(rig.entry().join(&setup)).unwrap()
        );
        assert!(record_intent(&evidence, &fresh, |_| Ok(())).is_ok());
        assert!(!rig.live().exists());
    }
}

#[tokio::test]
async fn a_local_log_change_or_new_noncolliding_chat_needs_a_fresh_copy() {
    let rig = Rig::new();
    let log = Path::new("logs/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/log");
    write(&rig.live().join(log), b"old local log");
    let (address, _) = rig.incoming_chat().await;
    rig.place(vec![address]);
    let lock = rig.lock();
    let evidence = Evidence::new(&lock, RUN).unwrap();
    let candidate = prepare(&lock, &evidence).await;
    let local_log = rig.live().join(log);
    after_class_syncs(
        &evidence,
        move || write(&local_log, b"new local log"),
        || {
            assert_before_intent(&rig, &evidence, &candidate, STOPPED);
        },
    );

    let fresh = prepare(&lock, &evidence).await;
    let detached = rig.root.join("new-chat");
    let local_chat = {
        let store = LocalBackend::for_state_root(detached.join("durable"), &detached);
        chat(&store, "another local chat", Vec::new()).await
    };
    let local_head = Path::new("heads").join(&local_chat.0).join("head");
    let live = rig.live();
    after_class_syncs(
        &evidence,
        move || {
            for kind in ["heads", "logs", "objects"] {
                let source = detached.join("durable").join(kind).join(&local_chat.0);
                if source.is_dir() {
                    fs::create_dir_all(live.join(kind)).unwrap();
                    fs::rename(source, live.join(kind).join(&local_chat.0)).unwrap();
                }
            }
        },
        || assert_before_intent(&rig, &evidence, &fresh, STOPPED),
    );

    let fresh = prepare(&lock, &evidence).await;
    let compared =
        record_intent(&evidence, &fresh, |_| Ok(())).unwrap_or_else(|error| panic!("{error:?}"));
    let (bound, journal) = compared.into_parts();
    assert!(std::ptr::eq(bound, &evidence));
    let JournalPhase::Exchanging(intent) = journal.phase else {
        panic!("missing intent")
    };
    assert_eq!(intent.candidate, fresh.name());
    assert_eq!(
        intent.candidate_digest,
        tree_digest(fresh.path(), TreeKind::Class)
    );
    assert_eq!(
        intent.old_digest,
        Some(tree_digest(&rig.live(), TreeKind::Class))
    );
    assert_eq!(fs::read(fresh.path().join(log)).unwrap(), b"new local log");
    assert_eq!(fs::read(rig.live().join(log)).unwrap(), b"new local log");
    assert_eq!(
        fs::read(fresh.path().join(&local_head)).unwrap(),
        fs::read(rig.live().join(&local_head)).unwrap()
    );
    rig.pending_markers(&evidence);
}

#[tokio::test]
async fn original_appearance_and_disappearance_before_intent_are_conclusive() {
    for existed in [false, true] {
        let rig = Rig::new();
        if existed {
            fs::create_dir(rig.live()).unwrap();
        }
        rig.place(Vec::new());
        let lock = rig.lock();
        let evidence = Evidence::new(&lock, RUN).unwrap();
        let candidate = prepare(&lock, &evidence).await;
        if existed {
            fs::remove_dir(rig.live()).unwrap();
        } else {
            fs::create_dir(rig.live()).unwrap();
        }
        assert_before_intent(&rig, &evidence, &candidate, DAMAGED);
        assert_eq!(rig.live().is_dir(), !existed);
    }
}

#[tokio::test]
async fn changes_after_the_journal_commit_never_produce_a_compared_intent() {
    for changed in ["candidate", "old", "originally absent"] {
        let rig = Rig::new();
        if changed != "originally absent" {
            write(&rig.live().join("old"), b"original bytes");
        }
        rig.place(Vec::new());
        let lock = rig.lock();
        let evidence = Evidence::new(&lock, RUN).unwrap();
        let candidate = prepare(&lock, &evidence).await;
        let path = match changed {
            "candidate" => candidate.path().join("old"),
            _ => rig.live().join("old"),
        };
        let result = observing(
            move |event| {
                if matches!(event, Event::Journal) {
                    write(&path, b"after the intent");
                }
                Ok(())
            },
            || record_intent(&evidence, &candidate, |_| Ok(())),
        );
        assert_eq!(result.err(), Some(DAMAGED), "{changed}");
        let journal = evidence.read_journal().unwrap().unwrap();
        assert!(matches!(journal.phase, JournalPhase::Exchanging(_)));
        validate_pair(&rig.receipt(&evidence), Some(&journal)).unwrap();
        assert!(candidate.path().is_dir());
        rig.pending_markers(&evidence);
    }
}

#[tokio::test]
async fn a_journaled_undo_path_that_disagrees_with_the_document_never_reaches_intent() {
    let rig = Rig::new();
    write(&rig.live().join("old"), b"original bytes");
    rig.place(Vec::new());
    let lock = rig.lock();
    let evidence = Evidence::new(&lock, RUN).unwrap();
    let candidate = prepare(&lock, &evidence).await;
    let path = evidence.private_dir().join("journal.json");
    let mut record: serde_json::Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    record["data"]["binding"]["undo"] = json!(rig.root.join("different"));
    fs::write(&path, serde_json::to_vec(&record).unwrap()).unwrap();
    assert_eq!(
        record_intent(&evidence, &candidate, |_| Ok(())).err(),
        Some(DAMAGED)
    );
    assert!(matches!(
        rig.receipt(&evidence).exchange,
        ExchangeState::NotStarted { .. }
    ));
    assert_eq!(fs::read(rig.live().join("old")).unwrap(), b"original bytes");
    rig.pending_markers(&evidence);
}

#[cfg(unix)]
#[tokio::test]
async fn a_retargeted_undo_ancestor_before_intent_is_not_followed() {
    use std::os::unix::fs::symlink;

    let mut rig = Rig::new();
    let first = rig.root.join("coord");
    let second = rig.root.join("other");
    let alias = rig.root.join("alias");
    symlink(&first, &alias).unwrap();
    rig.undo = alias.join("undo");
    write(&rig.live().join("old"), b"original bytes");
    rig.place(Vec::new());
    let lock = rig.lock();
    let evidence = Evidence::new(&lock, RUN).unwrap();
    let candidate = prepare(&lock, &evidence).await;
    fs::create_dir_all(second.join("undo")).unwrap();
    fs::copy(
        first.join("undo/receipt.json"),
        second.join("undo/receipt.json"),
    )
    .unwrap();
    fs::remove_file(&alias).unwrap();
    symlink(&second, &alias).unwrap();
    assert_eq!(
        record_intent(&evidence, &candidate, |_| Ok(())).err(),
        Some(UNSAFE_PATH)
    );
    assert!(matches!(
        evidence.read_journal().unwrap().unwrap().phase,
        JournalPhase::Placed
    ));
    assert_eq!(fs::read(rig.live().join("old")).unwrap(), b"original bytes");
    assert_eq!(
        fs::read(first.join("undo/receipt.json")).unwrap(),
        fs::read(second.join("undo/receipt.json")).unwrap()
    );
    rig.pending_markers(&evidence);
}

fn assert_before_intent(
    rig: &Rig,
    evidence: &Evidence<'_>,
    candidate: &Candidate,
    error: CheckError,
) {
    assert_eq!(
        record_intent(evidence, candidate, |_| Ok(())).err(),
        Some(error)
    );
    assert!(matches!(
        rig.receipt(evidence).exchange,
        ExchangeState::NotStarted { .. }
    ));
    assert!(matches!(
        evidence.read_journal().unwrap().unwrap().phase,
        JournalPhase::Placed
    ));
    rig.pending_markers(evidence);
}

fn after_class_syncs(
    evidence: &Evidence<'_>,
    change: impl FnOnce() + 'static,
    check: impl FnOnce(),
) {
    let root = evidence.root().to_path_buf();
    let mut change = Some(change);
    observing(
        move |event| {
            if matches!(event, Event::Synced(path) if path == root) {
                change.take().unwrap()();
            }
            Ok(())
        },
        check,
    );
}

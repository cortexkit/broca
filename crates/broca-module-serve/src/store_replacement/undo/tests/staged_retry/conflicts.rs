use std::cell::Cell;

use super::*;

#[tokio::test]
async fn staged_retry_treats_return_temp_only_as_scratch() {
    for scratch in [Some(&b""[..]), Some(&b"{\"vers"[..]), None] {
        let rig = Rig::new(Original::Nonempty);
        rig.forward(Forward::Acknowledged);
        interrupted(&rig, Boundary::Record("temporary synced", RETURN_NAME), 1).await;
        let temp = rig.private().join(RETURN_TEMP);
        if let Some(bytes) = scratch {
            fs::write(&temp, bytes).unwrap();
        } else {
            let complete: Value = serde_json::from_slice(&fs::read(&temp).unwrap()).unwrap();
            assert_eq!(complete["data"]["phase"], "preparing");
        }
        let before = rig.snapshot();
        assert_eq!(
            receive_undo(&rig.call(), &mut |_| Ok(()), async || Err(STOPPED)).await,
            Err(STOPPED)
        );
        assert_eq!(rig.snapshot(), before);
        assert!(rig.previous().is_dir());
        assert_eq!(replay(&rig).await, Ok(UndoOutcome::Staged));
        assert!(!temp.exists());
        assert_original_local(&rig, Original::Nonempty);
    }

    let rig = Rig::new(Original::Nonempty);
    rig.forward(Forward::Acknowledged);
    interrupted(&rig, Boundary::Record("temporary synced", RETURN_NAME), 2).await;
    let record = rig.private().join(RETURN_NAME);
    let temp = rig.private().join(RETURN_TEMP);
    for (path, phase) in [(&record, "preparing"), (&temp, "staged")] {
        let contents: Value = serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
        assert_eq!(contents["data"]["phase"], phase);
    }
    assert_eq!(replay(&rig).await, Ok(UndoOutcome::Staged));
    assert!(!temp.exists());
    fs::create_dir(&temp).unwrap();
    refuses_unchanged(&rig, DAMAGED).await;
    assert!(temp.is_dir());
}

#[tokio::test]
async fn staged_retry_rejects_lone_temp_unless_the_decision_is_fresh_and_takes_back() {
    for forward in [Forward::Unmoved, Forward::Saved] {
        let rig = Rig::new(Original::Nonempty);
        rig.forward(forward);
        fs::write(rig.private().join(RETURN_TEMP), b"scratch").unwrap();
        refuses_unchanged(&rig, DAMAGED).await;
    }

    for state in [
        UndoState::Undoing(UndoDisposition::TakeBack),
        UndoState::Undone(UndoDisposition::TakeBack),
        UndoState::None,
    ] {
        let rig = Rig::new(Original::Absent);
        rig.forward(Forward::Acknowledged);
        match state {
            UndoState::Undoing(_) => {
                assert_eq!(replay(&rig).await, Ok(UndoOutcome::Staged));
                fs::remove_file(rig.private().join(RETURN_NAME)).unwrap();
            }
            UndoState::Undone(_) => {
                let path = rig.receipt_path();
                let mut receipt: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
                receipt["data"]["undo_state"] = json!(state);
                fs::write(path, serde_json::to_vec(&receipt).unwrap()).unwrap();
                // A chat store is only taken back at a start, which leaves its own record. A
                // receipt that claims it without one is refused with and without the scratch file.
                refuses_unchanged(&rig, DAMAGED).await;
            }
            UndoState::None => fs::remove_file(rig.receipt_path()).unwrap(),
        }
        fs::create_dir_all(rig.private()).unwrap();
        fs::write(rig.private().join(RETURN_TEMP), b"scratch").unwrap();
        refuses_unchanged(&rig, DAMAGED).await;
    }
}

/// The chats never moved, so this undo takes nothing back. Its receipt is still refused when it names
/// a file of the return as the backup's prepared copy.
#[tokio::test]
async fn an_undo_that_leaves_the_chats_refuses_a_copy_named_like_its_own_files() {
    for name in [RETURN_NAME, RETURN_TEMP, RETURN_PREVIOUS] {
        let rig = Rig::new(Original::Nonempty);
        rig.forward(Forward::Unmoved);
        let receipt = fs::read(rig.receipt_path()).unwrap();
        edit_json(&rig.receipt_path(), |data| {
            data["exchange"]["exchanging"]["candidate"] = json!(name)
        });
        refuses_unchanged(&rig, DAMAGED).await;
        fs::write(rig.receipt_path(), receipt).unwrap();
        assert_eq!(replay(&rig).await, Ok(UndoOutcome::Completed));
    }
}

#[tokio::test]
async fn staged_retry_preserves_no_op_and_refuses_a_lost_decision_with_sentinel() {
    for folder_exists in [false, true] {
        let rig = Rig::new(Original::Absent);
        if folder_exists {
            fs::create_dir(&rig.state).unwrap();
        }
        let temp = rig.undo.join(RECEIPT_TEMP);
        fs::write(&temp, b"uncommitted").unwrap();
        assert_eq!(replay(&rig).await, Ok(UndoOutcome::Completed));
        assert!(!temp.exists());
        assert_eq!(rig.state.exists(), folder_exists);
    }

    for receipt_survives in [false, true] {
        let rig = Rig::new(Original::Absent);
        rig.forward(Forward::Acknowledged);
        assert_eq!(replay(&rig).await, Ok(UndoOutcome::Staged));
        fs::remove_file(rig.private().join(RETURN_NAME)).unwrap();
        if !receipt_survives {
            fs::remove_file(rig.receipt_path()).unwrap();
            fs::write(rig.undo.join(RECEIPT_TEMP), b"uncommitted").unwrap();
        }
        assert!(rig.sentinel().is_file());
        refuses_unchanged(&rig, DAMAGED).await;
        let before = rig.snapshot();
        {
            let lock = acquire_transaction_lock(&rig.state).unwrap();
            assert!(matches!(read_staged_return(&lock), Err(error) if error == DAMAGED));
        }
        assert_eq!(rig.start_without_service().await, Err(DAMAGED));
        assert_eq!(rig.snapshot(), before);
    }
}

#[tokio::test]
async fn staged_retry_rejects_service_divergence_without_affecting_local_reader() {
    let rig = Rig::new(Original::Nonempty);
    rig.forward(Forward::Installed);
    assert_eq!(replay(&rig).await, Ok(UndoOutcome::Staged));
    let returned = || {
        let _observer = transaction_tests::observe(|event, _| {
            assert_ne!(
                event,
                Boundary::Step(transaction_tests::RESOLVE_SERVICE_FOLDER)
            );
            assert_ne!(
                event,
                Boundary::Step(transaction_tests::CONFIRM_RESTORE_STEP)
            );
            Ok(())
        });
        let lock = acquire_transaction_lock(&rig.state).unwrap();
        let result = read_staged_return(&lock).unwrap().unwrap();
        (
            result.receipt().clone(),
            result.live().1.to_owned(),
            result.original().unwrap().1.to_owned(),
        )
    };
    let original = returned();

    fs::create_dir(rig.previous()).unwrap();
    fs::write(rig.previous().join("old"), OLD).unwrap();
    refuses_unchanged(&rig, DAMAGED).await;
    assert!(returned() == original);
    fs::remove_dir_all(rig.previous()).unwrap();

    edit_json(&rig.receipt_path(), |data| {
        data["exchange"]["exchanging"]["candidate_digest"] = json!("f".repeat(64))
    });
    refuses_unchanged(&rig, DAMAGED).await;
    assert!(returned() == original);

    fs::remove_dir_all(&rig.undo).unwrap();
    let confirmed = std::rc::Rc::new(Cell::new(0));
    {
        let count = confirmed.clone();
        let _observer = transaction_tests::observe(move |event, _| {
            if event == Boundary::Step(transaction_tests::CONFIRM_RESTORE_STEP) {
                count.set(count.get() + 1);
            }
            Ok(())
        });
        refuses_unchanged(&rig, UNSAFE_PATH).await;
    }
    assert_eq!(confirmed.get(), 1);
    assert!(returned() == original);
}

#[tokio::test]
async fn staged_retry_rejects_local_conflicts_before_writing() {
    let rig = Rig::new(Original::Nonempty);
    rig.forward(Forward::Installed);
    assert_eq!(replay(&rig).await, Ok(UndoOutcome::Staged));
    let local = rig.private().join(RETURN_PREVIOUS);
    let record = rig.private().join(RETURN_NAME);

    for (path, replacement) in [
        (rig.live().join("new"), &b"changed live"[..]),
        (local.join("old"), &b"changed original"[..]),
        (rig.sentinel(), &b"broca-restore-pending/v1:a_later_run"[..]),
        (record.clone(), &b"{\"version\":2}"[..]),
    ] {
        let contents = fs::read(&path).unwrap();
        fs::write(&path, replacement).unwrap();
        refuses_unchanged(&rig, DAMAGED).await;
        fs::write(&path, contents).unwrap();
    }
    for path in [
        rig.sentinel(),
        record.clone(),
        local.join("old"),
        rig.live().join("new"),
    ] {
        let contents = fs::read(&path).unwrap();
        fs::remove_file(&path).unwrap();
        refuses_unchanged(&rig, DAMAGED).await;
        fs::write(&path, contents).unwrap();
    }
    fs::rename(&local, rig.base.join("lost-original")).unwrap();
    refuses_unchanged(&rig, DAMAGED).await;
    fs::rename(rig.base.join("lost-original"), &local).unwrap();
    fs::remove_file(rig.receipt_path()).unwrap();
    let marker = fs::read(rig.marker()).unwrap();
    fs::write(rig.marker(), br#"{"restore_run":"a_later_run"}"#).unwrap();
    refuses_unchanged(&rig, DAMAGED).await;
    fs::write(rig.marker(), marker).unwrap();
    let saved = fs::read(&record).unwrap();
    for field in ["undo_state", "intent", "candidate", "destination", "undo"] {
        edit_json(&record, |data| match field {
            "undo_state" => data["receipt"]["undo_state"] = json!({"undoing":"take_back"}),
            "intent" => {
                data["receipt"]["exchange"]["exchanging"]["candidate_digest"] = json!("invalid")
            }
            "candidate" => {
                data["receipt"]["exchange"]["exchanging"]["candidate"] = json!(RETURN_TEMP)
            }
            "destination" => data["receipt"]["binding"]["resolved_destination"] = json!(rig.undo),
            "undo" => data["receipt"]["binding"]["resolved_undo"] = json!(rig.state),
            _ => unreachable!(),
        });
        refuses_unchanged(&rig, DAMAGED).await;
        fs::write(&record, &saved).unwrap();
    }
    for name in [RETURN_NAME, RETURN_TEMP, RETURN_PREVIOUS] {
        let saved = fs::read(rig.journal()).unwrap();
        edit_json(&rig.journal(), |data| {
            data["phase"]["exchanging"]["candidate"] = json!(name)
        });
        refuses_unchanged(&rig, DAMAGED).await;
        fs::write(rig.journal(), saved).unwrap();
    }
    edit_json(&rig.journal(), |data| {
        data["binding"]["document_sha256"] = json!("f".repeat(64))
    });
    refuses_unchanged(&rig, DAMAGED).await;
}

#[tokio::test]
async fn staged_retry_requires_marked_receipt_and_sentinel_in_later_layouts() {
    let rig = Rig::new(Original::Nonempty);
    rig.forward(Forward::Acknowledged);
    let unmarked = fs::read(rig.receipt_path()).unwrap();
    interrupted(&rig, Boundary::Record("record synced", "receipt.json"), 1).await;
    let sentinel = fs::read(rig.sentinel()).unwrap();
    fs::remove_file(rig.sentinel()).unwrap();
    refuses_unchanged(&rig, DAMAGED).await;
    fs::write(rig.sentinel(), sentinel).unwrap();
    interrupted(&rig, Boundary::Step("after original handoff"), 1).await;
    let marked = fs::read(rig.receipt_path()).unwrap();
    fs::write(rig.receipt_path(), &unmarked).unwrap();
    refuses_unchanged(&rig, DAMAGED).await;
    fs::write(rig.receipt_path(), marked).unwrap();
    assert_eq!(replay(&rig).await, Ok(UndoOutcome::Staged));
    fs::write(rig.receipt_path(), unmarked).unwrap();
    refuses_unchanged(&rig, DAMAGED).await;
}

fn edit_json(path: &Path, edit: impl FnOnce(&mut Value)) {
    let mut value: Value = serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
    edit(&mut value["data"]);
    fs::write(path, serde_json::to_vec(&value).unwrap()).unwrap();
}

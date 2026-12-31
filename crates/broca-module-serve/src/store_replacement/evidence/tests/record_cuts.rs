use cortexkit_restore::folder::{PROGRESS_NAME, REFUSED_NAME, RESTORED_NAME};

use super::*;

#[test]
fn committed_journal_wins_over_whole_and_partial_temporary_writes() {
    for whole in [true, false] {
        let rig = Rig::new();
        let (mut journal, receipt) = rig.records(true);
        let temp = {
            let lock = rig.lock();
            let state = Evidence::new(&lock, RUN).unwrap();
            let undo = state.undo(&rig.undo).unwrap();
            undo.write_receipt(&receipt).unwrap();
            undo.write_journal(&journal).unwrap();
            journal.phase = JournalPhase::Placed;
            let private = state.private_dir();
            let temp = private.join(JOURNAL_TEMP);
            if whole {
                files::write_record(&private, JOURNAL_TEMP, "fixture.tmp", &journal).unwrap();
            } else {
                files::write_temp(&temp, b"{\"version\":1,").unwrap();
            }
            temp
        };

        let lock = rig.lock();
        let state = Evidence::new(&lock, RUN).unwrap();
        let recovered = state.read_journal().unwrap().unwrap();
        assert!(matches!(recovered.phase, JournalPhase::Placing));
        assert_eq!(recovered.original, journal.original);
        assert!(temp.is_file());
        state
            .undo(&rig.undo)
            .unwrap()
            .write_journal(&journal)
            .unwrap();
        assert!(matches!(
            state.read_journal().unwrap().unwrap().phase,
            JournalPhase::Placed
        ));
        assert!(!temp.exists());
    }
}

#[test]
fn committed_receipt_wins_over_whole_and_partial_temporary_writes() {
    for whole in [true, false] {
        let rig = Rig::new();
        let (mut journal, mut receipt) = rig.records(false);
        let temp = rig.undo.join(RECEIPT_TEMP);
        {
            let lock = rig.lock();
            let state = Evidence::new(&lock, RUN).unwrap();
            let undo = state.undo(&rig.undo).unwrap();
            undo.write_receipt(&receipt).unwrap();
            journal.phase = JournalPhase::Placed;
            undo.write_journal(&journal).unwrap();
            receipt.exchange = ExchangeState::Exchanging(intent(false));
            if whole {
                files::write_record(&rig.undo, RECEIPT_TEMP, "fixture.tmp", &receipt).unwrap();
            } else {
                files::write_temp(&temp, b"{\"version\":1,").unwrap();
            }
        }

        let lock = rig.lock();
        let state = Evidence::new(&lock, RUN).unwrap();
        let undo = state.undo(&rig.undo).unwrap();
        let found = undo.inspect().unwrap();
        assert!(found.temporary);
        assert!(matches!(
            found.receipt.unwrap().exchange,
            ExchangeState::NotStarted { .. }
        ));
        undo.write_receipt(&receipt).unwrap();
        let recovered = undo.read_receipt().unwrap().unwrap();
        assert!(matches!(recovered.exchange, ExchangeState::Exchanging(_)));
        assert!(recovered.storage == receipt.storage);
        assert!(!temp.exists());

        let floors = intent(false).floors;
        receipt.exchange = ExchangeState::NotStarted {
            floors: Some(floors.clone()),
        };
        undo.write_receipt(&receipt).unwrap();
        assert!(matches!(
            undo.read_receipt().unwrap().unwrap().exchange,
            ExchangeState::NotStarted { floors: Some(retained) } if retained == floors
        ));
    }
}

#[test]
fn temporary_only_receipt_is_not_authority_and_undo_can_remove_it() {
    let rig = Rig::new();
    let (_, receipt) = rig.records(false);
    let lock = rig.lock();
    let state = Evidence::new(&lock, RUN).unwrap();
    let undo = state.undo(&rig.undo).unwrap();
    let path = rig.undo.join(RECEIPT_TEMP);
    files::write_temp(&path, b"partial").unwrap();
    fs::write(rig.undo.join(".DS_Store"), b"not evidence").unwrap();
    assert!(undo.inspect().unwrap().receipt.is_none());
    assert_eq!(undo.write_receipt(&receipt), Err(DAMAGED));
    undo.remove_uncommitted_receipt().unwrap();
    assert!(!path.exists());
    assert!(rig.undo.join(".DS_Store").is_file());
    fs::remove_file(rig.undo.join(".DS_Store")).unwrap();
    fs::create_dir(rig.undo.join(".DS_Store")).unwrap();
    assert!(matches!(undo.inspect(), Err(DAMAGED)));
    assert!(rig.undo.join(".DS_Store").is_dir());
}

#[test]
fn checked_journal_write_needs_the_receipt_for_the_same_run_and_root() {
    let rig = Rig::new();
    let other = Rig::new();
    let (mut journal, receipt) = rig.records(false);
    let lock = rig.lock();
    let state = Evidence::new(&lock, RUN).unwrap();
    let undo = state.undo(&rig.undo).unwrap();
    assert_eq!(undo.write_journal(&journal), Err(DAMAGED));
    undo.write_receipt(&receipt).unwrap();

    let other_lock = other.lock();
    let other_state = Evidence::new(&other_lock, RUN).unwrap();
    let other_undo = other_state.undo(&rig.undo).unwrap();
    assert_eq!(other_undo.write_journal(&journal), Err(DAMAGED));
    assert!(!other_state.private_dir().exists());
    journal.binding.run = "also-valid-but-foreign".into();
    assert_eq!(undo.write_journal(&journal), Err(DAMAGED));
    assert!(!state.private_dir().exists());
    journal.binding.run = RUN.into();
    undo.write_journal(&journal).unwrap();
}

#[test]
fn a_foreign_run_in_a_readable_journal_is_never_recoverable_damage() {
    let rig = Rig::new();
    let lock = rig.lock();
    let state = Evidence::new(&lock, RUN).unwrap();
    let path = state.ensure_private_dir().unwrap().join(JOURNAL_NAME);
    fs::write(&path, b"partial").unwrap();
    assert!(matches!(state.inspect_journal(), Ok(JournalRead::Damaged)));
    let foreign = br#"{"version":2,"data":{"binding":{"run":"another-run"}}}"#;
    fs::write(&path, foreign).unwrap();
    assert!(matches!(state.inspect_journal(), Err(DAMAGED)));
    assert_eq!(fs::read(&path).unwrap(), foreign);
}

#[test]
fn receipt_preserves_present_and_absent_storage_values() {
    for storage in [
        None,
        Some(serde_json::Value::Null),
        Some(json!({"exact": [3, 5]})),
    ] {
        let rig = Rig::new();
        let (_, mut receipt) = rig.records(false);
        receipt.storage = storage.clone();
        let lock = rig.lock();
        let state = Evidence::new(&lock, RUN).unwrap();
        let undo = state.undo(&rig.undo).unwrap();
        undo.write_receipt(&receipt).unwrap();
        assert_eq!(undo.read_receipt().unwrap().unwrap().storage, storage);
    }
}

#[test]
fn marker_ownership_survives_damage_and_undo_but_not_acknowledgment() {
    let rig = Rig::new();
    let (mut journal, mut receipt) = rig.records(false);
    let lock = rig.lock();
    let state = Evidence::new(&lock, RUN).unwrap();
    let undo = state.undo(&rig.undo).unwrap();
    let marker = rig.state.join(RESTORED_NAME);
    let refused = rig.state.join(REFUSED_NAME);
    let progress = rig.state.join(PROGRESS_NAME);
    fs::write(&refused, b"partial").unwrap();
    assert_eq!(state.check_new_markers(), Err(DAMAGED));
    fs::remove_file(&refused).unwrap();
    undo.write_receipt(&receipt).unwrap();
    journal.phase = JournalPhase::Placed;
    undo.write_journal(&journal).unwrap();

    fs::write(&marker, b"damaged").unwrap();
    fs::write(&refused, b"partial").unwrap();
    fs::write(&progress, b"not even JSON").unwrap();
    assert!(undo.inspect_markers().unwrap().restored);
    fs::write(&marker, br#"{"restore_run":"foreign-run"}"#).unwrap();
    assert!(matches!(undo.inspect_markers(), Err(DAMAGED)));
    fs::remove_file(&marker).unwrap();

    let intent = intent(false);
    receipt.exchange = ExchangeState::Exchanging(intent.clone());
    undo.write_receipt(&receipt).unwrap();
    journal.phase = JournalPhase::Exchanging(intent.clone());
    undo.write_journal(&journal).unwrap();
    receipt.exchange = ExchangeState::Complete(intent.clone());
    undo.write_receipt(&receipt).unwrap();
    journal.phase = JournalPhase::Complete(intent);
    undo.write_journal(&journal).unwrap();
    assert!(undo.inspect_markers().unwrap().progress);
    fs::remove_file(state.private_dir().join(JOURNAL_NAME)).unwrap();
    assert!(matches!(undo.inspect_markers(), Err(DAMAGED)));

    receipt.undo_state = UndoState::Undoing(UndoDisposition::TakeBack);
    undo.write_receipt(&receipt).unwrap();
    assert!(undo.inspect_markers().unwrap().refused);
    receipt.undo_state = UndoState::Undone(UndoDisposition::TakeBack);
    undo.write_receipt(&receipt).unwrap();
    assert!(matches!(undo.inspect_markers(), Err(DAMAGED)));
    assert_eq!(fs::read(&refused).unwrap(), b"partial");
    assert_eq!(fs::read(&progress).unwrap(), b"not even JSON");
}

#[cfg(unix)]
#[test]
fn marker_links_and_finder_links_are_never_adopted() {
    use std::os::unix::fs::symlink;

    let rig = Rig::new();
    let (_, receipt) = rig.records(false);
    let lock = rig.lock();
    let state = Evidence::new(&lock, RUN).unwrap();
    let undo = state.undo(&rig.undo).unwrap();
    undo.write_receipt(&receipt).unwrap();
    symlink("missing", rig.state.join(RESTORED_NAME)).unwrap();
    symlink("missing", rig.undo.join(".DS_Store")).unwrap();
    assert!(matches!(undo.inspect_markers(), Err(DAMAGED)));
    assert!(matches!(undo.inspect(), Err(DAMAGED)));
}

#[cfg(unix)]
#[test]
fn a_link_to_matching_sentinel_bytes_is_foreign_and_never_unlinked() {
    use std::os::unix::fs::symlink;

    let rig = Rig::new();
    let lock = rig.lock();
    let state = Evidence::new(&lock, RUN).unwrap();
    let path = rig.state.join(SENTINEL_NAME);
    let target = rig.base.join("outside");
    fs::write(&target, state.sentinel_text()).unwrap();
    symlink(target, &path).unwrap();
    assert_eq!(state.sentinel(), Err(DAMAGED));
    assert_eq!(state.ensure_sentinel(), Err(DAMAGED));
    assert_eq!(state.remove_sentinel(), Err(DAMAGED));
    assert!(fs::symlink_metadata(path).unwrap().is_symlink());
}

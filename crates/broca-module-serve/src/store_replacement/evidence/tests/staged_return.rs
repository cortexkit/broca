use std::cell::Cell;
use std::rc::Rc;

use broca_records::floor::{FEATURE_FLOOR_FILENAME, FORMAT_FEATURES, FORMAT_FLOOR_FILENAME};
use broca_records::session_storage::StorageClass;

use super::super::return_record::{
    ReturnPhase, ReturnRecord, RETURN_NAME, RETURN_PREVIOUS, RETURN_TEMP,
};
use super::*;
use crate::store_replacement::transaction_tests::{
    observe, Boundary, CONFIRM_RESTORE_STEP, RESOLVE_SERVICE_FOLDER,
};

const LIVE_BYTES: &[u8] = b"edited since restore";
const PREVIOUS_BYTES: &[u8] = b"original bytes";

fn staged(lock: &StateRootLock) -> StagedReturn<'_> {
    read_staged_return(lock).unwrap().expect("staged return")
}

fn assert_error(lock: &StateRootLock, expected: CheckError) {
    assert_eq!(read_staged_return(lock).err(), Some(expected));
}

fn publish(evidence: &Evidence<'_>, record: &ReturnRecord) {
    files::write_record(&evidence.private_dir(), RETURN_NAME, RETURN_TEMP, record).unwrap();
}

fn fixture(rig: &Rig, lock: &StateRootLock, original: bool) -> (Journal, ReturnRecord) {
    let (mut journal, mut receipt) = rig.records(original);
    let evidence = Evidence::new(lock, RUN).unwrap();
    let live = StorageClass::Durable.store_root(evidence.root());
    fs::create_dir(&live).unwrap();
    fs::write(live.join("chat"), LIVE_BYTES).unwrap();
    let live_digest = digest_tree(&live, TreeKind::Class, |_| Ok(()))
        .unwrap()
        .sha256;
    evidence.ensure_sentinel().unwrap();
    let old_digest = original.then(|| {
        let previous = evidence.return_previous();
        fs::create_dir(&previous).unwrap();
        fs::write(previous.join("chat"), PREVIOUS_BYTES).unwrap();
        digest_tree(&previous, TreeKind::Class, |_| Ok(()))
            .unwrap()
            .sha256
    });
    let intent = ExchangeIntent {
        candidate: "candidate".into(),
        candidate_digest: "c".repeat(64),
        old_digest: old_digest.clone(),
        closed_at_place: Vec::new(),
        moved_at_place: Vec::new(),
        send_checkpoint: SendCheckpointSeal::fixture(),
        floors: RecordedFloors::default(),
    };
    journal.phase = JournalPhase::Exchanging(intent.clone());
    receipt.exchange = ExchangeState::Complete(intent);
    receipt.undo_state = UndoState::Undoing(if original {
        UndoDisposition::TakeBackAndReturn
    } else {
        UndoDisposition::TakeBack
    });
    let record = ReturnRecord {
        receipt,
        live_digest,
        previous_digest: old_digest,
        phase: ReturnPhase::Staged,
    };
    publish(&evidence, &record);
    (journal, record)
}

#[test]
fn returns_local_endpoints_without_a_service_folder_or_with_rebound_data() {
    for original in [true, false] {
        let rig = Rig::new();
        let lock = rig.lock();
        let evidence = Evidence::new(&lock, RUN).unwrap();
        let (journal, record) = fixture(&rig, &lock, original);
        files::write_record(
            &evidence.private_dir(),
            JOURNAL_NAME,
            JOURNAL_TEMP,
            &journal,
        )
        .unwrap();
        let return_path = evidence.private_dir().join(RETURN_NAME);
        let record_bytes = fs::read(&return_path).unwrap();
        let accesses = Rc::new(Cell::new((0, 0)));
        let seen = accesses.clone();
        let _observer = observe(move |at, _| {
            let (resolved, confirmed) = seen.get();
            match at {
                Boundary::Step(RESOLVE_SERVICE_FOLDER) => seen.set((resolved + 1, confirmed)),
                Boundary::Step(CONFIRM_RESTORE_STEP) => seen.set((resolved, confirmed + 1)),
                _ => (),
            }
            Ok(())
        });
        fs::remove_dir(&rig.undo).unwrap();
        for rebound in [false, true] {
            if rebound {
                fs::create_dir(&rig.undo).unwrap();
                fs::write(rig.undo.join(RECEIPT_NAME), b"unrelated receipt").unwrap();
                fs::create_dir(rig.undo.join(PREVIOUS_NAME)).unwrap();
                fs::write(
                    rig.undo.join(PREVIOUS_NAME).join("chat"),
                    b"second original",
                )
                .unwrap();
            }
            let checked = staged(&lock);
            assert_eq!(accesses.get(), (0, 0));
            assert!(checked.binding() == &record.receipt.binding);
            assert_eq!(checked.receipt().storage, record.receipt.storage);
            let (live, digest) = checked.live();
            assert_eq!(live, StorageClass::Durable.store_root(evidence.root()));
            assert_eq!(digest, record.live_digest);
            assert_eq!(fs::read(live.join("chat")).unwrap(), LIVE_BYTES);
            if original {
                assert_eq!(checked.direction(), ReturnDirection::TakeBackAndReturn);
                let (previous, digest) = checked.original().unwrap();
                assert_eq!(previous, evidence.return_previous());
                assert_eq!(digest, record.previous_digest.as_deref().unwrap());
                assert_eq!(fs::read(previous.join("chat")).unwrap(), PREVIOUS_BYTES);
            } else {
                assert_eq!(checked.direction(), ReturnDirection::TakeBack);
                assert!(checked.original().is_none());
            }
            assert_eq!(fs::read(&return_path).unwrap(), record_bytes);
            assert!(evidence.sentinel().unwrap());
            if rebound {
                assert_eq!(
                    fs::read(rig.undo.join(RECEIPT_NAME)).unwrap(),
                    b"unrelated receipt"
                );
                assert_eq!(
                    fs::read(rig.undo.join(PREVIOUS_NAME).join("chat")).unwrap(),
                    b"second original"
                );
            } else {
                assert!(!rig.undo.exists());
            }
        }
        evidence.undo(&rig.undo).unwrap();
        assert_eq!(accesses.get(), (1, 0));
    }
}

#[test]
fn no_return_requires_no_orphan_restore_sentinel() {
    let rig = Rig::new();
    let lock = rig.lock();
    let evidence = Evidence::new(&lock, RUN).unwrap();
    assert!(read_staged_return(&lock).unwrap().is_none());
    let sentinel = evidence.root().join(SENTINEL_NAME);
    fs::write(&sentinel, b"retired format").unwrap();
    assert!(read_staged_return(&lock).unwrap().is_none());
    fs::remove_file(&sentinel).unwrap();
    evidence.ensure_sentinel().unwrap();
    assert_error(&lock, DAMAGED);
    let (journal, _) = rig.records(false);
    files::write_record(
        &evidence.private_dir(),
        JOURNAL_NAME,
        JOURNAL_TEMP,
        &journal,
    )
    .unwrap();
    assert!(read_staged_return(&lock).unwrap().is_none());
    let journal_path = evidence.private_dir().join(JOURNAL_NAME);
    fs::write(&journal_path, b"damaged forward journal").unwrap();
    assert!(read_staged_return(&lock).unwrap().is_none());
    assert_eq!(fs::read(journal_path).unwrap(), b"damaged forward journal");
    let temp = evidence.private_dir().join(RETURN_TEMP);
    fs::write(&temp, b"complete or partial JSON is not a return").unwrap();
    assert_error(&lock, DAMAGED);
    assert_eq!(
        fs::read(&temp).unwrap(),
        b"complete or partial JSON is not a return"
    );
    fs::remove_file(&temp).unwrap();
    fs::create_dir(evidence.return_previous()).unwrap();
    assert_error(&lock, DAMAGED);
}

#[test]
fn preparing_never_authorizes_start_even_after_the_original_moved() {
    for original in [true, false] {
        let rig = Rig::new();
        let lock = rig.lock();
        let evidence = Evidence::new(&lock, RUN).unwrap();
        let (_, mut record) = fixture(&rig, &lock, original);
        record.phase = ReturnPhase::Preparing;
        publish(&evidence, &record);
        let path = evidence.private_dir().join(RETURN_NAME);
        let bytes = fs::read(&path).unwrap();
        assert_error(&lock, DAMAGED);
        if original {
            fs::rename(evidence.return_previous(), rig.undo.join(PREVIOUS_NAME)).unwrap();
            assert_error(&lock, DAMAGED);
            assert_eq!(
                fs::read(rig.undo.join(PREVIOUS_NAME).join("chat")).unwrap(),
                PREVIOUS_BYTES
            );
        }
        assert_eq!(fs::read(path).unwrap(), bytes);
    }
}

#[test]
fn rejects_unknown_versions_missing_members_and_contradictory_receipts() {
    let rig = Rig::new();
    let lock = rig.lock();
    let evidence = Evidence::new(&lock, RUN).unwrap();
    let (_, record) = fixture(&rig, &lock, false);
    let path = evidence.private_dir().join(RETURN_NAME);
    let saved: serde_json::Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    assert!(saved["data"]["previous_digest"].is_null());
    for missing in ["phase", "receipt", "live_digest", "previous_digest"] {
        let mut bad = saved.clone();
        bad["data"].as_object_mut().unwrap().remove(missing);
        assert_rejected_bytes(&lock, &path, &bad);
    }
    for (pointer, value) in [
        ("/version", json!(2)),
        ("/data/previous_digest", json!("d".repeat(64))),
        ("/data/live_digest", json!("F".repeat(64))),
        ("/data/receipt/undo_state", json!({"undone":"take_back"})),
        (
            "/data/receipt/undo_state",
            json!({"undoing":"take_back_and_return"}),
        ),
        (
            "/data/receipt/exchange/complete/candidate",
            json!("../external"),
        ),
        ("/data/receipt/binding/run", json!("another-run")),
        (
            "/data/receipt/binding/resolved_destination",
            json!(rig.undo),
        ),
    ] {
        let mut bad = saved.clone();
        *bad.pointer_mut(pointer).unwrap() = value;
        assert_rejected_bytes(&lock, &path, &bad);
    }
    publish(&evidence, &record);
    staged(&lock);
}

fn assert_rejected_bytes(lock: &StateRootLock, path: &Path, value: &serde_json::Value) {
    let bytes = serde_json::to_vec(value).unwrap();
    fs::write(path, &bytes).unwrap();
    assert_error(lock, DAMAGED);
    assert_eq!(fs::read(path).unwrap(), bytes);
}

#[test]
fn rejects_local_class_changes_absence_and_foreign_markers() {
    let rig = Rig::new();
    let lock = rig.lock();
    let evidence = Evidence::new(&lock, RUN).unwrap();
    fixture(&rig, &lock, true);
    let live = StorageClass::Durable.store_root(evidence.root());
    let previous = evidence.return_previous();
    for (dir, known) in [(&live, LIVE_BYTES), (&previous, PREVIOUS_BYTES)] {
        let file = dir.join("chat");
        fs::write(&file, b"changed").unwrap();
        assert_error(&lock, DAMAGED);
        assert_eq!(fs::read(&file).unwrap(), b"changed");
        fs::remove_file(&file).unwrap();
        fs::remove_dir(dir).unwrap();
        assert_error(&lock, DAMAGED);
        fs::create_dir(dir).unwrap();
        fs::write(file, known).unwrap();
    }
    let sentinel = evidence.root().join(SENTINEL_NAME);
    fs::remove_file(&sentinel).unwrap();
    assert_error(&lock, DAMAGED);
    fs::write(&sentinel, format!("{SENTINEL_PREFIX}another-run")).unwrap();
    assert_error(&lock, DAMAGED);
    fs::remove_file(&sentinel).unwrap();
    evidence.ensure_sentinel().unwrap();
    let marker = evidence
        .root()
        .join(cortexkit_restore::folder::RESTORED_NAME);
    fs::write(&marker, br#"{"restore_run":"new-run"}"#).unwrap();
    assert_error(&lock, DAMAGED);
    assert_eq!(fs::read(&marker).unwrap(), br#"{"restore_run":"new-run"}"#);
    fs::remove_file(marker).unwrap();
    staged(&lock);
    let competing = evidence.root().join(format!("{PRIVATE_PREFIX}new-run"));
    fs::create_dir(&competing).unwrap();
    fs::write(competing.join(JOURNAL_NAME), b"new restore").unwrap();
    assert_error(&lock, DAMAGED);
    assert_eq!(
        fs::read(competing.join(JOURNAL_NAME)).unwrap(),
        b"new restore"
    );
}

#[test]
fn readable_conflicts_do_not_hide_in_an_invalid_journal() {
    let rig = Rig::new();
    let lock = rig.lock();
    let evidence = Evidence::new(&lock, RUN).unwrap();
    let (mut journal, mut record) = fixture(&rig, &lock, false);
    let private = evidence.private_dir();
    let path = private.join(JOURNAL_NAME);
    journal.phase = JournalPhase::Placed;
    files::write_record(&private, JOURNAL_NAME, JOURNAL_TEMP, &journal).unwrap();
    assert_error(&lock, DAMAGED);
    let saved = record.intent().unwrap().clone();
    journal.phase = JournalPhase::Exchanging(saved.clone());
    files::write_record(&private, JOURNAL_NAME, JOURNAL_TEMP, &journal).unwrap();
    staged(&lock);
    fs::write(&path, b"truncated journal").unwrap();
    staged(&lock);
    assert_eq!(fs::read(&path).unwrap(), b"truncated journal");

    for reserved in [RETURN_NAME, RETURN_TEMP, RETURN_PREVIOUS] {
        let mut intent = saved.clone();
        intent.candidate = reserved.into();
        record.receipt.exchange = ExchangeState::Complete(intent.clone());
        publish(&evidence, &record);
        assert_error(&lock, DAMAGED);
        record.receipt.exchange = ExchangeState::Complete(saved.clone());
        publish(&evidence, &record);

        journal.phase = JournalPhase::Exchanging(intent);
        files::write_record(&private, JOURNAL_NAME, JOURNAL_TEMP, &journal).unwrap();
        assert_error(&lock, DAMAGED);
        let mut damaged: serde_json::Value =
            serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        damaged["data"].as_object_mut().unwrap().remove("placement");
        assert_rejected_bytes(&lock, &path, &damaged);
    }
    assert_rejected_bytes(
        &lock,
        &path,
        &json!({"version":1,"data":{"binding":{"run":"another-run"}}}),
    );
    assert_rejected_bytes(
        &lock,
        &path,
        &json!({"version":1,"data":{"binding":{"plan_sha256":"a".repeat(64)}}}),
    );
}

#[test]
fn floor_errors_are_passed_through_without_repairing_the_files() {
    let rig = Rig::new();
    let lock = rig.lock();
    let evidence = Evidence::new(&lock, RUN).unwrap();
    let (_, mut record) = fixture(&rig, &lock, false);
    staged(&lock); // Missing files count as empty when nothing was recorded.

    let mut intent = record.intent().unwrap().clone();
    intent.floors.features.insert(FORMAT_FEATURES[1].into());
    intent
        .floors
        .formats
        .insert("sessions".into(), NonZeroU64::new(2).unwrap());
    record.receipt.exchange = ExchangeState::Complete(intent.clone());
    publish(&evidence, &record);
    let features = evidence.root().join(FEATURE_FLOOR_FILENAME);
    let formats = evidence.root().join(FORMAT_FLOOR_FILENAME);
    assert_error(&lock, CheckError::NotFinished);
    assert!(!features.exists());
    assert!(!formats.exists());
    let needed_feature = format!("{}\n", FORMAT_FEATURES[1]);
    fs::write(&features, &needed_feature).unwrap();
    for (bytes, error) in [
        (b"{".as_slice(), DAMAGED),
        (
            br#"{"floors":{"sessions":1}}"#.as_slice(),
            CheckError::NotFinished,
        ),
    ] {
        fs::write(&formats, bytes).unwrap();
        assert_error(&lock, error);
        assert_eq!(fs::read(&formats).unwrap(), bytes);
    }
    fs::remove_file(&formats).unwrap();
    fs::create_dir(&formats).unwrap();
    assert_error(&lock, UNSAFE_PATH);
    assert!(formats.is_dir());
    fs::remove_dir(&formats).unwrap();
    fs::write(&formats, br#"{"floors":{"sessions":2}}"#).unwrap();
    staged(&lock);
    assert_eq!(fs::read(&features).unwrap(), needed_feature.as_bytes());
    fs::remove_file(&features).unwrap();
    assert_error(&lock, CheckError::NotFinished);

    intent
        .floors
        .formats
        .insert("sessions".into(), NonZeroU64::new(3).unwrap());
    record.receipt.exchange = ExchangeState::Complete(intent);
    publish(&evidence, &record);
    assert_error(&lock, DAMAGED);
    assert_eq!(fs::read(&formats).unwrap(), br#"{"floors":{"sessions":2}}"#);
    assert!(!features.exists());
}

#[test]
fn wrong_type_return_entries_are_read_only_refusals() {
    let rig = Rig::new();
    let lock = rig.lock();
    let evidence = Evidence::new(&lock, RUN).unwrap();
    fixture(&rig, &lock, false);
    let path = evidence.private_dir().join(RETURN_NAME);
    let bytes = fs::read(&path).unwrap();
    let temp = evidence.private_dir().join(RETURN_TEMP);
    fs::create_dir(&temp).unwrap();
    assert_error(&lock, DAMAGED);
    assert!(temp.is_dir());
    fs::remove_dir(&temp).unwrap();
    fs::write(&temp, b"ignored even beside a valid record").unwrap();
    staged(&lock);
    let previous = evidence.return_previous();
    fs::write(&previous, b"not a class").unwrap();
    assert_error(&lock, DAMAGED);
    assert_eq!(fs::read(&previous).unwrap(), b"not a class");
    fs::remove_file(&previous).unwrap();
    fs::remove_file(&path).unwrap();
    fs::create_dir(&path).unwrap();
    assert_error(&lock, DAMAGED);
    assert!(path.is_dir());
    fs::remove_dir(&path).unwrap();
    fs::write(&path, bytes).unwrap();
    staged(&lock);
    assert_eq!(
        fs::read(&temp).unwrap(),
        b"ignored even beside a valid record"
    );
}

#[cfg(unix)]
#[test]
fn does_not_follow_links_at_any_return_endpoint() {
    use std::os::unix::fs::symlink;

    let rig = Rig::new();
    let lock = rig.lock();
    let evidence = Evidence::new(&lock, RUN).unwrap();
    fixture(&rig, &lock, true);
    let private = evidence.private_dir();
    let live = StorageClass::Durable.store_root(evidence.root());
    for (index, path) in [
        private.join(RETURN_NAME),
        evidence.root().join(SENTINEL_NAME),
        private.join(RETURN_PREVIOUS),
        live,
    ]
    .into_iter()
    .enumerate()
    {
        let moved = rig.base.join(format!("moved-{index}"));
        fs::rename(&path, &moved).unwrap();
        symlink(&moved, &path).unwrap();
        assert_error(&lock, DAMAGED);
        assert_eq!(fs::read_link(&path).unwrap(), moved);
        fs::remove_file(&path).unwrap();
        fs::rename(moved, path).unwrap();
        staged(&lock);
    }
}

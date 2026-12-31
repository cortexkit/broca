use std::fs;

use broca_module_serve::state_root_lock;
use broca_module_serve::store_replacement::evidence::{
    Evidence, ExchangeIntent, ExchangeState, Journal, JournalPhase, Receipt, RecordedFloors,
    TransactionBinding, UndoDisposition, UndoState, JOURNAL_NAME, RECEIPT_NAME, SENTINEL_NAME,
};
use cortexkit_doctor::{runner, Finding, Mode, Severity};
use cortexkit_restore::answer::codes;
use cortexkit_restore::folder::{
    FolderEntry, Handoff, Restored, PROGRESS_NAME, REFUSED_NAME, RESTORED_NAME,
};
use serde_json::json;
use sha2::{Digest, Sha256};

use super::{new, snapshot, Fixture};

const RUN: &str = "rr_synthetic";
const UNFINISHED: &str = "state.restore_unfinished";
const ADVICE: &str =
    "The chat restore or Undo is not complete. If it has stopped, run `ck restore`.";
const UNREADABLE: &str = "state.marker_unreadable";
const MARKER_ADVICE: &str =
    "Model Runner cannot check a startup marker. Check the data folder before starting it again.";

fn checks(fixture: &Fixture) -> [(Mode, Vec<Finding>); 2] {
    [Mode::Quick, Mode::Full].map(|mode| {
        let before = snapshot::take(&fixture.root).unwrap();
        let answer =
            runner::check(env!("CARGO_BIN_EXE_ck-broca"), mode, &fixture.options()).unwrap();
        assert_eq!(snapshot::take(&fixture.root).unwrap(), before, "{mode:?}");
        (mode, answer.findings().to_vec())
    })
}

fn expect_unfinished(fixture: &Fixture) {
    expect_only_error(fixture, UNFINISHED, ADVICE);
}

fn expect_only_error(fixture: &Fixture, id: &str, summary: &str) {
    let findings = checks(fixture);
    for (mode, found) in &findings {
        assert_eq!(found.len(), 1, "{mode:?}: {findings:?}");
        assert_eq!(found[0].id().as_str(), id, "{mode:?}: {findings:?}");
        assert_eq!(found[0].severity(), Severity::Error);
        assert_eq!(found[0].summary(), summary);
        assert!(found[0].evidence().is_empty());
        assert!(found[0].fix().plan().is_none());
    }
}

fn expect_state(fixture: &Fixture, expected: &[&str]) {
    for (mode, found) in checks(fixture) {
        let state: Vec<_> = found
            .iter()
            .map(|finding| finding.id().as_str())
            .filter(|id| id.starts_with("state."))
            .collect();
        assert_eq!(state, expected, "{mode:?}: {found:?}");
    }
}

fn write_record(path: &std::path::Path, value: impl serde::Serialize) {
    fs::write(
        path,
        serde_json::to_vec(&json!({"version": 1, "data": value})).unwrap(),
    )
    .unwrap();
}

fn leave_completed_journal(fixture: &Fixture, evidence: &Evidence<'_>) -> (Handoff, Journal) {
    let undo = fixture.root.join("undo");
    fs::create_dir(&undo).unwrap();
    let handoff = Handoff::new(
        "broca",
        vec![FolderEntry::new("broca/session-store-durable", "entry")],
    )
    .with_restore_run(RUN)
    .with_undo(undo.to_str().unwrap());
    let original = serde_json::to_vec(&handoff).unwrap();
    let binding = TransactionBinding {
        run: RUN.into(),
        plan_sha256: "b".repeat(64),
        document_sha256: format!("{:x}", Sha256::digest(&original)),
        destination: fixture.state(),
        resolved_destination: evidence.root().to_path_buf(),
        resolved_undo: undo.canonicalize().unwrap(),
        undo,
        addresses: Vec::new(),
        kept: Vec::new(),
        replaced: Vec::new(),
        reserved: Vec::new(),
        original_present: false,
    };
    let placement = serde_json::from_value(json!({
        "run": binding.run,
        "destination": binding.destination,
        "plan_sha256": binding.plan_sha256,
        "document_sha256": binding.document_sha256,
    }))
    .unwrap();
    let journal = Journal {
        binding,
        placement,
        original,
        phase: JournalPhase::Complete(ExchangeIntent {
            candidate: "candidate".into(),
            candidate_digest: "c".repeat(64),
            old_digest: None,
            closed_at_place: Vec::new(),
            moved_at_place: Vec::new(),
            floors: RecordedFloors::default(),
            send_checkpoint: serde_json::from_value(json!({
                "version": 1,
                "exchange": "00000000000000000000000000000001",
                "previous": null,
                "addresses": "0".repeat(64),
                "length": 64,
                "sha256": "0".repeat(64),
                "binding": "0".repeat(64),
            }))
            .unwrap(),
        }),
    };
    fs::create_dir_all(evidence.private_dir()).unwrap();
    write_record(&evidence.private_dir().join(JOURNAL_NAME), &journal);
    assert!(matches!(
        evidence.read_journal().unwrap().unwrap().phase,
        JournalPhase::Complete(_)
    ));
    (handoff, journal)
}

#[test]
fn restore_doctor_stopped_restore_keeps_stores_closed() {
    let (fixture, state) = new("stopped-restore");
    let lock = state_root_lock::acquire(&state).unwrap();
    Evidence::new(&lock, RUN)
        .unwrap()
        .ensure_sentinel()
        .unwrap();
    drop(lock);
    fs::write(state.join("run-index.db"), b"not sqlite").unwrap();

    expect_unfinished(&fixture);
}

#[test]
fn restore_doctor_active_restore_gets_neutral_advice() {
    let (fixture, state) = new("active-restore");
    let lock = state_root_lock::acquire(&state).unwrap();
    Evidence::new(&lock, RUN)
        .unwrap()
        .ensure_sentinel()
        .unwrap();
    fs::write(state.join("run-index.db"), b"not sqlite").unwrap();

    expect_unfinished(&fixture);
    drop(lock);
}

#[test]
fn restore_doctor_stopped_undo_is_visible_after_journal_removal() {
    let (fixture, state) = new("stopped-undo");
    let lock = state_root_lock::acquire(&state).unwrap();
    let evidence = Evidence::new(&lock, RUN).unwrap();
    evidence.ensure_sentinel().unwrap();
    let (_, journal) = leave_completed_journal(&fixture, &evidence);
    let JournalPhase::Complete(intent) = journal.phase else {
        unreachable!();
    };
    let receipt = Receipt {
        binding: journal.binding,
        storage: None,
        handoff_folder: fixture.root.join("backup"),
        exchange: ExchangeState::Complete(intent),
        undo_state: UndoState::Undone(UndoDisposition::TakeBack),
    };
    // Undo commits the receipt before it clears the sentinel. Simulate a stop between them.
    write_record(&receipt.binding.undo.join(RECEIPT_NAME), &receipt);
    fs::remove_dir_all(evidence.private_dir()).unwrap();
    drop(lock);

    expect_unfinished(&fixture);
}

#[test]
fn restore_doctor_refusal_alone_is_reported() {
    let (fixture, state) = new("refused-restore");
    Restored::refuse_in(&state, codes::HERE_UNREADABLE).unwrap();
    expect_unfinished(&fixture);
}

#[test]
fn restore_doctor_completed_journal_is_clean_only_after_acknowledgment() {
    let (fixture, state) = new("acknowledged-restore");
    let lock = state_root_lock::acquire(&state).unwrap();
    let (handoff, _) = leave_completed_journal(&fixture, &Evidence::new(&lock, RUN).unwrap());
    Restored::write(&state, &handoff, 10).unwrap();
    fs::write(state.join(PROGRESS_NAME), b"leftover progress").unwrap();
    drop(lock);

    // Startup removes the sentinel before the coordinator acknowledges the restored marker.
    expect_unfinished(&fixture);
    fs::remove_file(state.join(RESTORED_NAME)).unwrap();
    expect_state(&fixture, &[]);
}

#[test]
fn restore_doctor_keeps_missing_clean_and_removed_format_controls() {
    let fixture = Fixture::new("restore-controls");
    expect_state(&fixture, &["state.not_initialized"]);
    let state = fixture.state();
    broca_owner_only::create_dir_all(&state).unwrap();
    expect_state(&fixture, &[]);
    fs::write(state.join(SENTINEL_NAME), b"broca-state/2\n").unwrap();
    expect_state(&fixture, &["state.format_removed"]);
}

#[test]
fn restore_doctor_rejects_marker_directories() {
    let (fixture, state) = new("restore-marker-directories");
    fs::write(state.join("run-index.db"), b"not sqlite").unwrap();
    for name in [REFUSED_NAME, RESTORED_NAME, SENTINEL_NAME] {
        let marker = state.join(name);
        fs::create_dir(&marker).unwrap();
        expect_only_error(&fixture, UNREADABLE, MARKER_ADVICE);
        fs::remove_dir(&marker).unwrap();
    }
}

#[cfg(unix)]
#[test]
fn restore_doctor_does_not_follow_marker_or_transaction_links() {
    let (fixture, state) = new("linked-restore-evidence");
    fs::write(state.join("run-index.db"), b"not sqlite").unwrap();
    let target = fixture.root.join("outside-state");
    let lock = state_root_lock::acquire(&target).unwrap();
    let evidence = Evidence::new(&lock, RUN).unwrap();
    evidence.ensure_sentinel().unwrap();
    fs::write(
        evidence.private_dir().join(JOURNAL_NAME),
        b"outside journal",
    )
    .unwrap();
    std::os::unix::fs::symlink(
        evidence.private_dir(),
        state.join(evidence.private_dir().file_name().unwrap()),
    )
    .unwrap();
    drop(lock);
    Restored::refuse_in(&target, codes::HERE_UNREADABLE).unwrap();
    for name in [SENTINEL_NAME, REFUSED_NAME] {
        let marker = state.join(name);
        std::os::unix::fs::symlink(target.join(name), &marker).unwrap();
        expect_only_error(&fixture, UNREADABLE, MARKER_ADVICE);
        fs::remove_file(marker).unwrap();
    }
}

use std::num::NonZeroU64;
use std::sync::atomic::{AtomicUsize, Ordering};

use broca_session_store::backend::SessionAddr;
use cortexkit_restore::folder::{FolderEntry, Handoff};
use serde_json::json;
use sha2::{Digest, Sha256};

use crate::state_root_lock;

use super::*;

mod record_cuts;
mod staged_return;
mod transitions;
mod tree_progress;

const RUN: &str = "restore_A-9";

struct Rig {
    base: PathBuf,
    state: PathBuf,
    undo: PathBuf,
    handoff: PathBuf,
}

impl Rig {
    fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let base = broca_test_support::scratch_root().join(format!(
            "broca-restore-evidence-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let state = base.join("state");
        let undo = base.join("undo");
        let handoff = base.join("handoff");
        fs::create_dir_all(&state).unwrap();
        fs::create_dir(&undo).unwrap();
        fs::create_dir(&handoff).unwrap();
        Self {
            base,
            state,
            undo,
            handoff,
        }
    }

    fn lock(&self) -> StateRootLock {
        state_root_lock::acquire(&self.state).unwrap()
    }

    fn handoff(&self) -> Handoff {
        Handoff::new(
            "broca",
            vec![FolderEntry::new("broca/session-store-durable", "entry")],
        )
        .with_restore_run(RUN)
        .with_run("a".repeat(32))
        .with_undo(self.undo.to_str().unwrap())
    }

    fn records(&self, original_present: bool) -> (Journal, Receipt) {
        self.handoff().write(&self.handoff).unwrap();
        let mut original = fs::read(self.handoff.join("restore.json")).unwrap();
        original.extend_from_slice(b"\n  \n");
        let binding = TransactionBinding {
            run: RUN.into(),
            plan_sha256: "b".repeat(64),
            document_sha256: format!("{:x}", Sha256::digest(&original)),
            destination: self.state.clone(),
            resolved_destination: fs::canonicalize(&self.state).unwrap(),
            undo: self.undo.clone(),
            resolved_undo: fs::canonicalize(&self.undo).unwrap(),
            addresses: vec![SessionAddr("ab".repeat(8))],
            kept: Vec::new(),
            replaced: Vec::new(),
            reserved: Vec::new(),
            original_present,
        };
        let placement = serde_json::from_value(json!({
            "run": RUN,
            "destination": self.state,
            "plan_sha256": binding.plan_sha256,
            "document_sha256": binding.document_sha256,
        }))
        .unwrap();
        let receipt = Receipt {
            binding: binding.clone(),
            storage: Some(json!({"backend": {"backend": "sqlite", "path": "test"}})),
            handoff_folder: self.handoff.clone(),
            exchange: ExchangeState::NotStarted { floors: None },
            undo_state: UndoState::None,
        };
        (
            Journal {
                binding,
                placement,
                original,
                phase: JournalPhase::Placing,
            },
            receipt,
        )
    }
}

impl Drop for Rig {
    fn drop(&mut self) {
        broca_test_support::remove_rig_dir(&self.base);
    }
}

fn intent(original_present: bool) -> ExchangeIntent {
    ExchangeIntent {
        candidate: "candidate".into(),
        candidate_digest: "c".repeat(64),
        old_digest: original_present.then(|| "d".repeat(64)),
        closed_at_place: Vec::new(),
        moved_at_place: Vec::new(),
        send_checkpoint: SendCheckpointSeal::fixture(),
        floors: RecordedFloors {
            features: ["test-feature".into()].into(),
            formats: [
                ("sessions".into(), NonZeroU64::new(5).unwrap()),
                ("other".into(), NonZeroU64::new(10).unwrap()),
            ]
            .into(),
        },
    }
}

#[test]
fn phase_pairs_and_shared_identity() {
    let rig = Rig::new();
    let (mut journal, mut receipt) = rig.records(true);
    let intent = intent(true);
    let exchanges = [
        ExchangeState::NotStarted { floors: None },
        ExchangeState::Exchanging(intent.clone()),
        ExchangeState::Complete(intent.clone()),
    ];
    let phases = [
        JournalPhase::Placing,
        JournalPhase::Placed,
        JournalPhase::Exchanging(intent.clone()),
        JournalPhase::Complete(intent),
    ];
    // Columns: absent, placing, placed, exchanging, complete.
    let valid = [
        [true, true, true, false, false],
        [false, false, true, true, false],
        [true, false, false, true, true],
    ];
    for (row, exchange) in exchanges.into_iter().enumerate() {
        receipt.exchange = exchange;
        assert_eq!(validate_pair(&receipt, None).is_ok(), valid[row][0]);
        for (col, phase) in phases.iter().enumerate() {
            journal.phase = phase.clone();
            assert_eq!(
                validate_pair(&receipt, Some(&journal)).is_ok(),
                valid[row][col + 1]
            );
        }
    }
    let JournalPhase::Complete(intent) = &mut journal.phase else {
        unreachable!()
    };
    intent.candidate = "foreign-candidate".into();
    assert_eq!(validate_pair(&receipt, Some(&journal)), Err(DAMAGED));
    journal.phase = JournalPhase::Placing;
    receipt.exchange = ExchangeState::NotStarted { floors: None };
    journal.binding.plan_sha256 = "f".repeat(64);
    assert_eq!(validate_pair(&receipt, Some(&journal)), Err(DAMAGED));
}

#[test]
fn empty_foreign_private_directory_is_not_evidence() {
    let rig = Rig::new();
    let lock = rig.lock();
    let state = Evidence::new(&lock, RUN).unwrap();
    let leftover = rig.state.join(format!("{PRIVATE_PREFIX}other"));
    fs::create_dir(&leftover).unwrap();
    assert!(active_transaction(&lock).unwrap().is_none());
    state.check_private_folder().unwrap();
    assert!(leftover.is_dir());

    fs::write(leftover.join("foreign"), b"kept").unwrap();
    assert_eq!(state.check_private_folder(), Err(DAMAGED));
    let foreign = Evidence::new(&lock, "other").unwrap();
    assert_eq!(
        foreign.remove_empty_private_dir(),
        Err(CheckError::NotFinished)
    );
    assert_eq!(fs::read(leftover.join("foreign")).unwrap(), b"kept");
}

#[test]
fn empty_private_leftover_with_different_case_does_not_block_placement() {
    let rig = Rig::new();
    let (journal, receipt) = rig.records(false);
    let lock = rig.lock();
    let state = Evidence::new(&lock, RUN).unwrap();
    let other = rig
        .state
        .join(format!("{PRIVATE_PREFIX}{}", RUN.to_ascii_uppercase()));
    fs::create_dir(&other).unwrap();
    let undo = state.undo(&rig.undo).unwrap();
    undo.write_receipt(&receipt).unwrap();
    undo.write_journal(&journal).unwrap();
    assert_eq!(active_transaction(&lock).unwrap().as_deref(), Some(RUN));
}

#[test]
fn sentinel_is_exact_bounded_and_never_replaces_foreign_bytes() {
    let rig = Rig::new();
    let lock = rig.lock();
    let path = rig.state.join(SENTINEL_NAME);
    assert!(matches!(
        Evidence::new(&lock, "../bad"),
        Err(CheckError::Refused(codes::RUN_UNKNOWN))
    ));
    let maximal = "A".repeat(64);
    let state = Evidence::new(&lock, &maximal).unwrap();
    assert_eq!(state.sentinel(), Ok(false));
    state.ensure_sentinel().unwrap();
    assert_eq!(
        fs::read(&path).unwrap(),
        format!("{SENTINEL_PREFIX}{maximal}").as_bytes()
    );
    assert_eq!(state.sentinel(), Ok(true));
    state.remove_sentinel().unwrap();
    assert!(!path.exists());

    for foreign in [
        format!("{SENTINEL_PREFIX}{maximal}\n"),
        format!("{SENTINEL_PREFIX}another-run"),
        "not our state format".into(),
    ] {
        fs::write(&path, &foreign).unwrap();
        assert_eq!(state.sentinel(), Err(DAMAGED));
        assert_eq!(state.ensure_sentinel(), Err(DAMAGED));
        assert_eq!(state.remove_sentinel(), Err(DAMAGED));
        assert_eq!(fs::read(&path).unwrap(), foreign.as_bytes());
    }
}

#[test]
fn sentinel_publish_resumes_with_both_names() {
    let rig = Rig::new();
    let path = rig.state.join(SENTINEL_NAME);
    let temp = {
        let lock = rig.lock();
        let state = Evidence::new(&lock, RUN).unwrap();
        let temp = state.ensure_private_dir().unwrap().join(SENTINEL_TEMP);
        files::write_temp(&temp, format!("{SENTINEL_PREFIX}{RUN}").as_bytes()).unwrap();
        fs::hard_link(&temp, &path).unwrap();
        temp
    };
    assert!(temp.is_file());
    let lock = rig.lock();
    let state = Evidence::new(&lock, RUN).unwrap();
    state.ensure_sentinel().unwrap();
    assert_eq!(state.sentinel(), Ok(true));
    assert!(!temp.exists());
    state.remove_sentinel().unwrap();
    state.remove_empty_private_dir().unwrap();
}

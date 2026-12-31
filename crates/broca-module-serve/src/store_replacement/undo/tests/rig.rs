use std::cell::Cell;
use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};

use broca_records::session_storage::StorageClass;
use cortexkit_restore::call::CallKind;
use cortexkit_restore::folder::{
    FolderEntry, Handoff, Restored, PROGRESS_NAME, REFUSED_NAME, RESTORED_NAME,
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use super::super::super::evidence::{
    digest_tree, ExchangeIntent, Journal, JournalPhase, Receipt, RecordedFloors,
    TransactionBinding, TreeKind, PREVIOUS_NAME, PRIVATE_PREFIX, RECEIPT_NAME, SENTINEL_NAME,
    TAKEN_BACK_NAME,
};
use super::super::super::handoff::{preflight_typed, Placement, ENTRY};
use super::*;

pub(super) const RUN: &str = "fixture_undo";
pub(super) const STOPPED: CheckError = CheckError::NotFinished;
pub(super) const OLD: &[u8] = b"original chat data";
pub(super) const NEW: &[u8] = b"message added after restore";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Original {
    Nonempty,
    Empty,
    Absent,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Forward {
    ReceiptOnly,
    Unmoved,
    Saved,
    Installed,
    Complete,
    Acknowledged,
}

#[derive(Default)]
pub(super) struct Run {
    pub answers: Cell<usize>,
    pub callbacks: Cell<usize>,
    pub callback_error: bool,
}

pub(super) struct Rig {
    pub base: PathBuf,
    pub state: PathBuf,
    pub undo: PathBuf,
    pub backup: PathBuf,
    pub original: Original,
}

impl Rig {
    pub fn new(original: Original) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let base = broca_test_support::scratch_root().join(format!(
            "replacement-undo-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&base).unwrap();
        let base = base.canonicalize().unwrap();
        let rig = Self {
            state: base.join("state"),
            undo: base.join("undo"),
            backup: base.join("backup"),
            base,
            original,
        };
        fs::create_dir(&rig.undo).unwrap();
        rig
    }

    pub fn place(&self) {
        let lock = self.lock();
        let evidence = Evidence::new(&lock, RUN).unwrap();
        if self.original != Original::Absent {
            fs::create_dir(self.live()).unwrap();
            if self.original == Original::Nonempty {
                fs::write(self.live().join("old"), OLD).unwrap();
            }
        }
        let entry = self.backup.join("entry");
        fs::create_dir_all(&entry).unwrap();
        let mut row = FolderEntry::new(ENTRY, "entry");
        row.digest = Some(
            digest_tree(&entry, TreeKind::Entry, |_| Ok(()))
                .unwrap()
                .sha256,
        );
        let handoff = Handoff::new(MODULE, vec![row])
            .with_restore_run(RUN)
            .with_undo(self.undo.to_str().unwrap());
        handoff.write(&self.backup).unwrap();
        let original = fs::read(self.backup.join("restore.json")).unwrap();
        let binding = TransactionBinding {
            run: RUN.into(),
            plan_sha256: plan_digest(&plan()),
            document_sha256: format!("{:x}", Sha256::digest(&original)),
            destination: self.state.clone(),
            resolved_destination: evidence.root().to_path_buf(),
            undo: self.undo.clone(),
            resolved_undo: self.undo.canonicalize().unwrap(),
            addresses: Vec::new(),
            original_present: self.original != Original::Absent,
        };
        let mut journal = Journal {
            placement: Placement {
                run: RUN.into(),
                destination: binding.destination.clone(),
                plan_sha256: binding.plan_sha256.clone(),
                document_sha256: binding.document_sha256.clone(),
            },
            binding,
            original,
            phase: JournalPhase::Placing,
        };
        let undo = evidence.undo(&self.undo).unwrap();
        undo.write_receipt(&Receipt {
            binding: journal.binding.clone(),
            storage: Some(storage(&self.state, "run-index.db")),
            handoff_folder: self.backup.clone(),
            exchange: ExchangeState::NotStarted { floors: None },
            undo_state: UndoState::None,
        })
        .unwrap();
        undo.write_journal(&journal).unwrap();
        evidence.ensure_sentinel().unwrap();
        fs::create_dir(self.private().join("stage")).unwrap();
        Restored::write(&self.state, &handoff, 100).unwrap();
        journal.phase = JournalPhase::Placed;
        undo.write_journal(&journal).unwrap();
    }

    pub fn forward(&self, phase: Forward) {
        self.place();
        let lock = self.lock();
        let evidence = Evidence::new(&lock, RUN).unwrap();
        let undo = evidence.undo(&self.undo).unwrap();
        let mut journal = evidence.read_journal().unwrap().unwrap();
        let mut receipt = undo.read_receipt().unwrap().unwrap();
        fs::create_dir(self.candidate()).unwrap();
        fs::write(self.candidate().join("new"), NEW).unwrap();
        let digest = |path: &Path| {
            digest_tree(path, TreeKind::Class, |_| Ok(()))
                .unwrap()
                .sha256
        };
        let intent = ExchangeIntent {
            candidate: "candidate-1234".into(),
            candidate_digest: digest(&self.candidate()),
            old_digest: receipt
                .binding
                .original_present
                .then(|| digest(&self.live())),
            floors: RecordedFloors::default(),
            send_checkpoint: crate::store_replacement::evidence::SendCheckpointSeal::fixture(),
        };
        receipt.exchange = ExchangeState::Exchanging(intent.clone());
        undo.write_receipt(&receipt).unwrap();
        if phase == Forward::ReceiptOnly {
            return;
        }
        journal.phase = JournalPhase::Exchanging(intent.clone());
        undo.write_journal(&journal).unwrap();
        if phase == Forward::Unmoved {
            return;
        }
        if receipt.binding.original_present {
            fs::rename(self.live(), self.previous()).unwrap();
        }
        if phase == Forward::Saved {
            return;
        }
        fs::rename(self.candidate(), self.live()).unwrap();
        if phase == Forward::Installed {
            return;
        }
        receipt.exchange = ExchangeState::Complete(intent.clone());
        undo.write_receipt(&receipt).unwrap();
        journal.phase = JournalPhase::Complete(intent);
        undo.write_journal(&journal).unwrap();
        if phase == Forward::Acknowledged {
            evidence.remove_sentinel().unwrap();
            fs::remove_file(self.marker()).unwrap();
            fs::remove_dir_all(self.private()).unwrap();
        }
    }

    pub fn cancel_intent(&self) {
        let lock = self.lock();
        let evidence = Evidence::new(&lock, RUN).unwrap();
        let undo = evidence.undo(&self.undo).unwrap();
        let mut receipt = undo.read_receipt().unwrap().unwrap();
        let ExchangeState::Exchanging(intent) = receipt.exchange else {
            panic!("expected exchange intent");
        };
        receipt.exchange = ExchangeState::NotStarted {
            floors: Some(intent.floors),
        };
        undo.write_receipt(&receipt).unwrap();
    }

    pub async fn undo(&self, run: &Run) -> CheckResult<()> {
        self.attempt(run, &self.call(), Ok(self.answer()), &mut |_| Ok(()))
            .await
    }

    pub async fn attempt(
        &self,
        run: &Run,
        call: &Call,
        answer: CheckResult<RestoreRunReply>,
        hook: &mut (dyn FnMut(&ProgressStatus) -> io::Result<()> + Send),
    ) -> CheckResult<()> {
        self.attempt_mode(Mode::Immediate, run, call, answer, hook)
            .await
            .map(drop)
    }

    pub async fn attempt_mode(
        &self,
        mode: Mode,
        run: &Run,
        call: &Call,
        answer: CheckResult<RestoreRunReply>,
        hook: &mut (dyn FnMut(&ProgressStatus) -> io::Result<()> + Send),
    ) -> CheckResult<UndoOutcome> {
        with_answer(
            mode,
            call,
            async |root: &Path,
                   writer: CheckedWriter<'_>,
                   direction,
                   worked: &mut dyn FnMut(u64) -> CheckResult<()>| {
                run.callbacks.set(run.callbacks.get() + 1);
                assert_eq!(root, self.state);
                assert_eq!(direction, ProjectionDirection::Reverted);
                assert!(self.sentinel().is_file());
                assert!(writer.open().unwrap().is_none());
                assert!(!self.previous().exists());
                if run.callback_error {
                    return Err(UNKNOWN);
                }
                worked(1)
            },
            hook,
            async || {
                run.answers.set(run.answers.get() + 1);
                answer
            },
        )
        .await
    }

    pub async fn start_without_service(&self) -> CheckResult<()> {
        use crate::{module_connection::ModuleConnection, settings::gate::Gate};
        let lock = self.lock();
        let (module, daemon) = tokio::io::duplex(8192);
        drop(daemon);
        let connection = ModuleConnection::new(
            Box::new(module),
            Gate::ungated(subc_protocol::PROTOCOL_VERSION),
        );
        super::super::super::start::start(
            &lock,
            &connection,
            broca_test_support::EVENT_HANG_GUARD,
            1_000,
            async |_| panic!("Undo must not permit preparation"),
            async |_: &Path, _: CheckedWriter<'_>, _, _: &mut dyn FnMut(u64) -> CheckResult<()>| {
                panic!("Undo must not permit installation")
            },
            &mut |_| panic!("Undo must not permit a Start progress write"),
        )
        .await
    }

    pub fn place_again(&self, document: String) -> CheckResult<()> {
        let mut reply = self.answer();
        let step = reply.step.as_mut().unwrap();
        step.phase = Phase::Place;
        step.folder = Some(self.backup.clone());
        step.document_sha256 = Some(document);
        let call = Call {
            kind: CallKind::TakeOver {
                folder: self.backup.clone(),
                replace: false,
            },
            ..self.call()
        };
        preflight_typed(&call, &reply).map(drop)
    }

    pub fn answer(&self) -> RestoreRunReply {
        let plan = plan();
        RestoreRunReply::from_value(json!({
            "op":"restore.run", "state":"running", "run":RUN, "confirmed_at_ms":200,
            "plan_sha256":plan_digest(&plan), "plan":plan,
            "step":{"module":MODULE, "phase":"undo", "undo":self.undo,
                "storage":storage(&self.state, "run-index.db")}
        }))
        .unwrap()
    }

    pub fn call(&self) -> Call {
        Call {
            kind: CallKind::Undo {
                folder: self.undo.clone(),
            },
            run: Some(RUN.into()),
            json: true,
        }
    }

    fn lock(&self) -> crate::state_root_lock::StateRootLock {
        acquire_transaction_lock(&self.state).unwrap()
    }

    pub fn live(&self) -> PathBuf {
        StorageClass::Durable.store_root(&self.state)
    }
    pub fn private(&self) -> PathBuf {
        self.state.join(format!("{PRIVATE_PREFIX}{RUN}"))
    }
    pub fn journal(&self) -> PathBuf {
        self.private().join(JOURNAL_NAME)
    }
    pub fn candidate(&self) -> PathBuf {
        self.private().join("candidate-1234")
    }
    pub fn previous(&self) -> PathBuf {
        self.undo.join(PREVIOUS_NAME)
    }
    pub fn taken_back(&self) -> PathBuf {
        self.undo.join(TAKEN_BACK_NAME)
    }
    pub fn receipt_path(&self) -> PathBuf {
        self.undo.join(RECEIPT_NAME)
    }
    pub fn marker(&self) -> PathBuf {
        self.state.join(RESTORED_NAME)
    }
    pub fn refused(&self) -> PathBuf {
        self.state.join(REFUSED_NAME)
    }
    pub fn progress(&self) -> PathBuf {
        self.state.join(PROGRESS_NAME)
    }
    pub fn sentinel(&self) -> PathBuf {
        self.state.join(SENTINEL_NAME)
    }

    pub fn receipt(&self) -> Receipt {
        let lock = self.lock();
        Evidence::new(&lock, RUN)
            .unwrap()
            .undo(&self.undo)
            .unwrap()
            .read_receipt()
            .unwrap()
            .unwrap()
    }

    pub fn clean(&self) {
        for path in [
            self.sentinel(),
            self.private(),
            self.marker(),
            self.refused(),
            self.progress(),
            self.previous(),
        ] {
            assert!(!path.exists(), "{path:?}");
        }
        assert!(matches!(self.receipt().undo_state, UndoState::Undone(_)));
    }

    pub fn original_restored(&self) {
        match self.original {
            Original::Nonempty => assert_eq!(fs::read(self.live().join("old")).unwrap(), OLD),
            Original::Empty => assert_eq!(fs::read_dir(self.live()).unwrap().count(), 0),
            Original::Absent => assert!(!self.live().exists()),
        }
        assert!(!self.live().join("new").exists());
    }

    pub fn snapshot(&self) -> BTreeMap<PathBuf, Option<Vec<u8>>> {
        let mut saved = BTreeMap::new();
        let mut pending = vec![self.state.clone(), self.undo.clone()];
        while let Some(path) = pending.pop() {
            if path.is_dir() {
                pending.extend(
                    fs::read_dir(&path)
                        .unwrap()
                        .map(|item| item.unwrap().path()),
                );
                saved.insert(path, None);
            } else if path.is_file() {
                let bytes = fs::read(&path).unwrap();
                saved.insert(path, Some(bytes));
            }
        }
        saved
    }
}

impl Drop for Rig {
    fn drop(&mut self) {
        broca_test_support::remove_rig_dir(&self.base);
    }
}

pub(super) fn storage(root: &Path, name: &str) -> Value {
    json!({"module_id":MODULE, "storage_namespace":"default", "isolation":{"kind":"module"},
           "backend":{"backend":"sqlite", "path":root.join(name)}})
}

pub(super) fn plan() -> Value {
    json!({"schema":"cortexkit.restore-plan/v1", "this_computer":false,
        "here":{"machine_id":"new-computer"}, "joined":true,
        "backup":{"account_id":"owner", "device":"other", "manifest_id":"backup",
                  "commit_hash":"b".repeat(64), "made_at_ms":100},
        "modules":[{"module":MODULE, "version":env!("CARGO_PKG_VERSION"),
                    "how":"command", "entries":[ENTRY]}], "space":[]})
}

pub(super) fn plan_digest(plan: &Value) -> String {
    format!("{:x}", Sha256::digest(serde_jcs::to_vec(plan).unwrap()))
}

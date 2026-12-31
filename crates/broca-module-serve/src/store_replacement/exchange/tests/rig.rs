use std::cell::Cell;
use std::fs;
use std::future::ready;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use broca_protocol::BindIdentity;
use broca_session_store::backend::{LocalBackend, SessionAddr};
use broca_session_store::keys::DeploymentKey;
use broca_session_store::session::Session;
use broca_store::SqliteStore;
use cortexkit_restore::folder::{
    FolderEntry, Handoff, Restored, DOCUMENT_NAME, REFUSED_NAME, RESTORED_NAME,
};
use cortexkit_restore::run::RestoreRunReply;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use super::super::super::candidate::{
    prepare_checked_place, KeyStatus, PreparationKeys, StagedPlaceCheckpoint,
};
use super::super::super::evidence::{
    digest_tree, Receipt, TransactionBinding, TreeKind, UndoState, PREVIOUS_NAME, SENTINEL_NAME,
};
use super::super::super::handoff::{Placement, ENTRY, MODULE};
use super::super::super::intent::record_intent;
use super::super::super::place::STAGE_DIR;
use super::super::super::tree::copy_tree;
use super::*;

pub(super) const RUN: &str = "fixture_exchange";
pub(super) const STOPPED: CheckError = CheckError::NotFinished;
pub(super) const CALLBACK_WORK: u64 = 123_456_789;
const OLD: &[u8] = b"existing durable data";

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum Original {
    Absent,
    Empty,
    Nonempty,
}

#[derive(Default)]
pub(super) struct Run {
    pub(super) asks: Cell<usize>,
    pub(super) callbacks: Cell<usize>,
    pub last_gate: Option<CheckError>,
    pub callback_error: bool,
    pub rebuild: bool,
}

impl Run {
    pub fn counts(&self) -> (usize, usize) {
        (self.asks.get(), self.callbacks.get())
    }
}

pub(super) struct Rig {
    base: PathBuf,
    pub state: PathBuf,
    pub undo: PathBuf,
    pub backup: PathBuf,
    pub addr: SessionAddr,
    original: Original,
    cleanup: bool,
}

impl Rig {
    pub async fn place(original: Original) -> Self {
        Self::place_inner(original, false).await.0
    }

    pub async fn place_with_index(original: Original) -> (Self, SqliteStore) {
        let (rig, index) = Self::place_inner(original, true).await;
        (rig, index.unwrap())
    }

    async fn place_inner(original: Original, index: bool) -> (Self, Option<SqliteStore>) {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let base = broca_test_support::scratch_root().join(format!(
            "replacement-exchange-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&base).unwrap();
        let mut rig = Self::at_base(base.canonicalize().unwrap(), original);
        rig.cleanup = true;
        fs::create_dir_all(rig.backup.join("entry")).unwrap();
        fs::create_dir(&rig.undo).unwrap();
        let lock = rig.lock();
        if original != Original::Absent {
            fs::create_dir(rig.live()).unwrap();
            if original == Original::Nonempty {
                fs::create_dir(rig.live().join("heads")).unwrap();
                fs::write(rig.live().join("existing"), OLD).unwrap();
            }
        }
        let index = index.then(|| {
            let index = SqliteStore::open(rig.state.join("run-index.db")).unwrap();
            broca_core::SessionInventory::rebuild_inventory(&index, &rig.state).unwrap();
            index
        });
        let entry = rig.backup.join("entry");
        let chat = Session::create(
            LocalBackend::new(&entry),
            rig.addr.clone(),
            broca_module::store_open::triple(&Self::bind()),
            &DeploymentKey::unloaded(None),
            false,
        )
        .await
        .unwrap();
        chat.close().await.unwrap();

        let evidence = Evidence::new(&lock, RUN).unwrap();
        let mut folder = FolderEntry::new(ENTRY, "entry");
        folder.digest = Some(
            digest_tree(&entry, TreeKind::Entry, |_| Ok(()))
                .unwrap()
                .sha256,
        );
        let handoff = Handoff::new(MODULE, vec![folder])
            .with_restore_run(RUN)
            .with_undo(rig.undo.to_str().unwrap());
        let original = serde_json::to_vec(&handoff).unwrap();
        fs::write(rig.backup.join(DOCUMENT_NAME), &original).unwrap();
        let binding = TransactionBinding {
            run: RUN.into(),
            plan_sha256: plan_digest(),
            document_sha256: format!("{:x}", Sha256::digest(&original)),
            destination: rig.state.clone(),
            resolved_destination: evidence.root().to_path_buf(),
            undo: rig.undo.clone(),
            resolved_undo: rig.undo.canonicalize().unwrap(),
            addresses: vec![rig.addr.clone()],
            kept: Vec::new(),
            replaced: Vec::new(),
            reserved: Vec::new(),
            original_present: rig.live().is_dir(),
        };
        let placement = Placement {
            run: binding.run.clone(),
            destination: binding.destination.clone(),
            plan_sha256: binding.plan_sha256.clone(),
            document_sha256: binding.document_sha256.clone(),
        };
        let receipt = Receipt {
            binding: binding.clone(),
            storage: Some(rig.storage()),
            handoff_folder: rig.backup.clone(),
            exchange: ExchangeState::NotStarted { floors: None },
            undo_state: UndoState::None,
        };
        let mut journal = Journal {
            binding,
            placement,
            original,
            phase: JournalPhase::Placing,
        };
        let undo = evidence.undo(&rig.undo).unwrap();
        undo.write_receipt(&receipt).unwrap();
        undo.write_journal(&journal).unwrap();
        evidence.ensure_sentinel().unwrap();
        let stage = evidence.private_dir().join(STAGE_DIR);
        fs::create_dir(&stage).unwrap();
        fs::write(stage.join(DOCUMENT_NAME), &journal.original).unwrap();
        copy_tree(&entry, &stage.join("entry"), TreeKind::Entry, |_| Ok(())).unwrap();
        Restored::write(evidence.root(), &Handoff::open(&stage, MODULE).unwrap(), 10).unwrap();
        journal.phase = JournalPhase::Placed;
        undo.write_journal(&journal).unwrap();
        (rig, index)
    }

    pub fn at_base(base: PathBuf, original: Original) -> Self {
        let addr = SessionAddr(broca_core::session_addr(&Self::bind()));
        Self {
            state: base.join("state"),
            backup: base.join("backup"),
            undo: base.join("undo"),
            addr,
            base,
            original,
            cleanup: false,
        }
    }

    pub fn bind() -> BindIdentity {
        BindIdentity::new("/synthetic/exchange", "broca", "exchange-chat")
    }

    fn storage(&self) -> Value {
        json!({"module_id":MODULE, "storage_namespace":"default", "isolation":{"kind":"module"},
               "backend":{"backend":"sqlite", "path":self.state.join("run-index.db")}})
    }

    pub fn lock(&self) -> StateRootLock {
        crate::state_root_lock::acquire(&self.state).unwrap()
    }

    pub fn live(&self) -> PathBuf {
        StorageClass::Durable.store_root(&self.state)
    }

    pub fn previous(&self) -> PathBuf {
        self.undo.join(PREVIOUS_NAME)
    }

    pub fn candidate(&self) -> PathBuf {
        let lock = self.lock();
        let evidence = Evidence::new(&lock, RUN).unwrap();
        let JournalPhase::Exchanging(intent) = evidence.read_journal().unwrap().unwrap().phase
        else {
            panic!("expected a committed exchange intent")
        };
        evidence.private_dir().join(intent.candidate)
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

    pub fn sentinel(&self) -> PathBuf {
        self.state.join(SENTINEL_NAME)
    }

    pub fn still_pending(&self) {
        assert!(self.state.join(RESTORED_NAME).is_file());
        assert!(!self.state.join(REFUSED_NAME).exists());
    }

    pub fn unmoved(&self) {
        assert!(!self.previous().exists());
        self.assert_original(&self.live());
        assert!(self.candidate().is_dir());
        self.still_pending();
    }

    fn assert_original(&self, path: &Path) {
        match self.original {
            Original::Absent => assert!(!path.exists()),
            Original::Empty => assert_eq!(fs::read_dir(path).unwrap().count(), 0),
            Original::Nonempty => assert_eq!(fs::read(path.join("existing")).unwrap(), OLD),
        }
    }

    pub fn installed(&self) {
        self.assert_original(&self.previous());
        assert!(self
            .live()
            .join("heads")
            .join(&self.addr.0)
            .join("head")
            .is_file());
        assert!(!self.candidate().exists());
    }

    pub fn completed(&self) {
        self.installed();
        self.still_pending();
        assert!(self.sentinel().is_file());
        assert!(matches!(
            self.receipt().exchange,
            ExchangeState::Complete(_)
        ));
    }

    pub async fn fresh(&self, run: &Run) -> CheckResult<()> {
        self.attempt(run, true, |_| Ok(())).await
    }

    pub async fn resume(&self, run: &Run) -> CheckResult<()> {
        self.attempt(run, false, |_| Ok(())).await
    }

    pub async fn attempt(
        &self,
        run: &Run,
        fresh: bool,
        mut worked: impl FnMut(u64) -> CheckResult<()>,
    ) -> CheckResult<()> {
        let lock = self.lock();
        let evidence = Evidence::new(&lock, RUN)?;
        let journal = evidence.read_journal()?.ok_or(DAMAGED)?;
        self.confirm(&lock, &journal, run)?;
        let confirm = async |journal: &Journal| self.confirm(&lock, journal, run);
        let project = async |root: &Path,
                             writer: CheckedWriter<'_>,
                             direction,
                             worked: &mut dyn FnMut(u64) -> CheckResult<()>| {
            run.callbacks.set(run.callbacks.get() + 1);
            assert_eq!(root, self.state);
            assert_eq!(direction, ProjectionDirection::Installed);
            assert_eq!(
                fs::read(self.sentinel()).unwrap(),
                format!("broca-restore-pending/v1:{RUN}").as_bytes()
            );
            assert!(crate::state_root_lock::acquire(&self.state).is_err());
            assert!(LocalBackend::new(self.live())
                .read_stored_head(&self.addr)
                .unwrap()
                .is_some());
            assert_eq!(
                writer.open().unwrap().is_some(),
                self.state.join("run-index.db").exists()
            );
            if run.callback_error {
                return Err(CheckError::Refused(codes::RUN_UNKNOWN));
            }
            if run.rebuild {
                return project_chats(root, writer, direction, worked).await;
            }
            worked(CALLBACK_WORK)
        };
        if fresh {
            let staged = self.prepare(&lock, &evidence, &journal).await?;
            let compared =
                record_intent(&evidence, staged.candidate(), staged.seal(), &mut worked)?;
            install(&lock, compared, 1, confirm, project, &mut worked).await?;
        } else {
            resume(&lock, &evidence, 1, confirm, project, &mut worked).await?;
        }
        Ok(())
    }

    async fn prepare<'a>(
        &self,
        lock: &'a StateRootLock,
        evidence: &'a Evidence<'a>,
        journal: &'a Journal,
    ) -> CheckResult<StagedPlaceCheckpoint<'a>> {
        prepare_checked_place(
            lock,
            evidence,
            journal,
            1200,
            |_| {
                ready(Ok(PreparationKeys {
                    deployment: Arc::new(DeploymentKey::unloaded(None)),
                    status: KeyStatus::Settled,
                    absent: Default::default(),
                }))
            },
            |_| Ok(()),
        )
        .await?
        .stage_checkpoint(
            std::num::NonZeroU128::MIN,
            super::super::super::evidence::SendCheckpointPredecessor::FirstExchange,
        )
    }

    fn confirm(&self, lock: &StateRootLock, journal: &Journal, run: &Run) -> CheckResult<()> {
        let last = run.asks.get() > 0;
        run.asks.set(run.asks.get() + 1);
        let state = match run.last_gate.filter(|_| last) {
            Some(STOPPED) => return Err(STOPPED),
            Some(_) => "stopped",
            None => "running",
        };
        let reply = RestoreRunReply::from_value(json!({
            "op":"restore.run", "state":state, "run":RUN, "confirmed_at_ms":200,
            "plan":plan(), "plan_sha256":plan_digest(),
            "step":{"module":MODULE, "phase":"start", "storage":self.storage()}
        }))
        .unwrap();
        journal
            .placement
            .confirm_start_typed(lock, &journal.original, &reply)
            .map(drop)
    }
}

impl Drop for Rig {
    fn drop(&mut self) {
        if self.cleanup {
            broca_test_support::remove_rig_dir(&self.base);
        }
    }
}

fn plan() -> Value {
    json!({"schema":"cortexkit.restore-plan/v1", "this_computer":false,
        "here":{"machine_id":"new-computer"}, "joined":true,
        "backup":{"account_id":"owner", "device":"other", "manifest_id":"backup",
                  "commit_hash":"b".repeat(64), "made_at_ms":100},
        "modules":[{"module":MODULE, "version":env!("CARGO_PKG_VERSION"),
                    "how":"command", "entries":[ENTRY]}], "space":[]})
}

fn plan_digest() -> String {
    format!("{:x}", Sha256::digest(serde_jcs::to_vec(&plan()).unwrap()))
}

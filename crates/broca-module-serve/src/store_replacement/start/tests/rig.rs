use std::cell::Cell;
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use broca_protocol::BindIdentity;
use broca_records::session_storage::StorageClass;
use broca_session_store::backend::{LocalBackend, SessionAddr};
use broca_session_store::keys::DeploymentKey;
use broca_session_store::session::Session;
use cortexkit_restore::folder::{FolderEntry, Handoff, DOCUMENT_NAME, PROGRESS_NAME};
use cortexkit_restore::run::RestoreRunReply;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use super::super::super::candidate::{prepare_checked_place, KeyStatus};
use super::super::super::evidence::{
    digest_tree, ExchangeState, Receipt, TransactionBinding, TreeKind, JOURNAL_NAME, PREVIOUS_NAME,
    PRIVATE_PREFIX, RECEIPT_NAME,
};
use super::super::super::handoff::{Placement, ENTRY, MODULE};
use super::super::super::place::STAGE_DIR;
use super::super::super::tree::copy_tree;
use super::*;

pub(super) const RUN: &str = "fixture_start";
pub(super) const STOPPED: CheckError = CheckError::NotFinished;
const OLD: &[u8] = b"existing durable data";

#[derive(Clone, Copy, Default)]
pub(super) enum Answer {
    #[default]
    Start,
    Stopped,
    Silent,
}

#[derive(Default)]
pub(super) struct Run {
    pub answers: Vec<Answer>,
    pub callback_error: bool,
    pub key_error: bool,
    pub asks: Cell<usize>,
    pub keys: Cell<usize>,
    pub callbacks: Cell<usize>,
}

impl Run {
    pub fn counts(&self) -> (usize, usize, usize) {
        (self.asks.get(), self.keys.get(), self.callbacks.get())
    }
}

pub(super) struct Rig {
    base: PathBuf,
    pub state: PathBuf,
    pub undo: PathBuf,
    pub backup: PathBuf,
    addr: SessionAddr,
}

impl Rig {
    pub async fn placed() -> Self {
        Self::place(true).await
    }

    pub async fn placing() -> Self {
        Self::place(false).await
    }

    async fn place(stage: bool) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let base = broca_test_support::scratch_root().join(format!(
            "replacement-start-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&base).unwrap();
        let base = base.canonicalize().unwrap();
        let bind = BindIdentity::new("/synthetic/start", MODULE, "restored-chat");
        let rig = Self {
            state: base.join("state"),
            undo: base.join("undo"),
            backup: base.join("backup"),
            addr: SessionAddr(broca_core::session_addr(&bind)),
            base,
        };
        let entry = rig.backup.join("entry");
        fs::create_dir_all(&entry).unwrap();
        fs::create_dir(&rig.undo).unwrap();
        let lock = rig.lock();
        fs::create_dir_all(rig.live().join("heads")).unwrap();
        fs::write(rig.live().join("existing"), OLD).unwrap();
        let chat = Session::create(
            LocalBackend::new(&entry),
            rig.addr.clone(),
            broca_module::store_open::triple(&bind),
            &DeploymentKey::unloaded(None),
            false,
        )
        .await
        .unwrap();
        chat.close().await.unwrap();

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
        let evidence = Evidence::new(&lock, RUN).unwrap();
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
            original_present: true,
        };
        let placement = Placement {
            run: binding.run.clone(),
            destination: binding.destination.clone(),
            plan_sha256: binding.plan_sha256.clone(),
            document_sha256: binding.document_sha256.clone(),
        };
        let mut journal = Journal {
            binding,
            placement,
            original,
            phase: JournalPhase::Placing,
        };
        let undo = evidence.undo(&rig.undo).unwrap();
        undo.write_receipt(&Receipt {
            binding: journal.binding.clone(),
            storage: Some(rig.storage()),
            handoff_folder: rig.backup.clone(),
            exchange: ExchangeState::NotStarted { floors: None },
            undo_state: UndoState::None,
        })
        .unwrap();
        undo.write_journal(&journal).unwrap();
        if !stage {
            return rig;
        }
        evidence.ensure_sentinel().unwrap();
        let stage = rig.private().join(STAGE_DIR);
        fs::create_dir(&stage).unwrap();
        fs::write(stage.join(DOCUMENT_NAME), &journal.original).unwrap();
        copy_tree(&entry, &stage.join("entry"), TreeKind::Entry, |_| Ok(())).unwrap();
        Restored::write(&rig.state, &Handoff::open(&stage, MODULE).unwrap(), 10).unwrap();
        journal.phase = JournalPhase::Placed;
        undo.write_journal(&journal).unwrap();
        rig
    }

    pub fn lock(&self) -> StateRootLock {
        crate::state_root_lock::acquire(&self.state).unwrap()
    }

    pub fn private(&self) -> PathBuf {
        self.state.join(format!("{PRIVATE_PREFIX}{RUN}"))
    }

    pub fn journal(&self) -> PathBuf {
        self.private().join(JOURNAL_NAME)
    }

    pub fn saved(&self) -> PathBuf {
        self.undo.join(RECEIPT_NAME)
    }

    pub fn live(&self) -> PathBuf {
        StorageClass::Durable.store_root(&self.state)
    }

    pub fn previous(&self) -> PathBuf {
        self.undo.join(PREVIOUS_NAME)
    }

    pub fn marker(&self) -> PathBuf {
        self.state.join(RESTORED_NAME)
    }

    pub fn progress(&self) -> PathBuf {
        self.state.join(PROGRESS_NAME)
    }

    pub fn refused(&self) -> PathBuf {
        self.state.join(REFUSED_NAME)
    }

    pub fn sentinel(&self) -> PathBuf {
        self.state.join(SENTINEL_NAME)
    }

    pub fn finished(&self) {
        assert!(self.installed());
        assert_eq!(fs::read(self.live().join("existing")).unwrap(), OLD);
        assert_eq!(fs::read(self.previous().join("existing")).unwrap(), OLD);
        assert!(matches!(
            self.receipt().exchange,
            ExchangeState::Complete(_)
        ));
        assert!(!self.private().exists());
        assert!(!self.progress().exists());
        assert!(!self.marker().exists());
        assert!(!self.sentinel().exists());
        assert!(!self.refused().exists());
    }

    pub fn installed(&self) -> bool {
        self.live()
            .join("heads")
            .join(&self.addr.0)
            .join("head")
            .is_file()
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

    pub fn set_undo_state(&self, state: UndoState) {
        let mut receipt = self.receipt();
        receipt.undo_state = state;
        let lock = self.lock();
        Evidence::new(&lock, RUN)
            .unwrap()
            .undo(&self.undo)
            .unwrap()
            .write_receipt(&receipt)
            .unwrap();
    }

    pub async fn record_intent(&self, receipt_only: bool) {
        let lock = self.lock();
        let evidence = Evidence::new(&lock, RUN).unwrap();
        let journal = evidence.read_journal().unwrap().unwrap();
        let staged = prepare_checked_place(
            &lock,
            &evidence,
            &journal,
            1_200,
            async |_| Ok(keys()),
            |_| Ok(()),
        )
        .await
        .unwrap()
        .stage_checkpoint(NonZeroU128::MIN, SendCheckpointPredecessor::FirstExchange)
        .unwrap();
        record_intent(&evidence, staged.candidate(), staged.seal(), |_| Ok(())).unwrap();
        if receipt_only {
            evidence
                .undo(&self.undo)
                .unwrap()
                .write_journal(&journal)
                .unwrap();
        }
    }

    pub async fn start(&self, run: &Run) -> CheckResult<()> {
        self.with_progress(run, || 0, &mut |_| Ok(())).await
    }

    pub async fn with_progress(
        &self,
        run: &Run,
        clock: impl Clock,
        hook: &mut (dyn FnMut(&ProgressStatus) -> io::Result<()> + Send),
    ) -> CheckResult<()> {
        let lock = self.lock();
        start_with(
            &lock,
            1_200,
            async |_| {
                run.keys.set(run.keys.get() + 1);
                if run.key_error {
                    return Err(io::Error::from(io::ErrorKind::PermissionDenied));
                }
                Ok(keys())
            },
            async |root: &Path,
                   _: CheckedWriter<'_>,
                   direction,
                   worked: &mut dyn FnMut(u64) -> CheckResult<()>| {
                run.callbacks.set(run.callbacks.get() + 1);
                assert_eq!(root, self.state);
                assert_eq!(direction, ProjectionDirection::Installed);
                assert!(self.sentinel().is_file());
                assert!(self.installed());
                if run.callback_error {
                    return Err(CheckError::Refused(codes::RUN_UNKNOWN));
                }
                worked(1)
            },
            hook,
            clock,
            async |journal: &Journal| {
                let count = run.asks.get();
                run.asks.set(count + 1);
                let state = match run.answers.get(count).copied().unwrap_or_default() {
                    Answer::Start => "running",
                    Answer::Stopped => "stopped",
                    Answer::Silent => return Err(STOPPED),
                };
                let answer = RestoreRunReply::from_value(json!({
                    "op":"restore.run", "state":state, "run":RUN, "confirmed_at_ms":200,
                    "plan":plan(), "plan_sha256":plan_digest(),
                    "step":{"module":MODULE, "phase":"start", "storage":self.storage()}
                }))
                .unwrap();
                journal
                    .placement
                    .confirm_start_typed(&lock, &journal.original, &answer)
            },
        )
        .await
    }

    fn storage(&self) -> Value {
        json!({"module_id":MODULE, "storage_namespace":"default", "isolation":{"kind":"module"},
               "backend":{"backend":"sqlite", "path":self.state.join("run-index.db")}})
    }
}

impl Drop for Rig {
    fn drop(&mut self) {
        broca_test_support::remove_rig_dir(&self.base);
    }
}

fn keys() -> PreparationKeys {
    PreparationKeys {
        deployment: Arc::new(DeploymentKey::unloaded(None)),
        status: KeyStatus::Settled,
        absent: Default::default(),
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

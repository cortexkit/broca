use std::cell::RefCell;
use std::fs;
use std::future::ready;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use broca_protocol::{request::ModelHandle, BindIdentity};
use broca_session_store::backend::{LocalBackend, SessionAddr};
use broca_session_store::head::SessionTriple;
use broca_session_store::keys::DeploymentKey;
use broca_session_store::record::{PartKind, PartRef, Record, SetupStub};
use broca_session_store::session::Session;
use broca_session_store::setup::SetupStore;
use cortexkit_restore::folder::{
    FolderEntry, Handoff, Restored, DOCUMENT_NAME, REFUSED_NAME, RESTORED_NAME,
};
use serde_json::json;
use sha2::{Digest, Sha256};

use super::super::candidate::{prepare_candidate, KeyStatus, PreparationKeys};
use super::super::evidence::RecordedFloors;
use super::super::handoff::{Placement, ENTRY, MODULE};
use super::super::place::STAGE_DIR;
use super::super::tree::copy_tree;
use super::super::StateRootLock;
use super::*;

mod floor_checks;
mod projections;
mod source_checks;

const RUN: &str = "intent_fixture";

fn record_intent<'a, 'lock>(
    evidence: &'a Evidence<'lock>,
    candidate: &Candidate,
    worked: impl FnMut(u64) -> CheckResult<()>,
) -> CheckResult<ComparedIntent<'a, 'lock>> {
    super::record_intent(evidence, candidate, &SendCheckpointSeal::fixture(), worked)
}

pub(super) enum Event<'a> {
    Synced(&'a Path),
    Receipt,
    Journal,
    Reset,
}

type Observe = Box<dyn FnMut(Event<'_>) -> CheckResult<()>>;
thread_local! {
    static OBSERVER: RefCell<Option<Observe>> = const { RefCell::new(None) };
}

pub(super) fn observe(event: Event<'_>) -> CheckResult<()> {
    let name = match &event {
        Event::Synced(_) => "intent source synced",
        Event::Receipt => "intent receipt synced",
        Event::Journal => "intent journal synced",
        Event::Reset => "reset receipt synced",
    };
    super::super::transaction_tests::at(name)?;
    OBSERVER.with_borrow_mut(|observer| observer.as_mut().map_or(Ok(()), |call| call(event)))
}

fn observing<T>(
    observer: impl FnMut(Event<'_>) -> CheckResult<()> + 'static,
    run: impl FnOnce() -> T,
) -> T {
    struct Clear;
    impl Drop for Clear {
        fn drop(&mut self) {
            OBSERVER.take();
        }
    }
    assert!(OBSERVER.replace(Some(Box::new(observer))).is_none());
    let _clear = Clear;
    run()
}

struct Rig {
    root: PathBuf,
    state: PathBuf,
    backup: PathBuf,
    undo: PathBuf,
}

impl Rig {
    fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let root = broca_test_support::scratch_root().join(format!(
            "replacement-intent-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let state = root.join("state");
        let undo = root.join("coord/undo");
        let backup = root.join("backup");
        fs::create_dir_all(backup.join("entry")).unwrap();
        fs::create_dir_all(&undo).unwrap();
        fs::create_dir(&state).unwrap();
        Self {
            root,
            state,
            backup,
            undo,
        }
    }

    fn live(&self) -> PathBuf {
        StorageClass::Durable.store_root(&self.state)
    }

    fn entry(&self) -> PathBuf {
        self.backup.join("entry")
    }

    fn lock(&self) -> StateRootLock {
        crate::state_root_lock::acquire(&self.state).unwrap()
    }

    fn receipt(&self, evidence: &Evidence<'_>) -> Receipt {
        evidence
            .undo(&self.undo)
            .unwrap()
            .read_receipt()
            .unwrap()
            .unwrap()
    }

    fn pending_markers(&self, evidence: &Evidence<'_>) {
        assert!(evidence.sentinel().unwrap());
        assert!(self.state.join(RESTORED_NAME).is_file());
        assert!(!self.state.join(REFUSED_NAME).exists());
        assert!(!self.undo.join("previous").exists());
    }

    fn place(&self, mut addresses: Vec<SessionAddr>) {
        addresses.sort();
        let lock = self.lock();
        let evidence = Evidence::new(&lock, RUN).unwrap();
        let mut entry = FolderEntry::new(ENTRY, "entry");
        entry.digest = Some(tree_digest(&self.entry(), TreeKind::Entry));
        let handoff = Handoff::new(MODULE, vec![entry])
            .with_restore_run(RUN)
            .with_undo(self.undo.to_str().unwrap());
        let original = serde_json::to_vec(&handoff).unwrap();
        let binding = TransactionBinding {
            run: RUN.into(),
            plan_sha256: "b".repeat(64),
            document_sha256: sha(&original),
            destination: self.state.clone(),
            resolved_destination: evidence.root().to_path_buf(),
            undo: self.undo.clone(),
            resolved_undo: self.undo.canonicalize().unwrap(),
            addresses,
            kept: Vec::new(),
            replaced: Vec::new(),
            reserved: Vec::new(),
            original_present: self.live().is_dir(),
        };
        let placement = Placement {
            run: binding.run.clone(),
            destination: binding.destination.clone(),
            plan_sha256: binding.plan_sha256.clone(),
            document_sha256: binding.document_sha256.clone(),
        };
        let receipt = Receipt {
            binding: binding.clone(),
            storage: None,
            handoff_folder: self.backup.clone(),
            exchange: ExchangeState::NotStarted { floors: None },
            undo_state: UndoState::None,
        };
        let mut journal = Journal {
            binding,
            placement,
            original,
            phase: JournalPhase::Placing,
        };
        let undo = evidence.undo(&self.undo).unwrap();
        undo.write_receipt(&receipt).unwrap();
        undo.write_journal(&journal).unwrap();
        evidence.ensure_sentinel().unwrap();
        let stage = evidence.private_dir().join(STAGE_DIR);
        write(&stage.join(DOCUMENT_NAME), &journal.original);
        copy_tree(&self.entry(), &stage.join("entry"), TreeKind::Entry, |_| {
            Ok(())
        })
        .unwrap();
        let staged = Handoff::open(&stage, MODULE).unwrap();
        Restored::write(evidence.root(), &staged, 1000).unwrap();
        journal.phase = JournalPhase::Placed;
        undo.write_journal(&journal).unwrap();
    }

    async fn incoming_chat(&self) -> (SessionAddr, PathBuf) {
        let store = LocalBackend::for_state_root(self.entry(), &self.backup);
        let key = plain()
            .setup_key_for(broca_session_store::keys::Cipher::None)
            .unwrap();
        let (part, _) = SetupStore::new(&store, &key)
            .put(PartKind::Plan, b"required plan")
            .await
            .unwrap();
        let name = key.name(&part.digest);
        let file = Path::new("setup-plain").join(name.strip_prefix("plain/").unwrap());
        (chat(&store, "incoming", vec![part]).await, file)
    }
}

impl Drop for Rig {
    fn drop(&mut self) {
        broca_test_support::remove_rig_dir(&self.root);
    }
}

async fn chat(store: &LocalBackend, session: &str, parts: Vec<PartRef>) -> SessionAddr {
    let triple = SessionTriple {
        project_root: "/synthetic/intent/project".into(),
        harness: "fixture".into(),
        session: session.into(),
    };
    let addr = SessionAddr(broca_core::session_addr(&BindIdentity::new(
        &triple.project_root,
        "fixture",
        session,
    )));
    let mut chat = Session::create(store, addr.clone(), triple, &plain(), false)
        .await
        .unwrap();
    if !parts.is_empty() {
        chat.append(
            &[Record::SetupStub(SetupStub {
                parts,
                model: ModelHandle::new("fixture", "model"),
                tool_names: Vec::new(),
                render_key: None,
            })],
            true,
        )
        .await
        .unwrap();
    }
    chat.close().await.unwrap();
    addr
}

async fn prepare(lock: &StateRootLock, evidence: &Evidence<'_>) -> Candidate {
    let journal = evidence.read_journal().unwrap().unwrap();
    prepare_candidate(
        lock,
        evidence,
        &journal,
        1200,
        |_| {
            ready(Ok(PreparationKeys {
                deployment: Arc::new(plain()),
                status: KeyStatus::Settled,
                absent: Default::default(),
            }))
        },
        |_| Ok(()),
    )
    .await
    .unwrap()
}

fn plain() -> DeploymentKey {
    DeploymentKey::unloaded(None)
}

fn write(path: &Path, bytes: &[u8]) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, bytes).unwrap();
}

fn sha(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn tree_digest(path: &Path, kind: TreeKind) -> String {
    digest_tree(path, kind, |_| Ok(())).unwrap().sha256
}

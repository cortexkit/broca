use std::cell::{Cell, OnceCell};
use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use broca_records::session_storage::StorageClass;
use broca_session_store::keys::DeploymentKey;
use broca_store::SqliteStore;
use cortexkit_restore::answer::{Clock, ProgressStatus};
use cortexkit_restore::call::Call;
use cortexkit_restore::folder::{
    FolderEntry, Handoff, DOCUMENT_NAME, PROGRESS_NAME, REFUSED_NAME, RESTORED_NAME,
};
use cortexkit_restore::run::{Phase, RestoreRunReply};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use super::super::candidate::{KeyStatus, PreparationKeys};
use super::super::evidence::{
    Evidence, Journal, Receipt, PREVIOUS_NAME, PRIVATE_PREFIX, SENTINEL_NAME, TAKEN_BACK_NAME,
};
use super::super::exchange::{project_chats, CheckedWriter, ProjectionDirection};
use super::super::handoff::{ENTRY, MODULE};
use super::super::{command::UndoOutcome, place, start};
use super::{receive_undo, CheckResult, STOP};

pub(super) const AT: u64 = 1200;
pub(super) const RUN: &str = "transaction-fixture";
pub(super) const OLD: &[u8] = b"local durable data";
pub(super) const INDEX: &str = "run-index.db";
const ENTRY_DIR: &str = "entry";

pub(super) struct Rig {
    pub base: PathBuf,
    pub state: PathBuf,
    pub backup: PathBuf,
    pub undo: PathBuf,
    pub run: &'static str,
    pub this_computer: bool,
    owned: bool,
}

impl Rig {
    pub fn new(original: bool) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let base = broca_test_support::scratch_root().join(format!(
            "replacement-transaction-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&base).unwrap();
        let mut rig = Self::at(base.canonicalize().unwrap());
        rig.owned = true;
        fs::create_dir_all(rig.entry()).unwrap();
        fs::create_dir(&rig.undo).unwrap();
        if original {
            // The outgoing scan needs the `heads` directory when class files are present.
            fs::create_dir_all(rig.live().join("heads")).unwrap();
            fs::write(rig.live().join("local"), OLD).unwrap();
        }
        rig
    }

    pub fn at(base: PathBuf) -> Self {
        Self {
            state: base.join("state"),
            backup: base.join("backup"),
            undo: base.join("undo"),
            run: RUN,
            this_computer: false,
            base,
            owned: false,
        }
    }

    pub fn entry(&self) -> PathBuf {
        self.backup.join(ENTRY_DIR)
    }
    pub fn live(&self) -> PathBuf {
        StorageClass::Durable.store_root(&self.state)
    }
    pub fn previous(&self) -> PathBuf {
        self.undo.join(PREVIOUS_NAME)
    }
    pub fn taken_back(&self) -> PathBuf {
        self.undo.join(TAKEN_BACK_NAME)
    }
    pub fn kept(&self) -> PathBuf {
        let lock = crate::state_root_lock::acquire(&self.state).unwrap();
        let pointer = Evidence::new(&lock, self.run)
            .unwrap()
            .read_send_pointer()
            .unwrap()
            .unwrap();
        super::super::evidence::kept_return::folder(&self.state, pointer.seal().unwrap().exchange())
    }
    pub fn private(&self) -> PathBuf {
        self.state.join(format!("{PRIVATE_PREFIX}{}", self.run))
    }
    pub fn sentinel(&self) -> PathBuf {
        self.state.join(SENTINEL_NAME)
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

    pub fn seal(&self) {
        let mut entry = FolderEntry::new(ENTRY, ENTRY_DIR);
        let mut hash = Sha256::new();
        for (rel, bytes) in snapshot(&self.entry()) {
            hash.update(format!("{}  {rel}\n", sha(&bytes)));
        }
        entry.digest = Some(format!("{:x}", hash.finalize()));
        let mut handoff = Handoff::new(MODULE, vec![entry])
            .with_restore_run(self.run)
            .with_undo(self.undo.to_str().unwrap());
        handoff.this_computer = self.this_computer;
        handoff.write(&self.backup).unwrap();
    }

    pub fn reply(&self, phase: Phase) -> Value {
        let plan = json!({"schema":"cortexkit.restore-plan/v1", "this_computer":self.this_computer,
            "here":{"machine_id":"fixture-target"}, "joined":true,
            "backup":{"account_id":"fixture-owner", "device":"fixture-origin",
                      "manifest_id":"fixture-backup", "commit_hash":"b".repeat(64), "made_at_ms":100},
            "modules":[{"module":MODULE, "version":env!("CARGO_PKG_VERSION"),
                        "how":"command", "entries":[ENTRY]}], "space":[]});
        let mut step = json!({"module": MODULE, "phase":phase,
            "storage":{"module_id":MODULE, "storage_namespace":"default", "isolation":{"kind":"module"},
                       "backend":{"backend":"sqlite", "path":self.state.join(INDEX)}}});
        if phase != Phase::Start {
            step["undo"] = json!(self.undo);
        }
        if matches!(phase, Phase::Place | Phase::Check) {
            step["folder"] = json!(self.backup);
            step["document_sha256"] =
                json!(sha(&fs::read(self.backup.join(DOCUMENT_NAME)).unwrap()));
        }
        json!({"op":"restore.run", "state":"running", "run":self.run, "confirmed_at_ms":200,
               "plan_sha256":plan_digest(&plan), "plan":plan, "step":step})
    }

    pub async fn place(&self) -> CheckResult<()> {
        self.place_with(|| Ok(decode(self.reply(Phase::Place))), |_| Ok(()))
            .await
    }

    pub async fn place_with(
        &self,
        answers: impl FnMut() -> CheckResult<RestoreRunReply>,
        space: impl FnOnce(u64) -> CheckResult<()>,
    ) -> CheckResult<()> {
        let call =
            Call::parse([self.backup.to_str().unwrap(), "--run", self.run, "--json"]).unwrap();
        place::transaction_driver::drive(&call, AT, space, &mut |_| Ok(()), answers).await
    }

    pub async fn start(&self, run: &Attempt<'_>) -> CheckResult<()> {
        self.start_with_hook(run, || 0, &mut |_| Ok(())).await
    }

    #[cfg(all(feature = "test-clock", target_os = "linux"))]
    pub async fn start_at(&self, run: &Attempt<'_>, at_ms: u64) -> CheckResult<()> {
        self.start_direction(
            run,
            at_ms,
            ProjectionDirection::Installed,
            || at_ms,
            &mut |_| Ok(()),
        )
        .await
    }

    pub async fn start_with_hook(
        &self,
        run: &Attempt<'_>,
        clock: impl Clock,
        hook: &mut (dyn FnMut(&ProgressStatus) -> io::Result<()> + Send),
    ) -> CheckResult<()> {
        self.start_direction(run, AT, ProjectionDirection::Installed, clock, hook)
            .await
    }

    pub async fn start_return(&self, run: &Attempt<'_>, at_ms: u64) -> CheckResult<()> {
        self.start_direction(run, at_ms, ProjectionDirection::Reverted, || 0, &mut |_| {
            panic!("a staged return has no service progress marker")
        })
        .await
    }

    async fn start_direction(
        &self,
        run: &Attempt<'_>,
        at_ms: u64,
        expected: ProjectionDirection,
        clock: impl Clock,
        hook: &mut (dyn FnMut(&ProgressStatus) -> io::Result<()> + Send),
    ) -> CheckResult<()> {
        let lock = crate::state_root_lock::acquire(&self.state).unwrap();
        start::transaction_driver::drive(
            &lock,
            at_ms,
            |required| {
                run.key_requests.set(run.key_requests.get() + 1);
                run.required.set(required).unwrap();
                if let Some(keys) = run.keys {
                    keys()
                } else {
                    Ok(keys(KeyStatus::Settled))
                }
            },
            async |root: &Path,
                   writer: CheckedWriter<'_>,
                   direction,
                   worked: &mut dyn FnMut(u64) -> CheckResult<()>| {
                assert_eq!(direction, expected);
                self.project(root, writer, direction, run, worked).await
            },
            hook,
            clock,
            || {
                let i = run.answers.get();
                run.answers.set(i + 1);
                let mut reply = self.reply(Phase::Start);
                if let Some(answer) = run.answer {
                    answer(i, &mut reply)?;
                }
                Ok(decode(reply))
            },
        )
        .await
    }

    pub async fn undo(&self, run: &Attempt<'_>) -> CheckResult<UndoOutcome> {
        let call = Call::parse([
            "--undo",
            self.undo.to_str().unwrap(),
            "--run",
            self.run,
            "--json",
        ])
        .unwrap();
        receive_undo(&call, &mut |_| Ok(()), async || {
            let mut reply = self.reply(Phase::Undo);
            let i = run.answers.get();
            run.answers.set(i + 1);
            if let Some(answer) = run.answer {
                answer(i, &mut reply)?;
            }
            Ok(decode(reply))
        })
        .await
    }

    async fn project(
        &self,
        root: &Path,
        writer: CheckedWriter<'_>,
        direction: ProjectionDirection,
        run: &Attempt<'_>,
        worked: &mut dyn FnMut(u64) -> CheckResult<()>,
    ) -> CheckResult<()> {
        run.callbacks.set(run.callbacks.get() + 1);
        assert_eq!(root, self.state);
        assert_eq!(
            fs::read_to_string(self.sentinel()).unwrap(),
            format!("broca-restore-pending/v1:{}", self.run)
        );
        assert!(SqliteStore::open(self.state.join(INDEX)).is_err());
        assert_eq!(
            writer.open().unwrap().is_some(),
            self.state.join(INDEX).is_file()
        );
        project_chats(root, writer, direction, worked).await?;
        if let Some(project) = run.project {
            project(direction)?;
        }
        worked(1)
    }

    pub fn receipt(&self) -> Receipt {
        let lock = crate::state_root_lock::acquire(&self.state).unwrap();
        Evidence::new(&lock, self.run)
            .unwrap()
            .undo(&self.undo)
            .unwrap()
            .read_receipt()
            .unwrap()
            .unwrap()
    }

    pub fn journal(&self) -> Box<Journal> {
        let lock = crate::state_root_lock::acquire(&self.state).unwrap();
        Evidence::new(&lock, self.run)
            .unwrap()
            .read_journal()
            .unwrap()
            .unwrap()
    }

    pub fn pending(&self) {
        assert!(self.sentinel().is_file());
        assert!(self.marker().is_file());
        assert!(!self.refused().exists());
    }

    pub fn acknowledged(&self) {
        self.no_markers();
        assert!(!self.private().exists());
    }

    pub fn no_markers(&self) {
        assert!(!self.marker().exists());
        assert!(!self.progress().exists());
        assert!(!self.refused().exists());
        assert!(!self.sentinel().exists());
    }

    pub fn assert_original(&self, original: bool) {
        if original {
            assert_eq!(fs::read(self.live().join("local")).unwrap(), OLD);
        } else {
            assert!(!self.live().exists());
        }
        assert!(!self.previous().exists());
    }
}

impl Drop for Rig {
    fn drop(&mut self) {
        if self.owned {
            broca_test_support::remove_rig_dir(&self.base);
        }
    }
}

type Confirm<'a> = &'a dyn Fn(usize, &mut Value) -> CheckResult<()>;
type KeyProvider<'a> = &'a dyn Fn() -> io::Result<PreparationKeys>;
type Projection<'a> = &'a dyn Fn(ProjectionDirection) -> CheckResult<()>;

#[derive(Default)]
pub(super) struct Attempt<'a> {
    pub answer: Option<Confirm<'a>>,
    pub keys: Option<KeyProvider<'a>>,
    pub project: Option<Projection<'a>>,
    pub answers: Cell<usize>,
    pub key_requests: Cell<usize>,
    pub required: OnceCell<super::super::KeyRequirements>,
    pub callbacks: Cell<usize>,
}

impl Attempt<'_> {
    pub fn counts(&self) -> (usize, usize, usize) {
        (
            self.answers.get(),
            self.key_requests.get(),
            self.callbacks.get(),
        )
    }
}

pub(super) fn silent(_: usize, _: &mut Value) -> CheckResult<()> {
    Err(STOP)
}

pub(super) fn keys(status: KeyStatus) -> PreparationKeys {
    PreparationKeys {
        deployment: Arc::new(DeploymentKey::unloaded(None)),
        status,
        absent: Default::default(),
    }
}

pub(super) fn decode(reply: Value) -> RestoreRunReply {
    RestoreRunReply::from_value(reply).unwrap()
}

pub(super) fn plan_digest(plan: &Value) -> String {
    sha(&serde_jcs::to_vec(plan).unwrap())
}

fn sha(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

pub(super) fn snapshot(root: &Path) -> BTreeMap<String, Vec<u8>> {
    fn walk(path: &Path, prefix: &str, files: &mut BTreeMap<String, Vec<u8>>) {
        for entry in fs::read_dir(path).unwrap() {
            let entry = entry.unwrap();
            let name = format!("{prefix}{}", entry.file_name().to_str().unwrap());
            if entry.file_type().unwrap().is_dir() {
                walk(&entry.path(), &format!("{name}/"), files);
            } else {
                // Windows denies a second handle's read while the transaction holds the lock.
                // Keep the lock in the snapshot and verify its entire contents by length.
                let bytes = if entry.file_name() == crate::state_root_lock::LOCK_FILE {
                    let metadata = entry.metadata().unwrap();
                    assert!(metadata.is_file());
                    assert_eq!(metadata.len(), 0, "unexpected data in {name}");
                    Vec::new()
                } else {
                    fs::read(entry.path()).unwrap()
                };
                files.insert(name, bytes);
            }
        }
    }
    let mut files = BTreeMap::new();
    if root.is_dir() {
        walk(root, "", &mut files);
    }
    files
}

#[test]
fn snapshot_keeps_the_locked_state_root_intact() {
    let rig = Rig::new(true);
    let lock = crate::state_root_lock::acquire(&rig.state).unwrap();
    let held = snapshot(&rig.state);
    assert!(held[crate::state_root_lock::LOCK_FILE].is_empty());
    assert_eq!(held.len(), 2);
    assert!(held.values().any(|bytes| bytes == OLD));
    drop(lock);
    assert_eq!(held, snapshot(&rig.state));
}

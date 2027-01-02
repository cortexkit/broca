use super::*;
use crate::store_head::folder_claim::registered;
use broca_protocol::{BindIdentity, BindPrincipal, SessionScope};
use broca_records::session_storage::StorageClass;
use broca_store::open_sqlite_writer;
use rusqlite::{Connection, OpenFlags};
use std::{path::Path, sync::atomic::AtomicUsize};

pub(super) struct Rig {
    pub path: PathBuf,
    pub identity: FolderIdentity,
    pub kernel: Kernel,
    pub lifetime: Lifetime,
}

impl Rig {
    pub async fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let project = broca_test_support::scratch_root().join(format!(
            "folder-kernel-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&project).unwrap();
        let identity = FolderIdentity {
            bind: BindIdentity::new(&project, "test", "session"),
            class: StorageClass::Durable,
            session_id: [5; 16],
            incarnation: [6; 16],
            scope: SessionScope {
                owner: BindPrincipal::Reserved {
                    module_id: "synthetic-owner".into(),
                },
                scope_ref: "scope".into(),
                scope_epoch: 7,
                flow_id: None,
                sender: None,
                agent_id: None,
                run_id: None,
                agent_id_frozen: false,
            },
        };
        // The token stands for a physical session already created by the caller.
        Self::open(project.join("run-index.db"), identity).await
    }

    pub async fn open(path: PathBuf, identity: FolderIdentity) -> Self {
        let kernel = Kernel::open(path.clone()).await.unwrap();
        let lifetime = kernel.claim(identity.clone()).await.unwrap();
        Self {
            path,
            identity,
            kernel,
            lifetime,
        }
    }

    pub async fn reopen(self) -> Self {
        let Self {
            path,
            identity,
            kernel,
            lifetime,
        } = self;
        drop(kernel);
        drop(lifetime);
        Self::open(path, identity).await
    }

    pub fn writer(&self) -> Connection {
        open_sqlite_writer(&self.path, OpenFlags::SQLITE_OPEN_READ_WRITE).unwrap()
    }

    pub fn dir(&self, name: &str) -> PathBuf {
        let path = self.path.with_file_name(name);
        std::fs::create_dir(&path).unwrap();
        path
    }

    pub async fn begin(&self) -> Ticket {
        self.kernel
            .begin(self.identity.clone(), &self.lifetime)
            .await
            .unwrap()
    }

    pub async fn row(&self) -> FolderRecord {
        self.begin().await.row.unwrap()
    }

    pub async fn answer(
        &self,
        observation: FolderObservation,
        start: Start,
    ) -> Result<Selected, Refusal> {
        self.kernel
            .finish(self.begin().await, observation, start)
            .await
    }

    pub async fn offline(&self) -> Result<Selected, Refusal> {
        self.answer(silence(), Start::Existing).await
    }

    pub async fn record_path(&self, epoch: u64, path: &Path) {
        assert_eq!(
            self.answer(live(epoch, Some(path)), Start::Existing).await,
            Ok(Selected::Path(path.to_owned()))
        );
    }
}

pub(super) fn live(epoch: u64, path: Option<&Path>) -> FolderObservation {
    FolderObservation::Live(AnswerStamp {
        epoch,
        head: false,
        workdir: path.map(Path::to_owned),
    })
}

pub(super) fn pending(epoch: u64, path: &Path) -> FolderObservation {
    FolderObservation::ParentPending(AnswerStamp {
        epoch,
        head: false,
        workdir: Some(path.to_owned()),
    })
}

pub(super) fn silence() -> FolderObservation {
    FolderObservation::Unavailable { ended_epoch: None }
}

pub(super) fn folderless_revision(result: Result<Selected, Refusal>) -> FolderRevision {
    match result.unwrap() {
        Selected::NoFolderRequired(revision) => revision,
        Selected::Path(_) => panic!("expected a folderless start"),
    }
}

#[tokio::test]
async fn only_unresolved_writes_keep_a_closed_bind_registered() {
    let mut rig = Rig::new().await;
    let path = rig.dir("project");
    rig.record_path(7, &path).await;
    let is_registered = || registered(rig.path.as_os_str(), &rig.identity.bind);
    let late = rig.begin().await;
    drop(rig.lifetime);
    assert!(is_registered());
    assert!(matches!(
        rig.kernel.claim(rig.identity.clone()).await,
        Err(Refusal::Retry)
    ));
    drop(late);
    assert!(
        !is_registered(),
        "a saved folder needs no in-memory state when the chat closes"
    );

    rig.lifetime = rig.kernel.claim(rig.identity.clone()).await.unwrap();
    assert_eq!(rig.offline().await, Ok(Selected::Path(path.clone())));
    rig.kernel.write_hook = Some(Arc::new(|_| panic!("lost write acknowledgement")));
    assert_eq!(
        rig.kernel.invalidate(&rig.lifetime).await,
        Err(Refusal::Retry)
    );
    drop(rig.lifetime);
    assert!(
        is_registered(),
        "a failed write must still block offline starts"
    );
    let rig = Rig::open(rig.path.clone(), rig.identity.clone()).await;
    assert_eq!(rig.offline().await, Err(Refusal::Wait));
    rig.record_path(7, &path).await;
    drop(rig);
    assert!(!is_registered(), "fresh evidence resolves the last failure");
}

#[tokio::test]
async fn minimum_survives_silence_and_reopen_even_without_a_stamp() {
    let rig = Rig::new().await;
    let old = rig.dir("old");
    rig.record_path(7, &old).await;
    assert_eq!(rig.offline().await, Ok(Selected::Path(old.clone())));
    let mut verified = rig.identity.clone();
    verified.scope.scope_epoch = 8;
    let ticket = rig.kernel.begin(verified, &rig.lifetime).await.unwrap();
    assert_eq!(
        rig.kernel.finish(ticket, silence(), Start::Existing).await,
        Err(Refusal::Wait)
    );
    let rig = rig.reopen().await;
    assert_eq!(rig.row().await.value.minimum_epoch, 8);
    assert_eq!(rig.offline().await, Err(Refusal::Wait));
    rig.record_path(8, &old).await;

    let rig = Rig::new().await;
    let dir = rig.dir("later");
    assert_eq!(
        rig.answer(
            FolderObservation::Unavailable {
                ended_epoch: Some(9)
            },
            Start::Existing
        )
        .await,
        Err(Refusal::Wait)
    );
    let rig = rig.reopen().await;
    let value = rig.row().await.value;
    assert_eq!(value.minimum_epoch, 9);
    assert!(value.stamp.is_none());
    assert_eq!(
        rig.answer(live(8, Some(&dir)), Start::Existing).await,
        Err(Refusal::Unverifiable)
    );
    rig.record_path(9, &dir).await;
}

#[tokio::test]
async fn restrictions_without_selector_save_survive_reopen() {
    let rig = Rig::new().await;
    let old = rig.dir("old");
    let different = rig.dir("different");
    rig.record_path(7, &old).await;
    assert_eq!(
        rig.answer(pending(7, &old), Start::Existing).await,
        Ok(Selected::Path(old.clone()))
    );
    let rig = rig.reopen().await;
    let row = rig.row().await;
    assert_eq!(row.value.minimum_epoch, 7);
    assert!(!row.value.stamp.unwrap().usable);
    assert_eq!(rig.offline().await, Err(Refusal::Wait));
    rig.record_path(7, &old).await;

    assert_eq!(
        rig.answer(live(7, Some(&different)), Start::Existing).await,
        Err(Refusal::Unverifiable)
    );
    let row = rig.row().await;
    assert_eq!(row.value.minimum_epoch, 7);
    let stamp = row.value.stamp.unwrap();
    assert!(!stamp.usable);
    assert_eq!(stamp.workdir, Some(old.clone()));
    assert_eq!(rig.offline().await, Err(Refusal::Wait));
    rig.record_path(7, &old).await;
    assert_eq!(
        rig.answer(live(6, Some(&different)), Start::Existing).await,
        Err(Refusal::Unverifiable)
    );
    assert!(rig.row().await.value.stamp.unwrap().usable);
    assert_eq!(rig.offline().await, Ok(Selected::Path(old.clone())));

    for epoch in [6, 7] {
        assert_eq!(
            rig.answer(
                FolderObservation::Unavailable {
                    ended_epoch: Some(epoch)
                },
                Start::Existing
            )
            .await,
            Ok(Selected::Path(old.clone()))
        );
    }
    assert_eq!(
        rig.answer(
            FolderObservation::Unavailable {
                ended_epoch: Some(8)
            },
            Start::Existing
        )
        .await,
        Err(Refusal::Wait)
    );
    let value = rig.row().await.value;
    assert_eq!(value.minimum_epoch, 8);
    assert!(!value.stamp.unwrap().usable);
    rig.record_path(8, &old).await;
}

#[tokio::test]
async fn pending_installs_unusable_stamps_and_comparisons_keep_exact_spelling() {
    let rig = Rig::new().await;
    let dir = rig.dir("owner");
    for epoch in [7, 8] {
        assert_eq!(
            rig.answer(pending(epoch, &dir), Start::Existing).await,
            Ok(Selected::Path(dir.clone()))
        );
        let value = rig.row().await.value;
        assert_eq!(value.history, StoredHistory::Had);
        let stamp = value.stamp.unwrap();
        assert_eq!(stamp.epoch, epoch);
        assert!(!stamp.usable);
        assert_eq!(rig.offline().await, Err(Refusal::Wait));
        rig.record_path(epoch, &dir).await;
    }
    let different_spelling = dir.join(".");
    assert_eq!(dir, different_spelling);
    assert_ne!(dir.as_os_str(), different_spelling.as_os_str());
    assert_eq!(
        rig.answer(pending(8, &different_spelling), Start::Existing)
            .await,
        Err(Refusal::Unverifiable)
    );
    let stamp = rig.row().await.value.stamp.unwrap();
    assert!(!stamp.usable);
    assert_eq!(stamp.workdir.unwrap().as_os_str(), dir.as_os_str());
    assert_eq!(rig.offline().await, Err(Refusal::Wait));
    rig.record_path(8, &dir).await;
}

#[tokio::test]
async fn new_starts_need_live_evidence_and_folderless_confirmation_is_explicit() {
    let rig = Rig::new().await;
    let dir = rig.dir("durable");
    rig.record_path(7, &dir).await;
    assert_eq!(rig.answer(silence(), Start::New).await, Err(Refusal::Wait));
    assert_eq!(rig.offline().await, Ok(Selected::Path(dir)));
    assert_eq!(
        rig.answer(live(8, None), Start::New).await,
        Err(Refusal::Wait)
    );
    assert_eq!(rig.row().await.value.history, StoredHistory::Had);

    let rig = Rig::new().await;
    let abandoned = folderless_revision(rig.answer(live(7, None), Start::New).await);
    assert_eq!(rig.row().await.revision, abandoned);
    let rig = rig.reopen().await;
    assert_eq!(rig.row().await.value.history, StoredHistory::Unknown);
    assert_eq!(rig.offline().await, Err(Refusal::Wait));
    assert_eq!(
        rig.answer(live(7, None), Start::Existing).await,
        Err(Refusal::Wait)
    );
    assert_eq!(rig.answer(silence(), Start::New).await, Err(Refusal::Wait));
    let accepted = folderless_revision(rig.answer(live(7, None), Start::New).await);
    rig.kernel.confirm(&rig.lifetime, accepted).await.unwrap();
    let rig = rig.reopen().await;
    let row = rig.row().await;
    assert_eq!(row.value.history, StoredHistory::Never);
    assert_eq!(folderless_revision(rig.offline().await), row.revision);
}

#[tokio::test]
async fn probes_distinguish_directories_files_absence_and_unchecked_io() {
    let mut rig = Rig::new().await;
    let dir = rig.dir("accessible");
    let file = rig.path.with_file_name("file");
    std::fs::write(&file, b"not a directory").unwrap();
    let missing = rig.path.with_file_name("missing");
    for (epoch, path) in [(7, file), (9, missing)] {
        assert_eq!(
            rig.answer(live(epoch, Some(&path)), Start::Existing).await,
            Err(Refusal::Missing)
        );
        rig.record_path(epoch + 1, &dir).await;
    }
    rig.kernel.probe_hook = Some(Arc::new(|result| {
        Box::pin(async move {
            assert_eq!(result, FolderProbe::Usable);
            FolderProbe::Unchecked
        })
    }));
    assert_eq!(rig.offline().await, Err(Refusal::Retry));
    rig.kernel.probe_hook = None;
    assert_eq!(rig.offline().await, Ok(Selected::Path(dir)));
}

/// Left behind by an earlier chat at the address, or damaged: either way it isn't evidence about
/// this chat, and it must not refuse its starts for good.
#[tokio::test]
async fn begin_forgets_a_record_of_another_chat_and_one_that_cannot_be_read() {
    let rig = Rig::new().await;
    let dir = rig.dir("valid");
    rig.record_path(7, &dir).await;
    let mut another = rig.identity.clone();
    another.incarnation = [2; 16];
    drop(rig.lifetime);
    let mut rig = Rig::open(rig.path, another).await;
    for left_over in [
        None,
        Some("UPDATE session_folder_observations SET owner_json = 'not json'"),
    ] {
        if let Some(damage) = left_over {
            assert_eq!(rig.writer().execute(damage, []).unwrap(), 1);
        }
        assert!(rig.begin().await.row.is_none());
        rig = rig.reopen().await;
        assert!(rig.begin().await.row.is_none(), "the record is gone");
        assert_eq!(rig.offline().await, Err(Refusal::Wait));
        rig.record_path(8, &dir).await;
        assert_eq!(rig.offline().await, Ok(Selected::Path(dir.clone())));
    }
}

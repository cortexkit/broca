use super::*;
use broca_module::store_open::replacement::{prepare, Outcome, Prepared, Progress};
use broca_session_store::{
    backend::SessionBackend,
    head::{self, Residence},
    record::{Record, RestoreBoundary},
};
use std::path::Path;

#[path = "replacement/arrival_controls.rs"]
mod arrival_controls;
#[path = "replacement/calls.rs"]
mod calls;
#[path = "replacement/unfinished.rs"]
mod unfinished;

const AT_MS: u64 = 1000;

fn replacement_key(cipher: Cipher) -> DeploymentKey {
    // The restart rig uses this deployment key. `creating` selects only the fixture's cipher.
    DeploymentKey::new(1, &[7; 32]).creating(cipher)
}

fn chat(name: &str) -> BindIdentity {
    BindIdentity::new(
        broca_protocol::session::UNSCOPED_SESSION_ROOT,
        "broca",
        name,
    )
}

#[derive(Clone, Copy)]
enum Source {
    RealFrozen,
    RealAborted,
    SyntheticUnfinished,
}

async fn settle_backup(cipher: Cipher, source_kind: Source) {
    let key = || replacement_key(cipher);
    let door = Arc::new(FakeDoor::default());
    let source = rig(root("replacement-source"), door, key()).await;
    let session = chat("during-move");
    let addr = address(&session);
    let params = source.params(CUT, std::slice::from_ref(&session));
    let mut old = Wire::new(&source, entorhinal(), true).await;
    match source_kind {
        Source::RealFrozen | Source::RealAborted => {
            seed(&source, &session, true).await;
            old.call("prepare", params.clone()).await.unwrap();
        }
        Source::SyntheticUnfinished => {
            unfinished::freeze(&source, &session, &mut old, params.clone()).await;
        }
    }
    let backup = root("replacement-backup");
    copy_durable(&source.root, &backup);
    assert_eq!(
        residence(&backup, &addr, &key()).await,
        Residence::Moving(CUT.into()),
        "the backup was taken under the move's cut"
    );
    assert!(restore_boundaries(&view(&backup, &session, &key()).await)
        .await
        .is_empty());
    if matches!(source_kind, Source::RealAborted) {
        old.call("abort", params).await.unwrap();
        source.registry.check_move(&session, true).unwrap();
        assert_eq!(
            residence(&source.root, &addr, &key()).await,
            Residence::Local(())
        );
    }
    let source_root = source.root.clone();
    let cut = broca_module::cut_state::CutStore::new(&source_root).path(CUT);
    let local_fence = source.fence(&session).with_extension("moving");
    old.serving.abort();
    let _ = (&mut old.serving).await;
    drop(old);
    drop(source);

    let working = root("replacement-working");
    copy_durable(&backup, &working);
    let undo = root("replacement-undo");
    std::fs::create_dir_all(&undo).unwrap();
    std::fs::write(
        undo.join("previous-installation"),
        b"unrelated undo contents",
    )
    .unwrap();
    let before = [&source_root, &backup, &undo].map(|path| snapshot(path).unwrap());
    assert!(before.iter().all(|tree| !tree.is_empty()));
    assert_ne!(before[1], before[2]);

    let (prepared, completed) = prepare_copy(&working, &addr, key()).await;
    assert_eq!(
        [&source_root, &backup, &undo].map(|path| snapshot(path).unwrap()),
        before,
        "preparation must not change the source, backup or Undo"
    );
    if matches!(source_kind, Source::RealFrozen) {
        assert!(cut.exists());
        assert!(local_fence.exists());
        assert_eq!(
            residence(&source_root, &addr, &key()).await,
            Residence::Moving(CUT.into())
        );
    }

    let result = &prepared.chats[&addr];
    assert!(
        matches!(result.outcome, Outcome::Kept { .. }),
        "the detached Moving chat should settle Kept; got {:?}",
        result.outcome
    );
    assert_eq!(result.residence, Residence::Local(()));
    assert_eq!(completed, [addr]);

    let mut restarted = calls::restart(working, &session, cipher).await;
    if !matches!(source_kind, Source::SyntheticUnfinished) {
        calls::send_after_restart(&mut restarted, &session, "explicit new work after restore")
            .await;
    }
    assert!(restarted.registry().stop_and_seal().await);
    restarted.finish().await;
}

#[tokio::test]
async fn plain_backup_of_still_frozen_source_settles() {
    settle_backup(Cipher::None, Source::RealFrozen).await;
}

#[tokio::test]
async fn encrypted_backup_of_still_frozen_source_settles() {
    settle_backup(Cipher::XChaCha20Poly1305, Source::RealFrozen).await;
}

#[tokio::test]
async fn plain_backup_of_source_that_aborted_settles() {
    settle_backup(Cipher::None, Source::RealAborted).await;
}

#[tokio::test]
async fn encrypted_backup_of_source_that_aborted_settles() {
    settle_backup(Cipher::XChaCha20Poly1305, Source::RealAborted).await;
}

#[tokio::test]
async fn plain_synthetic_unfinished_backup_settles() {
    settle_backup(Cipher::None, Source::SyntheticUnfinished).await;
}

#[tokio::test]
async fn encrypted_synthetic_unfinished_backup_settles() {
    settle_backup(Cipher::XChaCha20Poly1305, Source::SyntheticUnfinished).await;
}

fn address(session: &BindIdentity) -> SessionAddr {
    SessionAddr(broca_core::session_addr(session))
}

fn class_root(state: &Path) -> PathBuf {
    StorageClass::Durable.store_root(state)
}

fn copy_durable(from: &Path, to: &Path) {
    copy_tree(&class_root(from), &class_root(to));
}

fn snapshot(root: &Path) -> Option<BTreeMap<PathBuf, Vec<u8>>> {
    fn walk(root: &Path, path: &Path, files: &mut BTreeMap<PathBuf, Vec<u8>>) {
        for entry in std::fs::read_dir(path).unwrap() {
            let entry = entry.unwrap();
            let kind = entry.file_type().unwrap();
            let path = entry.path();
            if kind.is_dir() {
                walk(root, &path, files);
            } else {
                assert!(kind.is_file(), "not a regular fixture file: {path:?}");
                files.insert(
                    path.strip_prefix(root).unwrap().to_owned(),
                    std::fs::read(path).unwrap(),
                );
            }
        }
    }
    if !root.exists() {
        return None;
    }
    let mut files = BTreeMap::new();
    walk(root, root, &mut files);
    Some(files)
}

async fn prepare_copy(
    working: &Path,
    addr: &SessionAddr,
    key: DeploymentKey,
) -> (Prepared, Vec<SessionAddr>) {
    std::fs::write(
        working.join("preparing-replacement"),
        b"broca-replacement/v1\n",
    )
    .unwrap();
    let mut completed = Vec::new();
    let prepared = prepare(
        working,
        std::slice::from_ref(addr),
        Arc::new(key),
        AT_MS,
        |event| {
            if let Progress::Completed { addr } = event {
                completed.push(addr);
            }
            Ok::<_, ()>(())
        },
    )
    .await
    .unwrap();
    assert_eq!(prepared.chats.len(), 1);
    (prepared, completed)
}

async fn residence(state: &Path, addr: &SessionAddr, key: &DeploymentKey) -> Residence {
    let backend = LocalBackend::new(class_root(state));
    let (bytes, _) = backend.read_head(addr).await.unwrap().unwrap();
    head::open(&bytes, key).unwrap().0.residence
}

async fn assert_settled(state: &Path, bind: &BindIdentity, key: &DeploymentKey) {
    let view = view(state, bind, key).await;
    assert_eq!(view.head().residence, Residence::Local(()));
    assert!(view.operations.queue.is_empty());
    assert!(view.operations.run.as_ref().unwrap().finished.is_some());
    assert_eq!(
        restore_boundaries(&view).await,
        [RestoreBoundary { at_ms: AT_MS }]
    );
}

async fn view(
    state: &Path,
    bind: &BindIdentity,
    key: &DeploymentKey,
) -> broca_session_store::session::SessionView<LocalBackend> {
    let backend = LocalBackend::for_state_root(class_root(state), state);
    Session::view(backend, address(bind), &triple(bind), key)
        .await
        .unwrap()
}

async fn restore_boundaries(
    view: &broca_session_store::session::SessionView<LocalBackend>,
) -> Vec<RestoreBoundary> {
    view.open_log_records()
        .await
        .unwrap()
        .into_iter()
        .filter_map(|(_, record)| match record {
            Record::RestoreBoundary(boundary) => Some(boundary),
            _ => None,
        })
        .collect()
}

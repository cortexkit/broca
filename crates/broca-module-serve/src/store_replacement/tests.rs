use super::*;
use broca_protocol::BindIdentity;
use broca_records::{move_fence, session_storage::StorageClass};
use broca_session_store::backend::LocalBackend;
use broca_session_store::head::{self, SessionTriple};
use broca_session_store::keys::{Cipher, DataKey, DeploymentKey};
use broca_session_store::record::Record;
use broca_session_store::session::Session;
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::{fs, io};

mod chat_matches;
mod handoff_checks;
mod typed_checks;

struct Rig {
    base: PathBuf,
    state: PathBuf,
    entry: PathBuf,
}

impl Rig {
    fn new() -> Self {
        use std::sync::atomic::{AtomicUsize, Ordering};
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let base = broca_test_support::scratch_root().join(format!(
            "replacement-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(base.parent().unwrap()).unwrap();
        fs::create_dir(&base).unwrap();
        let entry = base.join("backup/portable-chats");
        let state = base.join("new-home/state");
        fs::create_dir_all(&entry).unwrap();
        Self { base, entry, state }
    }

    fn check(&self) -> Result<Checked, Refusal> {
        check(&self.state, &self.entry, None)
    }

    async fn create(&self, name: &str, cipher: Cipher) -> (SessionAddr, SessionTriple) {
        let bind = BindIdentity::new("/old-home/projects/drawing", "broca", name);
        let addr = SessionAddr(broca_core::session_addr(&bind));
        let triple = broca_module::store_open::triple(&bind);
        let session = Session::create(
            LocalBackend::new(&self.entry),
            addr.clone(),
            triple.clone(),
            &DeploymentKey::new(12, &[8; 32]).creating(cipher),
            false,
        )
        .await
        .unwrap();
        session.close().await.unwrap();
        (addr, triple)
    }

    fn stage(&self, label: &str) -> PathBuf {
        let working = self.base.join(label);
        let class = StorageClass::Durable.store_root(&working);
        fs::create_dir_all(&class).unwrap();
        for (relative, bytes) in tree(&self.entry) {
            let path = class.join(relative);
            match bytes {
                Some(bytes) => fs::write(path, bytes).unwrap(),
                None => fs::create_dir(path).unwrap(),
            }
        }
        fs::write(
            working.join("preparing-replacement"),
            b"broca-replacement/v1\n",
        )
        .unwrap();
        working
    }
}

impl Drop for Rig {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.base).unwrap();
    }
}

/// What a file holds. While somebody holds the lock of a state root, Windows lets nobody else
/// read that file, not even this process, so a lock file is only checked to be empty as it must be.
fn contents(path: &Path) -> Vec<u8> {
    if path
        .file_name()
        .is_some_and(|name| name == crate::state_root_lock::LOCK_FILE)
    {
        let metadata = fs::symlink_metadata(path).unwrap();
        assert!(metadata.is_file() && metadata.len() == 0, "{path:?}");
        return Vec::new();
    }
    fs::read(path).unwrap()
}

fn tree(root: &Path) -> BTreeMap<PathBuf, Option<Vec<u8>>> {
    fn visit(root: &Path, dir: &Path, entries: &mut BTreeMap<PathBuf, Option<Vec<u8>>>) {
        for entry in fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            let relative = path.strip_prefix(root).unwrap().to_owned();
            if path.is_dir() {
                entries.insert(relative, None);
                visit(root, &path, entries);
            } else {
                entries.insert(relative, Some(contents(&path)));
            }
        }
    }
    let mut entries = BTreeMap::new();
    visit(root, root, &mut entries);
    entries
}

#[tokio::test]
async fn preflight_keeps_the_old_bind_and_the_new_computers_lock() {
    let rig = Rig::new();
    let (a, _) = rig.create("plain", Cipher::None).await;
    let (b, _) = rig.create("sealed", Cipher::XChaCha20Poly1305).await;
    let mut both = vec![a, b];
    both.sort();
    let stored = LocalBackend::new(&rig.entry);
    let before = both
        .iter()
        .map(|addr| stored.read_stored_head(addr).unwrap().unwrap())
        .collect::<Vec<_>>();
    let checked = check(&rig.state, &rig.entry, Some(SESSIONS_FORMAT)).unwrap();
    assert_eq!(checked.addresses, both);
    assert_eq!(rig.check().unwrap_err(), Refusal::InUse);
    drop(checked);
    assert_eq!(rig.check().unwrap().addresses, both);
    for (addr, expected) in both.iter().zip(before) {
        assert_eq!(stored.read_stored_head(addr).unwrap().unwrap(), expected);
    }
    assert_eq!(fs::read_dir(&rig.state).unwrap().count(), 1);
    assert!(rig.state.join(state_root_lock::LOCK_FILE).is_file());
}

#[tokio::test]
async fn first_start_recheck_requires_the_exact_stopped_addresses() {
    let rig = Rig::new();
    let (a, _) = rig.create("original", Cipher::None).await;
    let stopped = rig.check().unwrap().addresses;
    assert_eq!(stopped.as_slice(), std::slice::from_ref(&a));

    let lock = state_root_lock::acquire(&rig.state).unwrap();
    let recheck = || recheck_for_first_start(&lock, &rig.entry, None, &stopped);
    let checked = recheck().unwrap();
    let (b, _) = rig.create("substitute", Cipher::None).await;
    assert_eq!(
        recheck().unwrap_err(),
        RecheckError::AddressSetChanged,
        "an addition changes the stopped set"
    );
    fs::remove_file(rig.entry.join("heads").join(a.0).join("head")).unwrap();
    let working = rig.stage("substituted-working-copy");
    let before = tree(&working);
    assert_eq!(
        recheck().unwrap_err(),
        RecheckError::AddressSetChanged,
        "a same-sized substitution changes the stopped set"
    );
    assert_eq!(tree(&working), before);
    fs::remove_file(rig.entry.join("heads").join(b.0).join("head")).unwrap();
    assert_eq!(
        recheck().unwrap_err(),
        RecheckError::AddressSetChanged,
        "an omission changes the stopped set"
    );

    drop(lock);
    let _next_lock = state_root_lock::acquire(&rig.state).unwrap();
    assert_eq!(checked.addresses(), stopped.as_slice());
}

#[tokio::test]
async fn first_start_prepares_only_the_private_copy() {
    let rig = Rig::new();
    let (addr, triple) = rig.create("sealed", Cipher::XChaCha20Poly1305).await;
    let stopped = rig.check().unwrap().addresses;
    let lock = state_root_lock::acquire(&rig.state).unwrap();
    let checked = recheck_for_first_start(&lock, &rig.entry, None, &stopped).unwrap();
    let working = rig.stage("working-copy");
    let backup_before = tree(&rig.entry);
    let deployment = Arc::new(DeploymentKey::new(12, &[8; 32]));
    let at_ms = 87_654;
    let mut events = Vec::new();
    let prepared = prepare(&checked, &working, deployment.clone(), at_ms, |event| {
        events.push(event);
        Ok::<(), ()>(())
    })
    .await
    .unwrap();
    assert!(prepared.chats.keys().eq(stopped.iter()));
    assert_eq!(
        events,
        [
            Progress::HeadChecked { addr: addr.clone() },
            Progress::Completed { addr: addr.clone() },
        ]
    );
    assert!(working.join("preparing-replacement.used").is_file());
    let backend =
        LocalBackend::for_state_root(StorageClass::Durable.store_root(&working), &working);
    let view = Session::view(backend, addr, &triple, &deployment)
        .await
        .unwrap();
    let last = view.ledger_record(view.next_seq() - 1).await.unwrap();
    assert!(matches!(last, Some(Record::RestoreBoundary(boundary)) if boundary.at_ms == at_ms));
    assert_eq!(tree(&rig.entry), backup_before);
    assert_eq!(fs::read_dir(&rig.state).unwrap().count(), 1);
    assert!(lock.path().is_file());
}

#[tokio::test]
async fn adapter_returns_typed_preparation_errors_without_callback_details() {
    let rig = Rig::new();
    rig.create("sealed", Cipher::XChaCha20Poly1305).await;
    let stopped = rig.check().unwrap().addresses;
    let lock = state_root_lock::acquire(&rig.state).unwrap();
    let checked = recheck_for_first_start(&lock, &rig.entry, None, &stopped).unwrap();
    let missing_key = prepare(
        &checked,
        &rig.stage("missing-key"),
        Arc::new(DeploymentKey::unloaded(None)),
        0,
        |_| Ok::<(), ()>(()),
    )
    .await
    .unwrap_err();
    assert_eq!(missing_key, PrepareError::MissingKey);

    let working = rig.stage("interrupted-progress");
    let before = tree(&working);
    let error = prepare(
        &checked,
        &working,
        Arc::new(DeploymentKey::new(12, &[8; 32])),
        0,
        |_| {
            Err(io::Error::other(
                "/path-sentinel prompt-sentinel key-sentinel",
            ))
        },
    )
    .await
    .unwrap_err();
    assert_eq!(error, PrepareError::InterruptedProgress);
    for sentinel in ["/path-sentinel", "prompt-sentinel", "key-sentinel"] {
        assert!(!format!("{error} {error:?}").contains(sentinel));
    }
    assert_eq!(tree(&working), before);
}

#[tokio::test]
async fn first_start_recheck_refuses_an_installed_collision_in_the_locked_root() {
    let rig = Rig::new();
    let (addr, _) = rig.create("installed", Cipher::None).await;
    let stopped = rig.check().unwrap().addresses;
    let lock = state_root_lock::acquire(&rig.state).unwrap();
    let installed = StorageClass::Ordinary
        .store_root(&rig.state)
        .join("heads")
        .join(addr.0);
    fs::create_dir_all(&installed).unwrap();

    assert_eq!(
        recheck_for_first_start(&lock, &rig.entry, None, &stopped).unwrap_err(),
        RecheckError::Preflight(Refusal::AddressInUse)
    );
}

#[test]
fn too_new_capture_format_is_refused_even_when_the_state_root_is_locked() {
    let rig = Rig::new();
    let lock = state_root_lock::acquire(&rig.state).unwrap();
    let format = Some(SESSIONS_FORMAT + 1);
    assert_eq!(rig.check().unwrap_err(), Refusal::InUse);
    assert_eq!(
        check(&rig.state, &rig.entry, format).unwrap_err(),
        Refusal::UpdateRequired
    );
    assert_eq!(
        check_locked_typed(&lock, &rig.entry, format, IndexScope::Preview).unwrap_err(),
        CheckError::Refused(codes::UPDATE_REQUIRED)
    );
    assert_eq!(
        recheck_for_first_start(&lock, &rig.entry, format, &[]).unwrap_err(),
        RecheckError::Preflight(Refusal::UpdateRequired)
    );
}

#[tokio::test]
async fn an_existing_chat_or_a_move_reserves_the_address_without_any_write() {
    let rig = Rig::new();
    let (addr, triple) = rig.create("chat", Cipher::None).await;
    let mut local = Vec::new();
    for class in StorageClass::ALL {
        local.push(class.store_root(&rig.state).join("heads").join(&addr.0));
    }
    let left = move_fence::left::left_path(&rig.state, &addr.0);
    for ext in ["moving", "moved"] {
        local.push(left.with_extension(ext));
    }
    for path in local {
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(&path, b"local").unwrap();
        assert_eq!(rig.check().unwrap_err(), Refusal::AddressInUse);
        assert_eq!(fs::read(&path).unwrap(), b"local");
        fs::remove_file(path).unwrap();
    }
    let cuts = rig.state.join("agent-data/cuts");
    fs::create_dir_all(&cuts).unwrap();
    let cut = cuts.join("incoming.json");
    let bind = BindIdentity::new(triple.project_root, triple.harness, triple.session);
    for reference in broca_module::store_open::names_in_moves(&bind) {
        let incoming = serde_json::json!({"intent":{"op":"activate"},"refs":[{"ref_kind":"broca-session","ref":reference}]});
        fs::write(&cut, incoming.to_string()).unwrap();
        assert_eq!(rig.check().unwrap_err(), Refusal::AddressInUse);
    }
    fs::write(&cut, b"not readable").unwrap();
    assert_eq!(rig.check().unwrap_err(), Refusal::HereUnreadable);
    fs::remove_file(&cut).unwrap();
    assert_eq!(rig.check().unwrap().addresses, [addr]);
}

#[tokio::test]
async fn leave_marks_do_not_reserve_an_address_for_place() {
    let rig = Rig::new();
    let (addr, _) = rig.create("chat", Cipher::None).await;
    for history in [None, Some("abababababababababababababababab")] {
        let mark = move_fence::left::history_path(&rig.state, &addr.0, history);
        fs::create_dir_all(mark.parent().unwrap()).unwrap();
        fs::write(&mark, b"unreadable leave mark").unwrap();
        assert_eq!(rig.check().unwrap().addresses, std::slice::from_ref(&addr));
        assert_eq!(fs::read(&mark).unwrap(), b"unreadable leave mark");
    }
}

#[tokio::test]
async fn different_storage_folders_can_still_name_the_same_chat() {
    let rig = Rig::new();
    rig.create("quick", Cipher::None).await;
    fs::write(rig.entry.join("heads/.DS_Store"), b"finder").unwrap();
    assert_eq!(rig.check().unwrap().addresses.len(), 1);
    let other = BindIdentity::new("/new-home", "broca", "quick");
    let addr = SessionAddr(broca_core::session_addr(&other));
    let root = StorageClass::Ordinary.store_root(&rig.state);
    let store = LocalBackend::new(&root);
    let session = Session::create(
        LocalBackend::new(&root),
        addr.clone(),
        broca_module::store_open::triple(&other),
        &DeploymentKey::new(12, &[8; 32]).creating(Cipher::None),
        false,
    )
    .await
    .unwrap();
    session.close().await.unwrap();
    let before = store.read_stored_head(&addr).unwrap().unwrap();
    assert_eq!(rig.check().unwrap_err(), Refusal::AddressInUse);
    assert!(!rig.state.join("run-index.db").exists());
    let db = broca_store::SqliteStore::open(rig.state.join("run-index.db")).unwrap();
    drop(db);
    assert_eq!(rig.check().unwrap_err(), Refusal::AddressInUse);
    assert_eq!(store.read_stored_head(&addr).unwrap().unwrap(), before);
}

#[tokio::test]
async fn a_local_bind_without_a_head_still_reserves_its_name() {
    use broca_core::SessionInventory;
    let rig = Rig::new();
    rig.create("reserved", Cipher::None).await;
    fs::create_dir_all(&rig.state).unwrap();
    let path = rig.state.join("run-index.db");
    let db = broca_store::SqliteStore::open(&path).unwrap();
    db.rebuild_inventory(&rig.state).unwrap();
    let bind = BindIdentity::new("/new-home", "broca", "reserved");
    db.resolve_session_address(&bind, Some(&bind.project_root), None)
        .unwrap();
    drop(db);
    let before = fs::read(&path).unwrap();
    let wal = rig.state.join("run-index.db-wal");
    let shm = rig.state.join("run-index.db-shm");
    let log = fs::read(&wal).unwrap();
    let shared = fs::read(&shm).unwrap();
    assert!(!log.is_empty() && !shared.is_empty());
    assert_eq!(rig.check().unwrap_err(), Refusal::AddressInUse);
    assert_eq!(fs::read(path).unwrap(), before);
    assert!(fs::read(wal).unwrap() == log, "preview changed the WAL");
    assert!(
        fs::read(shm).unwrap() == shared,
        "preview changed the shared-memory file"
    );
}

#[tokio::test]
async fn two_incoming_heads_cannot_share_a_name() {
    let rig = Rig::new();
    rig.create("example", Cipher::None).await;
    let bind = BindIdentity::new("/another-folder", "broca", "example");
    let session = Session::create(
        LocalBackend::new(&rig.entry),
        SessionAddr(broca_core::session_addr(&bind)),
        broca_module::store_open::triple(&bind),
        &DeploymentKey::new(19, &[6; 32]),
        false,
    )
    .await
    .unwrap();
    session.close().await.unwrap();
    assert_eq!(rig.check().unwrap_err(), Refusal::AddressInUse);
}

#[tokio::test]
async fn missing_formats_never_excuse_a_newer_or_malformed_head() {
    let rig = Rig::new();
    assert!(rig.check().unwrap().addresses.is_empty());
    assert_eq!(
        check(&rig.state, &rig.entry, Some(SESSIONS_FORMAT + 1)).unwrap_err(),
        Refusal::UpdateRequired
    );
    let (addr, _) = rig.create("old", Cipher::None).await;
    let path = rig.entry.join("heads").join(&addr.0).join("head");
    let (bytes, version) = LocalBackend::new(&rig.entry)
        .read_stored_head(&addr)
        .unwrap()
        .unwrap();
    let (mut original, _) = head::open(&bytes, &DeploymentKey::unloaded(None)).unwrap();
    let write = |head: &head::Head| {
        let mut bytes = version.to_le_bytes().to_vec();
        bytes.extend(head::seal(head, &DataKey::plain()));
        fs::write(&path, bytes).unwrap();
    };
    original.features.push("future-feature".into());
    write(&original);
    assert_eq!(rig.check().unwrap_err(), Refusal::UpdateRequired);
    original.features.pop();
    original.format += 1;
    write(&original);
    assert_eq!(rig.check().unwrap_err(), Refusal::UpdateRequired);
    original.format -= 1;
    original.triple.session.push_str("-other");
    write(&original);
    assert_eq!(rig.check().unwrap_err(), Refusal::FolderUnreadable);
    fs::write(&path, b"torn").unwrap();
    assert_eq!(rig.check().unwrap_err(), Refusal::FolderUnreadable);
}

#[cfg(unix)]
#[test]
fn a_link_to_missing_heads_is_not_an_empty_backup() {
    let rig = Rig::new();
    std::os::unix::fs::symlink(rig.base.join("missing"), rig.entry.join("heads")).unwrap();
    assert_eq!(rig.check().unwrap_err(), Refusal::FolderUnreadable);
}

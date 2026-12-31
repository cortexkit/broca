use super::*;
use broca_core::{SessionInventory, SessionRefResolver};
use broca_store::SqliteStore;
use cortexkit_restore::folder::REFUSED_NAME;

const RUN: &str = "unit-restore_1";
const SENTINEL: &str = "broca-restore-pending/v1:unit-restore_1";

async fn local_chat(rig: &Rig, class: StorageClass, name: &str) -> SessionAddr {
    let bind = BindIdentity::new("/another-project", "broca", name);
    let addr = SessionAddr(broca_core::session_addr(&bind));
    let store = LocalBackend::for_state_root(class.store_root(&rig.state), &rig.state);
    let session = Session::create(
        store,
        addr.clone(),
        broca_module::store_open::triple(&bind),
        &DeploymentKey::new(12, &[8; 32]).creating(Cipher::None),
        false,
    )
    .await
    .unwrap();
    session.close().await.unwrap();
    addr
}

#[tokio::test]
async fn complete_index_cannot_hide_a_new_local_chat_before_or_during_restore() {
    let rig = Rig::new();
    let (incoming, triple) = rig.create("not-in-index", Cipher::None).await;
    let reference = broca_core::agent_session_ref(&BindIdentity::new(
        triple.project_root,
        triple.harness,
        triple.session,
    ));
    let lock = state_root_lock::acquire(&rig.state).unwrap();
    let db = SqliteStore::open(rig.state.join("run-index.db")).unwrap();
    db.rebuild_inventory(&rig.state).unwrap();
    let local = local_chat(&rig, StorageClass::Ephemeral, "not-in-index").await;
    assert_ne!(local, incoming);
    let refs = db.resolve_refs(&[&reference]).unwrap();
    assert!(refs.complete && refs.sessions.is_empty());
    drop(db);

    let run_check = |scope| check_locked_typed(&lock, &rig.entry, None, scope).unwrap_err();
    assert_eq!(
        run_check(IndexScope::Preview),
        CheckError::Refused(ADDRESS_IN_USE)
    );
    fs::write(rig.state.join("state-format"), SENTINEL).unwrap();
    let before = tree(&rig.state);
    assert_eq!(
        run_check(IndexScope::MatchedRun(RUN)),
        CheckError::Refused(ADDRESS_IN_USE)
    );
    assert_eq!(
        run_check(IndexScope::Preview),
        CheckError::Refused(codes::HERE_UNREADABLE)
    );
    assert_eq!(tree(&rig.state), before);
}

#[tokio::test]
async fn a_reservation_without_a_head_blocks_the_fenced_recheck() {
    let rig = Rig::new();
    let (addr, _) = rig.create("reserved", Cipher::None).await;
    let lock = state_root_lock::acquire(&rig.state).unwrap();
    let path = rig.state.join("run-index.db");
    let db = SqliteStore::open(&path).unwrap();
    db.rebuild_inventory(&rig.state).unwrap();
    let bind = BindIdentity::new("/another-project", "broca", "reserved");
    db.resolve_session_address(&bind, Some(&bind.project_root), None)
        .unwrap();
    drop(db);
    fs::write(rig.state.join("state-format"), SENTINEL).unwrap();
    let before = tree(&rig.state);
    assert_eq!(
        recheck_for_first_start_typed(
            &lock,
            &rig.entry,
            None,
            &[addr],
            IndexScope::MatchedRun(RUN)
        )
        .unwrap_err(),
        TypedRecheckError::Check(CheckError::Refused(ADDRESS_IN_USE)),
    );
    assert_eq!(tree(&rig.state), before);
}

#[tokio::test]
async fn a_damaged_head_uses_a_kept_version_but_only_if_the_head_exists() {
    let rig = Rig::new();
    let (incoming, _) = rig.create("kept", Cipher::None).await;
    let class = StorageClass::Durable;
    let addr = local_chat(&rig, class, "kept").await;
    let path = class.store_root(&rig.state).join("heads").join(addr.0);
    let original = fs::read(path.join("head")).unwrap();
    let version = u64::from_le_bytes(original[..8].try_into().unwrap());
    let versions = path.join("v");
    if versions.exists() {
        fs::remove_dir_all(&versions).unwrap();
    }
    fs::create_dir(&versions).unwrap();
    let kept = versions.join(version.to_string());
    fs::write(&kept, &original).unwrap();
    let lock = state_root_lock::acquire(&rig.state).unwrap();
    let check = || check_locked_typed(&lock, &rig.entry, None, IndexScope::Preview);
    let other_head = fs::read(rig.entry.join("heads").join(&incoming.0).join("head")).unwrap();
    for bad in [b"torn".to_vec(), b"eight...not a head".to_vec(), other_head] {
        fs::write(path.join("head"), bad).unwrap();
        assert_eq!(check().unwrap_err(), CheckError::Refused(ADDRESS_IN_USE));
    }
    fs::remove_file(&kept).unwrap();
    assert_eq!(
        check().unwrap_err(),
        CheckError::Refused(codes::HERE_UNREADABLE)
    );
    fs::write(&kept, original).unwrap();
    fs::remove_file(path.join("head")).unwrap();
    assert_eq!(check().unwrap(), [incoming]);
}

#[tokio::test]
async fn the_address_probes_cover_headless_logs_and_objects_in_every_class() {
    let rig = Rig::new();
    let (addr, _) = rig.create("headless", Cipher::None).await;
    let lock = state_root_lock::acquire(&rig.state).unwrap();
    for class in StorageClass::ALL {
        for folder in ["logs", "objects"] {
            let path = class.store_root(&rig.state).join(folder).join(&addr.0);
            fs::create_dir_all(&path).unwrap();
            assert_eq!(
                check_locked_typed(&lock, &rig.entry, None, IndexScope::Preview).unwrap_err(),
                CheckError::Refused(ADDRESS_IN_USE),
            );
            fs::remove_dir(path).unwrap();
        }
    }
}

#[cfg(unix)]
#[tokio::test]
async fn unchecked_links_cannot_be_followed_by_the_address_probes_or_head_scan() {
    use std::os::unix::fs::symlink;

    for class in [StorageClass::Ordinary, StorageClass::Ephemeral] {
        let rig = Rig::new();
        let (addr, _) = rig.create("incoming", Cipher::None).await;
        let root = class.store_root(&rig.state);
        let elsewhere = rig.base.join("linked-target");
        fs::create_dir_all(elsewhere.join(&addr.0)).unwrap();
        fs::create_dir_all(&root).unwrap();
        let assert_refused = || {
            assert_eq!(rig.check().unwrap_err(), Refusal::HereUnreadable);
            let lock = state_root_lock::acquire(&rig.state).unwrap();
            assert_eq!(
                check_locked_typed(&lock, &rig.entry, None, IndexScope::Preview).unwrap_err(),
                CheckError::Refused(codes::NO_DESTINATION),
            );
            assert_eq!(
                recheck_for_first_start(&lock, &rig.entry, None, std::slice::from_ref(&addr))
                    .unwrap_err(),
                RecheckError::Preflight(Refusal::HereUnreadable),
            );
            assert!(!rig.state.join(REFUSED_NAME).exists());
        };

        for folder in ["heads", "logs", "objects"] {
            let path = root.join(folder);
            symlink(&elsewhere, &path).unwrap();
            assert_refused();
            fs::remove_file(path).unwrap();
        }
        let unrelated =
            broca_core::session_addr(&BindIdentity::new("/other", "broca", "unrelated"));
        assert_ne!(unrelated, addr.0);
        let unrelated = root.join("heads").join(unrelated);
        fs::create_dir(unrelated.parent().unwrap()).unwrap();
        symlink(&elsewhere, &unrelated).unwrap();
        assert_refused();
        fs::remove_file(&unrelated).unwrap();
        fs::create_dir(&unrelated).unwrap();
        fs::write(unrelated.join("head"), b"corrupt").unwrap();
        symlink(&elsewhere, unrelated.join("v")).unwrap();
        assert_refused();
    }
}

#[tokio::test]
async fn move_file_damage_is_conclusive_but_a_failed_read_can_retry() {
    let rig = Rig::new();
    let (addr, _) = rig.create("fenced", Cipher::None).await;
    let lock = state_root_lock::acquire(&rig.state).unwrap();
    let cuts = rig.state.join("agent-data/cuts");
    fs::create_dir_all(&cuts).unwrap();
    let cut = cuts.join("bad-cut.json");
    let check = || check_locked_typed(&lock, &rig.entry, None, IndexScope::Preview);
    fs::write(&cut, b"not JSON").unwrap();
    assert_eq!(
        check().unwrap_err(),
        CheckError::Refused(codes::HERE_UNREADABLE)
    );
    fs::remove_file(&cut).unwrap();
    fs::create_dir(&cut).unwrap();
    assert_eq!(check().unwrap_err(), CheckError::NotFinished);
    assert!(!rig.state.join(REFUSED_NAME).exists());
    fs::remove_dir(cut).unwrap();
    assert_eq!(check().unwrap(), [addr]);
}

#[tokio::test]
async fn sqlite_busy_is_not_finished_and_retry_reads_the_index() {
    let rig = Rig::new();
    let (addr, _) = rig.create("incoming", Cipher::None).await;
    let lock = state_root_lock::acquire(&rig.state).unwrap();
    let path = rig.state.join("run-index.db");
    drop(SqliteStore::open(&path).unwrap());
    let busy = rusqlite::Connection::open(path).unwrap();
    let mode: String = busy
        .query_row("PRAGMA journal_mode=DELETE", [], |row| row.get(0))
        .unwrap();
    assert_eq!(mode, "delete");
    busy.execute_batch("BEGIN EXCLUSIVE").unwrap();
    let check = || check_locked_typed(&lock, &rig.entry, None, IndexScope::Preview);
    assert_eq!(check().unwrap_err(), CheckError::NotFinished);
    assert!(!rig.state.join(REFUSED_NAME).exists());
    busy.execute_batch("ROLLBACK").unwrap();
    assert_eq!(check().unwrap(), [addr]);
}

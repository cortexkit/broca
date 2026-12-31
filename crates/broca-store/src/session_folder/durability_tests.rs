use super::{tests::*, *};
use broca_core::session_refs::SessionRefIndex;

#[test]
fn store_writer_uses_wal_with_full_synchronous_or_higher() {
    let (_, store) = fixture("synchronous");
    let conn = lock_connection(&store.conn).unwrap();
    let mode: String = conn
        .pragma_query_value(None, "journal_mode", |r| r.get(0))
        .unwrap();
    let synchronous: i64 = conn
        .pragma_query_value(None, "synchronous", |r| r.get(0))
        .unwrap();
    assert_eq!(mode, "wal");
    assert!(
        synchronous >= 2,
        "expected FULL or EXTRA, got {synchronous}"
    );
}

#[test]
fn failed_commit_leaves_schema_and_previous_value_intact() {
    let (path, store) = fixture("commit");
    let id = identity();
    let value = update(7, stamp(7, false, None, true));
    lock_connection(&store.conn)
        .unwrap()
        .commit_hook(Some(|| true))
        .unwrap();
    assert_eq!(
        store.compare_replace_folder_observation(&id, None, value.clone()),
        Err(FolderStoreError::Commit)
    );
    assert!(!table_exists(&lock_connection(&store.conn).unwrap()).unwrap());
    assert_eq!(
        store.read_folder_observation(&id).unwrap(),
        FolderRead::Absent
    );
    lock_connection(&store.conn)
        .unwrap()
        .commit_hook(None::<fn() -> bool>)
        .unwrap();
    install(&store, &id, None, value);
    let before = present(&store, &id);
    let revoke = FolderRevoke {
        minimum_epoch: Some(9),
        mark: Some(FolderMark {
            answer_epoch: Some(6),
            target: FolderMarkTarget::Any,
        }),
        heard_folder: true,
    };
    lock_connection(&store.conn)
        .unwrap()
        .commit_hook(Some(|| true))
        .unwrap();
    assert_eq!(
        store.revoke_folder_observation(&id, revoke),
        Err(FolderStoreError::Commit)
    );
    assert_eq!(present(&store, &id), before);
    drop(store);
    let store = SqliteStore::open(&path).unwrap();
    assert_eq!(present(&store, &id), before);
    let committed = applied(store.revoke_folder_observation(&id, revoke));
    assert!(committed.mark_stale);
    assert!(committed.revisions.wrote());
    let after = present(&store, &id).value;
    assert_eq!(after.minimum_epoch, 9);
    assert_eq!(after.history, FolderHistory::Had);
    assert_eq!(after.stamp, before.value.stamp);
}

#[test]
fn revocation_and_invalidation_persist_without_affecting_unrelated_addresses() {
    let (path, store) = fixture("invalidate");
    let id = identity();
    let mut other = id.clone();
    other.bind.session = "other".into();
    let live = update(7, stamp(7, true, Some(workdir("current")), true));
    install(&store, &id, None, live.clone());
    let unaffected = install(&store, &other, None, live);
    applied(store.revoke_folder_observation(
        &id,
        FolderRevoke {
            minimum_epoch: Some(9),
            mark: Some(FolderMark {
                answer_epoch: Some(9),
                target: FolderMarkTarget::Any,
            }),
            heard_folder: false,
        },
    ));
    drop(store);
    let store = SqliteStore::open(&path).unwrap();
    let old = present(&store, &id);
    assert_eq!(old.value.minimum_epoch, 9);
    assert_eq!(
        old.value.stamp,
        Some(stamp(7, true, Some(workdir("current")), false))
    );
    let lower = update(9, stamp(8, true, Some(workdir("earlier")), true));
    assert_eq!(
        store
            .compare_replace_folder_observation(&id, Some(old.revision), lower.clone())
            .unwrap(),
        FolderWrite::Refused(FolderRefusal::RegressiveValue)
    );
    let new_enough = update(9, stamp(9, true, Some(workdir("fresh")), true));
    install(&store, &id, Some(old.revision), new_enough);
    let mut new_lifetime = id.clone();
    new_lifetime.incarnation = [8; 16];
    assert_eq!(
        store.read_folder_observation(&new_lifetime).unwrap(),
        FolderRead::IdentityMismatch
    );
    let address = session_addr(&id.bind);
    assert!(applied(
        store.invalidate_folder_observation(&address, &id.bind)
    ));
    assert!(!applied(
        store.invalidate_folder_observation(&address, &id.bind)
    ));
    drop(store);
    let store = SqliteStore::open(&path).unwrap();
    assert_eq!(
        store.read_folder_observation(&id).unwrap(),
        FolderRead::Absent
    );
    assert_eq!(
        store.read_folder_observation(&new_lifetime).unwrap(),
        FolderRead::Absent
    );
    let revision = install(
        &store,
        &id,
        None,
        FolderUpdate {
            minimum_epoch: 0,
            ..lower
        },
    );
    assert_eq!(present(&store, &id).revision, revision);
    assert_eq!(present(&store, &other).revision, unaffected);
}

fn unrelated_rows(store: &SqliteStore) -> Vec<(String, Vec<Vec<rusqlite::types::Value>>)> {
    let conn = lock_connection(&store.conn).unwrap();
    let mut tables = conn
        .prepare("SELECT name FROM sqlite_schema WHERE type = 'table' AND name != ?1 ORDER BY name")
        .unwrap();
    tables
        .query_map([TABLE], |r| r.get::<_, String>(0))
        .unwrap()
        .map(|name| {
            let name = name.unwrap();
            let mut table = conn
                .prepare(&format!("SELECT * FROM \"{}\"", name.replace('"', "\"\"")))
                .unwrap();
            let columns = table.column_count();
            let values = table
                .query_map([], |r| (0..columns).map(|i| r.get(i)).collect())
                .unwrap()
                .collect::<Result<_, _>>()
                .unwrap();
            (name, values)
        })
        .collect()
}

#[test]
fn clear_removes_only_observations_and_empty_clear_does_not_write() {
    let (path, store) = fixture("clear");
    let id = identity();
    let next = {
        let mut next = id.clone();
        next.bind.session = "next".into();
        next
    };
    store
        .record_session(&session_addr(&id.bind), &id.bind)
        .unwrap();
    let value = update(7, stamp(7, false, None, true));
    install(&store, &id, None, value.clone());
    install(&store, &next, None, value.clone());
    let others = unrelated_rows(&store);
    let before = changes(&store);
    assert!(store.clear_folder_observations().unwrap());
    assert_eq!(changes(&store), before + 2);
    // A hook that rejects all commits of writes must not be called for an empty clear.
    lock_connection(&store.conn)
        .unwrap()
        .commit_hook(Some(|| true))
        .unwrap();
    assert!(!store.clear_folder_observations().unwrap());
    assert_eq!(changes(&store), before + 2);
    drop(store);
    let store = SqliteStore::open(&path).unwrap();
    for cleared in [&id, &next] {
        assert_eq!(
            store.read_folder_observation(cleared).unwrap(),
            FolderRead::Absent
        );
    }
    assert_eq!(unrelated_rows(&store), others);
    install(&store, &id, None, value);
    assert_eq!(present(&store, &id).value.minimum_epoch, 7);
}

#[test]
fn older_copy_clear_is_durable_before_the_copy_number_is_renewed() {
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization};

    let (path, store) = fixture("older-copy-clear");
    let id = identity();
    install(&store, &id, None, update(7, stamp(7, false, None, true)));
    let side_file = path.with_extension("copy-number");
    // A nonnumeric side file makes this an older copy; a renewal must replace it with a number.
    std::fs::write(&side_file, "unreadable number").unwrap();
    lock_connection(&store.conn)
        .unwrap()
        .authorizer(Some(|context: AuthContext<'_>| match context.action {
            AuthAction::Pragma {
                pragma_name: "application_id",
                pragma_value: Some(_),
            } => Authorization::Deny,
            _ => Authorization::Allow,
        }))
        .unwrap();

    let error = store.check_copy(&path).unwrap_err().to_string();
    assert!(
        error.starts_with("write the database's copy number:"),
        "{error}"
    );
    let side: i32 = std::fs::read_to_string(side_file).unwrap().parse().unwrap();
    assert_ne!(side, 0);
    drop(store);

    let reopened = SqliteStore::open(&path).unwrap();
    let held: i32 = lock_connection(&reopened.conn)
        .unwrap()
        .pragma_query_value(None, "application_id", |row| row.get(0))
        .unwrap();
    assert_eq!(held, 0);
    assert_eq!(
        reopened.read_folder_observation(&id).unwrap(),
        FolderRead::Absent
    );
}

#[test]
fn private_identity_paths_and_damaged_json_never_escape_diagnostics() {
    let (path, store) = fixture("privacy");
    let marker = "private-token-16";
    let mut id = identity();
    id.bind.project_root = workdir(marker);
    id.bind.session = marker.into();
    id.session_id = *b"private-token-16";
    id.scope.scope_ref = marker.into();
    id.scope.owner = reserved(marker);
    let value = update(7, stamp(7, true, Some(workdir(marker)), true));
    let writer =
        crate::open_sqlite_writer(&path, rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE).unwrap();
    let capture = broca_test_support::LogCapture::new();
    let diagnostics = capture.in_scope(|| {
        tracing::warn!("observation capture control");
        let revision = install(&store, &id, None, value.clone());
        let row = present(&store, &id);
        writer.execute(&format!("CREATE TRIGGER reject_folder BEFORE UPDATE ON {TABLE} BEGIN SELECT RAISE(ABORT, '{marker}'); END"), []).unwrap();
        let error = store.revoke_folder_observation(&id, FolderRevoke { minimum_epoch: Some(8), ..Default::default() }).unwrap_err();
        assert_eq!(error, FolderStoreError::Sqlite);
        assert_eq!(present(&store, &id), row);
        writer.execute_batch("DROP TRIGGER reject_folder").unwrap();
        let revocation = applied(store.revoke_folder_observation(&id, FolderRevoke { minimum_epoch: Some(8), ..Default::default() }));
        assert!(revocation.revisions.wrote());
        writer.execute("UPDATE session_folder_observations SET owner_json = ?1", [format!("invalid JSON {marker}")]).unwrap();
        let unreadable = store.read_folder_observation(&id).unwrap();
        let refused = store.confirm_folderless_start(&id, revision).unwrap();
        assert_eq!(unreadable, FolderRead::Unreadable);
        assert_eq!(refused, FolderWrite::Refused(FolderRefusal::Unreadable));
        assert!(applied(store.invalidate_folder_observation(&session_addr(&id.bind), &id.bind)));
        install(&store, &id, None, value.clone());
        use rusqlite::ffi::{Error, SQLITE_BUSY, SQLITE_CORRUPT, SQLITE_FULL, SQLITE_NOTADB, SQLITE_PERM};
        let mut sqlite_errors = String::new();
        for (code, expected) in [
            (SQLITE_CORRUPT, Some("database disk image is malformed")),
            (SQLITE_NOTADB, Some("file is not a database")),
            (SQLITE_BUSY, None),
            (SQLITE_FULL, None),
            (SQLITE_PERM, None),
        ] {
            let raw = || rusqlite::Error::SqliteFailure(Error::new(code), Some(format!("{marker}: file is not a database")));
            assert_eq!(crate::older_copy::CopyCheckError::from(raw()).damage_message(), expected);
            let folder = FolderStoreError::from(raw());
            let check = crate::older_copy::CopyCheckError::from(folder);
            assert_eq!(folder.damage_message(), expected);
            assert_eq!(check.damage_message(), expected);
            use std::fmt::Write as _;
            write!(sqlite_errors, "{folder} {folder:?} {check} {check:?}").unwrap();
        }
        format!("{id:?} {value:?} {row:?} {revocation:?} {error} {error:?} {unreadable:?} {refused:?} {sqlite_errors}")
    });
    let logs = capture.events();
    assert!(logs
        .iter()
        .any(|e| e.message() == "observation capture control"));
    let bytes = format!("{:?}", id.session_id);
    for output in [diagnostics, format!("{logs:?}")] {
        assert!(!output.contains(marker));
        assert!(!output.contains(&bytes));
    }
}

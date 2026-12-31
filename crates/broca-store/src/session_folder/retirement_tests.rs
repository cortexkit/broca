use super::{tests::*, *};
use rusqlite::{
    types::{Type, Value},
    OpenFlags,
};
use std::collections::BTreeMap;

fn retire(store: &SqliteStore, id: &FolderIdentity) -> Result<FolderWrite<bool>, FolderStoreError> {
    store.retire_folder_observation(&session_addr(&id.bind), &id.bind)
}

fn writer(path: &Path) -> Connection {
    crate::open_sqlite_writer(path, OpenFlags::SQLITE_OPEN_READ_WRITE).unwrap()
}

fn snapshot(store: &SqliteStore, id: &FolderIdentity) -> BTreeMap<String, (Type, Value)> {
    let conn = lock_connection(&store.conn).unwrap();
    let mut statement = conn.prepare(READ_ROW).unwrap();
    let columns: Vec<_> = statement.column_names().map(str::to_owned).collect();
    statement
        .query_row([session_addr(&id.bind)], |row| {
            columns
                .into_iter()
                .enumerate()
                .map(|(column, name)| {
                    let value = row.get_ref(column)?;
                    // Copy text as bytes so even an unreadable stored bind can be compared.
                    let bytes_or_value = match value {
                        ValueRef::Text(bytes) => Value::Blob(bytes.to_vec()),
                        _ => row.get(column)?,
                    };
                    Ok((name, (value.data_type(), bytes_or_value)))
                })
                .collect()
        })
        .unwrap()
}

fn assert_retired_row(
    store: &SqliteStore,
    id: &FolderIdentity,
    mut before: BTreeMap<String, (Type, Value)>,
    floor: u64,
    history: &str,
) {
    let mut after = snapshot(store, id);
    let old_revision = before.remove("revision").unwrap();
    let revision = after.remove("revision").unwrap();
    assert_ne!(revision, old_revision);
    assert!(matches!(revision, (Type::Blob, Value::Blob(bytes)) if bytes.len() == 16));
    before.insert(
        "minimum_epoch".into(),
        (Type::Blob, Value::Blob(floor.to_be_bytes().into())),
    );
    before.insert(
        "history".into(),
        (Type::Text, Value::Blob(history.as_bytes().into())),
    );
    for column in ["stamp_epoch", "stamp_head", "stamp_workdir", "stamp_usable"] {
        before.insert(column.into(), (Type::Null, Value::Null));
    }
    assert_eq!(after, before);
}

#[test]
fn retirement_of_an_absent_table_or_row_creates_nothing() {
    let (_, store) = fixture("retire-absent");
    let id = identity();
    let before = changes(&store);
    assert_eq!(retire(&store, &id), Ok(FolderWrite::Applied(false)));
    assert!(!table_exists(&lock_connection(&store.conn).unwrap()).unwrap());
    assert_eq!(changes(&store), before);

    let mut other = id.clone();
    other.bind.session.push_str("-other");
    install(&store, &other, None, update(7, stamp(9, false, None, true)));
    let unaffected = snapshot(&store, &other);
    let before = changes(&store);
    assert_eq!(retire(&store, &id), Ok(FolderWrite::Applied(false)));
    assert_eq!(changes(&store), before);
    assert_eq!(snapshot(&store, &other), unaffected);
    assert_eq!(store.read_folder_observation(&id), Ok(FolderRead::Absent));
}

#[test]
fn retirement_removes_the_stamp_and_preserves_the_unsigned_floor() {
    for (minimum, epoch, expected, folderless) in [
        (7, 7, 7, true),
        (11, 9, 11, false),
        (i64::MAX as u64, 1 << 63, 1 << 63, false),
    ] {
        let (_, store) = fixture("retire-floor");
        let id = identity();
        let stamp = stamp(epoch, false, (!folderless).then(|| workdir("known")), true);
        let revision = install(&store, &id, None, update(minimum.min(epoch), stamp));
        if folderless {
            applied(store.confirm_folderless_start(&id, revision));
            assert_eq!(present(&store, &id).value.history, FolderHistory::Never);
        }
        if minimum > epoch {
            applied(store.revoke_folder_observation(
                &id,
                FolderRevoke {
                    minimum_epoch: Some(minimum),
                    ..Default::default()
                },
            ));
        }
        let before = present(&store, &id);
        assert!(before.value.stamp.unwrap().usable);
        assert_eq!(retire(&store, &id), Ok(FolderWrite::Applied(true)));
        let retired = present(&store, &id);
        assert_ne!(retired.revision, before.revision);
        assert_eq!(
            retired.value,
            FolderValue {
                minimum_epoch: expected,
                stamp: None,
                history: if folderless {
                    FolderHistory::Unknown
                } else {
                    FolderHistory::Had
                },
            }
        );
        assert_eq!(
            store.compare_replace_folder_observation(
                &id,
                Some(before.revision),
                FolderUpdate {
                    minimum_epoch: expected,
                    ..Default::default()
                },
            ),
            Ok(FolderWrite::Refused(FolderRefusal::RevisionConflict))
        );
        assert_eq!(retire(&store, &id), Ok(FolderWrite::Applied(true)));
        let retired_again = present(&store, &id);
        assert_ne!(retired_again.revision, retired.revision);
        assert_eq!(retired_again.value, retired.value);
    }
}

#[test]
fn retirement_ignores_the_previous_physical_chat_identity() {
    let (_, store) = fixture("retire-different-chat");
    let incoming = identity();
    let mut previous = incoming.clone();
    previous.class = StorageClass::Ephemeral;
    previous.session_id = [8; 16];
    previous.incarnation = [9; 16];
    previous.scope.owner = reserved("previous-owner");
    previous.scope.scope_ref = "previous-scope".into();
    install(
        &store,
        &previous,
        None,
        update(7, stamp(9, true, None, true)),
    );
    assert_eq!(
        store.read_folder_observation(&incoming),
        Ok(FolderRead::IdentityMismatch)
    );
    assert_eq!(retire(&store, &incoming), Ok(FolderWrite::Applied(true)));
    assert_eq!(
        store.read_folder_observation(&incoming),
        Ok(FolderRead::IdentityMismatch)
    );
    assert_eq!(
        present(&store, &previous).value,
        FolderValue {
            minimum_epoch: 9,
            ..Default::default()
        }
    );
}

#[test]
fn retirement_refuses_different_or_unreadable_binds_without_changing_the_row() {
    let (path, store) = fixture("retire-bind");
    let id = identity();
    let address = session_addr(&id.bind);
    install(&store, &id, None, update(7, stamp(9, false, None, true)));
    let before = snapshot(&store, &id);
    assert_eq!(
        store.retire_folder_observation("wrong-address", &id.bind),
        Ok(FolderWrite::Refused(FolderRefusal::RefusedBind))
    );
    assert_eq!(snapshot(&store, &id), before);

    let alternate = id.bind.project_root.join(".");
    assert_eq!(alternate, id.bind.project_root);
    assert_ne!(alternate.as_os_str(), id.bind.project_root.as_os_str());
    let writer = writer(&path);
    for (column, damage) in [
        ("project_root", "?1"),
        ("harness", "'other-harness'"),
        ("session", "'other-session'"),
        ("harness", "CAST(x'80' AS TEXT)"),
    ] {
        writer
            .execute(
                &format!("UPDATE {TABLE} SET {column} = {damage} WHERE address = ?2"),
                params![alternate.to_str(), address],
            )
            .unwrap();
        let before = snapshot(&store, &id);
        assert_eq!(
            retire(&store, &id),
            Ok(FolderWrite::Refused(FolderRefusal::RefusedBind))
        );
        assert_eq!(snapshot(&store, &id), before);
        writer.execute(
            "UPDATE session_folder_observations SET project_root = ?1, harness = ?2, session = ?3 WHERE address = ?4",
            params![id.bind.project_root.to_str(), id.bind.harness, id.bind.session, address],
        ).unwrap();
    }
}

#[test]
fn retirement_refuses_malformed_epochs_without_changing_the_row() {
    for damage in [
        "stamp_epoch = NULL",
        "stamp_head = NULL",
        "stamp_usable = NULL",
        "stamp_epoch = NULL, stamp_head = NULL, stamp_usable = NULL",
        "stamp_epoch = x'0000'",
        "minimum_epoch = x'000000000000000000'",
    ] {
        let (path, store) = fixture("retire-malformed-epoch");
        let id = identity();
        install(
            &store,
            &id,
            None,
            update(7, stamp(9, false, Some(workdir("known")), true)),
        );
        writer(&path)
            .execute(&format!("UPDATE {TABLE} SET {damage}"), [])
            .unwrap();
        let before = snapshot(&store, &id);
        assert_eq!(
            retire(&store, &id),
            Ok(FolderWrite::Refused(FolderRefusal::Unreadable)),
            "{damage}"
        );
        assert_eq!(snapshot(&store, &id), before, "{damage}");
    }
}

#[test]
fn retirement_discards_other_damage_in_the_permission_without_decoding_identity() {
    let (path, store) = fixture("retire-replace-damage");
    let id = identity();
    install(
        &store,
        &id,
        None,
        update(7, stamp(9, false, Some(workdir("known")), true)),
    );
    writer(&path)
        .execute(
            "UPDATE session_folder_observations SET history = 'unexpected', stamp_head = 2,
            stamp_usable = -1, stamp_workdir = CAST(x'80' AS TEXT), revision = x'00',
            class = 'unknown-class', session_id = x'01', incarnation = x'02',
            owner_json = 'not JSON', sender_present = 2, scope_ref = CAST(x'80' AS TEXT)",
            [],
        )
        .unwrap();
    let before = snapshot(&store, &id);
    assert_eq!(retire(&store, &id), Ok(FolderWrite::Applied(true)));
    assert_retired_row(&store, &id, before, 9, "unknown");
}

#[test]
fn retirement_reports_rejected_and_ignored_updates_as_storage_errors() {
    let (path, store) = fixture("retire-rejected-update");
    let mut id = identity();
    let private = "retire-private-token";
    id.bind.session = private.into();
    install(
        &store,
        &id,
        None,
        update(7, stamp(9, false, Some(workdir(private)), true)),
    );
    let before = snapshot(&store, &id);
    let writer = writer(&path);
    let capture = broca_test_support::LogCapture::new();
    capture.in_scope(|| {
        tracing::warn!("observation capture control");
        for action in [format!("ABORT, '{private}'"), "IGNORE".into()] {
            writer
                .execute_batch(&format!(
                    "CREATE TRIGGER reject_retirement BEFORE UPDATE ON {TABLE}
                 BEGIN SELECT RAISE({action}); END"
                ))
                .unwrap();
            let error = retire(&store, &id).unwrap_err();
            assert_eq!(error, FolderStoreError::Sqlite);
            assert_eq!(
                error.to_string(),
                "folder observation SQLite operation failed"
            );
            assert_eq!(snapshot(&store, &id), before);
            writer
                .execute_batch("DROP TRIGGER reject_retirement")
                .unwrap();
        }
    });
    let logs = capture.events();
    assert!(logs
        .iter()
        .any(|e| e.message() == "observation capture control"));
    assert!(!format!("{logs:?}").contains(private));
}

#[test]
fn retirement_requires_an_available_connection_even_when_the_row_is_absent() {
    let (path, store) = fixture("retire-unavailable");
    let id = identity();
    let blocker = writer(&path);
    blocker.execute_batch("BEGIN IMMEDIATE").unwrap();
    let started = Instant::now();
    assert_eq!(retire(&store, &id), Err(FolderStoreError::Sqlite));
    assert!(started.elapsed() + std::time::Duration::from_millis(100) >= STORE_BUSY_TIMEOUT);
    blocker.execute_batch("ROLLBACK").unwrap();
    assert_eq!(retire(&store, &id), Ok(FolderWrite::Applied(false)));
    assert!(!table_exists(&lock_connection(&store.conn).unwrap()).unwrap());

    assert!(std::panic::catch_unwind(|| {
        let _conn = store.conn.lock().unwrap();
        panic!("poison the observation connection");
    })
    .is_err());
    assert_eq!(retire(&store, &id), Err(FolderStoreError::Connection));
}

#[test]
fn retirement_requires_acknowledgement_before_and_after_sqlite_commits() {
    for committed in [false, true] {
        let (path, store) = fixture("retire-unacknowledged");
        let id = identity();
        install(
            &store,
            &id,
            None,
            update(7, stamp(9, true, Some(workdir("known")), true)),
        );
        let before = snapshot(&store, &id);
        if committed {
            LOSE_COMMIT_ACKNOWLEDGEMENT.set(true);
        } else {
            lock_connection(&store.conn)
                .unwrap()
                .commit_hook(Some(|| true))
                .unwrap();
        }
        assert_eq!(retire(&store, &id), Err(FolderStoreError::Commit));
        drop(store);

        let reopened = SqliteStore::open(&path).unwrap();
        if committed {
            assert_retired_row(&reopened, &id, before, 9, "had");
        } else {
            assert_eq!(snapshot(&reopened, &id), before);
        }
    }
}

#[test]
fn retirement_survives_rollback_of_final_invalidation() {
    let (path, store) = fixture("retire-rolled-back-invalidation");
    let id = identity();
    install(
        &store,
        &id,
        None,
        update(7, stamp(9, true, Some(workdir("known")), true)),
    );
    let before = snapshot(&store, &id);
    assert_eq!(retire(&store, &id), Ok(FolderWrite::Applied(true)));
    lock_connection(&store.conn)
        .unwrap()
        .commit_hook(Some(|| true))
        .unwrap();
    assert_eq!(
        store.invalidate_folder_observation(&session_addr(&id.bind), &id.bind),
        Err(FolderStoreError::Commit)
    );
    drop(store);

    let reopened = SqliteStore::open(&path).unwrap();
    assert_retired_row(&reopened, &id, before, 9, "had");
}

use super::*;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Barrier,
};

pub(super) fn fixture(tag: &str) -> (PathBuf, SqliteStore) {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let root = broca_test_support::scratch_root().join(format!(
        "folder-observation-{tag}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&root).unwrap();
    let path = root.join("run-index.db");
    let store = SqliteStore::open(&path).unwrap();
    (path, store)
}

pub(super) fn reserved(id: &str) -> BindPrincipal {
    BindPrincipal::Reserved {
        module_id: id.into(),
    }
}

pub(super) fn identity() -> FolderIdentity {
    FolderIdentity {
        bind: BindIdentity::new(workdir("bound-root"), "runner", "local-session"),
        class: StorageClass::Durable,
        session_id: [5; 16],
        incarnation: [6; 16],
        scope: SessionScope {
            owner: reserved("prefrontal-core"),
            scope_ref: "frozen-ref".into(),
            scope_epoch: 7,
            flow_id: Some("frozen-flow".into()),
            sender: Some(reserved("prefrontal")),
            agent_id: Some("frozen-agent".into()),
            run_id: Some("frozen-run".into()),
            agent_id_frozen: false,
        },
    }
}

pub(super) fn workdir(name: &str) -> PathBuf {
    std::env::temp_dir()
        .join("folder-observation-projects")
        .join(name)
}

pub(super) fn stamp(epoch: u64, head: bool, path: Option<PathBuf>, usable: bool) -> FolderStamp {
    FolderStamp {
        epoch,
        head,
        workdir: path,
        usable,
    }
}

pub(super) fn update(minimum_epoch: u64, stamp: FolderStamp) -> FolderUpdate {
    FolderUpdate {
        minimum_epoch,
        stamp: Some(stamp),
        heard_folder: false,
    }
}

pub(super) fn applied<T: fmt::Debug>(write: Result<FolderWrite<T>, FolderStoreError>) -> T {
    match write.unwrap() {
        FolderWrite::Applied(value) => value,
        FolderWrite::Refused(reason) => panic!("expected applied folder write, got {reason:?}"),
    }
}

pub(super) fn present(store: &SqliteStore, id: &FolderIdentity) -> FolderRecord {
    match store.read_folder_observation(id).unwrap() {
        FolderRead::Present(record) => record,
        other => panic!("expected a folder observation, got {other:?}"),
    }
}

pub(super) fn install(
    store: &SqliteStore,
    id: &FolderIdentity,
    expected: Option<FolderRevision>,
    value: FolderUpdate,
) -> FolderRevision {
    applied(store.compare_replace_folder_observation(id, expected, value))
        .after
        .unwrap()
}

pub(super) fn changes(store: &SqliteStore) -> u64 {
    lock_connection(&store.conn).unwrap().total_changes()
}

fn schema(store: &SqliteStore) -> (i64, Vec<(String, Option<String>)>) {
    let conn = lock_connection(&store.conn).unwrap();
    let version = conn
        .pragma_query_value(None, "user_version", |r| r.get(0))
        .unwrap();
    let mut statement = conn
        .prepare("SELECT name, sql FROM sqlite_schema ORDER BY name")
        .unwrap();
    let ddl = statement
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    (version, ddl)
}

#[test]
fn lazy_access_is_keyed_and_read_only_reopen_works() {
    let (path, store) = fixture("lazy");
    let id = identity();
    let addr = session_addr(&id.bind);
    let before = schema(&store);
    let row_changes = changes(&store);
    assert_eq!(
        store.read_folder_observation(&id).unwrap(),
        FolderRead::Absent
    );
    assert!(!applied(
        store.invalidate_folder_observation(&addr, &id.bind)
    ));
    assert!(!store.clear_folder_observations().unwrap());
    assert_eq!(schema(&store), before);
    assert_eq!(changes(&store), row_changes);

    let revision = install(&store, &id, None, FolderUpdate::default());
    let mut after = schema(&store);
    assert_eq!(after.0, before.0);
    after.1.retain(|(name, _)| name != TABLE);
    assert_eq!(after, before);
    let row_changes = changes(&store);
    let mut missing = id.clone();
    missing.bind.session = "missing".into();
    assert_eq!(
        store.read_folder_observation(&missing).unwrap(),
        FolderRead::Absent
    );
    assert!(!applied(store.invalidate_folder_observation(
        &session_addr(&missing.bind),
        &missing.bind
    )));
    assert_eq!(changes(&store), row_changes);

    let conn = lock_connection(&store.conn).unwrap();
    let mut plan = conn
        .prepare(&format!("EXPLAIN QUERY PLAN {READ_ROW}"))
        .unwrap();
    let plans = plan
        .query_map([session_addr(&missing.bind)], |r| r.get::<_, String>(3))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(plans.len(), 1);
    assert!(
        plans[0].contains("USING PRIMARY KEY (address=?)"),
        "{plans:?}"
    );
    drop(plan);
    drop(conn);

    drop(store);
    let reader = SqliteStore::open_read_only(&path).unwrap();
    assert_eq!(present(&reader, &id).revision, revision);
    assert_eq!(
        reader.read_folder_observation(&missing).unwrap(),
        FolderRead::Absent
    );
}

#[test]
fn observation_states_round_trip_with_full_width_epochs() {
    let (path, mut store) = fixture("round-trip");
    let start = (i64::MAX as u64) + 1;
    for (index, (head, folder, usable, ended)) in [
        (true, Some(workdir("live")), true, false),
        (true, Some(workdir("pending")), false, false),
        (false, None, false, true),
        (false, None, true, false),
        (true, Some(workdir("revoked")), false, true),
    ]
    .into_iter()
    .enumerate()
    {
        let mut id = identity();
        id.bind.session = format!("state-{index}");
        let epoch = if index == 4 {
            u64::MAX
        } else {
            start + index as u64
        };
        let expected = FolderValue {
            minimum_epoch: epoch - 1,
            stamp: if index == 2 {
                None
            } else {
                Some(stamp(epoch, head, folder.clone(), usable))
            },
            history: if folder.is_some() {
                FolderHistory::Had
            } else {
                FolderHistory::Unknown
            },
        };
        if expected.stamp.is_some() {
            install(
                &store,
                &id,
                None,
                update(epoch - 1, stamp(epoch, head, folder, usable || ended)),
            );
        }
        if ended {
            applied(store.revoke_folder_observation(
                &id,
                FolderRevoke {
                    minimum_epoch: Some(epoch - 1),
                    mark: Some(FolderMark {
                        answer_epoch: Some(epoch),
                        target: FolderMarkTarget::Any,
                    }),
                    heard_folder: false,
                },
            ));
        }
        let revision = present(&store, &id).revision;
        drop(store);
        store = SqliteStore::open(&path).unwrap();
        assert_eq!(
            present(&store, &id),
            FolderRecord {
                revision,
                value: expected
            }
        );
    }
}

#[test]
fn compare_replace_checks_noops_races_and_change_back() {
    let (path, store) = fixture("compare");
    let id = identity();
    let mut live = update(7, stamp(7, true, Some(workdir("original")), true));
    let first = install(&store, &id, None, live.clone());
    let before = changes(&store);
    let unchanged =
        applied(store.compare_replace_folder_observation(&id, Some(first), live.clone()));
    assert_eq!(
        unchanged,
        FolderRevisions {
            before: Some(first),
            after: Some(first)
        }
    );
    assert_eq!(changes(&store), before);
    assert_eq!(
        store
            .compare_replace_folder_observation(&id, None, live.clone())
            .unwrap(),
        FolderWrite::Refused(FolderRefusal::RevisionConflict)
    );
    assert_eq!(install(&store, &id, Some(first), live.clone()), first);

    let other = SqliteStore::open(&path).unwrap();
    let gate = Barrier::new(2);
    live.stamp.as_mut().unwrap().usable = false;
    let race = |writer: &SqliteStore| {
        gate.wait();
        writer
            .compare_replace_folder_observation(&id, Some(first), live.clone())
            .unwrap()
    };
    let outcomes = std::thread::scope(|scope| {
        let peer = scope.spawn(|| race(&other));
        [race(&store), peer.join().unwrap()]
    });
    let winner = match outcomes {
        [FolderWrite::Applied(winner), FolderWrite::Refused(FolderRefusal::RevisionConflict)]
        | [FolderWrite::Refused(FolderRefusal::RevisionConflict), FolderWrite::Applied(winner)] => {
            winner
        }
        _ => panic!("expected one winner and one conflict, got {outcomes:?}"),
    };
    let second = present(&store, &id);
    assert_eq!(winner.after, Some(second.revision));
    assert_ne!(second.revision, first);
    assert!(!second.value.stamp.unwrap().usable);
    live.stamp.as_mut().unwrap().usable = true;
    let third = install(&store, &id, winner.after, live.clone());
    assert_ne!(third, first);
    assert_ne!(third, second.revision);
    assert_eq!(
        store
            .compare_replace_folder_observation(&id, Some(first), live.clone())
            .unwrap(),
        FolderWrite::Refused(FolderRefusal::RevisionConflict)
    );
    assert_eq!(install(&store, &id, Some(third), live), third);
}

#[test]
fn identity_matches_all_frozen_fields_and_principal_equivalence() {
    let (_, store) = fixture("identity");
    let id = identity();
    let value = update(7, stamp(7, true, Some(workdir("live")), true));
    let revision = install(&store, &id, None, value.clone());
    let mut renamed = id.clone();
    renamed.scope.owner = reserved("prefrontal");
    renamed.scope.sender = Some(reserved("prefrontal-core"));
    renamed.scope.scope_epoch = u64::MAX;
    assert_eq!(present(&store, &renamed).revision, revision);
    let vary = |change: fn(&mut FolderIdentity)| {
        let mut wrong = id.clone();
        change(&mut wrong);
        wrong
    };
    for wrong in [
        vary(|id| id.class = StorageClass::Ordinary),
        vary(|id| id.session_id = [1; 16]),
        vary(|id| id.incarnation = [2; 16]),
        vary(|id| id.scope.owner = reserved("other")),
        vary(|id| id.scope.scope_ref.push_str("-other")),
        vary(|id| id.scope.flow_id = None),
        vary(|id| id.scope.sender = Some(BindPrincipal::Direct)),
        vary(|id| id.scope.agent_id = None),
        vary(|id| id.scope.run_id = None),
        vary(|id| id.scope.agent_id_frozen = true),
    ] {
        assert_eq!(
            store.read_folder_observation(&wrong).unwrap(),
            FolderRead::IdentityMismatch
        );
        assert_eq!(
            store
                .compare_replace_folder_observation(&wrong, None, value.clone())
                .unwrap(),
            FolderWrite::Refused(FolderRefusal::IdentityMismatch)
        );
        assert_eq!(
            store
                .revoke_folder_observation(
                    &wrong,
                    FolderRevoke {
                        heard_folder: true,
                        ..Default::default()
                    }
                )
                .unwrap(),
            FolderWrite::Refused(FolderRefusal::IdentityMismatch)
        );
        assert_eq!(
            store.confirm_folderless_start(&wrong, revision).unwrap(),
            FolderWrite::Refused(FolderRefusal::IdentityMismatch)
        );
        assert_eq!(
            install(&store, &id, Some(revision), value.clone()),
            revision
        );
    }

    for (number, json) in [
        serde_json::Value::Null,
        serde_json::json!({"kind":"future", "id":"sender"}),
    ]
    .into_iter()
    .enumerate()
    {
        let mut unknown = id.clone();
        unknown.bind.session = format!("unknown-sender-{number}");
        unknown.scope.sender = Some(BindPrincipal::Unknown(json));
        let revision = install(&store, &unknown, None, value.clone());
        let mut absent = unknown.clone();
        absent.scope.sender = None;
        assert_eq!(
            store.read_folder_observation(&absent).unwrap(),
            FolderRead::IdentityMismatch
        );
        absent.scope.sender = Some(BindPrincipal::Unknown(
            serde_json::json!({"kind":"future", "id":"other"}),
        ));
        assert_eq!(
            store.read_folder_observation(&absent).unwrap(),
            FolderRead::IdentityMismatch
        );
        assert_eq!(present(&store, &unknown).revision, revision);
    }
}

fn dotted(path: &Path) -> PathBuf {
    let sep = std::path::MAIN_SEPARATOR;
    PathBuf::from(format!(
        "{}{sep}.{sep}{}",
        path.parent().unwrap().display(),
        path.file_name().unwrap().to_str().unwrap()
    ))
}

#[test]
fn stored_bind_is_checked_even_when_the_address_matches() {
    let (path, store) = fixture("bind");
    let id = identity();
    let address = session_addr(&id.bind);
    let value = update(7, stamp(7, false, None, true));
    let revision = install(&store, &id, None, value);
    let alternate = dotted(&id.bind.project_root);
    assert_eq!(alternate, id.bind.project_root);
    assert_ne!(alternate.as_os_str(), id.bind.project_root.as_os_str());
    let before = changes(&store);
    let writer =
        crate::open_sqlite_writer(&path, rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE).unwrap();
    for (root, harness, session) in [
        (
            alternate.as_path(),
            id.bind.harness.as_str(),
            id.bind.session.as_str(),
        ),
        (&id.bind.project_root, "other-harness", &id.bind.session),
        (&id.bind.project_root, &id.bind.harness, "other-session"),
    ] {
        writer.execute("UPDATE session_folder_observations SET project_root = ?1, harness = ?2, session = ?3 WHERE address = ?4",
            params![root.to_str(), harness, session, &address]).unwrap();
        assert_eq!(
            store.read_folder_observation(&id).unwrap(),
            FolderRead::IdentityMismatch
        );
        // Even when the rest of the row is unreadable, invalidation may not delete another bind.
        writer
            .execute(
                "UPDATE session_folder_observations SET owner_json = 'null'",
                [],
            )
            .unwrap();
        assert_eq!(
            store
                .invalidate_folder_observation(&address, &id.bind)
                .unwrap(),
            FolderWrite::Refused(FolderRefusal::RefusedBind)
        );
        assert_eq!(changes(&store), before);
        writer.execute("UPDATE session_folder_observations SET project_root = ?1, harness = ?2, session = ?3, owner_json = ?4",
            params![id.bind.project_root.to_str(), id.bind.harness, id.bind.session, principal_json(&id.scope.owner).unwrap()]).unwrap();
        assert_eq!(present(&store, &id).revision, revision);
    }
    let mut wrong = id.bind.clone();
    wrong.session.push_str("-other");
    assert_eq!(
        store
            .invalidate_folder_observation(&address, &wrong)
            .unwrap(),
        FolderWrite::Refused(FolderRefusal::RefusedBind)
    );
    assert!(applied(
        store.invalidate_folder_observation(&address, &id.bind)
    ));
}

#[test]
fn unreadable_rows_refuse_ordinary_writes_until_invalidated() {
    let (path, store) = fixture("unreadable");
    let id = identity();
    let address = session_addr(&id.bind);
    let value = update(7, stamp(7, false, None, true));
    let writer =
        crate::open_sqlite_writer(&path, rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE).unwrap();
    for damage in [
        "owner_json = '{\"kind\":\"future\"}'",
        "owner_json = 'broken JSON'",
        "sender_present = 0",
        "session_id = x'00'",
        "revision = x'00'",
        "minimum_epoch = x'0000'",
        "stamp_head = 2",
        "stamp_workdir = 'relative'",
        "project_root = CAST(x'ff' AS TEXT)",
    ] {
        let revision = install(&store, &id, None, value.clone());
        writer
            .execute(
                &format!("UPDATE session_folder_observations SET {damage}"),
                [],
            )
            .unwrap();
        let before = changes(&store);
        assert_eq!(
            store.read_folder_observation(&id).unwrap(),
            FolderRead::Unreadable
        );
        assert_eq!(
            store
                .compare_replace_folder_observation(&id, None, value.clone())
                .unwrap(),
            FolderWrite::Refused(FolderRefusal::Unreadable)
        );
        assert_eq!(
            store
                .revoke_folder_observation(
                    &id,
                    FolderRevoke {
                        heard_folder: true,
                        ..Default::default()
                    }
                )
                .unwrap(),
            FolderWrite::Refused(FolderRefusal::Unreadable)
        );
        assert_eq!(
            store.confirm_folderless_start(&id, revision).unwrap(),
            FolderWrite::Refused(FolderRefusal::Unreadable)
        );
        assert_eq!(changes(&store), before);
        assert!(applied(
            store.invalidate_folder_observation(&address, &id.bind)
        ));
        assert_eq!(
            store.read_folder_observation(&id).unwrap(),
            FolderRead::Absent
        );
        let replacement = install(&store, &id, None, value.clone());
        assert_eq!(present(&store, &id).revision, replacement);
        assert!(applied(
            store.invalidate_folder_observation(&address, &id.bind)
        ));
    }
}

#[test]
fn compare_replace_refuses_regression_and_invalid_paths() {
    let (_, store) = fixture("regression");
    let id = identity();
    let path = workdir("original");
    let good = update(6, stamp(7, true, Some(path.clone()), true));
    let revision = install(&store, &id, None, good.clone());
    let alternate = dotted(&path);
    assert_eq!(path, alternate);
    assert_ne!(path.as_os_str(), alternate.as_os_str());
    for regressive in [
        update(5, stamp(7, true, Some(path.clone()), true)),
        update(6, stamp(6, true, Some(path.clone()), true)),
        update(6, stamp(7, false, Some(path.clone()), true)),
        update(6, stamp(7, true, Some(alternate), true)),
        update(6, stamp(7, true, None, true)),
    ] {
        assert_eq!(
            store
                .compare_replace_folder_observation(&id, Some(revision), regressive)
                .unwrap(),
            FolderWrite::Refused(FolderRefusal::RegressiveValue)
        );
        assert_eq!(install(&store, &id, Some(revision), good.clone()), revision);
    }
    let mut invalid = vec![
        PathBuf::new(),
        PathBuf::from("relative"),
        workdir("with\0nul"),
    ];
    #[cfg(unix)]
    {
        use std::{ffi::OsStr, os::unix::ffi::OsStrExt};
        let bad = OsStr::from_bytes(b"not-utf8-\xff");
        invalid.push(workdir("original").join(bad));
        let mut invalid_id = id.clone();
        invalid_id.bind.project_root.push(bad);
        assert_eq!(
            store.read_folder_observation(&invalid_id).unwrap(),
            FolderRead::Unreadable
        );
        assert_eq!(
            store
                .compare_replace_folder_observation(&invalid_id, None, good.clone())
                .unwrap(),
            FolderWrite::Refused(FolderRefusal::Unreadable)
        );
        assert_eq!(present(&store, &id).revision, revision);
    }
    for path in invalid.drain(..) {
        assert_eq!(
            store
                .compare_replace_folder_observation(
                    &id,
                    Some(revision),
                    update(6, stamp(8, true, Some(path), true))
                )
                .unwrap(),
            FolderWrite::Refused(FolderRefusal::InvalidWorkdir)
        );
        assert_eq!(install(&store, &id, Some(revision), good.clone()), revision);
    }
    let bumped = install(
        &store,
        &id,
        Some(revision),
        FolderUpdate {
            minimum_epoch: 8,
            ..Default::default()
        },
    );
    assert_ne!(bumped, revision);
    let retained = present(&store, &id).value;
    assert_eq!(retained.minimum_epoch, 8);
    assert_eq!(retained.stamp, good.stamp);
    assert_eq!(retained.history, FolderHistory::Had);
    let before = changes(&store);
    assert_eq!(
        install(
            &store,
            &id,
            Some(bumped),
            FolderUpdate {
                minimum_epoch: 8,
                ..good
            },
        ),
        bumped
    );
    assert_eq!(changes(&store), before);
}

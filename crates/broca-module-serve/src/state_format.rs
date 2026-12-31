//! Refuse unsupported state roots before startup opens any durable stores, and open the run
//! index only once its feature floor is raised.

use std::path::Path;

use broca_module_serve::start_databases::StartDatabases;
use broca_store::{older_copy::CopyCheckError, session_folder::FolderStoreError};

/// Refuse a state root holding a `state-format` marker: it names a format this build doesn't
/// run (the removed `broca-state/2` staging format, or another), and a marker is never
/// permission to read the root as this build's format. The message quotes the marker.
pub(crate) fn prepare(root: &Path) -> Result<(), String> {
    let marker = root.join(broca_store::STATE_FORMAT_MARKER);
    match std::fs::read(&marker) {
        Ok(bytes) => Err(format!(
            "refusing to serve: the state root {} is marked state-format = {:?}, a state \
             format this build does not run. Start with a fresh state root.",
            root.display(),
            String::from_utf8_lossy(&bytes[..bytes.len().min(64)])
        )),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(format!(
            "refusing to serve: cannot read the state-format marker {}: {error}",
            marker.display()
        )),
    }
}

/// Open the run index, which holds the usage export, after recording in the state root's
/// feature floor that this build writes usage facts without the charge-basis fields. Every
/// usage fact this process writes (run billing, its recovery, System One's outbox flushes) goes
/// through the store this returns, so the floor is raised before the first of them. Placement
/// then refuses a rollback onto a build that cannot read those facts. Raising the floor is a
/// startup step only: probes return before it, and a failed raise stops the start before the
/// run index is opened.
///
/// The raise also gives a root last served by a build that wrote no `format-floor.json` that
/// file, for every name its feature floor already holds. No session opens before this.
pub(crate) fn open_run_index(
    root: &Path,
    databases: &StartDatabases,
) -> Result<broca_store::SqliteStore, String> {
    open_run_index_with_check(root, databases, broca_store::SqliteStore::check_copy)
}

// Let tests hold a database writer lock only during the copy check, so they can fail renewal
// after the side file is synced without also blocking startup's fallback clear.
fn open_run_index_with_check(
    root: &Path,
    databases: &StartDatabases,
    check: impl FnOnce(&broca_store::SqliteStore, &Path) -> Result<bool, CopyCheckError>,
) -> Result<broca_store::SqliteStore, String> {
    let floor = root.join(broca_records::floor::FEATURE_FLOOR_FILENAME);
    broca_records::floor::raise_floor(&floor, &[broca_records::floor::USAGE_FACTS_FEATURE])
        .map_err(|error| {
            format!(
                "refusing to serve: could not raise the feature floor {} to {}: {error}",
                floor.display(),
                broca_records::floor::USAGE_FACTS_FEATURE
            )
        })?;
    let path = root.join("run-index.db");
    let store = databases
        .open(&path, |path| broca_store::SqliteStore::open(path))
        .map_err(|error| format!("open run index: {error}"))?;
    match check(&store, &path) {
        Ok(true) => tracing::warn!(target: "store", path = %path.display(),
            "the run index is older than the chats beside it, so the chats are listed again"),
        Ok(false) => {}
        Err(error) => {
            // Without a completed copy check, no remembered folder can be trusted.
            let cleared = store.clear_folder_observations();
            tracing::warn!(target: "store", path = %path.display(), %error,
                "the run index could not be checked for being an older copy");
            cleared.map_err(|clear_error| clear_error_for_start(&error, clear_error))?;
        }
    }
    Ok(store)
}

fn clear_error_for_start(check: &CopyCheckError, clear: FolderStoreError) -> String {
    let message = "refusing to serve: could not clear folder observations";
    // Forward only the fixed SQLite damage wording so the next start checks the file.
    match check.damage_message().or_else(|| clear.damage_message()) {
        Some(damage) => format!("{message}: {damage}"),
        None => message.to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use broca_core::{SessionInventory as _, SessionRefResolver as _};
    use broca_module_serve::start_databases::{is_set_aside, note_failed_start};
    use broca_protocol::{BindIdentity, BindPrincipal, SessionScope};
    use broca_records::session_storage::StorageClass;
    use broca_store::session_folder::{
        FolderIdentity, FolderRead, FolderStamp, FolderUpdate, FolderWrite,
    };
    use broca_test_support::{LogCapture, LogEvent};
    use rusqlite::Connection;
    use std::{path::PathBuf, time::Duration};

    const FOLDER_SENTINEL: &str = "private-folder-sentinel";

    fn seed_folder(store: &broca_store::SqliteStore, root: &Path, session: &str) -> FolderIdentity {
        let id = FolderIdentity {
            bind: BindIdentity::new(root.join(FOLDER_SENTINEL), "runner", session),
            class: StorageClass::Durable,
            session_id: [5; 16],
            incarnation: [6; 16],
            scope: SessionScope {
                owner: BindPrincipal::Reserved {
                    module_id: "prefrontal-core".into(),
                },
                scope_ref: FOLDER_SENTINEL.into(),
                scope_epoch: 7,
                flow_id: None,
                sender: None,
                agent_id: None,
                run_id: None,
                agent_id_frozen: false,
            },
        };
        let written = store
            .compare_replace_folder_observation(
                &id,
                None,
                FolderUpdate {
                    minimum_epoch: 7,
                    stamp: Some(FolderStamp {
                        epoch: 7,
                        head: true,
                        workdir: Some(root.join(FOLDER_SENTINEL)),
                        usable: true,
                    }),
                    heard_folder: true,
                },
            )
            .unwrap();
        assert!(matches!(written, FolderWrite::Applied(revisions) if revisions.wrote()));
        id
    }

    fn folder_index(
        tag: &str,
        side_number: i32,
    ) -> (PathBuf, broca_store::SqliteStore, FolderIdentity) {
        let root = broca_test_support::scratch_root()
            .join(format!("run-index-folder-{tag}-{}", std::process::id()));
        std::fs::create_dir_all(&root).unwrap();
        let store = broca_store::SqliteStore::open(root.join("run-index.db")).unwrap();
        let id = seed_folder(&store, &root, "retired-chat");
        std::fs::write(root.join("run-index.copy-number"), side_number.to_string()).unwrap();
        (root, store, id)
    }

    fn run_index_numbers(root: &Path) -> (i32, i32) {
        let db = Connection::open(root.join("run-index.db")).unwrap();
        let held = db
            .pragma_query_value(None, "application_id", |row| row.get(0))
            .unwrap();
        let side = std::fs::read_to_string(root.join("run-index.copy-number"))
            .unwrap()
            .parse()
            .unwrap();
        (held, side)
    }

    fn index_warning(logs: &LogCapture, root: &Path, message: &str) -> LogEvent {
        let events = logs.events();
        let event = events
            .iter()
            .filter(|event| event.target == "store" && event.level == tracing::Level::WARN)
            .collect::<Vec<_>>();
        let [event] = event.as_slice() else {
            panic!("expected one store warning, got {events:?}");
        };
        assert_eq!(event.message(), message);
        assert_eq!(
            event.fields["path"],
            root.join("run-index.db").display().to_string()
        );
        assert!(!event
            .fields
            .values()
            .any(|value| value.contains(FOLDER_SENTINEL)));
        (*event).clone()
    }

    #[test]
    fn folder_observations_survive_a_current_run_index_but_not_an_older_copy() {
        let (root, store, id) = folder_index("restart", 0);
        let original = store.read_folder_observation(&id).unwrap();
        assert!(matches!(&original, FolderRead::Present(record)
            if record.value.stamp.as_ref().is_some_and(|stamp| stamp.usable)));
        drop(store);
        let databases = || StartDatabases::begin(Duration::ZERO);
        let store = open_run_index(&root, &databases()).unwrap();
        assert_eq!(store.read_folder_observation(&id).unwrap(), original);
        let (held, side) = run_index_numbers(&root);
        assert_eq!(held, side);
        assert_ne!(held, 0);
        drop(store);

        std::fs::remove_file(root.join("run-index.copy-number")).unwrap();
        let store = open_run_index(&root, &databases()).unwrap();
        assert_eq!(
            store.read_folder_observation(&id).unwrap(),
            FolderRead::Absent
        );
        let (held, side) = run_index_numbers(&root);
        assert_eq!(held, side);
        drop(store);
        broca_test_support::remove_rig_dir(root);
    }

    #[test]
    fn folder_clear_failure_keeps_copy_repairs_and_falls_back_without_renewal() {
        let (root, store, id) = folder_index("clear-fallback", 23);
        store.rebuild_inventory(&root).unwrap();
        assert!(store.resolve_refs(&[]).unwrap().complete);
        drop(store);
        let logs = LogCapture::new();
        let store = logs
            .in_scope(|| {
                open_run_index_with_check(
                    &root,
                    &StartDatabases::begin(Duration::ZERO),
                    |store, path| {
                        let db = Connection::open(path).unwrap();
                        db.execute_batch(&format!(
                            "INSERT INTO sqlite_sequence (name, seq) VALUES ('export_facts', 1);
                     CREATE TRIGGER reject_folder_clear BEFORE DELETE ON session_folder_observations
                             BEGIN SELECT RAISE(ABORT, '{FOLDER_SENTINEL}: database disk image is malformed'); END;"
                        ))
                        .unwrap();

                        let checked = store.check_copy(path);
                        assert_eq!(
                            checked.as_ref().unwrap_err().to_string(),
                            "folder observation SQLite operation failed"
                        );
                        assert!(matches!(
                            store.read_folder_observation(&id).unwrap(),
                            FolderRead::Present(_)
                        ));
                        assert!(!store.resolve_refs(&[]).unwrap().complete);
                        assert_eq!(run_index_numbers(&root), (0, 23));
                        db.execute_batch("DROP TRIGGER reject_folder_clear")
                            .unwrap();
                        checked
                    },
                )
            })
            .unwrap();
        let event = index_warning(
            &logs,
            &root,
            "the run index could not be checked for being an older copy",
        );
        assert_eq!(
            event.fields["error"],
            "folder observation SQLite operation failed"
        );
        assert_eq!(
            store.read_folder_observation(&id).unwrap(),
            FolderRead::Absent
        );
        assert!(!store.resolve_refs(&[]).unwrap().complete);
        let db = Connection::open(root.join("run-index.db")).unwrap();
        let seq: i64 = db
            .query_row(
                "SELECT seq FROM sqlite_sequence WHERE name='export_facts'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert!(
            seq > 1,
            "the export sequence repair must survive the clear failure"
        );
        assert_eq!(run_index_numbers(&root), (0, 23));
        drop((db, store));
        broca_test_support::remove_rig_dir(root);
    }

    #[test]
    fn folder_clear_that_silently_leaves_a_row_refuses_startup() {
        let (root, store, id) = folder_index("partial-clear", 23);
        let other = seed_folder(&store, &root, "other-chat");
        let db = Connection::open(root.join("run-index.db")).unwrap();
        db.execute_batch(
            "CREATE TRIGGER ignore_folder_clear BEFORE DELETE ON session_folder_observations
             WHEN OLD.session = 'retired-chat' BEGIN SELECT RAISE(IGNORE); END;",
        )
        .unwrap();
        assert_eq!(
            store
                .check_copy(&root.join("run-index.db"))
                .unwrap_err()
                .to_string(),
            "folder observation SQLite operation failed"
        );
        assert_eq!(run_index_numbers(&root), (0, 23));
        for row in [&id, &other] {
            assert!(matches!(
                store.read_folder_observation(row).unwrap(),
                FolderRead::Present(_)
            ));
        }
        drop((db, store));

        let logs = LogCapture::new();
        let started =
            logs.in_scope(|| open_run_index(&root, &StartDatabases::begin(Duration::ZERO)));
        let error = started
            .err()
            .expect("startup cannot prove the survivor is cleared");
        assert_eq!(
            error,
            "refusing to serve: could not clear folder observations"
        );
        note_failed_start(&root, &error);
        assert!(!root.join("check-databases").exists());
        index_warning(
            &logs,
            &root,
            "the run index could not be checked for being an older copy",
        );
        assert_eq!(run_index_numbers(&root), (0, 23));
        broca_test_support::remove_rig_dir(root);
    }

    #[test]
    fn folder_damage_is_set_aside_by_the_start_after_the_failed_clear() {
        use std::io::{Seek, SeekFrom, Write};

        let (root, store, id) = folder_index("damaged-page", 23);
        let path = root.join("run-index.db");
        let db = Connection::open(&path).unwrap();
        let page: i64 = db
            .query_row(
                "SELECT rootpage FROM sqlite_schema WHERE name = 'session_folder_observations'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        let page_size: i64 = db
            .pragma_query_value(None, "page_size", |row| row.get(0))
            .unwrap();
        // The run index retains its WAL on close. Checkpoint so it cannot hide the damaged page.
        let checkpoint: (i64, i64, i64) = db
            .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?))
            })
            .unwrap();
        assert_eq!(checkpoint, (0, 0, 0));
        drop((db, store));
        // Invalidate only the folder table's b-tree page type. The index can still open and
        // run its other queries; SQLite finds damage when the copy check tries to clear it.
        assert!(page > 1);
        let mut file = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
        let offset = u64::try_from((page - 1) * page_size).unwrap();
        file.seek(SeekFrom::Start(offset)).unwrap();
        file.write_all(&[0]).unwrap();
        drop(file);

        let databases = StartDatabases::begin(Duration::ZERO);
        databases.check_after_failed_start(&root);
        let logs = LogCapture::new();
        let first = logs.in_scope(|| open_run_index(&root, &databases));
        let error = first
            .err()
            .expect("startup cannot prove the damaged table empty");
        assert_eq!(error, "refusing to serve: could not clear folder observations: database disk image is malformed");
        let warning = index_warning(
            &logs,
            &root,
            "the run index could not be checked for being an older copy",
        );
        assert_eq!(
            warning.fields["error"],
            "folder observation SQLite operation failed: database disk image is malformed"
        );
        assert_eq!(run_index_numbers(&root), (0, 23));
        let aside_count = || {
            std::fs::read_dir(&root)
                .unwrap()
                .filter(|entry| is_set_aside(&entry.as_ref().unwrap().file_name(), "run-index.db"))
                .count()
        };
        assert_eq!(aside_count(), 0);
        note_failed_start(&root, &error);
        assert!(root.join("check-databases").is_file());

        let databases = StartDatabases::begin(Duration::ZERO);
        databases.check_after_failed_start(&root);
        assert_eq!(aside_count(), 1);
        assert!(!path.exists());
        assert!(!root.join("check-databases").exists());
        let store = open_run_index(&root, &databases).unwrap();
        assert_eq!(
            store.read_folder_observation(&id).unwrap(),
            FolderRead::Absent
        );
        let (held, side) = run_index_numbers(&root);
        assert_eq!(held, side);
        assert_ne!(held, 0);
        drop(store);
        broca_test_support::remove_rig_dir(root);
    }

    #[test]
    fn sqlite_damage_from_either_run_index_failure_notifies_next_start() {
        let (root, store, _) = folder_index("damage-wording", 0);
        drop(store);
        for (check, clear) in [
            (FolderStoreError::DatabaseCorrupt, FolderStoreError::Sqlite),
            (FolderStoreError::Sqlite, FolderStoreError::NotADatabase),
        ] {
            let error = clear_error_for_start(&check.into(), clear);
            note_failed_start(&root, &error);
            std::fs::remove_file(root.join("check-databases")).unwrap();
        }
        broca_test_support::remove_rig_dir(root);
    }

    #[test]
    fn folder_observations_are_cleared_after_renewal_fails_between_numbers() {
        let (root, store, id) = folder_index("renew-failure", 0);
        drop(store);
        let logs = LogCapture::new();
        let mut synced_number = None;
        let store = logs
            .in_scope(|| {
                open_run_index_with_check(
                    &root,
                    &StartDatabases::begin(Duration::ZERO),
                    |store, path| {
                        assert_eq!(run_index_numbers(&root), (0, 0));
                        let mut db = Connection::open(path).unwrap();
                        let lock = db
                            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
                            .unwrap();
                        let checked = store.check_copy(path);
                        assert!(checked
                            .as_ref()
                            .unwrap_err()
                            .to_string()
                            .starts_with("write the database's copy number:"));
                        let (held, side) = run_index_numbers(&root);
                        assert_eq!(held, 0);
                        assert_ne!(
                            side, held,
                            "the side file was renewed before the database write failed"
                        );
                        assert!(matches!(
                            store.read_folder_observation(&id).unwrap(),
                            FolderRead::Present(_)
                        ));
                        synced_number = Some(side);
                        lock.rollback().unwrap();
                        checked
                    },
                )
            })
            .unwrap();
        index_warning(
            &logs,
            &root,
            "the run index could not be checked for being an older copy",
        );
        assert_eq!(run_index_numbers(&root), (0, synced_number.unwrap()));
        assert_eq!(
            store.read_folder_observation(&id).unwrap(),
            FolderRead::Absent
        );
        drop(store);

        let logs = LogCapture::new();
        let store = logs
            .in_scope(|| open_run_index(&root, &StartDatabases::begin(Duration::ZERO)))
            .unwrap();
        index_warning(
            &logs,
            &root,
            "the run index is older than the chats beside it, so the chats are listed again",
        );
        let (held, side) = run_index_numbers(&root);
        assert_eq!(held, side);
        assert_ne!(held, 0);
        assert_eq!(
            store.read_folder_observation(&id).unwrap(),
            FolderRead::Absent
        );
        drop(store);
        broca_test_support::remove_rig_dir(root);
    }

    #[test]
    fn broca_state_2_is_refused_by_name_without_changing_the_root() {
        let root = broca_test_support::scratch_root()
            .join(format!("removed-state-format-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        for marker in [b"broca-state/2".as_slice(), b"broca-state/2\n"] {
            std::fs::write(root.join("state-format"), marker).unwrap();
            std::fs::write(root.join("broca.db"), b"old staging data").unwrap();
            // Even an invalid log directory must not hide the unsupported format's name.
            std::fs::write(root.join("session-store"), b"not a log directory").unwrap();
            let error = match prepare(&root) {
                Ok(_) => panic!("broca-state/2 must not run as today's format"),
                Err(error) => error,
            };
            assert!(error.contains("broca-state/2"), "{error}");
            assert!(error.contains("fresh state root"), "{error}");
            assert!(!error.contains("runbook"), "{error}");
            assert_eq!(std::fs::read(root.join("state-format")).unwrap(), marker);
            assert_eq!(
                std::fs::read(root.join("broca.db")).unwrap(),
                b"old staging data"
            );
            assert_eq!(
                std::fs::read(root.join("session-store")).unwrap(),
                b"not a log directory"
            );
            assert_eq!(std::fs::read_dir(&root).unwrap().count(), 3);
        }
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn the_run_index_opens_only_after_the_usage_facts_floor_is_raised() {
        use broca_records::floor::{read_floor, FEATURE_FLOOR_FILENAME, USAGE_FACTS_FEATURE};
        let root = broca_test_support::scratch_root()
            .join(format!("usage-facts-floor-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        let floor = root.join(FEATURE_FLOOR_FILENAME);
        // Names a session already raised stay; the usage facts name is added beside them.
        std::fs::write(&floor, "record-fields/v1\n").unwrap();
        let store =
            open_run_index(&root, &StartDatabases::begin(std::time::Duration::ZERO)).unwrap();
        assert_eq!(
            read_floor(&floor).unwrap(),
            ["record-fields/v1", USAGE_FACTS_FEATURE]
                .into_iter()
                .map(str::to_owned)
                .collect()
        );
        assert!(root.join("run-index.db").exists());
        // The root had no format floor: the start wrote one that covers both names.
        assert_eq!(
            std::fs::read_to_string(root.join(broca_records::floor::FORMAT_FLOOR_FILENAME))
                .unwrap(),
            "{\"floors\":{\"sessions\":18}}\n"
        );
        drop(store);
        // A second start finds the name present and opens the same index.
        drop(open_run_index(&root, &StartDatabases::begin(std::time::Duration::ZERO)).unwrap());
        assert_eq!(read_floor(&floor).unwrap().len(), 2);
        std::fs::remove_dir_all(root).unwrap();
    }

    /// The index says that it lists every chat. An older copy that is put back says so too, although
    /// the chats made since are missing from it, so the start has them listed again.
    #[test]
    fn an_older_run_index_put_back_lists_the_chats_again() {
        let root = broca_test_support::scratch_root()
            .join(format!("older-run-index-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(root.join("copy")).unwrap();
        let open = || open_run_index(&root, &StartDatabases::begin(std::time::Duration::ZERO));
        let copy = |from: &Path, to: &Path| {
            for name in ["run-index.db", "run-index.db-wal", "run-index.db-shm"] {
                let _ = std::fs::remove_file(to.join(name));
                if from.join(name).exists() {
                    std::fs::copy(from.join(name), to.join(name)).unwrap();
                }
            }
        };
        let store = open().unwrap();
        store.rebuild_inventory(&root).unwrap();
        assert!(store.resolve_refs(&[]).unwrap().complete);
        drop(store);
        copy(&root, &root.join("copy"));
        let store = open().unwrap();
        assert!(store.resolve_refs(&[]).unwrap().complete);
        drop(store);

        copy(&root.join("copy"), &root);
        let store = open().unwrap();
        assert!(!store.resolve_refs(&[]).unwrap().complete);
        store.rebuild_inventory(&root).unwrap();
        drop(store);
        let store = open().unwrap();
        assert!(store.resolve_refs(&[]).unwrap().complete);
        drop(store);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn a_failed_floor_raise_stops_the_start_before_the_run_index_exists() {
        use broca_records::floor::FEATURE_FLOOR_FILENAME;
        let root = broca_test_support::scratch_root()
            .join(format!("usage-facts-floor-refused-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        // A directory where the floor file belongs cannot be read or replaced as a floor.
        std::fs::create_dir_all(root.join(FEATURE_FLOOR_FILENAME)).unwrap();
        let error = match open_run_index(&root, &StartDatabases::begin(std::time::Duration::ZERO)) {
            Ok(_) => panic!("the start must stop when the floor cannot be raised"),
            Err(error) => error,
        };
        assert!(error.contains("usage-facts/v1"), "{error}");
        assert!(error.contains("feature floor"), "{error}");
        assert!(
            !root.join("run-index.db").exists(),
            "no usage export may open without the floor"
        );
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn unmarked_roots_keep_todays_format_and_unknown_markers_refuse() {
        let root = broca_test_support::scratch_root()
            .join(format!("unmarked-state-format-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        prepare(&root).unwrap();
        assert!(!root.exists());
        std::fs::create_dir_all(&root).unwrap();
        std::fs::write(root.join("run-index.db"), b"legacy index").unwrap();
        prepare(&root).unwrap();
        std::fs::write(root.join("state-format"), b"unknown-format").unwrap();
        let error = prepare(&root).err().unwrap();
        assert!(error.contains("unknown-format"), "{error}");
        assert!(error.contains("fresh state root"), "{error}");
        assert_eq!(
            std::fs::read(root.join("run-index.db")).unwrap(),
            b"legacy index"
        );
        std::fs::remove_dir_all(root).unwrap();
    }
}

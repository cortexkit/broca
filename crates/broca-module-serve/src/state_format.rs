//! Refuse unsupported state roots before startup opens any durable stores, and open the run
//! index only once its feature floor is raised.

use std::path::Path;

use broca_module_serve::start_databases::StartDatabases;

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
    match store.check_copy(&path) {
        Ok(true) => tracing::warn!(target: "store", path = %path.display(),
            "the run index is older than the chats beside it, so the chats are listed again"),
        Ok(false) => {}
        // The index works without it; only a copy put back before the next start isn't noticed.
        Err(error) => tracing::warn!(target: "store", path = %path.display(), %error,
            "the run index could not be checked for being an older copy"),
    }
    Ok(store)
}

#[cfg(test)]
mod tests {
    use super::*;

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
        use broca_core::{SessionInventory as _, SessionRefResolver as _};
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

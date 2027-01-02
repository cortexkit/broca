use std::{fs, path::Path};

// Match the exact calls so a new writer in the same file still fails the guard. Memory-only
// databases need no device flush and are not matched by the scan.
fn allowed_opens(path: &str) -> &'static [&'static str] {
    match path {
        "broca-store/src/sqlite_writer.rs" => &["Connection::open_with_flags(path,flags)?"],
        // Production readers cannot write to the database.
        "broca-store/src/lib.rs" => &[
            "Connection::open_with_flags(path,rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?",
            "Connection::open_with_flags(uri,rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY|rusqlite::OpenFlags::SQLITE_OPEN_URI,)",
        ],
        // The remaining exceptions are fixture builders, lock contenders or raw inspectors.
        "broca-store/src/grants.rs" | "broca-store/src/system_one_tests.rs" => &[
            "Connection::open(path).unwrap()",
            "letmutconn=Connection::open(&path).unwrap()",
            "letconn=Connection::open(&path).unwrap()",
        ],
        "broca-store/src/export_index.rs" => &[
            "Connection::open(&db).expect(\"opensegmentfixturedatabase\")",
            "Connection::open(&db).expect(\"openlegacyexportdatabase\")",
        ],
        "broca-store/src/bus_events.rs" => &["Connection::open(&path).unwrap()"],
        "broca-store/src/session_address/tests.rs" => &["Connection::open(&database).unwrap()"],
        "broca-store/src/session_refs/batches.rs" => &[
            "Connection::open(&path).unwrap()",
            "Connection::open(path).unwrap()",
        ],
        "broca-store/src/session_refs/contention_tests.rs" => &["Connection::open(path).unwrap()"],
        "broca-store/src/session_refs/tests.rs" => &[
            "Connection::open(root.join(\"run-index.db\")).unwrap()",
            "Connection::open(db_b).unwrap()",
            "Connection::open(&db).unwrap()",
        ],
        "broca-module/src/late_results_store.rs" => &[
            "Connection::open_with_flags(path,rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)",
            "Connection::open(path).unwrap()",
            "Connection::open(&path).unwrap()",
        ],
        "broca-module/src/late_results_puller/withdrawal_tests.rs" => {
            &["rusqlite::Connection::open(owed.root.join(\"late-results.db\")).unwrap()"]
        }
        "broca-module/src/store_actor/differential/held/call_outcomes/hooks_first/sleeping/crash_wake.rs" => {
            &["rusqlite::Connection::open(side.dir.join(\"late-results.db\")).unwrap()"]
        }
        "broca-module/src/store_actor/differential/held/call_outcomes/hooks_first/sleeping/puller.rs" => &[
            "letdb=rusqlite::Connection::open(&db_path).unwrap()",
            "rusqlite::Connection::open(&db_path).unwrap().execute_batch(",
        ],
        "broca-module/src/late_results_store/spending.rs" => {
            &["Connection::open_with_flags(path,rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)"]
        }
        "broca-module/src/store_actor/spend_limit_writer_tests/terminal_close/retry.rs" => {
            &["rusqlite::Connection::open(&cards.db).unwrap()"]
        }
        "broca-module/src/store_actor/spend_limit_writer_tests/withdrawal.rs" => {
            &["rusqlite::Connection::open(path).unwrap()"]
        }
        "broca-module/src/move_files/tests/folder_retirement.rs" => {
            &["rusqlite::Connection::open(rig.root.join(\"run-index.db\")).unwrap()"]
        }
        "broca-module/src/store_head/folder_observation/retirement_tests.rs" => {
            &["Connection::open(db).unwrap()"]
        }
        "broca-module/src/store_open.rs" => &[
            "Connection::open_with_flags(self.run_index_path(),rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,)",
        ],
        "broca-module/src/store_import/tests.rs" => &["Connection::open(&host).unwrap()"],
        "broca-module/src/store_actor/differential/keep_warm/resumed/idle/credits.rs" => {
            &["rusqlite::Connection::open(&path)"]
        }
        "broca-module/src/store_actor/tests.rs" => &["Connection::open(&self.db)"],
        "broca-module/src/store_actor/differential/restart_cut/cut_attempt.rs" => &[
            "Connection::open_with_flags(rig.dir.join(\"run-index.db\"),rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,)",
        ],
        _ => &[],
    }
}

fn scan(root: &Path, dir: &Path, bypasses: &mut Vec<String>) {
    for entry in fs::read_dir(dir).unwrap() {
        let entry = entry.unwrap();
        let path = entry.path();
        if entry.file_type().unwrap().is_dir() {
            scan(root, &path, bypasses);
        } else if path.extension().is_some_and(|ext| ext == "rs")
            && entry.file_name() != "sqlite_writer_sites_tests.rs"
        {
            let relative = path.strip_prefix(root).unwrap().to_string_lossy();
            let relative = relative.replace('\\', "/");
            let mut source = fs::read_to_string(path).unwrap();
            source.retain(|ch| !ch.is_whitespace());
            for &allowed in allowed_opens(&relative) {
                assert!(
                    source.contains(allowed),
                    "stale exception in {relative}: {allowed}"
                );
                source = source.replacen(allowed, "", 1);
            }
            if source.contains("Connection::open(") || source.contains("Connection::open_with_") {
                bypasses.push(relative);
            }
        }
    }
}

#[test]
fn on_disk_sqlite_writers_use_the_shared_open_helper() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
    let mut bypasses = Vec::new();
    for krate in ["broca-store", "broca-module"] {
        scan(root, &root.join(krate).join("src"), &mut bypasses);
    }
    bypasses.sort();
    assert!(
        bypasses.is_empty(),
        "file-backed SQLite connections must use open_sqlite_writer unless they are read-only or test fixtures: {bypasses:?}"
    );
}

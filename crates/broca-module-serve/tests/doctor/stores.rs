use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};

use cortexkit_doctor::runner;
use cortexkit_doctor::store::NotRead;
use cortexkit_doctor::{Finding, Mode, Severity};
use cortexkit_lease::{FileLeaseStore, LeaseKey, LeaseStore};
use rusqlite::{config::DbConfig, Connection};

use super::{snapshot, Fixture};

#[path = "../common/interrupted_sqlite.rs"]
mod interrupted_sqlite;

#[path = "restore.rs"]
mod restore;

fn new(name: &str) -> (Fixture, PathBuf) {
    let fixture = Fixture::new(name);
    let state = fixture.state();
    broca_owner_only::create_dir_all(&state).unwrap();
    (fixture, state)
}

fn findings(fixture: &Fixture, mode: Mode) -> Vec<Finding> {
    runner::check(env!("CARGO_BIN_EXE_ck-broca"), mode, &fixture.options())
        .unwrap()
        .findings()
        .iter()
        .filter(|finding| finding.id().as_str().starts_with("store."))
        .cloned()
        .collect()
}

fn check(fixture: &Fixture, mode: Mode) -> Vec<Finding> {
    let before = snapshot::take(&fixture.root).unwrap();
    let found = findings(fixture, mode);
    assert_eq!(snapshot::take(&fixture.root).unwrap(), before);
    found
}

fn expect_corruption(fixture: &Fixture, severity: Severity) {
    let full = check(fixture, Mode::Full);
    assert_eq!(full.len(), 1, "{full:?}");
    assert_eq!(full[0].id().as_str(), "store.corrupt");
    assert_eq!(full[0].severity(), severity);
}

fn create_database(path: &Path) -> Connection {
    let connection = Connection::open(path).unwrap();
    connection
        .execute_batch(
            "PRAGMA page_size=4096;
             CREATE TABLE fixture (id INTEGER PRIMARY KEY, body TEXT);
             INSERT INTO fixture VALUES (1, 'checkpointed');",
        )
        .unwrap();
    connection
}

fn leave_wal(path: &Path) {
    let connection = create_database(path);
    connection
        .set_db_config(DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, true)
        .unwrap();
    connection
        .execute_batch(
            "PRAGMA journal_mode=WAL;
             UPDATE fixture SET body = 'committed in WAL' WHERE id = 1;",
        )
        .unwrap();
}

fn leave_unheld_lease(state: &Path) {
    drop(
        FileLeaseStore::new(state)
            .acquire(&LeaseKey::new("broca", "test", "stopped-store"))
            .unwrap(),
    );
}

#[test]
fn clean_stopped_stores_have_no_store_findings() {
    let (fixture, state) = new("clean-stopped");
    for file in [
        "run-index.db",
        "system-one.db",
        "grants.db",
        "late-results.db",
    ] {
        drop(create_database(&state.join(file)));
    }
    assert!(check(&fixture, Mode::Full).is_empty());
}

#[test]
fn damaged_decision_store_is_a_distinct_read_only_doctor_error() {
    let (fixture, state) = new("damaged-decisions");
    fs::write(state.join("system-one.db"), b"not sqlite").unwrap();
    for mode in [Mode::Quick, Mode::Full] {
        let findings = check(&fixture, mode);
        assert_eq!(findings.len(), 1, "{findings:?}");
        assert_eq!(findings[0].id().as_str(), "store.damaged_decisions");
        assert_eq!(findings[0].severity(), Severity::Error);
        assert_eq!(findings[0].summary(), "Model Runner refuses decision requests: repair the damaged system-one.db file or move it with any system-one.db-wal, system-one.db-shm and system-one.db-journal files, then restart Model Runner.");
    }
}

#[test]
fn the_stopped_store_is_checked_with_its_newest_wal_pages() {
    let (fixture, state) = new("newest-wal-pages");
    let db = state.join("run-index.db");
    leave_unheld_lease(&state);
    leave_wal(&db);
    assert!(fs::metadata(state.join("run-index.db-wal")).unwrap().len() > 32);
    assert!(state.join("run-index.db-shm").is_file());

    // The test table's leaf page is bad in the checkpointed database but replaced in the WAL.
    // Ignoring the WAL would report corruption, even though SQLite can read the newest state.
    let mut bytes = fs::read(&db).unwrap();
    assert_eq!(bytes.len(), 8192);
    assert_eq!(bytes[4096], 0x0d, "a table b-tree leaf page");
    bytes[4096] = 0xff;
    fs::write(&db, bytes).unwrap();
    assert!(check(&fixture, Mode::Full).is_empty());

    fs::remove_file(state.join("run-index.db-shm")).unwrap();
    assert_eq!(
        check(&fixture, Mode::Full),
        [NotRead::LogNeedsWrite.finding()]
    );
}

#[test]
fn a_header_only_wal_does_not_need_shared_memory() {
    let (fixture, state) = new("header-only-wal");
    let db = state.join("run-index.db");
    leave_unheld_lease(&state);
    leave_wal(&db);
    fs::OpenOptions::new()
        .write(true)
        .open(state.join("run-index.db-wal"))
        .unwrap()
        .set_len(32)
        .unwrap();
    fs::remove_file(state.join("run-index.db-shm")).unwrap();
    assert!(check(&fixture, Mode::Full).is_empty());
    fs::write(&db, b"not sqlite").unwrap();
    expect_corruption(&fixture, Severity::Error);
}

#[test]
fn a_legacy_wal_without_a_lease_may_be_in_use() {
    let (fixture, state) = new("legacy-wal");
    drop(broca_module_serve::state_root_lock::acquire(&state).unwrap());
    leave_wal(&state.join("run-index.db"));
    assert_eq!(
        check(&fixture, Mode::Full),
        [NotRead::LogWithoutLease.finding()]
    );
}

#[test]
fn a_store_open_in_another_process_without_brocas_lock_is_in_use() {
    let (fixture, state) = new("external-holder");
    let db = state.join("run-index.db");
    drop(create_database(&db));
    let before = snapshot::take(&fixture.root).unwrap();
    let connection = Connection::open(&db).unwrap();
    connection
        .execute_batch("BEGIN; SELECT * FROM fixture;")
        .unwrap();
    // The test process holds SQLite's read lock; Doctor is a separate process. Don't snapshot
    // while holding the lock: closing another descriptor to the same file releases it on Unix.
    assert_eq!(findings(&fixture, Mode::Full), [NotRead::InUse.finding()]);
    drop(connection);
    assert_eq!(snapshot::take(&fixture.root).unwrap(), before);
    assert!(check(&fixture, Mode::Full).is_empty());
}

#[test]
fn an_interrupted_journal_is_not_replayed_or_reported_as_damage() {
    let (fixture, state) = new("interrupted-journal");
    let db = state.join("run-index.db");
    drop(create_database(&db));
    fs::write(state.join("run-index.db-journal"), [0xd9]).unwrap();
    assert_eq!(
        check(&fixture, Mode::Full),
        [NotRead::InterruptedWrite.finding()]
    );
}

#[test]
fn doctor_does_not_call_a_growing_commit_damaged_while_its_writer_is_running() {
    for name in ["system-one.db", "late-results.db"] {
        let (fixture, state) = new(&format!("live-commit-{name}"));
        let path = state.join(name);
        drop(create_database(&path));
        let committed = fs::read(&path).unwrap();
        let (cut, journal) = interrupted_sqlite::growing_commit_cut(&committed);
        let journal_path = path.with_extension("db-journal");

        // Keep this descriptor open throughout the simulated commit. Closing another handle to
        // the database in the writer process can release SQLite's locks on Unix.
        let mut bytes = fs::OpenOptions::new().write(true).open(&path).unwrap();
        let connection = Connection::open(&path).unwrap();
        connection
            .execute_batch("BEGIN EXCLUSIVE; SELECT body FROM fixture;")
            .unwrap();
        fs::write(&journal_path, &journal).unwrap();
        bytes.write_all(&cut).unwrap();
        assert!(findings(&fixture, Mode::Quick).is_empty());
        assert_eq!(findings(&fixture, Mode::Full), [NotRead::InUse.finding()]);

        // Release the writer without recovery so Doctor also sees the same cut with no lock.
        drop(connection);
        drop(bytes);
        assert_eq!(fs::read(&path).unwrap(), cut);
        assert_eq!(fs::read(&journal_path).unwrap(), journal);
        assert!(check(&fixture, Mode::Quick).is_empty());
        assert_eq!(
            check(&fixture, Mode::Full),
            [NotRead::InterruptedWrite.finding()]
        );

        let connection = Connection::open(&path).unwrap();
        let body: String = connection
            .query_row("SELECT body FROM fixture", [], |row| row.get(0))
            .unwrap();
        assert_eq!(body, "checkpointed");
        drop(connection);
        assert_eq!(fs::read(&path).unwrap(), committed);
        assert!(!journal_path.exists());
        assert!(check(&fixture, Mode::Quick).is_empty());
        assert!(check(&fixture, Mode::Full).is_empty());
    }
}

#[test]
fn rollback_store_probe_leaves_wal_mode_files_alone() {
    use broca_module_serve::start_databases::database_damaged_read_only;
    for name in ["system-one.db", "late-results.db"] {
        let (fixture, state) = new(&format!("wal-probe-{name}"));
        let path = state.join(name);
        leave_wal(&path);
        let wal = path.with_extension("db-wal");
        let shm = path.with_extension("db-shm");
        assert_eq!(fs::read(&path).unwrap()[18..20], [2, 2]);
        assert!(wal.exists() && shm.exists());
        for remove in [None, Some(shm), Some(wal)] {
            if let Some(remove) = remove {
                fs::remove_file(remove).unwrap();
            }
            let before = snapshot::take(&fixture.root).unwrap();
            assert!(!database_damaged_read_only(&path, false));
            assert!(!database_damaged_read_only(&path, true));
            assert_eq!(snapshot::take(&fixture.root).unwrap(), before);
            assert!(check(&fixture, Mode::Quick).is_empty());
        }
        let mut bytes = fs::read(&path).unwrap();
        bytes[28..32].copy_from_slice(&u32::MAX.to_be_bytes());
        fs::write(&path, bytes).unwrap();
        let before = snapshot::take(&fixture.root).unwrap();
        // Even a suspicious main file cannot be diagnosed if opening it would create a WAL.
        assert!(!database_damaged_read_only(&path, false));
        assert!(!database_damaged_read_only(&path, true));
        assert_eq!(snapshot::take(&fixture.root).unwrap(), before);
    }
}

#[test]
fn unsafe_stores_do_not_repeat_a_finding_id() {
    let (fixture, state) = new("unique-finding-id");
    drop(create_database(&state.join("run-index.db")));
    fs::write(state.join("run-index.db-journal"), [0xd9]).unwrap();
    leave_unheld_lease(&state);
    leave_wal(&state.join("system-one.db"));
    fs::remove_file(state.join("system-one.db-shm")).unwrap();
    assert_eq!(
        check(&fixture, Mode::Full),
        [NotRead::InterruptedWrite.finding()],
        "run-index.db comes first in the store order"
    );
}

#[test]
fn corrupt_run_index_is_an_error_only_in_the_full_check() {
    let (fixture, state) = new("run-index-corrupt");
    fs::write(state.join("run-index.db"), b"not sqlite").unwrap();
    assert!(check(&fixture, Mode::Quick).is_empty());
    expect_corruption(&fixture, Severity::Error);
}

#[test]
fn rebuildable_late_results_corruption_is_a_warning() {
    let (fixture, state) = new("late-results-corrupt");
    fs::write(state.join("late-results.db"), b"not sqlite").unwrap();
    expect_corruption(&fixture, Severity::Warning);
}

#[test]
fn a_store_a_start_never_wrote_to_is_not_corrupt() {
    let (fixture, state) = new("store-empty");
    let path = state.join("run-index.db");
    fs::write(&path, b"").unwrap();
    assert!(check(&fixture, Mode::Full).is_empty());
    drop(broca_store::SqliteStore::open(&path).expect("the next start opens an empty file"));
}

#[cfg(unix)]
#[test]
fn a_database_link_outside_the_state_folder_is_not_followed() {
    let (fixture, state) = new("outside-link");
    let outside = fixture.root.join("outside.db");
    drop(create_database(&outside));
    std::os::unix::fs::symlink(&outside, state.join("run-index.db")).unwrap();
    assert_eq!(
        check(&fixture, Mode::Full),
        [NotRead::LinkElsewhere.finding()]
    );
}

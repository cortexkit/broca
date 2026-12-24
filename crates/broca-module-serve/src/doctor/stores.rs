use std::io::Read;
use std::path::{Path, PathBuf};

use cortexkit_doctor::module::CheckError;
use cortexkit_doctor::{Finding, Severity};
use rusqlite::OpenFlags;

use broca_module_serve::state_root_lock::LOCK_FILE;

use super::{code, finding};

const IN_USE: &str = "Model Runner's store is in use, so this check skipped it.";
const NOT_COPIED: &str = "Model Runner's databases couldn't be copied for a check, because the folder for temporary files has no room or can't be written, so this check skipped them.";
const CORRUPT: &str = "A Model Runner database failed its integrity check. Restore Model Runner from Backup & Restore in Alfonso Desktop.";

struct Store {
    file: &'static str,
    rebuildable: bool,
}

const STORES: &[Store] = &[
    Store {
        file: "run-index.db",
        rebuildable: false,
    },
    Store {
        file: "system-one.db",
        rebuildable: false,
    },
    Store {
        file: "grants.db",
        rebuildable: false,
    },
    Store {
        file: "late-results.db",
        rebuildable: true,
    },
];

pub(super) fn checks(root: &Path) -> Result<Vec<Finding>, CheckError> {
    let mut in_use = Vec::new();
    let mut not_copied = Vec::new();
    let mut corrupt = Vec::new();
    let mut rebuildable_only = true;
    for store in STORES {
        let path = root.join(store.file);
        match std::fs::symlink_metadata(&path) {
            // A start creates the file before SQLite writes into it. One that ended in between,
            // on a full disk for example, leaves it empty, and the next start opens it as new.
            Ok(metadata) if metadata.is_file() && metadata.len() == 0 => continue,
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(_) => return Err(CheckError),
        }

        // broca holds this lock for as long as it runs. The files SQLite keeps beside a database
        // say nothing about that: broca leaves run-index.db's there when it stops.
        if is_running(root) {
            in_use.push(store.file);
            continue;
        }
        let before = stamps(&path);
        let sound = if CHECKED_WITH
            .iter()
            .any(|suffix| sidecar(&path, suffix).exists())
        {
            match check_copy(&path) {
                Ok(sound) => sound,
                Err(_) => {
                    not_copied.push(store.file);
                    continue;
                }
            }
        } else {
            read_user_version(&path).is_ok() && quick_check(&path) == Some(true)
        };
        if !sound {
            // A start in the meantime may have written while this check read.
            if is_running(root) || stamps(&path) != before {
                in_use.push(store.file);
                continue;
            }
            corrupt.push(store.file);
            rebuildable_only &= store.rebuildable;
        }
    }

    let mut findings = Vec::new();
    if !in_use.is_empty() {
        findings.push(finding(
            "store.in_use",
            Severity::Info,
            IN_USE,
            store_evidence(&in_use),
        ));
    }
    if !not_copied.is_empty() {
        findings.push(finding(
            "store.not_checked",
            Severity::Info,
            NOT_COPIED,
            store_evidence(&not_copied),
        ));
    }
    if !corrupt.is_empty() {
        findings.push(finding(
            "store.corrupt",
            if rebuildable_only {
                Severity::Warning
            } else {
                Severity::Error
            },
            CORRUPT,
            store_evidence(&corrupt),
        ));
    }
    Ok(findings)
}

fn store_evidence(stores: &[&'static str]) -> Vec<cortexkit_doctor::Evidence> {
    stores
        .iter()
        .enumerate()
        .filter_map(|(index, store)| code(&format!("store_{}", index + 1), store))
        .collect()
}

fn sidecar(path: &Path, suffix: &str) -> PathBuf {
    let mut path = path.as_os_str().to_owned();
    path.push(suffix);
    PathBuf::from(path)
}

/// The files beside a database that hold changes the database itself doesn't have yet.
const CHECKED_WITH: [&str; 2] = ["-wal", "-journal"];

/// Whether broca runs on the data folder `root` now. The lock is let go at once: a start that met
/// it held would take this check for another broca.
fn is_running(root: &Path) -> bool {
    std::fs::File::open(root.join(LOCK_FILE)).is_ok_and(|lock| {
        matches!(
            lock.try_lock_shared(),
            Err(std::fs::TryLockError::WouldBlock)
        )
    })
}

/// Length and time of the database and of the files with its newest changes.
fn stamps(path: &Path) -> Vec<Option<(u64, std::time::SystemTime)>> {
    std::iter::once(path.to_owned())
        .chain(CHECKED_WITH.iter().map(|suffix| sidecar(path, suffix)))
        .map(|file| {
            let metadata = std::fs::metadata(file).ok()?;
            Some((metadata.len(), metadata.modified().ok()?))
        })
        .collect()
}

/// Checks a copy of the database at `path` with its newest changes, outside the data folder:
/// SQLite has to write to take those changes in, and a check changes nothing. `Err` when the copy
/// can't be made.
fn check_copy(path: &Path) -> std::io::Result<bool> {
    struct Folder(PathBuf);
    impl Drop for Folder {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_nanos());
    let folder = std::env::temp_dir().join(format!("broca-doctor-{}-{nanos}", std::process::id()));
    // Readable by nobody else: the copy names the person's chats and folders.
    broca_owner_only::create_dir(&folder)?;
    let folder = Folder(folder);
    let copy = folder.0.join("checked.db");
    std::fs::copy(path, &copy)?;
    for suffix in CHECKED_WITH {
        match std::fs::copy(sidecar(path, suffix), sidecar(&copy, suffix)) {
            Err(error) if error.kind() != std::io::ErrorKind::NotFound => return Err(error),
            _ => {}
        }
    }
    let checked = rusqlite::Connection::open_with_flags(
        &copy,
        OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .and_then(|connection| {
        connection.query_row("PRAGMA quick_check", [], |row| row.get::<_, String>(0))
    });
    match checked {
        Ok(row) => Ok(row == "ok"),
        Err(rusqlite::Error::SqliteFailure(error, _))
            if matches!(
                error.code,
                rusqlite::ErrorCode::DiskFull | rusqlite::ErrorCode::SystemIoFailure
            ) =>
        {
            Err(std::io::Error::other("the copy can't be opened"))
        }
        Err(_) => Ok(false),
    }
}

fn read_user_version(path: &Path) -> std::io::Result<u32> {
    let mut file = std::fs::File::open(path)?;
    let mut header = [0_u8; 64];
    let mut read = 0;
    while read < header.len() {
        let count = file.read(&mut header[read..])?;
        if count == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "short SQLite header",
            ));
        }
        read += count;
    }
    Ok(u32::from_be_bytes(
        header[60..64].try_into().expect("four header bytes"),
    ))
}

/// `None` means the immutable open or query failed; `Some(false)` is a quick_check problem row.
fn quick_check(path: &Path) -> Option<bool> {
    let uri = format!("file:{}?immutable=1", escaped_path(path));
    let connection = rusqlite::Connection::open_with_flags(
        uri,
        OpenFlags::SQLITE_OPEN_READ_ONLY
            | OpenFlags::SQLITE_OPEN_URI
            | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .ok()?;
    let result = connection.query_row("PRAGMA quick_check", [], |row| row.get::<_, String>(0));
    match result {
        Ok(row) => Some(row == "ok"),
        Err(_) => None,
    }
}

fn escaped_path(path: &Path) -> String {
    path.to_string_lossy()
        .replace('%', "%25")
        .replace(' ', "%20")
        .replace('?', "%3F")
        .replace('#', "%23")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::doctor::tests::Fixture;
    use crate::doctor::{has, Mode};

    fn valid_store(path: &Path) {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let connection = rusqlite::Connection::open(path).unwrap();
        connection
            .execute_batch(
                "CREATE TABLE fixture (id INTEGER PRIMARY KEY); PRAGMA user_version = 7;",
            )
            .unwrap();
    }

    /// Only a running broca makes the check skip its stores: the files beside a database stay
    /// there when broca stops.
    #[test]
    fn in_use_is_reported_while_broca_holds_its_lock() {
        let fixture = Fixture::new("store-in-use");
        let path = fixture.state().join("run-index.db");
        valid_store(&path);
        let lock = broca_module_serve::state_root_lock::acquire(&fixture.state()).unwrap();
        let findings = fixture.check(Mode::Full);
        assert!(has(&findings, "store.in_use"));
        assert!(!has(&findings, "store.corrupt"));
        assert!(!has(&fixture.check(Mode::Quick), "store.in_use"));
        drop(lock);
        assert!(!has(&fixture.check(Mode::Full), "store.in_use"));
        broca_module_serve::state_root_lock::acquire(&fixture.state())
            .expect("the check lets the lock go");
    }

    /// The folders this process copied databases into and that are still there.
    fn copies() -> Vec<std::ffi::OsString> {
        let prefix = format!("broca-doctor-{}-", std::process::id());
        std::fs::read_dir(std::env::temp_dir())
            .unwrap()
            .flatten()
            .map(|entry| entry.file_name())
            .filter(|name| name.to_string_lossy().starts_with(&prefix))
            .collect()
    }

    /// A copy names the person's chats and folders, so none may outlive its check. Other tests in
    /// this process may be in the middle of one, so this waits for those to end.
    fn assert_no_copy_is_left() {
        broca_test_support::wait_until_sync("the checked copies to be deleted", || {
            let left = copies();
            left.is_empty()
                .then_some(())
                .ok_or_else(|| format!("{left:?}"))
        });
    }

    /// The index of a stopped broca, with the files SQLite leaves beside it: whole, it brings no
    /// finding, and damaged it is named. Neither check writes to the data folder or leaves its
    /// copy behind.
    #[test]
    fn the_index_of_a_stopped_broca_is_checked_with_its_newest_changes() {
        let fixture = Fixture::new("store-stopped");
        std::fs::create_dir_all(fixture.state()).unwrap();
        let path = fixture.state().join("run-index.db");
        drop(broca_store::SqliteStore::open(&path).unwrap());
        assert!(sidecar(&path, "-wal").exists());
        let findings = fixture.check(Mode::Full);
        for id in ["store.in_use", "store.corrupt", "store.not_checked"] {
            assert!(!has(&findings, id), "{id}");
        }
        assert_no_copy_is_left();

        // Damage in the database itself, with an empty file of newest changes beside it.
        rusqlite::Connection::open(&path)
            .unwrap()
            .execute_batch("PRAGMA wal_checkpoint(TRUNCATE);")
            .unwrap();
        drop(broca_store::SqliteStore::open(&path).unwrap());
        let length = std::fs::metadata(&path).unwrap().len() as usize;
        assert!(length > 8192, "the index has pages of its own");
        let mut bytes = std::fs::read(&path).unwrap();
        bytes[4096..].fill(0x5a);
        std::fs::write(&path, &bytes).unwrap();
        std::fs::write(sidecar(&path, "-wal"), b"").unwrap();
        let findings = fixture.check(Mode::Full);
        assert!(has(&findings, "store.corrupt"));
        assert!(!has(&findings, "store.in_use"));
        assert_eq!(std::fs::read(&path).unwrap(), bytes);
        assert_eq!(std::fs::read(sidecar(&path, "-wal")).unwrap(), b"");
        assert_no_copy_is_left();
    }

    #[test]
    fn corrupt_run_index_is_an_error_only_in_the_full_check() {
        let fixture = Fixture::new("store-corrupt");
        std::fs::create_dir_all(fixture.state()).unwrap();
        std::fs::write(fixture.state().join("run-index.db"), b"not sqlite").unwrap();
        let quick = fixture.check(Mode::Quick);
        assert!(
            !has(&quick, "store.corrupt"),
            "the quick check opened SQLite"
        );
        assert!(!has(&quick, "store.in_use"));
        let full = fixture.check(Mode::Full);
        let finding = full
            .iter()
            .find(|finding| finding.id().as_str() == "store.corrupt")
            .unwrap();
        assert_eq!(finding.severity(), Severity::Error);
    }

    #[test]
    fn rebuildable_late_results_corruption_is_a_warning() {
        let fixture = Fixture::new("late-results-corrupt");
        std::fs::create_dir_all(fixture.state()).unwrap();
        std::fs::write(fixture.state().join("late-results.db"), b"not sqlite").unwrap();
        let findings = fixture.check(Mode::Full);
        let finding = findings
            .iter()
            .find(|finding| finding.id().as_str() == "store.corrupt")
            .unwrap();
        assert_eq!(finding.severity(), Severity::Warning);
    }

    /// The start that made an empty file ended before SQLite wrote into it. The next one opens it,
    /// so restoring a backup would be the wrong advice.
    #[test]
    fn a_store_a_start_never_wrote_to_is_not_corrupt() {
        let fixture = Fixture::new("store-empty");
        std::fs::create_dir_all(fixture.state()).unwrap();
        let path = fixture.state().join("run-index.db");
        std::fs::write(&path, b"").unwrap();
        assert!(!has(&fixture.check(Mode::Full), "store.corrupt"));
        drop(broca_store::SqliteStore::open(&path).expect("the next start opens an empty file"));
    }

    #[test]
    fn intact_stores_have_no_store_findings() {
        let fixture = Fixture::new("store-intact");
        for store in STORES {
            valid_store(&fixture.state().join(store.file));
        }
        let findings = fixture.check(Mode::Full);
        assert!(!has(&findings, "store.in_use"));
        assert!(!has(&findings, "store.corrupt"));
    }
}

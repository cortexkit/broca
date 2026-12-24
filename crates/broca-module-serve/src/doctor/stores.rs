use std::io::Read;
use std::path::{Path, PathBuf};

use cortexkit_doctor::module::CheckError;
use cortexkit_doctor::{Finding, Severity};
use rusqlite::OpenFlags;

use super::{code, finding};

const IN_USE: &str = "Model Runner's store is in use, so this check skipped it.";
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

        // The header's user_version field is bytes 60..64 in big-endian order. Reading it directly
        // is valid even for a WAL store; opening SQLite in that state is not, because SQLite could
        // write a read mark to shared memory. The value has no doctor finding of its own.
        let header = read_user_version(&path);
        if sidecar(&path, "-wal").exists() || sidecar(&path, "-shm").exists() {
            in_use.push(store.file);
            continue;
        }
        if header.is_err() || quick_check(&path) != Some(true) {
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

    #[test]
    fn in_use_is_reported_beside_a_sidecar_and_never_opens_that_store() {
        let fixture = Fixture::new("store-in-use");
        let path = fixture.state().join("run-index.db");
        valid_store(&path);
        std::fs::write(sidecar(&path, "-wal"), b"live wal").unwrap();
        let findings = fixture.check(Mode::Full);
        assert!(has(&findings, "store.in_use"));
        assert!(!has(&findings, "store.corrupt"));
        assert!(!has(&fixture.check(Mode::Quick), "store.in_use"));
        std::fs::remove_file(sidecar(&path, "-wal")).unwrap();
        assert!(!has(&fixture.check(Mode::Full), "store.in_use"));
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

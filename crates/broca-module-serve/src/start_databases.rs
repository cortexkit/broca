//! Opening broca's databases at its start: one that another program still holds locked, such as a
//! backup or a tool that copies the data folder, is waited for. The record of paid decision
//! requests is never replaced automatically: a repeat could otherwise be billed again.
//!
//! The damaged file is kept beside the new one, under a name [`is_set_aside`] knows, and
//! `ck doctor` tells what was lost for as long as it is there. Damage that only a later step of
//! the start meets ends that start. [`note_failed_start`] then has the next start check every
//! database before it opens them.
//!
//! That check reads a whole database, which takes minutes for one of several gigabytes, longer
//! than the daemon waits for a start. So it runs only after an error that speaks of damage, and
//! one that the daemon cut short isn't begun again by itself.

use std::cell::Cell;
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

/// How long one start waits for locked databases, all of them together. Nobody answers the
/// daemon's health probes during that wait, and three missed ones, which take more than a minute,
/// end the process.
pub const LOCK_WAIT: Duration = Duration::from_secs(45);
/// The pause between two tries. Each store waits for a lock by itself too, for five seconds.
const LOCK_PAUSE: Duration = Duration::from_millis(100);
/// A read-only probe must not wait out a writer; the ordinary startup open owns the wait.
const PROBE_WAIT: Duration = Duration::from_millis(25);

/// The databases a start replaces when they are damaged.
const REPLACED_ON_RECHECK: [&str; 2] = ["run-index.db", "grants.db"];
pub const DECISION_DB: &str = "system-one.db";
pub const DECISION_DB_DAMAGED: &str =
    "Model Runner refuses decision requests: repair the damaged system-one.db file or move it with any system-one.db-wal, system-one.db-shm and system-one.db-journal files, then restart Model Runner.";
pub const LATE_RESULTS_DB_LOSS: &str =
    "Model Runner replaced late-results.db, so it may miss results and not retry cancellations for finished runs that started more than seven days ago.";
const REPLACEMENT_NOTICE_AGE: Duration = Duration::from_secs(24 * 60 * 60);
/// What follows a database's name in the name of its damaged file, before the time.
const SET_ASIDE: &str = ".damaged-";
/// The files SQLite keeps beside a database. Renamed with it, because they can hold its newest
/// changes, and SQLite deletes them when it finds them beside a new, empty database.
const SIDECARS: [&str; 3] = ["-wal", "-shm", "-journal"];
/// Says that the last start ended after it had begun to open its databases.
const CHECK_NEXT: &str = "check-databases";

/// The databases of one start, which share one wait.
pub struct StartDatabases {
    /// What is left of the shared wait. Only time spent on a locked database is taken from it.
    left: Cell<Duration>,
    /// [`is_damaged`], which a test replaces to see when a check runs.
    check: Box<dyn Fn(&Path) -> bool + Send>,
    decision_db_damaged: Cell<bool>,
}

impl StartDatabases {
    /// Begins the shared wait of `wait`.
    pub fn begin(wait: Duration) -> Self {
        Self {
            left: Cell::new(wait),
            check: Box::new(is_damaged),
            decision_db_damaged: Cell::new(false),
        }
    }

    /// Checks every database in `root` when the last start failed over damage, and sets damaged
    /// ones aside. Call it before the first of them is opened.
    pub fn check_after_failed_start(&self, root: &Path) {
        // The note goes first: when the daemon ends this process during a long check, the next
        // start must not begin the same check again. Nor may one whose note can't be removed.
        if std::fs::remove_file(root.join(CHECK_NEXT)).is_err() {
            return;
        }
        for name in REPLACED_ON_RECHECK {
            let path = root.join(name);
            if path.is_file() && (self.check)(&path) {
                set_aside(&path);
            }
        }
        self.decision_db_damaged
            .set(database_damaged_read_only(&root.join(DECISION_DB), true));
    }

    /// Keep a damaged decision store in place. A missing store opens normally; a locked one
    /// gets the same wait as the other databases, and errors other than damage still stop startup.
    pub fn open_decision_store<T, E: std::fmt::Display>(
        &self,
        path: &Path,
        open: impl FnMut(&Path) -> Result<T, E>,
    ) -> Result<Option<T>, E> {
        if self.decision_db_damaged.get() {
            return Ok(None);
        }
        match self.open_waiting(path, open) {
            Err(error) if decision_db_failed(path, &error) => Ok(None),
            result => result.map(Some),
        }
    }

    /// Opens the database at `path` with `open`. While another program holds it locked and the
    /// shared wait lasts, it is tried again. A damaged one is set aside, and `open` makes a new
    /// one.
    pub fn open<T, E: std::fmt::Display>(
        &self,
        path: &Path,
        mut open: impl FnMut(&Path) -> Result<T, E>,
    ) -> Result<T, E> {
        match self.open_waiting(path, &mut open) {
            Err(error) if speaks_of_damage(&error) && (self.check)(path) && set_aside(path) => {
                self.open_waiting(path, open)
            }
            result => result,
        }
    }

    fn open_waiting<T, E: std::fmt::Display>(
        &self,
        path: &Path,
        mut open: impl FnMut(&Path) -> Result<T, E>,
    ) -> Result<T, E> {
        let began = Instant::now();
        let mut waited = false;
        let result = loop {
            match open(path) {
                Err(error) if is_locked(&error) && began.elapsed() < self.left.get() => {
                    if !waited {
                        tracing::warn!(target: "store", path = %path.display(),
                            "another program holds a database locked; the start waits for it");
                        waited = true;
                    }
                    std::thread::sleep(LOCK_PAUSE);
                }
                result => break result,
            }
        };
        if waited {
            self.left
                .set(self.left.get().saturating_sub(began.elapsed()));
        }
        result
    }

    /// Waits until no other program holds the database at `path` locked. For a store that treats
    /// every failed open as damage, which a lock isn't. Any other failure here is left to that
    /// store's own open.
    pub fn wait_for_lock(&self, path: &Path) {
        if !path.is_file() || database_damaged_read_only(path, false) {
            return;
        }
        let _ = self.open_waiting(path, |path| {
            let connection = broca_store::open_sqlite_writer(
                path,
                rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE
                    | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
            )?;
            connection.busy_timeout(Duration::ZERO)?;
            connection.execute_batch("BEGIN EXCLUSIVE; ROLLBACK;")
        });
    }
}

/// Confirm damage reported during an open or a later startup recovery step.
pub fn decision_db_failed(path: &Path, error: &impl std::fmt::Display) -> bool {
    speaks_of_damage(error) && database_damaged_read_only(path, true)
}

/// Whether an open failed only because the database is locked. The stores pass SQLite's own words
/// on: "database is locked", "database table is locked", "The database file is locked".
fn is_locked(error: &impl std::fmt::Display) -> bool {
    error.to_string().contains("is locked")
}

/// Whether `error` carries SQLite's words for a damaged file, or rusqlite's for the same codes.
/// The stores pass them on unchanged. Whole phrases, because an error can also name a folder or a
/// setting.
pub(crate) fn speaks_of_damage(error: &impl std::fmt::Display) -> bool {
    let error = error.to_string();
    [
        "disk image is malformed",
        "malformed database schema",
        "is not a database",
    ]
    .iter()
    .any(|words| error.contains(words))
}

/// Has the next start check the databases in `root`, when `error`, which ended this one, speaks of
/// damage.
pub fn note_failed_start(root: &Path, error: &impl std::fmt::Display) {
    if !speaks_of_damage(error) {
        return;
    }
    let _ = broca_owner_only::OpenOptions::new()
        .write(true)
        .create(true)
        .open(root.join(CHECK_NEXT));
}

/// Whether SQLite calls the database at `path` damaged: it isn't a database, or its pages don't
/// fit together. A lock, a full disk or missing rights are never damage. Nor is a value that
/// breaks a rule of its table, which `quick_check` reports too: the file itself is whole.
pub(crate) fn is_damaged(path: &Path) -> bool {
    use rusqlite::OpenFlags;
    let bytes = std::fs::metadata(path).map_or(0, |found| found.len());
    tracing::warn!(target: "store", path = %path.display(), bytes,
        "the start checks a whole database for damage, which takes minutes for a large one");
    let checked = broca_store::open_sqlite_writer(
        path,
        OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .and_then(|connection| {
        connection.query_row("PRAGMA quick_check(1)", [], |row| row.get::<_, String>(0))
    });
    failed_integrity_check(checked)
}

/// A read-only probe that honors SQLite locks and journals. An interrupted write can look like
/// a damaged main file until SQLite rolls it back; only a writable open may do that. Reading
/// the schema is cheap; checking data pages is reserved for an error that names damage or a full
/// Doctor run.
pub fn database_damaged_read_only(path: &Path, full: bool) -> bool {
    use rusqlite::{config::DbConfig, OpenFlags};
    let Ok(path) = path.canonicalize() else {
        return false;
    };
    if !can_probe_without_wal_changes(&path).unwrap_or(false) {
        return false;
    }
    let Ok(mut uri) = url::Url::from_file_path(path) else {
        return false;
    };
    uri.set_query(Some("mode=ro&readonly_shm=1"));
    let connection = rusqlite::Connection::open_with_flags(
        uri.as_str(),
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_URI,
    );
    failed_integrity_check(connection.and_then(|connection| {
        connection.busy_timeout(PROBE_WAIT)?;
        connection.set_db_config(DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, true)?;
        connection.execute_batch("PRAGMA temp_store=MEMORY; PRAGMA trusted_schema=OFF;")?;
        if full {
            connection.query_row("PRAGMA quick_check(1)", [], |row| row.get::<_, String>(0))
        } else {
            connection.prepare("SELECT name FROM sqlite_schema LIMIT 1")?;
            Ok("ok".into())
        }
    }))
}

/// SQLite may create a missing WAL or shared-memory file during a read-only open. Windows can
/// create the shared-memory file even with `readonly_shm=1`; any existing side files can also
/// disappear when a writer closes. These stores use rollback journals, so defer WAL inputs to
/// the ordinary open rather than risk changing their side files.
fn can_probe_without_wal_changes(path: &Path) -> std::io::Result<bool> {
    use std::io::{ErrorKind, Read};
    let mut file = std::fs::File::open(path)?;
    if file.metadata()?.len() == 0 {
        // There is no database to check, and SQLite can remove side files in this case.
        return Ok(false);
    }
    let mut header = [0; 20];
    let sqlite_header = match file.read_exact(&mut header) {
        Ok(()) => &header[..16] == b"SQLite format 3\0",
        Err(error) if error.kind() == ErrorKind::UnexpectedEof => false,
        Err(error) => return Err(error),
    };
    let mut wal = path.as_os_str().to_owned();
    wal.push("-wal");
    match std::fs::metadata(wal) {
        // SQLite considers a zero-length WAL absent, even if its directory entry is present.
        Ok(wal) if !wal.is_file() || wal.len() != 0 => Ok(false),
        Err(error) if error.kind() != ErrorKind::NotFound => Err(error),
        _ => Ok(!sqlite_header || header[19] != 2),
    }
}

fn failed_integrity_check(checked: rusqlite::Result<String>) -> bool {
    use rusqlite::ErrorCode;
    match checked {
        Ok(found) => {
            found != "ok"
                && !found.contains(" value in ")
                && !found.starts_with("CHECK constraint failed")
        }
        Err(rusqlite::Error::SqliteFailure(error, _)) => matches!(
            error.code,
            ErrorCode::DatabaseCorrupt | ErrorCode::NotADatabase
        ),
        Err(_) => false,
    }
}

/// Renames the damaged database at `path` and the files SQLite kept with it. Whether it is out
/// of the way.
pub(crate) fn set_aside(path: &Path) -> bool {
    let with = |base: &Path, suffix: &str| {
        let mut name = base.as_os_str().to_owned();
        name.push(suffix);
        PathBuf::from(name)
    };
    let stamp = chrono::DateTime::<chrono::Utc>::from(std::time::SystemTime::now())
        .format("%Y%m%dT%H%M%SZ")
        .to_string();
    let aside = (0..)
        .map(|attempt| match attempt {
            0 => with(path, &format!("{SET_ASIDE}{stamp}")),
            attempt => with(path, &format!("{SET_ASIDE}{stamp}.{attempt}")),
        })
        .find(|aside| !aside.exists())
        .expect("an unused name");
    // The database itself comes last. A start that ends in between finds it again, still damaged.
    // With the database gone first, the next start would make an empty one, and SQLite would
    // delete the old files beside it.
    for suffix in SIDECARS {
        match broca_owner_only::rename(with(path, suffix), with(&aside, suffix)) {
            Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
                log_not_set_aside(path, &error);
                return false;
            }
            _ => {}
        }
    }
    if let Err(error) = broca_owner_only::rename(path, &aside) {
        log_not_set_aside(path, &error);
        return false;
    }
    tracing::warn!(target: "store", path = %aside.display(),
        "a damaged database was set aside and an empty one takes its place; ck doctor says what was lost");
    true
}

fn log_not_set_aside(path: &Path, error: &std::io::Error) {
    tracing::error!(target: "store", path = %path.display(), %error,
        "a damaged database could not be set aside");
}

/// Whether the file `name` is the damaged file of the database `database`, and not one of the
/// files SQLite kept beside it.
pub fn is_set_aside(name: &OsString, database: &str) -> bool {
    set_aside_stamp(name, database).is_some()
}

fn set_aside_stamp<'a>(name: &'a std::ffi::OsStr, database: &str) -> Option<&'a str> {
    let rest = name
        .to_str()?
        .strip_prefix(database)?
        .strip_prefix(SET_ASIDE)?;
    (!SIDECARS.iter().any(|sidecar| rest.ends_with(sidecar))).then_some(rest)
}

/// The faults for this process. A kept file ages out only on a later start, not between probes.
pub fn health_faults(
    root: &Path,
    now: std::time::SystemTime,
    decision_damaged: bool,
) -> Vec<String> {
    let now = chrono::DateTime::<chrono::Utc>::from(now).naive_utc();
    let filenames: Vec<_> = std::fs::read_dir(root)
        .into_iter()
        .flatten()
        .filter_map(Result::ok)
        .map(|entry| entry.file_name())
        .collect();
    let recent = |database| {
        filenames
            .iter()
            .filter_map(|name| set_aside_stamp(name, database))
            .map(|name| name.split('.').next().unwrap_or(name))
            .filter_map(|stamp| {
                let at = chrono::NaiveDateTime::parse_from_str(stamp, "%Y%m%dT%H%M%SZ").ok()?;
                (now - at <= chrono::TimeDelta::from_std(REPLACEMENT_NOTICE_AGE).ok()?)
                    .then_some((at, stamp))
            })
            .max()
            .map(|(_, stamp)| stamp)
    };
    let mut faults = Vec::new();
    if let Some(stamp) = recent("run-index.db") {
        faults.push(format!("Model Runner replaced run-index.db at {stamp}, so spending limits may not count usage that Spending Tracker had not read."));
    }
    if recent("grants.db").is_some() {
        faults
            .push("Model Runner lost saved permissions for model tools and will ask again.".into());
    }
    if recent(crate::held_runtime::LATE_RESULTS_DB).is_some() {
        faults.push(LATE_RESULTS_DB_LOSS.into());
    }
    if decision_damaged {
        faults.push(DECISION_DB_DAMAGED.into());
    }
    faults
}

#[cfg(test)]
mod tests {
    use super::*;

    fn root(name: &str) -> std::path::PathBuf {
        let root = broca_test_support::scratch_root()
            .join(format!("start-databases-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        broca_owner_only::create_dir_all(&root).unwrap();
        root
    }

    /// Holds the database at `path` locked, as another program would, until the sender goes.
    fn lock(path: &Path) -> (std::sync::mpsc::Sender<()>, std::thread::JoinHandle<()>) {
        let connection = rusqlite::Connection::open(path).unwrap();
        connection.execute_batch("BEGIN EXCLUSIVE;").unwrap();
        let (release, released) = std::sync::mpsc::channel();
        let holder = std::thread::spawn(move || {
            let _ = released.recv();
            drop(connection);
        });
        (release, holder)
    }

    type Open = fn(&Path) -> Result<(), String>;
    const STORES: [(&str, Open); 3] = [
        ("run-index.db", |path| {
            broca_store::SqliteStore::open(path)
                .map(drop)
                .map_err(|e| e.to_string())
        }),
        ("system-one.db", |path| {
            broca_store::SystemOneStore::open(path)
                .map(drop)
                .map_err(|e| e.to_string())
        }),
        ("grants.db", |path| {
            broca_store::grants::GrantsStore::open(path)
                .map(drop)
                .map_err(|e| e.to_string())
        }),
    ];

    /// Each store's first open runs into the lock, which outlasts the store's own wait of five
    /// seconds, and the start goes on once the other program lets go.
    #[test]
    fn a_locked_database_is_waited_for() {
        let root = root("locked");
        let holders: Vec<_> = STORES
            .iter()
            .map(|(name, open)| {
                open(&root.join(name)).unwrap();
                lock(&root.join(name))
            })
            .collect();
        std::thread::scope(|scope| {
            for (name, open) in STORES {
                let path = root.join(name);
                scope.spawn(move || {
                    let databases = StartDatabases::begin(LOCK_WAIT);
                    let mut failed = 0;
                    let mut checked_open = |path: &Path| {
                        open(path).inspect_err(|error| {
                            assert!(is_locked(error), "{name}: {error}");
                            failed += 1;
                        })
                    };
                    let opened = if name == DECISION_DB {
                        databases
                            .open_decision_store(&path, &mut checked_open)
                            .map(|store| {
                                store.expect("a lock is not damage");
                            })
                    } else {
                        databases.open(&path, &mut checked_open)
                    };
                    opened.unwrap_or_else(|error| panic!("{name}: {error}"));
                    assert!(failed > 0, "{name} never met the lock");
                });
            }
            std::thread::sleep(Duration::from_secs(6));
            for (release, holder) in holders {
                drop(release);
                holder.join().unwrap();
            }
        });
        std::fs::remove_dir_all(root).unwrap();
    }

    fn set_aside_files(root: &Path, database: &str) -> Vec<PathBuf> {
        std::fs::read_dir(root)
            .unwrap()
            .map(|entry| entry.unwrap())
            .filter(|entry| is_set_aside(&entry.file_name(), database))
            .map(|entry| entry.path())
            .collect()
    }

    #[test]
    fn decision_writer_leaves_damaged_file_and_cold_side_files_untouched() {
        let root = root("decision-writer-damage");
        let path = root.join(DECISION_DB);
        drop(broca_store::SystemOneStore::open(&path).unwrap());
        let mut malformed = std::fs::read(&path).unwrap();
        let pages = u32::from_be_bytes(malformed[28..32].try_into().unwrap());
        // A SQLite header that promises one more page than the file contains.
        malformed[28..32].copy_from_slice(&(pages + 1).to_be_bytes());
        let not_sqlite = vec![0x5a; malformed.len()];
        let sides: [(&str, &[u8]); 3] = [
            ("-wal", b""),
            ("-shm", b"stale shared memory"),
            ("-journal", b"\0cold journal"),
        ];
        for bytes in [not_sqlite, malformed] {
            std::fs::write(&path, &bytes).unwrap();
            for (suffix, contents) in sides {
                std::fs::write(beside(&path, suffix), contents).unwrap();
            }
            assert!(database_damaged_read_only(&path, false));

            let error = broca_store::SystemOneStore::open(&path)
                .err()
                .expect("the real writer must reject the damaged file");
            assert!(speaks_of_damage(&error), "{error}");
            assert_eq!(std::fs::read(&path).unwrap(), bytes);
            for (suffix, contents) in sides {
                assert_eq!(std::fs::read(beside(&path, suffix)).unwrap(), contents);
            }
        }
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn a_nonempty_wal_defers_probing_even_with_a_rollback_database_header() {
        let root = root("rollback-header-with-wal");
        let path = root.join(DECISION_DB);
        drop(broca_store::SystemOneStore::open(&path).unwrap());
        let mut bytes = std::fs::read(&path).unwrap();
        assert_eq!(bytes[18..20], [1, 1], "rollback-journal mode");
        let pages = u32::from_be_bytes(bytes[28..32].try_into().unwrap());
        bytes[28..32].copy_from_slice(&(pages + 1).to_be_bytes());
        std::fs::write(&path, &bytes).unwrap();
        assert!(database_damaged_read_only(&path, false));

        let wal = beside(&path, "-wal");
        let contents = b"leftover write-ahead log";
        std::fs::write(&wal, contents).unwrap();
        assert!(!can_probe_without_wal_changes(&path).unwrap());
        assert!(!database_damaged_read_only(&path, false));
        assert!(!database_damaged_read_only(&path, true));
        assert_eq!(std::fs::read(&path).unwrap(), bytes);
        assert_eq!(std::fs::read(&wal).unwrap(), contents);
        assert!(!beside(&path, "-shm").exists());
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn decision_store_rights_errors_are_not_damage() {
        let root = root("decision-rights");
        let path = root.join(DECISION_DB);
        let open = STORES[1].1;
        open(&path).unwrap();
        let before = std::fs::read(&path).unwrap();
        let databases = StartDatabases::begin(LOCK_WAIT);
        assert_eq!(
            databases
                .open_decision_store(&path, |_| Err::<(), _>("Permission denied (os error 13)")),
            Err("Permission denied (os error 13)")
        );
        assert_eq!(std::fs::read(&path).unwrap(), before);
        assert!(set_aside_files(&root, DECISION_DB).is_empty());
        std::fs::remove_dir_all(root).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn unreadable_decision_database_is_not_replaced_or_reported_as_damage() {
        use std::os::unix::fs::PermissionsExt;
        let root = root("unreadable-decision-store");
        let path = root.join(DECISION_DB);
        let open = STORES[1].1;
        open(&path).unwrap();
        let before = std::fs::read(&path).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o000)).unwrap();
        if rustix::process::geteuid().is_root() {
            // Root can read mode 000. Exercise the same error branch in the injected test.
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        } else {
            let result = StartDatabases::begin(LOCK_WAIT).open_decision_store(&path, open);
            assert!(result.unwrap_err().contains("Permission denied"));
            assert!(!database_damaged_read_only(&path, false));
            assert_eq!(
                std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
                0
            );
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        }
        assert_eq!(std::fs::read(&path).unwrap(), before);
        assert!(set_aside_files(&root, DECISION_DB).is_empty());
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn replacement_faults_expire_at_start_after_twenty_four_hours() {
        let root = root("damage-health-age");
        for database in ["run-index.db", "grants.db", "late-results.db", DECISION_DB] {
            std::fs::write(
                root.join(format!("{database}.damaged-20260101T000000Z")),
                b"kept",
            )
            .unwrap();
        }
        // A collision suffix is valid but a side file alone and a prior unreadable file are not.
        std::fs::write(
            root.join("run-index.db.damaged-20260101T000000Z.1"),
            b"kept",
        )
        .unwrap();
        std::fs::write(
            root.join("run-index.db.damaged-20260102T000000Z-wal"),
            b"ignored",
        )
        .unwrap();
        std::fs::write(
            root.join("late-results.db.unreadable-1767312000000"),
            b"ignored",
        )
        .unwrap();
        let limit: std::time::SystemTime =
            chrono::DateTime::parse_from_rfc3339("2026-01-02T00:00:00Z")
                .unwrap()
                .into();
        let age_step = Duration::from_secs(1);
        for start in [limit - age_step, limit] {
            let faults = health_faults(&root, start, false);
            assert_eq!(faults.len(), 3);
            assert!(faults[0].contains("20260101T000000Z"));
            assert!(faults[1].contains("permissions"));
            assert!(faults[2].contains("seven days"));
        }
        let after = limit + age_step;
        assert!(health_faults(&root, after, false).is_empty());
        assert_eq!(health_faults(&root, after, true), [DECISION_DB_DAMAGED]);
        assert_eq!(std::fs::read_dir(&root).unwrap().count(), 7);
        std::fs::remove_dir_all(root).unwrap();
    }

    /// A database that isn't one any more is kept under another name, and the start goes on with
    /// an empty one. The next start opens that one and sets nothing aside.
    #[test]
    fn a_damaged_database_is_kept_and_replaced() {
        for (name, open) in STORES {
            if name == DECISION_DB {
                continue;
            }
            let root = root(&format!("damaged-{name}"));
            let path = root.join(name);
            open(&path).unwrap();
            std::fs::write(&path, vec![0x5a; 8192]).unwrap();
            for sidecar in ["-wal", "-shm"] {
                let _ = std::fs::remove_file(root.join(format!("{name}{sidecar}")));
            }
            open(&path).expect_err("a start without the replacement ends here");
            let databases = StartDatabases::begin(LOCK_WAIT);
            for _ in 0..2 {
                databases.open(&path, open).unwrap();
                let kept = set_aside_files(&root, name);
                assert_eq!(kept.len(), 1, "{name}: {kept:?}");
                assert_eq!(std::fs::read(&kept[0]).unwrap(), vec![0x5a; 8192]);
            }
            std::fs::remove_dir_all(root).unwrap();
        }
    }

    const NEWEST: &str = "written-just-before-the-kill";

    /// Makes run-index.db as a killed Model Runner leaves it: its last change is only in the
    /// `-wal` file. Then the database file itself is damaged.
    fn killed_and_damaged(root: &Path) -> PathBuf {
        let path = root.join("run-index.db");
        drop(broca_store::SqliteStore::open(&path).unwrap());
        let connection = rusqlite::Connection::open(&path).unwrap();
        connection
            .set_db_config(
                rusqlite::config::DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE,
                true,
            )
            .unwrap();
        connection
            .execute_batch(&format!(
                "PRAGMA wal_checkpoint(TRUNCATE);
                 UPDATE export_meta SET source_instance_id='{NEWEST}';"
            ))
            .unwrap();
        drop(connection);
        assert!(!holds_newest(&path));
        assert!(holds_newest(&beside(&path, "-wal")));
        assert!(beside(&path, "-shm").exists());
        let length = std::fs::metadata(&path).unwrap().len();
        std::fs::write(&path, vec![0x5a; length as usize]).unwrap();
        path
    }

    fn beside(path: &Path, suffix: &str) -> PathBuf {
        let mut name = path.as_os_str().to_owned();
        name.push(suffix);
        name.into()
    }

    fn holds_newest(path: &Path) -> bool {
        std::fs::read(path).is_ok_and(|bytes| {
            bytes
                .windows(NEWEST.len())
                .any(|found| found == NEWEST.as_bytes())
        })
    }

    /// The database at `path` is whole and holds nothing of the damaged one.
    fn assert_new_and_sound(path: &Path) {
        let connection = rusqlite::Connection::open(path).unwrap();
        let text =
            |sql: &str| -> String { connection.query_row(sql, [], |row| row.get(0)).unwrap() };
        assert_eq!(text("PRAGMA quick_check"), "ok");
        assert_ne!(text("SELECT source_instance_id FROM export_meta"), NEWEST);
    }

    /// SQLite's files go aside with the damaged database, byte for byte.
    ///
    /// Left where they are, they could not bring damaged pages back: SQLite doesn't replay an old
    /// `-wal` beside an empty database, it deletes it. But with it the newest changes would be
    /// gone from what is kept.
    #[test]
    fn the_files_beside_a_damaged_database_go_aside_with_it() {
        let root = root("sidecars");
        let path = killed_and_damaged(&root);
        // SQLite uses this one in the mode of the other two databases.
        std::fs::write(beside(&path, "-journal"), b"journal").unwrap();
        let old = SIDECARS.map(|suffix| std::fs::read(beside(&path, suffix)).unwrap());
        assert!(set_aside(&path));
        let kept = set_aside_files(&root, "run-index.db");
        assert_eq!(kept.len(), 1, "{kept:?}");
        for (suffix, old) in SIDECARS.iter().zip(&old) {
            assert!(!beside(&path, suffix).exists(), "{suffix} stayed");
            let kept = std::fs::read(beside(&kept[0], suffix)).unwrap();
            assert!(kept == *old, "{suffix} changed");
        }
        drop(broca_store::SqliteStore::open(&path).unwrap());
        assert_new_and_sound(&path);

        // What SQLite does with an old file that stayed behind.
        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(beside(&path, suffix));
        }
        std::fs::write(beside(&path, "-wal"), &old[0]).unwrap();
        drop(broca_store::SqliteStore::open(&path).unwrap());
        assert!(!holds_newest(&beside(&path, "-wal")), "SQLite deletes it");
        assert_new_and_sound(&path);
        std::fs::remove_dir_all(root).unwrap();
    }

    /// The same through a whole start: the new database is empty and sound, and the newest change
    /// is among the kept files. The failed open may have moved it from the `-wal` file into the
    /// damaged database.
    #[test]
    fn a_start_keeps_the_newest_changes_of_a_damaged_database() {
        let root = root("newest");
        let path = killed_and_damaged(&root);
        drop(
            StartDatabases::begin(Duration::ZERO)
                .open(&path, |path| broca_store::SqliteStore::open(path))
                .unwrap(),
        );
        assert_new_and_sound(&path);
        let kept = set_aside_files(&root, "run-index.db");
        assert_eq!(kept.len(), 1, "{kept:?}");
        assert!(["", "-wal"]
            .iter()
            .any(|suffix| holds_newest(&beside(&kept[0], suffix))));
        std::fs::remove_dir_all(root).unwrap();
    }

    /// Damage deeper in the file doesn't stop the open, but a later step of the start. That start
    /// leaves a note, and the next one finds the damage before it opens anything.
    #[test]
    fn deeper_damage_is_found_by_the_start_after_a_failed_one() {
        let root = root("deeper");
        let path = root.join("grants.db");
        let connection = rusqlite::Connection::open(&path).unwrap();
        connection
            .execute_batch(
                "CREATE TABLE fixture (id INTEGER PRIMARY KEY, body BLOB);
                 WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 200)
                 INSERT INTO fixture SELECT i, zeroblob(1000) FROM n;",
            )
            .unwrap();
        drop(connection);
        let mut bytes = std::fs::read(&path).unwrap();
        let half = bytes.len() / 2;
        bytes[half..].fill(0x5a);
        std::fs::write(&path, &bytes).unwrap();

        let databases = StartDatabases::begin(LOCK_WAIT);
        databases.check_after_failed_start(&root);
        assert!(set_aside_files(&root, "grants.db").is_empty());
        // The step that meets the damage fails with SQLite's own words, and those write the note.
        let error = rusqlite::Connection::open(&path)
            .unwrap()
            .query_row("SELECT sum(length(body)) FROM fixture", [], |row| {
                row.get::<_, i64>(0)
            })
            .expect_err("the damaged pages are read");
        note_failed_start(&root, &format!("recover held deadlines: {error}"));
        databases.check_after_failed_start(&root);
        assert_eq!(set_aside_files(&root, "grants.db").len(), 1);
        assert!(!path.exists());
        assert!(!root.join(CHECK_NEXT).exists());
        std::fs::remove_dir_all(root).unwrap();
    }

    /// A lock, a full disk or a folder where the database belongs is no damage, and a whole
    /// database survives the check after a failed start.
    #[test]
    fn only_damage_replaces_a_database() {
        let root = root("whole");
        for (name, open) in STORES {
            open(&root.join(name)).unwrap();
        }
        note_failed_start(&root, &"database disk image is malformed");
        let databases = StartDatabases::begin(Duration::ZERO);
        databases.check_after_failed_start(&root);
        let path = root.join("grants.db");
        let (release, holder) = lock(&path);
        assert!(databases.open(&path, |path| STORES[2].1(path)).is_err());
        drop(release);
        holder.join().unwrap();
        databases
            .open(&path, |_| Err::<(), _>("database or disk is full"))
            .unwrap_err();
        let folder = root.join("folder.db");
        std::fs::create_dir(&folder).unwrap();
        databases
            .open(&folder, |path| STORES[2].1(path))
            .unwrap_err();
        for (name, _) in STORES {
            assert!(set_aside_files(&root, name).is_empty(), "{name}");
        }
        assert!(folder.is_dir());
        std::fs::remove_dir_all(root).unwrap();
    }

    /// A daemon that ends the process during a check, played here by a panic, leaves no note, so
    /// the next start doesn't begin the check again.
    #[test]
    fn a_check_that_never_comes_back_is_not_begun_again() {
        let root = root("killed");
        std::fs::write(root.join("run-index.db"), b"large").unwrap();
        note_failed_start(&root, &"database disk image is malformed");
        let checks = std::sync::Arc::new(std::sync::atomic::AtomicU32::new(0));
        let mut databases = StartDatabases::begin(Duration::ZERO);
        databases.check = Box::new({
            let checks = checks.clone();
            move |_| {
                checks.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                panic!("the daemon ends the process here")
            }
        });
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            databases.check_after_failed_start(&root);
        }))
        .expect_err("the check was reached");
        assert!(!root.join(CHECK_NEXT).exists());
        databases.check_after_failed_start(&root);
        assert_eq!(checks.load(std::sync::atomic::Ordering::SeqCst), 1);
        std::fs::remove_dir_all(root).unwrap();
    }

    /// Only an error that speaks of damage costs a check, now or at the next start. Each of these
    /// others would cost minutes with a large database, and a folder's name proves nothing.
    #[test]
    fn an_error_that_is_not_about_damage_costs_no_check() {
        let root = root("no-check");
        let path = root.join("run-index.db");
        std::fs::write(&path, b"large").unwrap();
        let checks = std::sync::Arc::new(std::sync::atomic::AtomicU32::new(0));
        let mut databases = StartDatabases::begin(Duration::ZERO);
        databases.check = Box::new({
            let checks = checks.clone();
            move |_| {
                checks.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                false
            }
        });
        for error in [
            "sqlite: database or disk is full",
            "sqlite: disk I/O error",
            "sqlite: database is locked",
            "private database /data/malformed/corrupt/run-index.db: Permission denied (os error 13)",
            "serve io error: vault consumer connect: Connection refused (os error 111)",
        ] {
            databases
                .open(&path, |_| Err::<(), _>(error))
                .unwrap_err();
            note_failed_start(&root, &error);
            assert!(!root.join(CHECK_NEXT).exists(), "{error}");
            databases.check_after_failed_start(&root);
            assert_eq!(
                checks.load(std::sync::atomic::Ordering::SeqCst),
                0,
                "{error}"
            );
        }
        // SQLite's own words for damage, and rusqlite's for one that comes without them.
        for (seen, error) in [
            "sqlite: database disk image is malformed",
            "sqlite: malformed database schema (grants)",
            "sqlite: file is not a database",
            "Error code 26: File opened that is not a database file",
        ]
        .into_iter()
        .enumerate()
        {
            databases.open(&path, |_| Err::<(), _>(error)).unwrap_err();
            assert_eq!(
                checks.load(std::sync::atomic::Ordering::SeqCst),
                seen as u32 + 1,
                "{error}"
            );
        }
        std::fs::remove_dir_all(root).unwrap();
    }

    /// The wait is one for all databases, and ends with the store's own error.
    #[test]
    fn the_wait_for_locks_is_shared_and_ends() {
        let root = root("shared");
        let path = root.join("late-results.db");
        rusqlite::Connection::open(&path)
            .unwrap()
            .execute_batch("CREATE TABLE fixture (id INTEGER);")
            .unwrap();
        let (release, holder) = lock(&path);
        let databases = StartDatabases::begin(Duration::from_millis(400));
        let began = Instant::now();
        databases.wait_for_lock(&path);
        assert!(began.elapsed() >= Duration::from_millis(400));
        let mut tries = 0;
        let refused = databases.open(&path, |_| {
            tries += 1;
            Err::<(), _>("database is locked")
        });
        assert_eq!((refused, tries), (Err("database is locked"), 1));
        drop(release);
        holder.join().unwrap();
        // Other failures aren't waited for.
        let mut tries = 0;
        let refused = StartDatabases::begin(LOCK_WAIT).open(&path, |_| {
            tries += 1;
            Err::<(), _>("database or disk is full")
        });
        assert_eq!((refused, tries), (Err("database or disk is full"), 1));
        std::fs::remove_dir_all(root).unwrap();
    }
}

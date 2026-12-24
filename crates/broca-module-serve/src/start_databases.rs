//! Opening broca's databases at its start, when another program may still hold one of them
//! locked, such as a backup or a tool that copies the data folder.

use std::cell::Cell;
use std::path::Path;
use std::time::{Duration, Instant};

/// How long one start waits for locked databases, all of them together. Nobody answers the
/// daemon's health probes during that wait, and three missed ones, which take more than a minute,
/// end the process.
pub const LOCK_WAIT: Duration = Duration::from_secs(45);
/// The pause between two tries. Each store waits for a lock by itself too, for five seconds.
const LOCK_PAUSE: Duration = Duration::from_millis(100);

/// The databases of one start, which share one wait.
pub struct StartDatabases {
    /// What is left of the shared wait. Only time spent on a locked database is taken from it.
    left: Cell<Duration>,
}

impl StartDatabases {
    /// Begins the shared wait of `wait`.
    pub fn begin(wait: Duration) -> Self {
        Self {
            left: Cell::new(wait),
        }
    }

    /// Opens the database at `path` with `open`, trying again while another program holds it
    /// locked and the shared wait lasts.
    pub fn open<T, E: std::fmt::Display>(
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

    /// Waits until no other program holds the database at `path` locked. For a store that
    /// answers a failed open by itself, so that it doesn't take a lock for damage. Any other
    /// failure here is left to that store's own open.
    pub fn wait_for_lock(&self, path: &Path) {
        if !path.is_file() {
            return;
        }
        let _ = self.open(path, |path| {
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

/// Whether an open failed only because the database is locked. The stores pass SQLite's own words
/// on: "database is locked", "database table is locked", "The database file is locked".
fn is_locked(error: &impl std::fmt::Display) -> bool {
    error.to_string().contains("is locked")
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
                    let opened = databases.open(&path, |path| {
                        open(path).inspect_err(|error| {
                            assert!(is_locked(error), "{name}: {error}");
                            failed += 1;
                        })
                    });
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

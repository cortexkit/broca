//! Tells whether a database is an older copy of itself.
//!
//! An undone update or a restored backup can put back a database from days ago beside chats that
//! are as new as ever. What was written into the database since is then missing from it, and
//! nothing inside the copy says so. So the database holds a number that every start changes, and a
//! small file beside it holds the same number. When the two differ, the database is a copy that
//! was made before the newest number.
//!
//! The database keeps its number in `application_id`, a field of the file's header that SQLite
//! leaves to the application. That changes neither a table nor the schema number, by which an
//! undone update decides whether it puts a database back, and every released build ignores it.
//!
//! A copy that is made and put back between two starts holds the newest number and isn't noticed.

use std::io::Write as _;
use std::path::{Path, PathBuf};

use rusqlite::Connection;

use crate::{session_folder::FolderStoreError, sqlite_writer::SqliteDamage};

/// A run-index copy check that did not finish, with any SQLite damage identified separately.
#[derive(Debug)]
pub struct CopyCheckError {
    message: String,
    damage: Option<&'static str>,
}

impl CopyCheckError {
    pub(super) fn ordinary(message: String) -> Self {
        Self {
            message,
            damage: None,
        }
    }

    fn sqlite(message: String, error: &rusqlite::Error) -> Self {
        Self {
            message,
            damage: SqliteDamage::from_error(error).map(SqliteDamage::message),
        }
    }

    /// Fixed SQLite damage wording, independent of the diagnostic's other details.
    pub fn damage_message(&self) -> Option<&'static str> {
        self.damage
    }
}

impl std::fmt::Display for CopyCheckError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for CopyCheckError {}

impl From<rusqlite::Error> for CopyCheckError {
    fn from(error: rusqlite::Error) -> Self {
        Self::sqlite(error.to_string(), &error)
    }
}

impl From<FolderStoreError> for CopyCheckError {
    fn from(error: FolderStoreError) -> Self {
        Self {
            message: error.to_string(),
            damage: error.damage_message(),
        }
    }
}

/// The number of one database and of the file beside it.
pub struct CopyNumber {
    file: PathBuf,
}

impl CopyNumber {
    /// The number of the database at `path`. Its file is `<name>.copy-number`, without the `.db`,
    /// so that what copies the database by the start of its name leaves the file where it is.
    pub fn of(path: &Path) -> Self {
        Self {
            file: path.with_extension("copy-number"),
        }
    }

    /// Whether the database open as `conn` is a copy from before the newest number. One without a
    /// number is taken as sound when it has no file beside it either: it is new, or no build that
    /// writes numbers has used it yet. A file that can't be read counts as another number.
    pub fn is_older_copy(&self, conn: &Connection) -> rusqlite::Result<bool> {
        let held: i32 = conn.pragma_query_value(None, "application_id", |row| row.get(0))?;
        let newest = match std::fs::read_to_string(&self.file) {
            Ok(text) => text.trim().parse::<i32>().ok(),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Some(0),
            Err(_) => None,
        };
        Ok(newest != Some(held))
    }

    /// Gives the database open as `conn` and its file a new number, both durable on return. A stop
    /// between the two leaves them different: the next start then takes a sound database for an
    /// older copy.
    pub fn renew(&self, conn: &Connection) -> Result<(), String> {
        self.renew_checked(conn).map_err(|error| error.to_string())
    }

    pub(super) fn renew_checked(&self, conn: &Connection) -> Result<(), CopyCheckError> {
        let mut bytes = [0; 4];
        getrandom::fill(&mut bytes).map_err(|error| CopyCheckError::ordinary(error.to_string()))?;
        // Zero is what a database without a number holds.
        let number = match i32::from_le_bytes(bytes) {
            0 => 1,
            number => number,
        };
        let failed = |error: std::io::Error| {
            CopyCheckError::ordinary(format!("write {}: {error}", self.file.display()))
        };
        let mut file = broca_owner_only::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&self.file)
            .map_err(failed)?;
        file.write_all(number.to_string().as_bytes())
            .and_then(|()| broca_session_store::durable::sync(&file))
            .map_err(failed)?;
        conn.pragma_update(None, "application_id", number)
            .map_err(|error| {
                CopyCheckError::sqlite(format!("write the database's copy number: {error}"), &error)
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_database_from_before_the_newest_number_is_an_older_copy() {
        let root =
            broca_test_support::scratch_root().join(format!("older-copy-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        broca_owner_only::create_dir_all(&root).unwrap();
        let path = root.join("numbered.db");
        let copy = root.join("copy");
        let open = || crate::open_sqlite_writer(&path, Default::default()).unwrap();
        let older = || CopyNumber::of(&path).is_older_copy(&open()).unwrap();
        let renew = || CopyNumber::of(&path).renew(&open());

        open().execute_batch("CREATE TABLE t(x)").unwrap();
        assert!(!older(), "a database from before the numbers");
        std::fs::copy(&path, &copy).unwrap();
        renew().unwrap();
        assert!(!older());
        for renewed_since in [false, true] {
            if renewed_since {
                renew().unwrap();
            }
            std::fs::copy(&path, root.join("newest")).unwrap();
            std::fs::copy(&copy, &path).unwrap();
            assert!(older(), "renewed since the first number: {renewed_since}");
            std::fs::copy(root.join("newest"), &path).unwrap();
            std::fs::copy(&path, &copy).unwrap();
            assert!(!older());
        }
        std::fs::write(root.join("numbered.copy-number"), "12").unwrap();
        assert!(older(), "the file has another number");
        std::fs::remove_file(root.join("numbered.copy-number")).unwrap();
        assert!(older(), "the file is gone");
        renew().unwrap();
        assert!(!older());
        std::fs::remove_dir_all(root).unwrap();
    }
}

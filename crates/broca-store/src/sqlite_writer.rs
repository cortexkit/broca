use std::path::Path;

use rusqlite::{Connection, OpenFlags};

#[derive(Clone, Copy)]
pub(crate) enum SqliteDamage {
    Corrupt,
    NotADatabase,
}

impl SqliteDamage {
    pub(crate) fn from_error(error: &rusqlite::Error) -> Option<Self> {
        use rusqlite::ErrorCode;
        let rusqlite::Error::SqliteFailure(error, _) = error else {
            return None;
        };
        match error.code {
            ErrorCode::DatabaseCorrupt => Some(Self::Corrupt),
            ErrorCode::NotADatabase => Some(Self::NotADatabase),
            _ => None,
        }
    }

    /// Fixed SQLite wording recognized by the failed-start recovery, without SQLite's detail.
    pub(crate) fn message(self) -> &'static str {
        match self {
            Self::Corrupt => "database disk image is malformed",
            Self::NotADatabase => "file is not a database",
        }
    }
}

/// Open a file-backed SQLite state writer. The caller still chooses whether to create the
/// database and configures its journal mode and synchronous level.
pub fn open_sqlite_writer(path: &Path, flags: OpenFlags) -> rusqlite::Result<Connection> {
    let conn = Connection::open_with_flags(path, flags)?;
    #[cfg(target_os = "macos")]
    {
        // On macOS, fsync alone can leave a successful commit in the drive's volatile cache.
        conn.pragma_update(None, "fullfsync", true)?;
        conn.pragma_update(None, "checkpoint_fullfsync", true)?;
    }
    Ok(conn)
}

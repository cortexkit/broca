use std::path::Path;

use rusqlite::{Connection, OpenFlags};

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

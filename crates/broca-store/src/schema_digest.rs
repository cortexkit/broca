//! Ties each database's schema number to its schema. A schema that changes without its number
//! would let `ck upgrade --undo` put back a program beside a database it can't read, because
//! `ck` copies a database only before an upgrade that changes its number.

use rusqlite::Connection;
use sha2::{Digest, Sha256};

/// The SHA-256 of the SQL of every table, index, trigger and view in `conn`, by name. Runs of
/// whitespace count as one space, so reformatting a statement changes nothing.
pub fn schema_digest(conn: &Connection) -> String {
    let mut query = conn
        .prepare(
            // SQLite's own tables (`sqlite_sequence`) and automatic indexes are left out: their
            // text is SQLite's to change.
            "SELECT sql FROM sqlite_master WHERE sql IS NOT NULL AND name NOT GLOB 'sqlite_*' \
             ORDER BY type, name",
        )
        .unwrap();
    let statements: Vec<String> = query
        .query_map([], |row| row.get::<_, String>(0))
        .unwrap()
        .map(|sql| {
            sql.unwrap()
                .split_whitespace()
                .collect::<Vec<_>>()
                .join(" ")
        })
        .collect();
    assert!(!statements.is_empty(), "the database has no schema");
    format!("{:x}", Sha256::digest(statements.join("\n")))
}

/// Fails, saying what to do, unless the schema in `conn`, a fresh database named `store`, has
/// the digest `recorded` beside its schema number.
pub fn assert_recorded(conn: &Connection, store: &str, recorded: &str) {
    let found = schema_digest(conn);
    assert_eq!(
        found, recorded,
        "The schema of {store} changed. Raise its schema number by one, unless it was already \
         raised since the last public release. Then set the same number for {store} under \
         `stores` in release-manifest.json, and record the new digest {found} beside the number."
    );
}

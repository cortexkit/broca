//! The requests to `session.stop_all`: the turn each one was about, and its answer once it has one.
//!
//! A repeat of an answered request gets that answer. One without an answer may go on only while the
//! turn it was about is still the session's latest: otherwise it would end a turn that began after
//! the person pressed "stop".
//!
//! The rows are no records of the session: an older broca refuses to read a session with a record it
//! doesn't know, but goes on with a database that has one more table. They hold only for this
//! database. Where a row is lost, with a damaged database or because the chat moved to another
//! computer, a repeat counts as a new request and can end work that began later.

use rusqlite::{params, Connection, OptionalExtension};

use crate::{sqlite_integer, SqliteStore, StoreError};

/// How long a request is kept. Whoever repeats a request does so within minutes, or after the
/// restart of an app or a computer.
pub const STOP_ALL_RETENTION_MS: u64 = 30 * 24 * 60 * 60 * 1000;

pub(crate) fn init_schema(conn: &Connection) -> Result<(), rusqlite::Error> {
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS stop_all_reply (
            address TEXT NOT NULL, request_id TEXT NOT NULL,
            turn TEXT NOT NULL, reply TEXT, at_ms INTEGER NOT NULL,
            PRIMARY KEY (address, request_id)
         ) WITHOUT ROWID;",
    )
}

/// A request as it is kept.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StopAllRequest {
    /// The name of the turn it is about.
    pub turn: String,
    /// Its answer as JSON, once it has one.
    pub reply: Option<String>,
}

impl SqliteStore {
    /// The request `request_id` to the session at `address`, or `None` when it isn't recorded.
    pub fn stop_all_request(
        &self,
        address: &str,
        request_id: &str,
    ) -> Result<Option<StopAllRequest>, StoreError> {
        let conn = crate::lock_connection(&self.conn)?;
        Ok(conn
            .query_row(
                "SELECT turn, reply FROM stop_all_reply WHERE address=?1 AND request_id=?2",
                params![address, request_id],
                |row| {
                    Ok(StopAllRequest {
                        turn: row.get(0)?,
                        reply: row.get(1)?,
                    })
                },
            )
            .optional()?)
    }

    /// Records that the request `request_id` is about `turn`, unless it was recorded before, and
    /// returns the turn it is about.
    pub fn begin_stop_all(
        &self,
        address: &str,
        request_id: &str,
        turn: &str,
        now_ms: u64,
    ) -> Result<String, StoreError> {
        let conn = crate::lock_connection(&self.conn)?;
        conn.execute(
            "INSERT INTO stop_all_reply(address,request_id,turn,at_ms) VALUES(?1,?2,?3,?4)
             ON CONFLICT(address,request_id) DO NOTHING",
            params![address, request_id, turn, sqlite_integer(now_ms)?],
        )?;
        Ok(conn.query_row(
            "SELECT turn FROM stop_all_reply WHERE address=?1 AND request_id=?2",
            params![address, request_id],
            |row| row.get(0),
        )?)
    }

    /// Keeps `reply` as the answer to a request that was begun. The first answer stays. Returns
    /// whether it was kept: not when the session was deleted meanwhile, with its requests.
    pub fn keep_stop_all_reply(
        &self,
        address: &str,
        request_id: &str,
        reply: &str,
    ) -> Result<bool, StoreError> {
        let conn = crate::lock_connection(&self.conn)?;
        let kept = conn.execute(
            "UPDATE stop_all_reply SET reply=?3
             WHERE address=?1 AND request_id=?2 AND reply IS NULL",
            params![address, request_id, reply],
        )?;
        Ok(kept == 1)
    }

    /// Deletes the requests older than [`STOP_ALL_RETENTION_MS`]; returns how many there were.
    pub fn prune_stop_all_replies(&self, now_ms: u64) -> Result<usize, StoreError> {
        let cutoff = sqlite_integer(now_ms.saturating_sub(STOP_ALL_RETENTION_MS))?;
        let conn = crate::lock_connection(&self.conn)?;
        Ok(conn.execute("DELETE FROM stop_all_reply WHERE at_ms<?1", [cutoff])?)
    }

    /// Deletes the requests to the session at `address`, which is being deleted. The caller holds the
    /// session's lease: a session created there afterwards has requests of its own.
    pub fn forget_stop_all_replies(&self, address: &str) -> Result<usize, StoreError> {
        let conn = crate::lock_connection(&self.conn)?;
        Ok(conn.execute("DELETE FROM stop_all_reply WHERE address=?1", [address])?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_request_keeps_its_first_turn_and_its_first_answer() {
        let store = SqliteStore::open_in_memory().unwrap();
        let read = |address, request| {
            let request = store.stop_all_request(address, request).unwrap();
            request.map(|request| (request.turn, request.reply))
        };
        let begin =
            |address, request, turn| store.begin_stop_all(address, request, turn, 10).unwrap();
        assert!(!store.keep_stop_all_reply("a", "r1", "early").unwrap());
        assert_eq!(begin("a", "r1", "one"), "one");
        assert_eq!(read("a", "r1"), Some(("one".into(), None)));
        assert_eq!(begin("a", "r1", "two"), "one");
        assert!(store.keep_stop_all_reply("a", "r1", "first").unwrap());
        assert!(!store.keep_stop_all_reply("a", "r1", "second").unwrap());
        assert_eq!(read("a", "r1"), Some(("one".into(), Some("first".into()))));
        assert_eq!(read("b", "r1"), None, "a request id belongs to one session");
        assert_eq!(begin("b", "r1", "other"), "other");
    }

    #[test]
    fn a_request_goes_after_thirty_days_or_with_its_session() {
        let store = SqliteStore::open_in_memory().unwrap();
        let begin = |address, request, now| {
            store.begin_stop_all(address, request, "turn", now).unwrap();
            store
                .keep_stop_all_reply(address, request, "answer")
                .unwrap();
        };
        let kept = |address, request| store.stop_all_request(address, request).unwrap().is_some();
        begin("a", "old", 1_000);
        begin("a", "new", 1_001);
        begin("b", "new", 1_001);
        let removed = store.prune_stop_all_replies(1_001 + STOP_ALL_RETENTION_MS);
        assert_eq!(removed.unwrap(), 1);
        assert!(!kept("a", "old"));
        assert!(kept("a", "new"));

        assert_eq!(store.forget_stop_all_replies("a").unwrap(), 1);
        assert!(!kept("a", "new"));
        assert!(kept("b", "new"));
    }

    /// A database of an earlier version gets the table when it is opened, and one that has it
    /// still opens where only the other tables are known.
    #[test]
    fn the_table_is_added_to_an_earlier_database_and_changes_no_other() {
        let path = broca_test_support::scratch_root()
            .join(format!("stop-all-added-{}.db", std::process::id()));
        let _ = std::fs::remove_file(&path);
        drop(SqliteStore::open(&path).unwrap());
        let tables = |conn: &Connection| -> Vec<(String, String)> {
            conn.prepare(
                "SELECT name, sql FROM sqlite_master WHERE sql IS NOT NULL
                 AND name<>'stop_all_reply' ORDER BY name",
            )
            .unwrap()
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
        };
        let before = {
            let conn = crate::open_sqlite_writer(&path, rusqlite::OpenFlags::default()).unwrap();
            conn.execute_batch("DROP TABLE stop_all_reply; PRAGMA user_version=1;")
                .unwrap();
            tables(&conn)
        };
        let store = SqliteStore::open(&path).unwrap();
        store.begin_stop_all("a", "r1", "turn", 1).unwrap();
        store.keep_stop_all_reply("a", "r1", "kept").unwrap();
        assert_eq!(tables(&store.conn.lock().unwrap()), before);
        drop(store);
        let store = SqliteStore::open(&path).unwrap();
        assert_eq!(
            store.stop_all_request("a", "r1").unwrap().unwrap().reply,
            Some("kept".into())
        );
    }
}

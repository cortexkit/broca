use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, Write};
use std::path::Path;

use rusqlite::{Connection, OpenFlags};

#[derive(Debug)]
pub(super) struct Hold {
    pub id: String,
    pub released_at_ms: Option<i64>,
    pub grants: Vec<(String, Option<i64>)>,
}

pub(super) fn holds(db: &Path, run: &str) -> rusqlite::Result<Vec<Hold>> {
    let db = open(db)?;
    let mut statement = db.prepare(
        "SELECT request_id, hold_id, released_at_ms FROM budget_hold
         WHERE request_id = ?1 OR request_id GLOB (?1 || ':*') ORDER BY request_id",
    )?;
    let mut increments = db.prepare(
        "SELECT request_id, estimated_nanos FROM budget_increment WHERE hold_request_id = ?1
         ORDER BY granted_at_ms, request_id",
    )?;
    let mut result = Vec::new();
    for row in statement.query_map([run], |row| {
        Ok((row.get::<_, String>(0)?, row.get(1)?, row.get(2)?))
    })? {
        let (placement, id, released_at_ms) = row?;
        let grants = increments
            .query_map([placement], |row| Ok((row.get(0)?, row.get(1)?)))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        result.push(Hold {
            id,
            released_at_ms,
            grants,
        });
    }
    Ok(result)
}

pub(super) fn card_count(db: &Path) -> rusqlite::Result<i64> {
    open(db)?.query_row("SELECT count(*) FROM budget_card", [], |row| row.get(0))
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Card {
    pub id: String,
    pub request_id: String,
    pub state: String,
    pub sent_state: String,
    pub elicitation_id: Option<String>,
    pub answered_at_ms: Option<i64>,
}

pub(super) fn cards(db: &Path) -> rusqlite::Result<Vec<Card>> {
    let db = open(db)?;
    let mut statement = db.prepare(
        "SELECT card_id, request_id, state, sent_state, elicitation_id, answered_at_ms
         FROM budget_card ORDER BY created_at_ms",
    )?;
    let cards = statement.query_map([], |row| {
        Ok(Card {
            id: row.get(0)?,
            request_id: row.get(1)?,
            state: row.get(2)?,
            sent_state: row.get(3)?,
            elicitation_id: row.get(4)?,
            answered_at_ms: row.get(5)?,
        })
    })?;
    cards.collect()
}

pub(super) fn approval_state(db: &Path, id: &str) -> rusqlite::Result<String> {
    open(db)?.query_row(
        "SELECT state FROM elicitation_records WHERE elicitation_id = ?1",
        [id],
        |row| row.get(0),
    )
}

pub(super) fn pending_approvals(db: &Path) -> rusqlite::Result<Vec<String>> {
    let db = open(db)?;
    let mut statement = db.prepare(
        "SELECT elicitation_id FROM elicitation_records WHERE state = 'pending' ORDER BY elicitation_id",
    )?;
    let ids = statement.query_map([], |row| row.get(0))?;
    ids.collect()
}

pub(super) fn hold_count(db: &Path) -> rusqlite::Result<i64> {
    open(db)?.query_row("SELECT count(*) FROM budget_hold", [], |row| row.get(0))
}

pub(super) fn has_usage(db: &Path, run: &str) -> rusqlite::Result<bool> {
    open(db)?.query_row(
        "SELECT EXISTS(SELECT 1 FROM usage_event WHERE producer = 'broca' AND run_ref = ?1)",
        [run],
        |row| row.get(0),
    )
}

pub(super) fn hold_keys(db: &Path) -> rusqlite::Result<Vec<String>> {
    let db = open(db)?;
    let mut statement = db.prepare("SELECT request_id FROM budget_hold ORDER BY request_id")?;
    let keys = statement.query_map([], |row| row.get(0))?.collect();
    keys
}

pub(super) fn export_facts(db: &Path) -> rusqlite::Result<Vec<String>> {
    let db = open(db)?;
    let mut statement = db.prepare(
        "SELECT CAST(segment_json AS TEXT) FROM export_facts ORDER BY export_seq LIMIT 16",
    )?;
    let facts = statement.query_map([], |row| row.get(0))?.collect();
    facts
}

fn open(db: &Path) -> rusqlite::Result<Connection> {
    Connection::open_with_flags(db, OpenFlags::SQLITE_OPEN_READ_ONLY)
}

pub(super) fn damage(db: &Path, backup: &Path) {
    let wal = db.with_extension("db-wal");
    assert!(
        fs::metadata(&wal).map_or(true, |meta| meta.len() == 0),
        "stopped ledger still has a WAL: {wal:?}"
    );
    fs::copy(db, backup).unwrap();
    let mut file = OpenOptions::new().read(true).write(true).open(db).unwrap();
    let mut header = [0; 18];
    file.read_exact(&mut header).unwrap();
    assert_eq!(&header[..16], b"SQLite format 3\0");
    let page_size = match u16::from_be_bytes([header[16], header[17]]) {
        1 => 65536,
        size => usize::from(size),
    };
    assert!((512..=65536).contains(&page_size) && page_size.is_power_of_two());
    file.rewind().unwrap();
    file.write_all(&vec![0; page_size]).unwrap();
    file.sync_all().unwrap();
}

pub(super) fn restore(db: &Path, backup: &Path) {
    for suffix in ["db-wal", "db-shm"] {
        match fs::remove_file(db.with_extension(suffix)) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => panic!("remove stopped ledger's {suffix}: {error}"),
        }
    }
    fs::copy(backup, db).unwrap();
    File::open(db).unwrap().sync_all().unwrap();
}

use super::stored::{Stored, StoredSessions};
use super::{batches::write_batch, insert, MigrationWriteStats};
use crate::StoreError;
use rusqlite::Connection;
use std::time::Instant;

#[derive(Debug, Default)]
pub struct CensusCounts {
    pub addresses: u64,
    pub resumed: u64,
    pub not_represented: u64,
    /// Addresses whose session head could not be read, never evidence that a session is absent.
    pub unreadable: u64,
    pub bytes_read: u64,
    pub elapsed_ms: u128,
    pub complete: bool,
    pub writes: MigrationWriteStats,
}

enum Action {
    Begin(String),
    Candidate(String, broca_protocol::BindIdentity),
    Covered(String),
    Unreadable(String, String),
}

#[cfg(test)]
type AfterReadHook = Box<dyn FnOnce()>;

#[cfg(test)]
thread_local! {
    pub(super) static AFTER_READ_HOOK: std::cell::RefCell<Option<AfterReadHook>> = const { std::cell::RefCell::new(None) };
}

pub(super) fn pending_unreadable_count(conn: &Connection) -> Result<u64, StoreError> {
    Ok(conn.query_row(
        "SELECT count(*) FROM agent_data_census_unreadable u
         JOIN agent_data_census c ON c.address=u.address WHERE c.covered=0",
        [],
        |row| crate::read_u64(row, 0),
    )?)
}

fn pace_duration(elapsed: std::time::Duration, enabled: bool) {
    if enabled {
        std::thread::sleep(elapsed.saturating_mul(3));
    }
    std::thread::yield_now();
}

pub(super) fn run(
    conn: &mut Connection,
    sessions: &StoredSessions,
    limit: Option<usize>,
    paced: bool,
) -> Result<CensusCounts, StoreError> {
    let start = Instant::now();
    let mut counts = CensusCounts::default();
    let done: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM agent_data_census_done)
         AND NOT EXISTS(SELECT 1 FROM agent_data_census WHERE covered=0)",
        [],
        |row| row.get(0),
    )?;
    if done {
        counts.complete = true;
        return Ok(counts);
    }
    let work = Instant::now();
    let addresses = sessions.addresses().map_err(|_| {
        StoreError::InconsistentSnapshot("cannot list stored sessions for session-ref census")
    })?;
    let discovery_work = work.elapsed();
    let queue: Vec<_> = addresses.iter().collect();
    let mut queued = 0;
    while queued < queue.len() {
        queued += write_batch(
            conn,
            &queue[queued..],
            &mut counts.writes,
            paced,
            |tx, address| {
                // The folder may have been deleted and its rows retired after the listing.
                // Recheck with the writer lock so a stale listing can't queue it again.
                if sessions.folder_may_remain(address) {
                    tx.execute(
                        "INSERT OR IGNORE INTO agent_data_census(address) VALUES(?1)",
                        [address],
                    )?;
                }
                Ok(())
            },
            |_, _| Ok(()),
        )?;
    }
    pace_duration(discovery_work, paced);
    counts.addresses = addresses.len() as u64;
    counts.resumed = conn.query_row(
        "SELECT count(*) FROM agent_data_census WHERE covered=1",
        [],
        |row| crate::read_u64(row, 0),
    )?;
    let mut processed = 0;
    let mut retrying_unreadable = false;
    let mut cursor = String::new();
    let mut attempted = std::collections::BTreeSet::new();
    loop {
        let work = Instant::now();
        let todo = {
            let mut statement = conn.prepare(
                "SELECT address FROM agent_data_census c WHERE covered=0 AND address>?2
                 AND EXISTS(SELECT 1 FROM agent_data_census_unreadable u WHERE u.address=c.address)=?1
                 ORDER BY address LIMIT 128",
            )?;
            let rows = statement
                .query_map(rusqlite::params![retrying_unreadable, cursor], |row| {
                    row.get::<_, String>(0)
                })?
                .collect::<Result<Vec<_>, _>>()?;
            rows
        };
        if todo.is_empty() {
            if retrying_unreadable {
                break;
            }
            // Healthy addresses get coverage first, including on a limited restart.
            // Quarantined addresses are then retried once per pass, without claiming coverage.
            retrying_unreadable = true;
            cursor.clear();
            continue;
        }
        let mut actions = Vec::new();
        for address in todo {
            if limit.is_some_and(|limit| processed >= limit) {
                break;
            }
            cursor = address.clone();
            if !attempted.insert(address.clone()) {
                continue;
            }
            let represented: bool = conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM agent_data_session_ref WHERE address=?1)
                AND NOT EXISTS(SELECT 1 FROM agent_data_census_inflight WHERE address=?1)",
                [&address],
                |row| row.get(0),
            )?;
            if !represented {
                counts.not_represented += 1;
            }
            // An address this pass didn't list may still wait here from an earlier pass, or be
            // checked again because the index names nothing there. The listing succeeded, so
            // its folder was gone, and reading it now finds a session that came since. A
            // session moved in whose row the index couldn't take leaves the incomplete marker,
            // which outlives this pass and has the next one check the address again.
            match sessions.identity(&address) {
                Ok(Stored::Session { identity, bytes }) => {
                    counts.bytes_read += bytes;
                    if !represented {
                        // Persist an in-flight row before candidate insertion. After a crash, a
                        // partial ref row must not make resume skip this address; Covered
                        // removes the row after the candidate.
                        actions.push(Action::Begin(address.clone()));
                        actions.push(Action::Candidate(address.clone(), identity));
                    }
                }
                Ok(Stored::NoSession) => {}
                // The index already names this session, because an address belongs to one
                // identity only. A damaged head hides nothing here, and opening the session
                // reports the damage.
                Err(_) if represented => {}
                Err(unreadable) => {
                    let reason = unreadable.reason();
                    tracing::warn!(%address, %reason, "session-ref census quarantined an unreadable session; coverage remains incomplete");
                    actions.push(Action::Unreadable(address, reason));
                    processed += 1;
                    continue;
                }
            }
            actions.push(Action::Covered(address));
            processed += 1;
            std::thread::yield_now();
        }
        #[cfg(test)]
        if let Some(hook) = AFTER_READ_HOOK.with(|hook| hook.borrow_mut().take()) {
            hook();
        }
        let read_work = work.elapsed();
        let mut written = 0;
        while written < actions.len() {
            written += write_batch(
                conn,
                &actions[written..],
                &mut counts.writes,
                paced,
                |tx, action| {
                    match action {
                        Action::Begin(address) => {
                            tx.execute(
                                "INSERT OR IGNORE INTO agent_data_census_inflight(address)
                                 SELECT ?1 WHERE EXISTS(SELECT 1 FROM agent_data_census WHERE address=?1 AND covered=0)",
                                [address],
                            )?;
                        }
                        Action::Candidate(address, session) => {
                            // Retention removes pending and in-flight rows with the aliases.
                            // A head read before that commit must not put an alias back.
                            let pending: bool = tx.query_row(
                                "SELECT EXISTS(SELECT 1 FROM agent_data_census_inflight WHERE address=?1)",
                                [address],
                                |row| row.get(0),
                            )?;
                            if pending {
                                insert(tx, address, session)?;
                            }
                        }
                        Action::Covered(address) => {
                            tx.execute(
                                "UPDATE agent_data_census SET covered=1 WHERE address=?1",
                                [address],
                            )?;
                            tx.execute(
                                "DELETE FROM agent_data_census_inflight WHERE address=?1",
                                [address],
                            )?;
                            tx.execute(
                                "DELETE FROM agent_data_census_unreadable WHERE address=?1",
                                [address],
                            )?;
                        }
                        Action::Unreadable(address, reason) => {
                            // Another pass may have verified this address after our failed read.
                            // Its committed coverage wins over the older error observation.
                            tx.execute("DELETE FROM agent_data_census_unreadable WHERE address=?1
                                AND NOT EXISTS(SELECT 1 FROM agent_data_census WHERE address=?1 AND covered=0)", [address])?;
                            tx.execute("INSERT INTO agent_data_census_unreadable(address,reason)
                                SELECT ?1,?2 WHERE EXISTS(SELECT 1 FROM agent_data_census WHERE address=?1 AND covered=0)
                                ON CONFLICT(address) DO UPDATE SET reason=excluded.reason", rusqlite::params![address, reason])?;
                        }
                    }
                    Ok(())
                },
                |_, _| Ok(()),
            )?;
        }
        pace_duration(read_work, paced);
        if limit.is_some_and(|limit| processed >= limit) {
            counts.unreadable = pending_unreadable_count(conn)?;
            counts.elapsed_ms = start.elapsed().as_millis();
            return Ok(counts);
        }
    }
    // Publish the marker from the same writer snapshot as the pending/error
    // counts, so another pass cannot certify newly queued, uncovered work.
    write_batch(
        conn,
        &[()],
        &mut counts.writes,
        paced,
        |tx, _| {
            counts.unreadable = pending_unreadable_count(tx)?;
            let pending: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM agent_data_census WHERE covered=0)",
                [],
                |row| row.get(0),
            )?;
            counts.complete = !pending && counts.unreadable == 0;
            if counts.complete {
                tx.execute("INSERT OR IGNORE INTO agent_data_census_done VALUES(1)", [])?;
            } else {
                tx.execute("DELETE FROM agent_data_census_done", [])?;
            }
            Ok(())
        },
        |_, _| Ok(()),
    )?;
    counts.elapsed_ms = start.elapsed().as_millis();
    tracing::info!(
        addresses = counts.addresses,
        resumed = counts.resumed,
        bytes_read = counts.bytes_read,
        not_represented = counts.not_represented,
        unreadable = counts.unreadable,
        complete = counts.complete,
        elapsed_ms = counts.elapsed_ms,
        max_write_lock_us = counts.writes.max_lock_us,
        write_transactions = counts.writes.transactions,
        "session-ref census pass finished"
    );
    Ok(counts)
}

/// The addresses that an earlier pass has checked, and for which the index names no session. Often
/// there was only an empty folder at that time.
const CHECKED_AND_UNNAMED: &str = "covered=1 AND NOT EXISTS (SELECT 1 FROM agent_data_session_ref
    WHERE agent_data_session_ref.address=agent_data_census.address)";

/// Has the next pass list every stored session again and check each address for which the index
/// names none: the database is an older copy, and any of them can have got a session since.
pub(crate) fn begin_again(conn: &rusqlite::Connection) -> rusqlite::Result<()> {
    conn.execute("DELETE FROM agent_data_census_done", [])?;
    conn.execute(
        &format!("UPDATE agent_data_census SET covered=0 WHERE {CHECKED_AND_UNNAMED}"),
        [],
    )?;
    Ok(())
}

/// Runs the census (a pass that lists every stored session and records the rows the index
/// lacks) on its own SQLite connection, so an agent move looking up refs meanwhile reads the
/// index as incomplete instead of waiting on the serving connection's mutex.
pub fn migrate(
    db: &std::path::Path,
    sessions: &StoredSessions,
) -> Result<CensusCounts, StoreError> {
    let root = db.parent().unwrap_or_else(|| std::path::Path::new("."));
    let incomplete = broca_core::session_projection_incomplete(root).map_err(|_| {
        StoreError::InconsistentSnapshot("cannot inspect session-ref projection incomplete marker")
    })?;
    let repair = if incomplete {
        broca_core::ProjectionRepair::begin(root).map_err(|_| {
            StoreError::InconsistentSnapshot("cannot begin session-ref projection repair")
        })?
    } else {
        None
    };
    let mut conn = crate::open_sqlite_writer(db, rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE)?;
    crate::busy::configure_writer_connection(&mut conn)?;
    conn.pragma_update(None, "wal_autocheckpoint", 0)?;
    let mut writes = MigrationWriteStats::default();
    if incomplete {
        write_batch(
            &conn,
            &[()],
            &mut writes,
            true,
            |tx, _| {
                tx.execute("DELETE FROM agent_data_census_done", [])?;
                Ok(())
            },
            |_, _| Ok(()),
        )?;
        let reset = {
            let mut statement = conn.prepare(&format!(
                "SELECT address FROM agent_data_census WHERE {CHECKED_AND_UNNAMED}"
            ))?;
            let rows = statement
                .query_map([], |row| row.get::<_, String>(0))?
                .collect::<Result<Vec<_>, _>>()?;
            rows
        };
        let mut used = 0;
        while used < reset.len() {
            used += write_batch(
                &conn,
                &reset[used..],
                &mut writes,
                true,
                |tx, address| {
                    tx.execute(
                        "UPDATE agent_data_census SET covered=0 WHERE address=?1",
                        [address],
                    )?;
                    Ok(())
                },
                |_, _| Ok(()),
            )?;
        }
    }
    let mut counts = run(&mut conn, sessions, None, true)?;
    counts.writes.merge(writes);
    // Without a row for only the damaged heads, this pass has listed every folder and read every
    // head the index may have lost, so the lost write is made up for. The damaged addresses stay
    // uncovered, which keeps the index incomplete without the marker.
    let only_damaged =
        !counts.complete && matches!(super::discovery(&conn)?, super::Discovery::OnlyDamaged(_));
    if incomplete && (counts.complete || only_damaged) {
        let removed = match repair {
            Some(repair) => repair.finish().map_err(|_| {
                StoreError::InconsistentSnapshot(
                    "cannot durably remove session-ref projection incomplete marker",
                )
            })?,
            None => false,
        };
        counts.complete &= removed;
    }
    if broca_core::session_projection_incomplete(root).map_err(|_| {
        StoreError::InconsistentSnapshot("cannot inspect repaired session-ref projection marker")
    })? {
        counts.complete = false;
    }
    tracing::info!(
        write_transactions = counts.writes.transactions,
        max_write_lock_us = counts.writes.max_lock_us,
        max_batch_items = counts.writes.max_batch_items,
        complete = counts.complete,
        "session-ref migration finished"
    );
    Ok(counts)
}

pub fn census(
    conn: &mut Connection,
    sessions: &StoredSessions,
) -> Result<CensusCounts, StoreError> {
    run(conn, sessions, None, true)
}

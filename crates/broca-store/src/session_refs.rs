//! The session-ref index: which stored session each agent-data ref names, so an agent move
//! finds its sessions without reading every stored head. No session content is cached.
use crate::{SessionInventory, SqliteStore, StoreError};
use broca_core::agent_session_ref;
#[cfg(test)]
use broca_core::session_addr;
use broca_core::SessionRefIndex;
use broca_protocol::BindIdentity;
use rusqlite::params;
use rusqlite::Connection;
use rusqlite::OptionalExtension;
use std::collections::BTreeMap;

pub use broca_core::SessionRefs;

mod batches;
mod census;
mod forget;
mod stored;
mod write;
pub(crate) use batches::MigrationWriteStats;
pub(crate) use census::begin_again;
pub use census::{census, migrate, CensusCounts};
pub use stored::StoredSessions;
#[cfg(test)]
pub(super) use write::REF_WAIT_HOOK;
pub(crate) use write::{insert, CONNECTION_POISONED};

pub fn init_schema(conn: &Connection) -> Result<(), StoreError> {
    init_schema_measured(conn, &mut MigrationWriteStats::default())
}

fn init_schema_measured(
    conn: &Connection,
    stats: &mut MigrationWriteStats,
) -> Result<(), StoreError> {
    // Managed writers record the candidate and writer token in one transaction.
    // Unmanaged run writes instead retain pending identities until migration.
    let schema = [
        "CREATE TABLE IF NOT EXISTS agent_data_session_ref (
            session_ref TEXT PRIMARY KEY CHECK(length(session_ref)=32 AND session_ref NOT GLOB '*[^0-9a-f]*'),
            address TEXT NOT NULL, project_root TEXT NOT NULL, harness TEXT NOT NULL, session TEXT NOT NULL
         ) WITHOUT ROWID",
        "CREATE TABLE IF NOT EXISTS agent_data_session_ref_v2 (
            session_ref TEXT NOT NULL, address TEXT NOT NULL,
            PRIMARY KEY(session_ref,address)
         ) WITHOUT ROWID",
        "CREATE INDEX IF NOT EXISTS agent_data_session_address ON agent_data_session_ref(address)",
        "CREATE INDEX IF NOT EXISTS agent_data_session_address_v2 ON agent_data_session_ref_v2(address)",
        "CREATE TABLE IF NOT EXISTS agent_data_session_ref_v2_rule (id INTEGER PRIMARY KEY CHECK(id=1), probe TEXT NOT NULL, sessions INTEGER NOT NULL)",
        "CREATE TABLE IF NOT EXISTS agent_data_census (address TEXT PRIMARY KEY, covered INTEGER NOT NULL DEFAULT 0) WITHOUT ROWID",
        "CREATE INDEX IF NOT EXISTS agent_data_census_pending ON agent_data_census(address) WHERE covered=0",
        "CREATE TABLE IF NOT EXISTS agent_data_census_inflight (address TEXT PRIMARY KEY) WITHOUT ROWID",
        "CREATE TABLE IF NOT EXISTS agent_data_census_unreadable (address TEXT PRIMARY KEY, reason TEXT NOT NULL) WITHOUT ROWID",
        "CREATE TABLE IF NOT EXISTS agent_data_census_done (id INTEGER PRIMARY KEY CHECK(id=1))",
        crate::session_address::SCOPE_RESERVATION_SCHEMA,
    ];
    if !conn.is_autocommit() {
        // Store initialization already owns the schema transaction. Standalone
        // migration calls below retain their paced, short writer transactions.
        for sql in schema {
            conn.execute_batch(sql)?;
        }
        return rekey_v2(conn);
    }
    let mut used = 0;
    while used < schema.len() {
        used += batches::write_batch(
            conn,
            &schema[used..],
            stats,
            true,
            |tx, sql| {
                tx.execute_batch(sql)?;
                Ok(())
            },
            |_, _| Ok(()),
        )?;
    }
    rekey_v2(conn)
}

/// Rebuild external aliases at startup without changing stored log addresses.
/// Multiple addresses deliberately survive under one alias so resolution can
/// refuse a pair of harness/session names shared by different roots.
///
/// Every insert keeps the aliases current, so a rebuild is needed only when the rule deriving an
/// alias changed since the last one, or when sessions were added by a build that keeps no rule
/// (an older one, after a rollback). The table records the alias of a fixed identity under the
/// rule of the build that rebuilt, and how many sessions there were: a start that finds both
/// unchanged skips the walk.
fn rekey_v2(conn: &Connection) -> Result<(), StoreError> {
    let probe = agent_session_ref(&BindIdentity::new(
        "/alias-rule-probe",
        "alias-rule-probe",
        "alias-rule-probe",
    ));
    let sessions: i64 =
        conn.query_row("SELECT count(*) FROM agent_data_session_ref", [], |row| {
            row.get(0)
        })?;
    let recorded: Option<(String, i64)> = conn
        .query_row(
            "SELECT probe, sessions FROM agent_data_session_ref_v2_rule WHERE id=1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    if recorded == Some((probe.clone(), sessions)) {
        return Ok(());
    }
    let rows = conn
        .prepare("SELECT address,project_root,harness,session FROM agent_data_session_ref")?
        .query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                BindIdentity::new(
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                ),
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    for (address, session) in rows {
        write::insert_v2(conn, &address, &session)?;
    }
    conn.execute(
        "INSERT OR REPLACE INTO agent_data_session_ref_v2_rule(id,probe,sessions) VALUES(1,?1,?2)",
        params![probe, sessions],
    )?;
    Ok(())
}

pub(crate) fn projection_gap(root: Option<&std::path::Path>) -> Result<bool, StoreError> {
    root.map(broca_core::session_projection_incomplete)
        .transpose()
        .map(|exists| exists.unwrap_or(false))
        .map_err(|_| {
            StoreError::InconsistentSnapshot(
                "cannot inspect session-ref projection incomplete marker",
            )
        })
}

pub(crate) fn projection_complete(conn: &Connection) -> Result<bool, StoreError> {
    Ok(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM agent_data_census_done WHERE id=1)
         AND NOT EXISTS(SELECT 1 FROM agent_data_census WHERE covered=0)
         AND NOT EXISTS(SELECT 1 FROM agent_data_census_unreadable u
             JOIN agent_data_census c ON c.address=u.address WHERE c.covered=0)",
        [],
        |row| row.get(0),
    )?)
}

/// What the index can say about a session it doesn't name.
pub(crate) enum Discovery {
    /// Every stored session is in it.
    Complete,
    /// The sessions at these addresses are all it lacks: their heads are damaged, so nothing
    /// can name them.
    OnlyDamaged(std::collections::BTreeSet<String>),
    /// Some stored session may be missing.
    Unfinished,
}

/// How far discovery came, apart from the projection's gap marker. A census queues every folder
/// it lists before it reads the first head, so a damaged head's reason also shows that the
/// folders were listed.
pub(crate) fn discovery(conn: &Connection) -> Result<Discovery, StoreError> {
    if projection_complete(conn)? {
        return Ok(Discovery::Complete);
    }
    let mut statement = conn.prepare(
        "SELECT c.address, u.reason FROM agent_data_census c
         LEFT JOIN agent_data_census_unreadable u ON u.address=c.address WHERE c.covered=0",
    )?;
    let mut waiting = statement.query([])?;
    let mut damaged = std::collections::BTreeSet::new();
    while let Some(row) = waiting.next()? {
        let reason: Option<String> = row.get(1)?;
        if !reason.is_some_and(|reason| reason.starts_with(stored::DAMAGED_HEAD)) {
            return Ok(Discovery::Unfinished);
        }
        damaged.insert(row.get(0)?);
    }
    Ok(if damaged.is_empty() {
        Discovery::Unfinished
    } else {
        Discovery::OnlyDamaged(damaged)
    })
}

/// The sessions that `refs` name. A ref with more than one address is an error, and `ambiguous`
/// says which it is.
fn sessions_of<'a>(
    tx: &Connection,
    refs: &[&'a str],
    ambiguous: &mut Option<&'a str>,
) -> Result<BTreeMap<String, (String, BindIdentity)>, StoreError> {
    let mut sessions = BTreeMap::new();
    let mut statement = tx.prepare_cached(
        "SELECT DISTINCT address,project_root,harness,session FROM agent_data_session_ref
         WHERE session_ref=?1 OR address IN
           (SELECT address FROM agent_data_session_ref_v2 WHERE session_ref=?1)",
    )?;
    for &reference in refs {
        let entries = statement
            .query_map([reference], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    BindIdentity::new(
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                        row.get::<_, String>(3)?,
                    ),
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        if entries.len() > 1 {
            *ambiguous = Some(reference);
            return Err(StoreError::InconsistentSnapshot("session_ref_ambiguous"));
        }
        if let Some(entry) = entries.into_iter().next() {
            sessions.insert(reference.to_owned(), entry);
        }
    }
    Ok(sessions)
}

/// Removes the session at `address` from the index inside the caller's transaction, with the
/// alias `reference` and the scope that reserved the address.
pub(crate) fn remove(conn: &Connection, address: &str, reference: &str) -> Result<(), StoreError> {
    let removed = conn.execute(
        "DELETE FROM agent_data_session_ref WHERE address=?1",
        [address],
    )?;
    conn.execute(
        "DELETE FROM agent_data_session_ref_v2 WHERE session_ref=?1 AND address=?2",
        [reference, address],
    )?;
    conn.execute(
        "DELETE FROM session_scope_reservation WHERE address=?1",
        [address],
    )?;
    removed_sessions(conn, removed)
}

fn removed_sessions(conn: &Connection, removed: usize) -> Result<(), StoreError> {
    // A start that finds another count than this one derives every alias again.
    if removed != 0 && write::has_rule_table(conn)? {
        conn.execute(
            "UPDATE agent_data_session_ref_v2_rule SET sessions=sessions-?1 WHERE id=1",
            params![removed as i64],
        )?;
    }
    Ok(())
}

impl SessionInventory {
    /// The indexed identity, if one still exists. More than one identity is not proof of either
    /// one.
    pub fn identity_at(&self, address: &str) -> Result<Option<BindIdentity>, StoreError> {
        let conn = crate::lock_connection(&self.conn)?;
        let mut statement = conn.prepare_cached(
            "SELECT project_root,harness,session FROM agent_data_session_ref WHERE address=?1 LIMIT 2",
        )?;
        let mut rows = statement.query([address])?;
        let Some(row) = rows.next()? else {
            return Ok(None);
        };
        let identity = BindIdentity::new(
            row.get::<_, String>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, String>(2)?,
        );
        if rows.next()?.is_some() {
            return Err(StoreError::InconsistentSnapshot(
                "multiple identities at the same address",
            ));
        }
        Ok(Some(identity))
    }

    /// Retires the address's identity, including aliases made by older alias rules. The caller
    /// holds the session lease and has proved that its files are gone. Its expiry marker stays
    /// until this transaction commits, so a failed write can be retried.
    pub fn forget_address(
        &self,
        address: &str,
        key: &BindIdentity,
        runs: Option<&std::collections::HashSet<String>>,
    ) -> Result<bool, StoreError> {
        let mut conn = crate::lock_connection(&self.conn)?;
        // Check the pending outboxes in a read snapshot. If another writer commits meanwhile,
        // upgrading the snapshot to a writer fails and the marker stays for the next pass.
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Deferred)?;
        let other_identity: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM agent_data_session_ref WHERE address=?1
               AND (project_root<>?2 OR harness<>?3 OR session<>?4))",
            rusqlite::params![
                address,
                key.project_root.to_string_lossy(),
                key.harness,
                key.session
            ],
            |row| row.get(0),
        )?;
        if other_identity {
            return Err(StoreError::InconsistentSnapshot(
                "expiry and inventory name different sessions at one address",
            ));
        }
        if forget::outbox_names(&tx, address, key, runs)? {
            return Ok(false);
        }
        let removed = tx.execute(
            "DELETE FROM agent_data_session_ref WHERE address=?1",
            [address],
        )?;
        tx.execute(
            "DELETE FROM agent_data_session_ref_v2 WHERE address=?1",
            [address],
        )?;
        tx.execute(
            "DELETE FROM session_scope_reservation WHERE address=?1",
            [address],
        )?;
        tx.execute("DELETE FROM agent_data_census WHERE address=?1", [address])?;
        tx.execute(
            "DELETE FROM agent_data_census_inflight WHERE address=?1",
            [address],
        )?;
        tx.execute(
            "DELETE FROM agent_data_census_unreadable WHERE address=?1",
            [address],
        )?;
        removed_sessions(&tx, removed)?;
        tx.commit()?;
        Ok(true)
    }

    /// Missing refs are absent only in a complete projection snapshot. An unfinished census
    /// and database failures never prove absence. A ref with several addresses names the one its
    /// session is stored at, when exactly one is, and the others go.
    pub fn session_refs<'a>(
        &self,
        refs: impl Iterator<Item = &'a str>,
    ) -> Result<SessionRefs, StoreError> {
        let refs: Vec<&str> = refs.collect();
        loop {
            let mut ambiguous = None;
            let found = self.read_session_refs(|tx| sessions_of(tx, &refs, &mut ambiguous));
            match ambiguous {
                Some(reference) if self.keep_only_stored(reference)? => {}
                _ => return found,
            }
        }
    }

    fn keep_only_stored(&self, reference: &str) -> Result<bool, StoreError> {
        let mut conn = crate::lock_connection(&self.conn)?;
        let root = conn
            .path()
            .and_then(|path| std::path::Path::new(path).parent())
            .map(std::path::Path::to_path_buf);
        match root {
            Some(root) => {
                crate::session_address::several::keep_only_stored(&mut conn, &root, reference)
            }
            None => Ok(false),
        }
    }

    /// Scan only the compact bind inventory, never the much larger run history.
    /// The limit bounds candidate decoding; callers must refuse a full result page.
    pub fn session_refs_named(&self, name: &str, limit: u32) -> Result<SessionRefs, StoreError> {
        self.read_session_refs(|tx| {
            let mut statement = tx.prepare_cached(
                "SELECT session_ref,address,project_root,harness,session FROM agent_data_session_ref WHERE session=?1 LIMIT ?2",
            )?;
            let rows = statement.query_map(rusqlite::params![name, limit], |row| {
                Ok((row.get::<_, String>(0)?, (row.get::<_, String>(1)?, BindIdentity::new(
                    row.get::<_, String>(2)?, row.get::<_, String>(3)?, row.get::<_, String>(4)?,
                ))))
            })?;
            rows.collect::<Result<BTreeMap<_, _>, _>>().map_err(StoreError::from)
        })
    }

    fn read_session_refs(
        &self,
        select: impl FnOnce(&Connection) -> Result<BTreeMap<String, (String, BindIdentity)>, StoreError>,
    ) -> Result<SessionRefs, StoreError> {
        let ((sessions, unreadable, only_damaged), complete) = self.read_inventory(|tx| {
            let sessions = select(tx)?;
            Ok(match discovery(tx)? {
                Discovery::Complete => (sessions, 0, false),
                Discovery::OnlyDamaged(damaged) => (sessions, damaged.len() as u64, true),
                Discovery::Unfinished => (sessions, census::pending_unreadable_count(tx)?, false),
            })
        })?;
        Ok(SessionRefs {
            sessions,
            complete,
            unreadable,
            only_damaged,
        })
    }

    fn read_inventory<T>(
        &self,
        select: impl FnOnce(&Connection) -> Result<T, StoreError>,
    ) -> Result<(T, bool), StoreError> {
        let mut conn = crate::lock_connection(&self.conn)?;
        let root = conn
            .path()
            .map(std::path::Path::new)
            .and_then(std::path::Path::parent)
            .map(std::path::Path::to_path_buf);
        let gap = || projection_gap(root.as_deref());
        let was_incomplete = gap()?;
        let tx = conn.transaction()?;
        let complete = projection_complete(&tx)?;
        let sessions = select(&tx)?;
        tx.commit()?;
        Ok((sessions, complete && !was_incomplete && !gap()?))
    }
}

impl SqliteStore {
    pub fn session_refs<'a>(
        &self,
        refs: impl Iterator<Item = &'a str>,
    ) -> Result<SessionRefs, StoreError> {
        SessionInventory::shared(&self.conn).session_refs(refs)
    }

    pub fn session_refs_named(&self, name: &str, limit: u32) -> Result<SessionRefs, StoreError> {
        SessionInventory::shared(&self.conn).session_refs_named(name, limit)
    }
}

impl SessionRefIndex for SqliteStore {
    fn record_session(&self, address: &str, session: &BindIdentity) -> Result<(), String> {
        SessionInventory::shared(&self.conn).record_session(address, session)
    }
}

#[cfg(test)]
mod contention_tests;
#[cfg(test)]
mod forget_tests;
#[cfg(test)]
mod tests;

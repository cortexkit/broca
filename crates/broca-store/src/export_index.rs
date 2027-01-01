//! SQLite usage export index: the usage facts a metering module (Astrocyte) reads.
//!
//! A run's facts are inserted only after its end is durable in the session's records. The
//! session actor then records the run billed in the session; the two writes can't share a
//! transaction, as the session store and SQLite are separate stores. The session keeps the
//! run owed until its billed record lands, so a crash between them bills the run again, and
//! `fact_id` makes that insert change nothing.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use broca_core::billing::BillingRecord;
use broca_core::{
    compute_segments_for_run, ExportCursor, ExportError, ExportFact, ExportIndex, ExportPage,
    SpendSegment,
};
use broca_protocol::RunId;
use rusqlite::{Connection, OptionalExtension};

use super::SqliteStore;

/// A connection to the usage-export tables in run-index.db: export_meta, export_facts
/// and export_imported_runs.
/// Source identity and high-water getters retain the legacy open-time cache semantics.
pub struct ExportStore {
    conn: Arc<Mutex<Connection>>,
    export_high_water: AtomicU64,
    export_source_instance_id: String,
    export_source_epoch: u64,
}

#[derive(Debug, PartialEq, Eq)]
pub enum SystemOneFactEmission {
    Inserted,
    AlreadyPresent,
    ConflictingBytes,
}

impl ExportStore {
    pub(crate) fn from_shared(conn: Arc<Mutex<Connection>>, source: (String, u64, u64)) -> Self {
        Self {
            conn,
            export_source_instance_id: source.0,
            export_source_epoch: source.1,
            export_high_water: AtomicU64::new(source.2),
        }
    }
}

pub(crate) fn init_schema(conn: &Connection) -> Result<(String, u64, u64), rusqlite::Error> {
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS export_meta (
             id                  INTEGER PRIMARY KEY CHECK (id = 1),
             source_epoch       INTEGER NOT NULL DEFAULT 1,
             source_instance_id TEXT NOT NULL,
             high_water         INTEGER NOT NULL DEFAULT 0
         );
         CREATE TABLE IF NOT EXISTS export_facts (
             export_seq   INTEGER PRIMARY KEY AUTOINCREMENT,
             fact_id      TEXT NOT NULL UNIQUE,
             run_id       TEXT NOT NULL,
             segment_json TEXT NOT NULL
         );
         CREATE TABLE IF NOT EXISTS export_imported_runs (
             session TEXT NOT NULL,
             run_id  TEXT NOT NULL,
             cut_id  TEXT NOT NULL,
             PRIMARY KEY (session, run_id, cut_id)
         );",
    )?;
    // Older deployments wrote per-step projections that consumers now read from WALs.
    // Remove this once no deployment could still carry the table. Rolling back to v0.3.125 or v0.3.126
    // recreates it empty on open, which is harmless.
    conn.execute_batch("DROP TABLE IF EXISTS export_steps;")?;

    // Reopening an already-migrated database finds no session column and skips the ALTER.
    let has_session_column = {
        let mut statement = conn.prepare("PRAGMA table_info(export_facts)")?;
        let columns = statement.query_map([], |row| row.get::<_, String>(1))?;
        columns
            .collect::<Result<Vec<_>, _>>()?
            .iter()
            .any(|column| column == "session")
    };
    if has_session_column {
        // The complete session remains inside segment_json; this removes only its duplicate copy.
        conn.execute("ALTER TABLE export_facts DROP COLUMN session", [])?;
    }

    // Older schemas added a second fact_id index even though UNIQUE already owns one.
    // Drop only that named index on open; the uniqueness constraint remains authoritative.
    conn.execute_batch(
        "DROP INDEX IF EXISTS export_facts_fact_id;
         CREATE INDEX IF NOT EXISTS export_facts_run_id ON export_facts(run_id);",
    )?;

    let source_instance_id = conn
        .query_row(
            "SELECT source_instance_id FROM export_meta WHERE id=1",
            [],
            |row| row.get::<_, String>(0),
        )
        .optional()?;
    if source_instance_id.is_none() {
        conn.execute(
            "INSERT INTO export_meta (id, source_epoch, source_instance_id, high_water)
             VALUES (1, 1, ?1, 0)",
            [mint_source_instance_id()],
        )?;
    }
    conn.query_row(
        "SELECT source_instance_id, source_epoch, high_water FROM export_meta WHERE id=1",
        [],
        read_export_meta,
    )
}

/// Has the next usage fact numbered behind every fact that the database, an older copy, lost: from
/// the present time in milliseconds on. A thousand facts a second are never written, so the lost
/// ones stay below, also those from after an earlier return of the same copy. `export_seq` is
/// documented as increasing and not dense, so readers take the gap as it is.
pub(crate) fn skip_lost_facts(conn: &Connection, now_ms: i64) -> rusqlite::Result<()> {
    // SQLite keeps the highest number that `AUTOINCREMENT` gave out here, once there was one.
    let moved = conn.execute(
        "UPDATE sqlite_sequence SET seq = MAX(seq, ?1) WHERE name = 'export_facts'",
        [now_ms],
    )?;
    if moved == 0 {
        conn.execute(
            "INSERT INTO sqlite_sequence (name, seq) VALUES ('export_facts', ?1)",
            [now_ms],
        )?;
    }
    Ok(())
}

pub(crate) fn read_export_meta(row: &rusqlite::Row<'_>) -> rusqlite::Result<(String, u64, u64)> {
    Ok((
        row.get(0)?,
        crate::read_u64(row, 1)?,
        crate::read_u64(row, 2)?,
    ))
}

fn mint_source_instance_id() -> String {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |duration| duration.as_nanos() as u64);
    let counter = COUNTER.fetch_add(1, Ordering::Relaxed);
    let high = nanos ^ counter.rotate_left(17);
    let low =
        (u64::from(std::process::id()) << 32) ^ nanos.rotate_left(29) ^ counter.rotate_left(41);
    format!(
        "{:08x}-{:04x}-4{:03x}-8{:03x}-{:012x}",
        high >> 32,
        (high >> 16) & 0xffff,
        high & 0x0fff,
        (low >> 48) & 0x0fff,
        low & 0xffffffffffff,
    )
}

fn storage(error: impl std::fmt::Display) -> ExportError {
    ExportError::Storage(error.to_string())
}

fn i64_to_u64(value: i64, field: &str) -> Result<u64, ExportError> {
    u64::try_from(value).map_err(|_| storage(format!("{field} is negative: {value}")))
}

fn u64_to_i64(value: u64, field: &str) -> Result<i64, ExportError> {
    i64::try_from(value).map_err(|_| storage(format!("{field} exceeds SQLite INTEGER")))
}

impl ExportStore {
    /// Publish a sessionless measurement once. The caller's durable outbox keeps these exact
    /// bytes until this transaction commits, so a crash between databases can only replay it.
    pub fn emit_system_one_fact(
        &self,
        fact: &broca_core::system_one_fact::SystemOneFact,
    ) -> Result<SystemOneFactEmission, ExportError> {
        let json = serde_json::to_string(fact).map_err(storage)?;
        let mut conn = crate::lock_connection(&self.conn).map_err(storage)?;
        let tx = conn
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .map_err(storage)?;
        let inserted = tx.execute(
            "INSERT OR IGNORE INTO export_facts (fact_id, run_id, segment_json) VALUES (?1, ?2, ?3)",
            rusqlite::params![fact.fact_id, fact.run_id.as_deref().unwrap_or(""), json],
        ).map_err(storage)?;
        let stored: String = tx
            .query_row(
                "SELECT segment_json FROM export_facts WHERE fact_id=?1",
                [&fact.fact_id],
                |row| row.get(0),
            )
            .map_err(storage)?;
        if stored != json {
            return Ok(SystemOneFactEmission::ConflictingBytes);
        }
        let high_water: i64 = tx
            .query_row(
                "SELECT COALESCE(MAX(export_seq), 0) FROM export_facts",
                [],
                |row| row.get(0),
            )
            .map_err(storage)?;
        tx.execute(
            "UPDATE export_meta SET high_water=?1 WHERE id=1",
            [high_water],
        )
        .map_err(storage)?;
        tx.commit().map_err(storage)?;
        self.export_high_water
            .fetch_max(i64_to_u64(high_water, "high_water")?, Ordering::Release);
        Ok(if inserted != 0 {
            SystemOneFactEmission::Inserted
        } else {
            SystemOneFactEmission::AlreadyPresent
        })
    }

    /// The current export high-water mark cached from `export_meta` at open and
    /// advanced after every committed fact batch.
    pub fn high_water(&self) -> u64 {
        self.export_high_water.load(Ordering::Acquire)
    }

    /// Open-time source identity cache. Admission reads these getters without acquiring the
    /// SQLite connection lock; a future rebuild must publish a replacement store instance.
    pub fn source_epoch(&self) -> u64 {
        self.export_source_epoch
    }

    pub fn source_instance_id(&self) -> &str {
        &self.export_source_instance_id
    }

    /// Read one epoch-guarded page from one SQLite transaction.
    pub fn read_export_page(
        &self,
        since: Option<ExportCursor>,
        limit: u64,
    ) -> Result<ExportPage, ExportError> {
        let mut conn = crate::lock_connection(&self.conn).map_err(storage)?;
        let tx = conn.transaction().map_err(storage)?;
        let (source_epoch, source_instance_id, high_water) = tx
            .query_row(
                "SELECT source_epoch, source_instance_id, high_water
                   FROM export_meta WHERE id=1",
                [],
                |row| {
                    Ok((
                        row.get::<_, i64>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, i64>(2)?,
                    ))
                },
            )
            .map_err(storage)?;
        let source_epoch = i64_to_u64(source_epoch, "source_epoch")?;
        let high_water = i64_to_u64(high_water, "high_water")?;
        if let Some(cursor) = since.as_ref() {
            if cursor.source_instance_id != source_instance_id
                || cursor.source_epoch != source_epoch
            {
                tx.rollback().map_err(storage)?;
                return Err(ExportError::EpochChanged {
                    source_instance_id,
                    source_epoch,
                    high_water,
                });
            }
        }

        let after = since.as_ref().map_or(0, |cursor| cursor.export_seq);
        let after = u64_to_i64(after, "since.export_seq")?;
        let limit = u64_to_i64(limit.min(1_000), "limit")?;
        let mut statement = tx
            .prepare(
                "SELECT export_seq, segment_json FROM export_facts
                   WHERE export_seq > ?1 ORDER BY export_seq ASC LIMIT ?2",
            )
            .map_err(storage)?;
        let rows = statement
            .query_map(rusqlite::params![after, limit], |row| {
                Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
            })
            .map_err(storage)?;

        let mut facts = Vec::new();
        for row in rows {
            let (export_seq, segment_json) = row.map_err(storage)?;
            let segment = serde_json::from_str(&segment_json).map_err(storage)?;
            facts.push(ExportFact {
                export_seq: i64_to_u64(export_seq, "export_seq")?,
                segment,
            });
        }
        drop(statement);
        let next = facts.last().map(|fact| ExportCursor {
            source_instance_id: source_instance_id.clone(),
            source_epoch,
            export_seq: fact.export_seq,
        });
        tx.commit().map_err(storage)?;
        Ok(ExportPage {
            source_instance_id,
            source_epoch,
            facts,
            next,
            high_water,
        })
    }

    /// [`Self::emit_export_run`], with a fact for each of the run's model attempts in `attempts`
    /// (its attempt records in seq order) and the run's segments marked as counted in them.
    ///
    /// When a segment of the run is already stored unmarked, an older build billed the run and
    /// its segments price its usage: then no attempt fact is written and the segments stay
    /// unmarked, so the run is never priced twice.
    pub fn emit_export_run_with_attempts(
        &self,
        records: &[BillingRecord],
        run_id: &RunId,
        evidence: &[broca_core::billing::attempt::AttemptEvidence],
    ) -> Result<(), ExportError> {
        let source_instance_id = self.source_instance_id();
        let broca_core::billing::attempt::RunAttemptFacts {
            mut segments,
            mut attempts,
            orphan_step,
        } = broca_core::billing::attempt::compute_attempt_facts(
            records,
            run_id,
            evidence,
            source_instance_id,
        );
        if segments.is_empty() && attempts.is_empty() {
            return Ok(());
        }
        let mut conn = crate::lock_connection(&self.conn).map_err(storage)?;
        let tx = conn
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .map_err(storage)?;
        if let (Some(step_id), Some(segment)) = (orphan_step, segments.iter().find(|s| !s.warm)) {
            let exported = evidence.iter().any(|attempt| {
                let id = broca_core::billing::attempt::attempt_fact_id(
                    source_instance_id,
                    &segment.session,
                    run_id,
                    attempt.seq,
                );
                tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM export_facts WHERE fact_id=?1)",
                    [id],
                    |row| row.get::<_, bool>(0),
                )
                .unwrap_or(false)
            });
            if exported {
                tracing::error!(target: "store", run_id = %run_id.0, step_id,
                    "run ended with usage that has no owning attempt after earlier attempts were exported");
            }
        }
        let mut billed_before = false;
        for segment in segments.iter().filter(|segment| segment.usage_in_attempts) {
            billed_before |= stored_unmarked(&tx, &segment.fact_id)?;
        }
        if billed_before {
            attempts.clear();
            for segment in &mut segments {
                segment.usage_in_attempts = false;
            }
        }
        for segment in &segments {
            insert_segment(&tx, segment)?;
        }
        for attempt in &attempts {
            insert_attempt(&tx, attempt)?;
        }
        self.commit_facts(tx)
    }

    pub fn emit_step_attempts(
        &self,
        attempts: &[broca_core::billing::attempt::AttemptFact],
    ) -> Result<(), ExportError> {
        if attempts.is_empty() {
            return Ok(());
        }
        let mut conn = crate::lock_connection(&self.conn).map_err(storage)?;
        let tx = conn
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .map_err(storage)?;
        for attempt in attempts {
            insert_attempt(&tx, attempt)?;
        }
        self.commit_facts(tx)
    }

    fn commit_facts(&self, tx: rusqlite::Transaction<'_>) -> Result<(), ExportError> {
        let high_water = tx
            .query_row(
                "SELECT COALESCE(MAX(export_seq), 0) FROM export_facts",
                [],
                |row| row.get::<_, i64>(0),
            )
            .map_err(storage)?;
        tx.execute(
            "UPDATE export_meta SET high_water=?1 WHERE id=1",
            [high_water],
        )
        .map_err(storage)?;
        tx.commit().map_err(storage)?;
        self.export_high_water
            .fetch_max(i64_to_u64(high_water, "high_water")?, Ordering::Release);
        Ok(())
    }

    /// Compute and append only the segments belonging to `run_id`.  The input
    /// is the complete session's log so refreeze boundaries and terminal metadata
    /// are interpreted by the same pure billing function used elsewhere.
    pub fn emit_export_run(
        &self,
        records: &[BillingRecord],
        run_id: &RunId,
    ) -> Result<(), ExportError> {
        let source_instance_id = self.source_instance_id();
        let segments = compute_segments_for_run(records, run_id, source_instance_id);
        if segments.is_empty() {
            return Ok(());
        }

        let mut conn = crate::lock_connection(&self.conn).map_err(storage)?;
        // Reserve SQLite's database writer before reading the imported-run set,
        // so another connection cannot commit a floor between this read and insertion.
        let tx = conn
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .map_err(storage)?;
        for segment in segments {
            insert_segment(&tx, &segment)?;
        }

        let high_water = tx
            .query_row(
                "SELECT COALESCE(MAX(export_seq), 0) FROM export_facts",
                [],
                |row| row.get::<_, i64>(0),
            )
            .map_err(storage)?;
        tx.execute(
            "UPDATE export_meta SET high_water=?1 WHERE id=1",
            [high_water],
        )
        .map_err(storage)?;
        tx.commit().map_err(storage)?;
        let high_water = i64_to_u64(high_water, "high_water")?;
        self.export_high_water
            .fetch_max(high_water, Ordering::Release);
        Ok(())
    }
}

/// Inserts `segment` unless its run was imported or a fact is already stored under its id, which
/// stays as shipped.
fn insert_segment(
    tx: &rusqlite::Transaction<'_>,
    segment: &SpendSegment,
) -> Result<(), ExportError> {
    if imported_run(tx, &segment.session, &segment.run_id)? {
        return Ok(());
    }
    let segment_json = serde_json::to_string(&segment).map_err(storage)?;
    tx.execute(
        "INSERT OR IGNORE INTO export_facts
                (fact_id, run_id, segment_json) VALUES (?1, ?2, ?3)",
        rusqlite::params![segment.fact_id, segment.run_id.0, segment_json],
    )
    .map_err(storage)?;

    let stored = tx
        .query_row(
            "SELECT segment_json FROM export_facts WHERE fact_id=?1",
            [&segment.fact_id],
            |row| row.get::<_, String>(0),
        )
        .map_err(storage)?;
    // A DISAGREEMENT HAS TWO CAUSES AND ONLY ONE OF THEM NEEDS ANYONE.
    //
    // A shipped fact is immutable, so re-deriving one always produces the current segment
    // shape against yesterday's stored bytes. Every additive field since that fact was
    // written -- `usage_policy_version`, `account_ref`, `resolved_credential_id` -- makes
    // the comparison differ FOR A REASON THAT REQUIRES NO ACTION, and it differs again
    // each time the run's facts are derived again.
    //
    // That is the shape that teaches a reader to skip the words HARD WARNING. The value
    // difference is the one worth keeping loud: same identity, same field, different
    // answer, which means a derivation changed under a fact that cannot change.
    match classify_collision(&stored, &segment_json) {
        CollisionKind::Identical => {}
        CollisionKind::SchemaEvolution => tracing::info!(
            target: "store",
            fact_id = %segment.fact_id,
            "immutable usage fact predates a field the current segment adds; keeping shipped fact (expected after any additive segment change)",
        ),
        CollisionKind::EquivalentBytes => tracing::info!(
            target: "store",
            fact_id = %segment.fact_id,
            "immutable usage fact re-derives to the same data in different bytes; keeping shipped fact (a serialization change, not a schema change)",
        ),
        CollisionKind::ChargeBasisRetired { retired, added } => tracing::info!(
            target: "store",
            fact_id = %segment.fact_id,
            retired_fields = %retired.join(", "),
            added_fields = (!added.is_empty()).then(|| added.join(", ")),
            "immutable usage fact re-derives without the retired charge-basis field(s); keeping shipped fact (expected: new facts no longer record a charge basis)",
        ),
        CollisionKind::DerivationVersionChange { stamps, added } => tracing::info!(
            target: "store",
            fact_id = %segment.fact_id,
            moved_stamps = %stamps.join(", "),
            added_fields = (!added.is_empty()).then(|| added.join(", ")),
            "immutable usage fact re-derives with moved derivation stamp(s); keeping shipped fact (expected after the shipped value for those moved)",
        ),
        CollisionKind::ValueDisagreement { fields } => tracing::warn!(
            target: "store",
            fact_id = %segment.fact_id,
            differing_fields = %fields.join(", "),
            "HARD WARNING: immutable usage fact disagrees on fields; keeping shipped fact. Same identity and a different answer means a derivation moved under a fact that cannot -- this is NOT the expected added-field case. EVERY differing key is listed, so a derivation stamp appearing beside a real field is incidental rather than the whole story",
        ),
    }
    Ok(())
}

/// Inserts `fact` unless its run was imported or a fact is already stored under its id, which
/// stays as shipped. Returns how a stored fact compares with `fact`, as `insert_segment` judges
/// a segment. A run's facts are derived again each time its spend is written, which happens
/// again for every prompt-cache refresh broca sends while the session is idle. So a field
/// added since a fact shipped makes every later derivation differ, which is expected and
/// logged at info; only a value that changed or went missing is a real disagreement, and warns.
fn insert_attempt(
    tx: &rusqlite::Transaction<'_>,
    fact: &broca_core::billing::attempt::AttemptFact,
) -> Result<CollisionKind, ExportError> {
    if imported_run(tx, &fact.session, &fact.run_id)? {
        return Ok(CollisionKind::Identical);
    }
    let json = serde_json::to_string(fact).map_err(storage)?;
    let inserted = tx
        .execute(
            "INSERT OR IGNORE INTO export_facts (fact_id, run_id, segment_json) VALUES (?1, ?2, ?3)",
            rusqlite::params![fact.fact_id, fact.run_id.0, json],
        )
        .map_err(storage)?;
    if inserted == 1 {
        return Ok(CollisionKind::Identical);
    }
    let stored: String = tx
        .query_row(
            "SELECT segment_json FROM export_facts WHERE fact_id=?1",
            [&fact.fact_id],
            |row| row.get(0),
        )
        .map_err(storage)?;
    let collision = classify_collision(&stored, &json);
    match &collision {
        CollisionKind::Identical => {}
        CollisionKind::SchemaEvolution => tracing::info!(
            target: "store",
            fact_id = %fact.fact_id,
            "immutable attempt fact predates a field the current fact adds; keeping shipped fact (expected after any additive attempt-fact change)",
        ),
        CollisionKind::EquivalentBytes => tracing::info!(
            target: "store",
            fact_id = %fact.fact_id,
            "immutable attempt fact re-derives to the same data in different bytes; keeping shipped fact (a serialization change, not a schema change)",
        ),
        CollisionKind::ChargeBasisRetired { retired, added } => tracing::info!(
            target: "store",
            fact_id = %fact.fact_id,
            retired_fields = %retired.join(", "),
            added_fields = (!added.is_empty()).then(|| added.join(", ")),
            "immutable attempt fact re-derives without the retired charge-basis field(s); keeping shipped fact (expected: new facts no longer record a charge basis)",
        ),
        CollisionKind::DerivationVersionChange { stamps, added } => tracing::info!(
            target: "store",
            fact_id = %fact.fact_id,
            moved_stamps = %stamps.join(", "),
            added_fields = (!added.is_empty()).then(|| added.join(", ")),
            "immutable attempt fact re-derives with moved derivation stamp(s); keeping shipped fact (expected after the shipped value for those moved)",
        ),
        CollisionKind::ValueDisagreement { fields } => tracing::warn!(
            target: "store",
            fact_id = %fact.fact_id,
            differing_fields = %fields.join(", "),
            "immutable attempt fact disagrees on fields; keeping shipped fact. Same identity and a different answer means a derivation moved under a fact that cannot",
        ),
    }
    Ok(collision)
}

/// Whether a segment is already stored under `fact_id` without
/// [`SpendSegment::usage_in_attempts`]: one an older build wrote, which prices the run's usage
/// itself.
fn stored_unmarked(tx: &rusqlite::Transaction<'_>, fact_id: &str) -> Result<bool, ExportError> {
    let stored: Option<String> = tx
        .query_row(
            "SELECT segment_json FROM export_facts WHERE fact_id=?1",
            [fact_id],
            |row| row.get(0),
        )
        .optional()
        .map_err(storage)?;
    let Some(stored) = stored else {
        return Ok(false);
    };
    let value: serde_json::Value = serde_json::from_str(&stored).map_err(storage)?;
    Ok(value.get("usage_in_attempts") != Some(&serde_json::Value::Bool(true)))
}

/// Whether the run of `segment` was billed on another machine and is not billed here.
fn imported_run(
    tx: &rusqlite::Transaction<'_>,
    session: &broca_protocol::BindIdentity,
    run_id: &RunId,
) -> Result<bool, ExportError> {
    let session_json = serde_json::to_string(session).map_err(storage)?;
    tx.query_row(
        "SELECT EXISTS (SELECT 1 FROM export_imported_runs WHERE session=?1 AND run_id=?2)",
        rusqlite::params![session_json, run_id.0],
        |row| row.get(0),
    )
    .map_err(storage)
}

/// Why a re-derived segment differs from the one already shipped under its `fact_id`.
#[derive(Debug, PartialEq)]
enum CollisionKind {
    Identical,
    /// Every difference is a key the stored fact does not carry: the fact predates an additive
    /// segment field. Expected, actionless, and guaranteed to recur on every re-derivation.
    SchemaEvolution,
    /// The stored fact carries a complete historical charge-basis group and the current fact
    /// carries none of it, with every other stored key equal. New facts no longer record a
    /// charge basis (the spending tracker values usage), so every fact written before that
    /// re-derives this way. Expected and actionless; the shipped fact keeps its fields.
    ChargeBasisRetired {
        /// The stored group's keys the current fact leaves out.
        retired: Vec<String>,
        /// Keys the current fact adds.
        added: Vec<String>,
    },
    /// A key present in BOTH carries a different value, or the stored fact has a key the current
    /// segment no longer emits. Either way a derivation moved under an immutable fact.
    ///
    /// CARRIES EVERY DIFFERING KEY. One field would be the alphabetically-first difference
    /// wearing the clothes of a diagnosis.
    ValueDisagreement {
        fields: Vec<String>,
    },
    /// The two segments carry the SAME DATA in different bytes -- no key differs and none was
    /// added. A serialization change under an immutable fact, which loses nothing and is not
    /// the added-field case it would otherwise be reported as.
    EquivalentBytes,
    /// Every difference is a key recording HOW the fact was computed rather than WHAT was
    /// measured, and the shipped value for it has moved since. Expected, actionless, and
    /// guaranteed to recur on every re-derivation of every fact older than that change.
    DerivationVersionChange {
        stamps: Vec<String>,
        /// Keys the current segment adds. Carried so the message cannot say ONLY when an
        /// addition rode along -- which is the production case, not a corner.
        added: Vec<String>,
    },
}

/// Keys whose divergence on a re-derivation is EXPECTED AND ACTIONLESS, because they record
/// HOW a fact was computed rather than WHAT was measured. They count as moved only when BOTH
/// facts carry them: a stamp the current fact drops is a disagreement unless the whole
/// charge-basis group retires (see [`CollisionKind::ChargeBasisRetired`]).
///
/// These stamps describe facts written before the spending tracker valued usage. Those facts
/// carry the basis, the version and the override digest, except segments written before the
/// digest existed, which carry the basis and version alone. Facts written since carry none of
/// the three, so two current facts never differ here; the arm exists for stored facts whose
/// re-derivation by an older build that still stamps them sees a different shipped value.
///
/// `charge_basis_mapping_version` is the measured instance. The shipped constant went 3 -> 4 on
/// 2026-09-18 and a stamping build resolved it from the CURRENT table at close_segment, not
/// from the frozen log config -- so such a build re-deriving any fact older than that change
/// produced a difference here. Measured on production: 38,201 of 39,290 facts (97.2%) carry a
/// version other than the shipped one.
///
/// THE ORIGINAL LIST OF ONE WAS MEASURED COMPLETE, not merely the field that happened to be found.
/// Swept every candidate stamp over all 39,311 production facts, asking which would differ if
/// re-derived today:
///
///   charge_basis_mapping_version   4 distinct (1,2,3,4) vs shipped 4   <- MOVES, whitelisted
///   usage_policy_version           derived from the FROZEN config at run start, so an old
///                                  fact re-derives to its own recorded value   <- stable
///   pricing_at_ms / _precision     from `freeze_ts_ms.or(terminal_ts_ms)`, both log facts
///   occurred_at_precision          one distinct value across the whole corpus
///
/// That matters because a second moving constant outside this list would take the loud arm and
/// reintroduce the 97.2% noise floor under a different name, which is the failure this whole
/// change exists to remove.
///
/// ADDING A KEY HERE NEEDS THE SAME EVIDENCE: a measurement showing it moves for a reason that
/// needs nobody, not an argument that it looks like provenance. The whole point of the loud arm
/// is that a value differing under an immutable identity is worth waking someone for, and every
/// key added here is one that can no longer do that.
///
/// `charge_basis_overrides` is the second key, admitted on that standard. It is `"none"` or a
/// digest of the local charge-basis override rows in `broca.jsonc`, resolved by a stamping
/// build from the CURRENT table at close_segment exactly like the version:
///
///   - on a deployment with no override it is always `"none"`, so it cannot move there (the
///     production deployment has none);
///   - on one with an override it moves exactly when the override rows change, which is the
///     same kind of event as the version moving with the shipped table;
///   - a change that affects the fact's own answer still surfaces loudly, through the
///     `charge_basis` value itself, which is not a stamp. A digest moving beside a changed
///     `charge_basis` is therefore still a value disagreement.
///
/// A stored segment written before the digest existed lacks it entirely; a stamping build's
/// re-derivation of it is the added-field case, not this one. A current fact that carries no
/// charge-basis field at all is the retirement case, not this one.
const EXPECTED_DERIVATION_STAMPS: [&str; 2] =
    ["charge_basis_mapping_version", "charge_basis_overrides"];

/// The charge-basis fields new facts no longer carry.
const CHARGE_BASIS_GROUP: [&str; 3] = [
    "charge_basis",
    "charge_basis_mapping_version",
    "charge_basis_overrides",
];

/// The stored fact's charge-basis keys when they form a group some build actually wrote:
/// a valid basis, a mapping version and an override digest, or, on a segment written before
/// the digest existed, the basis and version alone (its digest absent, or `null`, which the
/// segment reader of that time also accepted). `None` for any other shape, which no build
/// wrote and stays loud.
fn historical_charge_basis_group(
    stored: &serde_json::Map<String, serde_json::Value>,
) -> Option<Vec<String>> {
    use serde_json::Value;
    let attempt = stored.get("kind") == Some(&Value::String("model_attempt".into()));
    let basis_valid = matches!(
        stored.get("charge_basis"),
        Some(Value::String(basis))
            if ["metered_api", "subscription_included", "unknown"].contains(&basis.as_str())
    );
    let version_valid = stored
        .get("charge_basis_mapping_version")
        .and_then(Value::as_u64)
        .is_some_and(|version| u32::try_from(version).is_ok());
    let overrides_valid = match stored.get("charge_basis_overrides") {
        Some(Value::String(_)) => true,
        None | Some(Value::Null) => !attempt,
        Some(_) => false,
    };
    (basis_valid && version_valid && overrides_valid).then(|| {
        CHARGE_BASIS_GROUP
            .iter()
            .filter(|key| stored.contains_key(**key))
            .map(|key| (*key).to_string())
            .collect()
    })
}

/// Classify by KEY PRESENCE, not by byte equality.
///
/// Deliberately not a recursive deep-diff: the segment is flat enough that a nested change lands
/// on a top-level key whose value differs, which is already the loud arm. A deep-diff would let a
/// nested ADDED field read as evolution, and nesting is where an unreviewed shape change hides.
///
/// REPORTS EVERY DIFFERING KEY, NEVER THE FIRST. The first version of this returned on the
/// earliest difference in iteration order, and `serde_json::Map` is a `BTreeMap` here (no
/// `preserve_order` feature in the lock), so that order is lexicographic. With
/// `charge_basis_mapping_version` sorting 4th of 18 and differing on 97.2% of facts, the warning
/// was pinned to that stamp and could never have named a disagreement on `usage` (18th),
/// `provider` (11th) or `model` (6th). A message naming ONE field reads as a precise diagnosis
/// while being the alphabetically-first difference, which is worse than naming none.
fn classify_collision(stored: &str, current: &str) -> CollisionKind {
    if stored == current {
        return CollisionKind::Identical;
    }
    let (Ok(serde_json::Value::Object(stored)), Ok(serde_json::Value::Object(current))) = (
        serde_json::from_str::<serde_json::Value>(stored),
        serde_json::from_str::<serde_json::Value>(current),
    ) else {
        // Unparseable or non-object on either side is not an added field. Fail toward loud.
        return CollisionKind::ValueDisagreement {
            fields: vec!["<unparseable segment>".to_string()],
        };
    };
    let mut differing = Vec::new();
    for (key, stored_value) in &stored {
        match current.get(key) {
            Some(value) if value == stored_value => {}
            // Present in both with different answers, OR carried by the stored fact and dropped
            // by the current segment. A dropped key is not the benign direction: it means the
            // current derivation would ship LESS than what already shipped under this identity.
            Some(_) | None => differing.push(key.clone()),
        }
    }
    if differing.is_empty() {
        // NO STORED KEY DIFFERS. That is two facts, not one: the current segment ADDED keys, or
        // the two maps are equal and only their BYTES differ. Reporting the second as
        // "predates a field the current segment adds" would name a schema change that did not
        // happen, and send a reader looking for it.
        //
        // Unreachable today and ONE FEATURE FLAG AWAY: `serde_json::Map` is a `BTreeMap` here,
        // so keys always serialize sorted and an equal map cannot produce different bytes.
        // Enabling `preserve_order` anywhere in the tree makes key order insertion order, and
        // this branch starts lying on the billing path. Checked rather than assumed, because
        // the invariant lives in another crate's feature resolution.
        if current.keys().any(|key| !stored.contains_key(key)) {
            return CollisionKind::SchemaEvolution;
        }
        return CollisionKind::EquivalentBytes;
    }
    let added = || {
        current
            .keys()
            .filter(|key| !stored.contains_key(*key))
            .cloned()
            .collect()
    };
    // The whole historical group dropped and nothing else differing is the retirement. Any
    // other key differing beside it, a partial drop, or a group no build wrote stays loud, with
    // the retired keys listed among the differences.
    if CHARGE_BASIS_GROUP
        .iter()
        .all(|key| !current.contains_key(*key))
    {
        if let Some(retired) = historical_charge_basis_group(&stored) {
            if differing == retired {
                return CollisionKind::ChargeBasisRetired {
                    retired,
                    added: added(),
                };
            }
        }
    }
    // Only when EVERY difference is an expected stamp that both facts carry. One real
    // disagreement alongside a stamp is still a real disagreement, and it is reported with the
    // stamps beside it -- the full set is what tells a reader whether the stamp is incidental
    // or the whole story. A stamp the current fact drops is not a moved value.
    if differing
        .iter()
        .all(|key| EXPECTED_DERIVATION_STAMPS.contains(&key.as_str()) && current.contains_key(key))
    {
        // An addition riding along with a moved stamp is the MEASURED production shape, not a
        // corner: the two colliding facts predate `resolved_credential_id` AND carry mapping
        // version 3. Carrying it means the sentence can say what happened instead of "only".
        return CollisionKind::DerivationVersionChange {
            stamps: differing,
            added: added(),
        };
    }
    CollisionKind::ValueDisagreement { fields: differing }
}

impl ExportStore {
    pub fn is_imported_run(
        &self,
        session: &broca_protocol::BindIdentity,
        run_id: &RunId,
    ) -> Result<bool, ExportError> {
        let conn = crate::lock_connection(&self.conn).map_err(storage)?;
        conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM export_imported_runs WHERE session=?1 AND run_id=?2)",
            rusqlite::params![
                serde_json::to_string(session).map_err(|e| ExportError::Storage(e.to_string()))?,
                run_id.0
            ],
            |row| row.get(0),
        )
        .map_err(|e| ExportError::Storage(e.to_string()))
    }

    pub fn record_imported_runs(
        &self,
        session: &broca_protocol::BindIdentity,
        cut_id: &str,
        run_ids: &[RunId],
    ) -> Result<(), ExportError> {
        let session_json = serde_json::to_string(session).map_err(storage)?;
        let mut conn = crate::lock_connection(&self.conn).map_err(storage)?;
        let tx = conn
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .map_err(storage)?;
        for run_id in run_ids {
            tx.execute(
                "INSERT OR IGNORE INTO export_imported_runs (session, run_id, cut_id)
                 VALUES (?1, ?2, ?3)",
                rusqlite::params![session_json, run_id.0, cut_id],
            )
            .map_err(storage)?;
        }
        tx.commit().map_err(storage)
    }
}

impl ExportIndex for SqliteStore {
    fn is_imported_run(
        &self,
        session: &broca_protocol::BindIdentity,
        run_id: &RunId,
    ) -> Result<bool, ExportError> {
        self.export.is_imported_run(session, run_id)
    }

    fn record_imported_runs(
        &self,
        session: &broca_protocol::BindIdentity,
        cut_id: &str,
        run_ids: &[RunId],
    ) -> Result<(), ExportError> {
        self.export.record_imported_runs(session, cut_id, run_ids)
    }

    fn emit_run(&self, records: &[BillingRecord], run_id: &RunId) -> Result<(), ExportError> {
        self.emit_export_run(records, run_id)
    }

    fn emit_warm(&self, segment: &SpendSegment) -> Result<(), ExportError> {
        if !segment.warm {
            return Err(storage(
                "only a refresh can be published before the turn ends",
            ));
        }
        let mut conn = crate::lock_connection(&self.export.conn).map_err(storage)?;
        let tx = conn
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .map_err(storage)?;
        insert_segment(&tx, segment)?;
        self.export.commit_facts(tx)
    }

    fn emit_run_with_attempts(
        &self,
        records: &[BillingRecord],
        run_id: &RunId,
        attempts: &[broca_core::billing::attempt::AttemptEvidence],
    ) -> Result<(), ExportError> {
        self.emit_export_run_with_attempts(records, run_id, attempts)
    }

    fn emit_step_attempts(
        &self,
        attempts: &[broca_core::billing::attempt::AttemptFact],
    ) -> Result<(), ExportError> {
        self.export.emit_step_attempts(attempts)
    }

    fn read_page(
        &self,
        since: Option<ExportCursor>,
        limit: u64,
    ) -> Result<ExportPage, ExportError> {
        self.read_export_page(since, limit)
    }

    fn high_water(&self) -> u64 {
        self.high_water()
    }

    fn source_epoch(&self) -> u64 {
        self.source_epoch()
    }

    fn source_instance_id(&self) -> &str {
        self.source_instance_id()
    }
}

impl SqliteStore {
    pub fn emit_system_one_fact(
        &self,
        fact: &broca_core::system_one_fact::SystemOneFact,
    ) -> Result<SystemOneFactEmission, ExportError> {
        self.export.emit_system_one_fact(fact)
    }

    pub fn high_water(&self) -> u64 {
        self.export.high_water()
    }
    pub fn source_epoch(&self) -> u64 {
        self.export.source_epoch()
    }
    pub fn source_instance_id(&self) -> &str {
        self.export.source_instance_id()
    }

    pub fn read_export_page(
        &self,
        since: Option<ExportCursor>,
        limit: u64,
    ) -> Result<ExportPage, ExportError> {
        self.export.read_export_page(since, limit)
    }

    pub fn emit_export_run(
        &self,
        records: &[BillingRecord],
        run_id: &RunId,
    ) -> Result<(), ExportError> {
        self.export.emit_export_run(records, run_id)
    }

    pub fn emit_export_run_with_attempts(
        &self,
        records: &[BillingRecord],
        run_id: &RunId,
        attempts: &[broca_core::billing::attempt::AttemptEvidence],
    ) -> Result<(), ExportError> {
        self.export
            .emit_export_run_with_attempts(records, run_id, attempts)
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    /// A process-unique suffix for a test fixture path.
    ///
    /// Deliberately a counter rather than a wall-clock reading: the clock advertises
    /// nanosecond units but does not tick at that resolution, so two tests entering a
    /// helper inside the same tick receive the same path and the second one's cleanup
    /// deletes the first one's fixture. That surfaces as a rare failure in whichever test
    /// loses the race, never the same one twice.
    fn test_fixture_nonce() -> u64 {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    }
    use broca_core::billing::BillingEvent;
    use broca_protocol::{
        caller::RunFinishReason,
        request::{GenerationConfig, ModelHandle, ResponseFormat, ToolChoice},
        BindIdentity, RunId, StepId, Usage,
    };
    use broca_records::{record::AuthSelection, record::RunConfig};
    use serde_json::Value;

    pub(crate) fn config(usage_policy: &str) -> RunConfig {
        RunConfig {
            global_system: None,
            account_route: None,
            route_decision_id: None,
            served_provider: None,
            account_limit_pause: false,
            turn_directives_v1: None,
            render_tags: false,
            computed_tags: None,
            model: ModelHandle::new("xai", "grok-4"),
            tools: Vec::new().into(),
            tool_choice: ToolChoice::Auto,
            generation: GenerationConfig::default(),
            response_format: ResponseFormat::default(),
            provider_options: Value::Null,
            cache_tiers: Value::Null,
            context_epoch: 0,
            renderer_version: 1,
            frozen_render_config: serde_json::json!({
                "family_id": "openai_chat",
                "renderer_version": 1,
                "wire_model_id": "grok-4",
                "max_output_tokens": 4096,
                "reasoning": {"mode": "none"},
                "tool_id": "passthrough",
                "system_prompt": {"mode": "system_message"},
                "usage": usage_policy,
                "token_limit_field": "max_tokens"
            }),
            auth_selection: Some(AuthSelection {
                billing_vault_facts: None,
                auth_method: None,
                credential_id: "apikey:xai:work".into(),
                account_ref: None,
                resolved_credential_id: None,
                vault_request: None,
                account_decision: None,
            }),
            tools_were_omitted: false,
            budget: None,
            context_limit: None,
            work_class: None,
            variant: None,
            service_tier: None,
            stop_when: Vec::new(),
            context_management: None,
            trust_id: None,
        }
    }

    /// `records(run_id, 2)`, with gaps in its seqs for an attempt before each step.
    fn records_with_attempts(
        run_id: &str,
    ) -> (
        Vec<BillingRecord>,
        Vec<broca_core::billing::attempt::AttemptEvidence>,
    ) {
        let mut frames = records(run_id, 2);
        for framed in &mut frames {
            framed.seq *= 10;
        }
        let attempts = frames
            .iter()
            .filter_map(|framed| match &framed.event {
                BillingEvent::StepFinished { step_id, .. } => {
                    Some(broca_core::billing::attempt::AttemptEvidence {
                        service_tiers: None,
                        credit_details: Default::default(),
                        seq: framed.seq - 1,
                        step_id: step_id.0,
                        attempt: 1,
                        attempt_id: Some(format!("att-{}", framed.seq)),
                        outcome: "complete".into(),
                        http_status: Some(200),
                        response_bytes: 100,
                        content_received: true,
                        sent_at_ms: Some(150),
                        recorded_at_ms: 160,
                        served_account_ref: None,
                        input_transformations: None,
                        routed_model: None,
                        estimated: Vec::new(),
                        stopped_usage: None,
                    })
                }
                _ => None,
            })
            .collect();
        (frames, attempts)
    }

    /// The run's export facts as (kind, marked) pairs, in export order.
    fn exported(store: &SqliteStore, run_id: &str) -> Vec<(&'static str, bool)> {
        use broca_core::system_one_fact::UsageExportSegment;
        store
            .read_export_page(None, 100)
            .unwrap()
            .facts
            .into_iter()
            .filter_map(|fact| match fact.segment {
                UsageExportSegment::Session(segment) if segment.run_id.0 == run_id => {
                    Some(("segment", segment.usage_in_attempts))
                }
                UsageExportSegment::Attempt(attempt) if attempt.run_id.0 == run_id => {
                    Some(("attempt", false))
                }
                _ => None,
            })
            .collect()
    }

    #[test]
    fn attempt_facts_land_with_marked_segments_and_never_beside_an_unmarked_one() {
        let store = SqliteStore::open_in_memory().unwrap();
        let (frames, attempts) = records_with_attempts("fresh");
        let run = RunId("fresh".into());
        store
            .emit_export_run_with_attempts(&frames, &run, &attempts)
            .unwrap();
        let facts = exported(&store, "fresh");
        assert_eq!(
            facts,
            vec![
                ("segment", true),
                ("segment", true),
                ("attempt", false),
                ("attempt", false)
            ]
        );
        store
            .emit_export_run_with_attempts(&frames, &run, &attempts)
            .unwrap();
        assert_eq!(
            exported(&store, "fresh"),
            facts,
            "billing again writes nothing new"
        );

        // A run an older build billed before the crash that kept it unsettled: its segments
        // price its usage, so attempt facts beside them would bill it twice.
        let (frames, attempts) = records_with_attempts("older");
        let run = RunId("older".into());
        store.emit_export_run(&frames, &run).unwrap();
        store
            .emit_export_run_with_attempts(&frames, &run, &attempts)
            .unwrap();
        assert_eq!(
            exported(&store, "older"),
            vec![("segment", false), ("segment", false)]
        );
    }

    #[test]
    fn queued_placement_changes_only_the_admission_id_in_exported_json() {
        let run = RunId("fresh".into());
        let id = "fresh:0123456789abcdef";
        let store = SqliteStore::open_in_memory().unwrap();
        let emit = |marker: Option<&str>| {
            let (mut frames, attempts) = records_with_attempts(&run.0);
            let BillingEvent::RunStarted {
                config,
                queued_placement_id,
                ..
            } = &mut frames[0].event
            else {
                unreachable!();
            };
            config.auth_selection = None;
            *queued_placement_id = marker.map(str::to_owned);
            store
                .emit_export_run_with_attempts(&frames, &run, &attempts)
                .unwrap();
            let rows = export_fact_rows(&store.conn.lock().unwrap());
            rows.into_iter()
                .map(|(_, _, _, bytes)| String::from_utf8(bytes).unwrap())
                .collect::<Vec<_>>()
        };

        let direct = emit(None);
        // Keep the source instance id fixed but export each case into an empty index.
        store
            .conn
            .lock()
            .unwrap()
            .execute("DELETE FROM export_facts", [])
            .unwrap();
        let queued = emit(Some(id));
        assert_eq!(direct.len(), 4);
        assert_eq!(queued.len(), direct.len());
        let member = format!(r#""run_id":"fresh","admission_id":"{id}","#);
        for (fact, direct) in queued.iter().zip(direct) {
            assert!(fact.contains(&member));
            assert_eq!(fact.replacen(&member, r#""run_id":"fresh","#, 1), direct);
        }
    }

    /// A run's facts are derived again each time its spend is written. A field added since an
    /// attempt fact shipped is expected and stays quiet; a changed value is told apart and
    /// names its field.
    #[test]
    fn a_rederived_attempt_fact_tells_an_added_field_from_a_changed_value() {
        let store = SqliteStore::open_in_memory().unwrap();
        let (frames, attempts) = records_with_attempts("rederived");
        let run = RunId("rederived".into());
        store
            .emit_export_run_with_attempts(&frames, &run, &attempts)
            .unwrap();
        let facts = broca_core::billing::attempt::compute_attempt_facts(
            &frames,
            &run,
            &attempts,
            store.source_instance_id(),
        )
        .attempts;
        let mut conn = store.conn.lock().unwrap();
        let tx = conn.transaction().unwrap();
        assert_eq!(
            insert_attempt(&tx, &facts[0]).unwrap(),
            CollisionKind::Identical
        );
        let mut added = facts[0].clone();
        added.input_transformations = Some(Vec::new());
        assert_eq!(
            insert_attempt(&tx, &added).unwrap(),
            CollisionKind::SchemaEvolution
        );
        let mut changed = facts[0].clone();
        changed.response_bytes += 1;
        assert_eq!(
            insert_attempt(&tx, &changed).unwrap(),
            CollisionKind::ValueDisagreement {
                fields: vec!["response_bytes".into()]
            }
        );
    }

    fn attempt_fact(store: &SqliteStore) -> broca_core::billing::attempt::AttemptFact {
        let run = RunId("fresh-attempt".into());
        let (frames, attempts) = records_with_attempts(&run.0);
        broca_core::billing::attempt::compute_attempt_facts(
            &frames,
            &run,
            &attempts,
            store.source_instance_id(),
        )
        .attempts
        .remove(0)
    }

    #[test]
    fn a_fresh_attempt_insert_is_identical_and_stores_the_exact_json() {
        let store = SqliteStore::open_in_memory().unwrap();
        let fact = attempt_fact(&store);
        let expected = serde_json::to_vec(&fact).unwrap();
        let mut conn = store.conn.lock().unwrap();
        let tx = conn.transaction().unwrap();
        assert_eq!(
            insert_attempt(&tx, &fact).unwrap(),
            CollisionKind::Identical
        );
        tx.commit().unwrap();

        let rows = export_fact_rows(&conn);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].1, fact.fact_id);
        assert_eq!(rows[0].3, expected);
    }

    #[test]
    fn a_changed_attempt_replay_keeps_the_freshly_inserted_bytes() {
        let store = SqliteStore::open_in_memory().unwrap();
        let original = attempt_fact(&store);
        let mut conn = store.conn.lock().unwrap();
        let tx = conn.transaction().unwrap();
        assert_eq!(
            insert_attempt(&tx, &original).unwrap(),
            CollisionKind::Identical
        );
        tx.commit().unwrap();
        let original_rows = export_fact_rows(&conn);

        let mut changed = original;
        changed.response_bytes += 1;
        let tx = conn.transaction().unwrap();
        assert_eq!(
            insert_attempt(&tx, &changed).unwrap(),
            CollisionKind::ValueDisagreement {
                fields: vec!["response_bytes".into()]
            }
        );
        tx.commit().unwrap();
        assert_eq!(export_fact_rows(&conn), original_rows);
    }

    /// An attempt fact an older build stored with all three charge-basis fields re-derives
    /// without them: that is the retirement, logged quietly, and the stored bytes and id stay.
    /// The same retirement beside a changed value is loud and names every differing key.
    #[test]
    fn a_stamped_attempt_fact_retires_its_charge_basis_and_keeps_its_bytes() {
        let store = SqliteStore::open_in_memory().unwrap();
        let current = attempt_fact(&store);
        assert_eq!(current.charge_basis, None);
        let mut stamped = current.clone();
        stamped.charge_basis = Some(broca_core::ChargeBasis::MeteredApi);
        stamped.charge_basis_mapping_version = Some(6);
        stamped.charge_basis_overrides = Some("none".into());
        let mut conn = store.conn.lock().unwrap();
        let tx = conn.transaction().unwrap();
        assert_eq!(
            insert_attempt(&tx, &stamped).unwrap(),
            CollisionKind::Identical
        );
        tx.commit().unwrap();
        let stamped_rows = export_fact_rows(&conn);
        assert_eq!(stamped_rows[0].3, serde_json::to_vec(&stamped).unwrap());

        let tx = conn.transaction().unwrap();
        assert_eq!(
            insert_attempt(&tx, &current).unwrap(),
            CollisionKind::ChargeBasisRetired {
                retired: vec![
                    "charge_basis".into(),
                    "charge_basis_mapping_version".into(),
                    "charge_basis_overrides".into()
                ],
                added: vec![],
            }
        );
        let mut added = current.clone();
        added.input_transformations = Some(Vec::new());
        assert_eq!(
            insert_attempt(&tx, &added).unwrap(),
            CollisionKind::ChargeBasisRetired {
                retired: vec![
                    "charge_basis".into(),
                    "charge_basis_mapping_version".into(),
                    "charge_basis_overrides".into()
                ],
                added: vec!["input_transformations".into()],
            }
        );
        let mut changed = current.clone();
        changed.response_bytes += 1;
        assert_eq!(
            insert_attempt(&tx, &changed).unwrap(),
            CollisionKind::ValueDisagreement {
                fields: vec![
                    "charge_basis".into(),
                    "charge_basis_mapping_version".into(),
                    "charge_basis_overrides".into(),
                    "response_bytes".into()
                ]
            }
        );
        tx.commit().unwrap();
        assert_eq!(export_fact_rows(&conn), stamped_rows);
    }

    mod usage_reader;

    fn records(run_id: &str, segments: usize) -> Vec<BillingRecord> {
        records_with_usage_policy(
            run_id,
            segments,
            "open_ai_usage_reasoning_separate",
            BindIdentity::new("/tmp/export", "runner", "metered"),
        )
    }

    fn records_with_usage_policy(
        run_id: &str,
        segments: usize,
        usage_policy: &str,
        session: BindIdentity,
    ) -> Vec<BillingRecord> {
        let mut records = vec![BillingRecord {
            seq: 1,
            event: BillingEvent::RunStarted {
                run_id: RunId(run_id.into()),
                queued_placement_id: None,
                session,
                config: Box::new(config(usage_policy)),
                ts_ms: Some(100),
                scope: None,
            },
        }];
        for ordinal in 0..segments {
            if ordinal > 0 {
                records.push(BillingRecord {
                    seq: records.len() as u64 + 1,
                    event: BillingEvent::ConfigRefrozen {
                        renderer_version: ordinal as u32 + 1,
                        ts_ms: Some(100 + ordinal as u64),
                        frozen_render_config: config(usage_policy).frozen_render_config,
                    },
                });
            }
            records.push(BillingRecord {
                seq: records.len() as u64 + 1,
                event: BillingEvent::StepFinished {
                    reply_mid: None,
                    step_id: StepId(ordinal as u64),
                    written_at_ms: None,
                    usage: Usage {
                        input_tokens: Some(10 + ordinal as u64),
                        output_tokens: Some(2),
                        ..Usage::default()
                    },
                    usage_owned_by_attempt: false,
                    credit_details: Default::default(),
                    retries_used: ordinal as u32,
                    service_tier_used: None,
                    speed_used: None,
                    fallback: Default::default(),
                },
            });
        }
        records.push(BillingRecord {
            seq: records.len() as u64 + 1,
            event: BillingEvent::RunFinished {
                reason: RunFinishReason::Completed,
                ts_ms: Some(200),
                retries_used: 0,
            },
        });
        records
    }

    #[test]
    fn export_persists_distinct_routing_key_and_vault_witness() {
        let root = broca_test_support::scratch_root().join(format!(
            "broca-export-witness-{}-{}",
            std::process::id(),
            test_fixture_nonce()
        ));
        std::fs::create_dir_all(&root).unwrap();
        let store = SqliteStore::open(root.join("store.db")).unwrap();
        let mut frames = records("witness", 1);
        for frame in &mut frames {
            if let BillingEvent::RunStarted { config, .. } = &mut frame.event {
                let selection = config.auth_selection.as_mut().unwrap();
                selection.credential_id = "apikey:kimi-code-plan-global".into();
                selection.resolved_credential_id = Some("apikey:kimi-for-coding".into());
            }
        }
        store
            .emit_export_run(&frames, &RunId("witness".into()))
            .unwrap();
        let rows = export_fact_rows(&store.conn.lock().unwrap());
        let stored: serde_json::Value = serde_json::from_slice(&rows[0].3).unwrap();
        assert_eq!(stored["auth_selection"], "apikey:kimi-code-plan-global");
        assert_eq!(stored["resolved_credential_id"], "apikey:kimi-for-coding");
        let page = store.read_export_page(None, 1).unwrap();
        assert_eq!(
            page.facts[0]
                .segment
                .as_session()
                .unwrap()
                .resolved_credential_id
                .as_deref(),
            Some("apikey:kimi-for-coding")
        );
        drop(store);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn export_persists_the_vault_request_the_run_froze() {
        let root = broca_test_support::scratch_root().join(format!(
            "broca-export-vault-request-{}-{}",
            std::process::id(),
            test_fixture_nonce()
        ));
        std::fs::create_dir_all(&root).unwrap();
        let store = SqliteStore::open(root.join("store.db")).unwrap();
        let request = broca_core::VaultRequest {
            min_ttl_ms: Some(600_000),
            force_refresh: Some(false),
            op: Some(broca_core::VaultReadOp::Get),
        };
        let mut frames = records("asked", 1);
        for frame in &mut frames {
            if let BillingEvent::RunStarted { config, .. } = &mut frame.event {
                config.auth_selection.as_mut().unwrap().vault_request = Some(request.clone());
            }
        }
        store
            .emit_export_run(&frames, &RunId("asked".into()))
            .unwrap();
        let rows = export_fact_rows(&store.conn.lock().unwrap());
        let stored: serde_json::Value = serde_json::from_slice(&rows[0].3).unwrap();
        // The operation and both parameters are on the shipped fact; a false force_refresh is
        // spelled out.
        assert_eq!(
            stored["vault_request"],
            serde_json::json!({"min_ttl_ms": 600_000, "force_refresh": false, "op": "get"})
        );
        let page = store.read_export_page(None, 1).unwrap();
        assert_eq!(
            page.facts[0].segment.as_session().unwrap().vault_request,
            Some(request)
        );
        drop(store);
        std::fs::remove_dir_all(root).unwrap();
    }

    fn export_fact_index_names(conn: &Connection) -> Vec<String> {
        let mut statement = conn
            .prepare("PRAGMA index_list('export_facts')")
            .expect("list export fact indexes");
        statement
            .query_map([], |row| row.get::<_, String>(1))
            .expect("query export fact indexes")
            .collect::<Result<Vec<_>, _>>()
            .expect("decode export fact index names")
    }

    fn export_fact_column_names(conn: &Connection) -> Vec<String> {
        let mut statement = conn
            .prepare("PRAGMA table_info(export_facts)")
            .expect("list export fact columns");
        statement
            .query_map([], |row| row.get::<_, String>(1))
            .expect("query export fact columns")
            .collect::<Result<Vec<_>, _>>()
            .expect("decode export fact column names")
    }

    fn export_fact_rows(conn: &Connection) -> Vec<(i64, String, String, Vec<u8>)> {
        let mut statement = conn
            .prepare(
                "SELECT export_seq, fact_id, run_id, CAST(segment_json AS BLOB)
                   FROM export_facts ORDER BY export_seq",
            )
            .expect("prepare export fact snapshot");
        statement
            .query_map([], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
            })
            .expect("query export fact snapshot")
            .collect::<Result<Vec<_>, _>>()
            .expect("decode export fact snapshot")
    }

    #[test]
    fn session_column_migration_is_idempotent_and_preserves_other_data() {
        let conn = Connection::open_in_memory().expect("open legacy export database");
        conn.execute_batch(
            "CREATE TABLE export_facts (
                 export_seq   INTEGER PRIMARY KEY AUTOINCREMENT,
                 fact_id      TEXT NOT NULL UNIQUE,
                 session      TEXT NOT NULL,
                 run_id       TEXT NOT NULL,
                 segment_json TEXT NOT NULL
             );
             CREATE INDEX export_facts_run_id ON export_facts(run_id);
             INSERT INTO export_facts
                 (export_seq, fact_id, session, run_id, segment_json)
             VALUES
                 (4, 'billing-fact-4', '{\"session\":\"four\"}', 'run-4',
                  '{\"run_id\":\"run-4\",\"session\":{\"session\":\"four\"}}'),
                 (9, 'billing-fact-9', '{\"session\":\"nine\"}', 'run-9',
                  '{\"run_id\":\"run-9\",\"session\":{\"session\":\"nine\"}}');",
        )
        .expect("create populated legacy export schema");
        let before = export_fact_rows(&conn);

        init_schema(&conn).expect("migrate legacy export schema");
        assert_eq!(
            export_fact_column_names(&conn),
            ["export_seq", "fact_id", "run_id", "segment_json"]
        );
        assert_eq!(export_fact_rows(&conn), before);

        init_schema(&conn).expect("rerun export schema migration");
        assert_eq!(
            export_fact_column_names(&conn),
            ["export_seq", "fact_id", "run_id", "segment_json"]
        );
        assert_eq!(export_fact_rows(&conn), before);
    }

    #[test]
    fn emitted_segment_json_matches_pre_column_removal_fixture_byte_for_byte() {
        // The one deliberate difference from the pre-column-removal bytes is the charge-basis
        // group: a newly derived fact carries none of `charge_basis`,
        // `charge_basis_mapping_version` and `charge_basis_overrides`, because the spending
        // tracker values new usage. Facts already stored with them keep their bytes;
        // broca-core's `a_stored_fact_reserializes_to_its_stored_bytes` pins that.
        const PRE_COLUMN_REMOVAL_SEGMENT_JSON: &str = concat!(
            r#"{"run_id":"run-export-fixture","session":{"project_root":"/tmp/export","harness":"runner","session":"metered"},"segment_ordinal":0,"#,
            r#""fact_id":"f88b51a02c4a07dc832eaef5c1cf738610301c4935be970a290bdf515d289400","provider":"xai","model":"grok-4","#,
            r#""auth_selection":"apikey:xai:work","usage_policy_version":2,"#,
            r#""usage":{"input_tokens":10,"cached_input_tokens":0,"cache_write_tokens":0,"output_tokens":2,"reasoning_tokens":0},"retries_used":0,"#,
            r#""pricing_at_ms":100,"pricing_at_precision":"exact","occurred_at_ms":200,"occurred_at_precision":"terminal","terminal_reason":"completed"}"#,
        );

        let root = broca_test_support::scratch_root().join(format!(
            "broca-export-segment-json-fixture-{}-{}",
            std::process::id(),
            test_fixture_nonce()
        ));
        std::fs::create_dir_all(&root).expect("create segment fixture directory");
        let db = root.join("store.db");
        {
            let conn = Connection::open(&db).expect("open segment fixture database");
            conn.execute_batch(
                "CREATE TABLE export_meta (
                     id                  INTEGER PRIMARY KEY CHECK (id = 1),
                     source_epoch        INTEGER NOT NULL DEFAULT 1,
                     source_instance_id  TEXT NOT NULL,
                     high_water          INTEGER NOT NULL DEFAULT 0
                 );
                 INSERT INTO export_meta
                     (id, source_epoch, source_instance_id, high_water)
                 VALUES (1, 1, 'pre-column-removal-fixture-source', 0);
                 CREATE TABLE export_facts (
                     export_seq   INTEGER PRIMARY KEY AUTOINCREMENT,
                     fact_id      TEXT NOT NULL UNIQUE,
                     session      TEXT NOT NULL,
                     run_id       TEXT NOT NULL,
                     segment_json TEXT NOT NULL
                 );",
            )
            .expect("create pre-column-removal export schema");
        }

        let store = SqliteStore::open(&db).expect("migrate and open segment fixture database");
        let run_id = RunId("run-export-fixture".into());
        let mut historical_records = records(&run_id.0, 1);
        // Old usage writers recorded every zero explicitly. Keep those measurements
        // in this historical-byte fixture; new unreported usage omits the keys.
        for frame in &mut historical_records {
            if let BillingEvent::StepFinished { usage, .. } = &mut frame.event {
                usage.cached_input_tokens = Some(0);
                usage.cache_write_tokens = Some(0);
                usage.reasoning_tokens = Some(0);
            }
        }
        store
            .emit_export_run(&historical_records, &run_id)
            .expect("emit fixture export fact");
        let stored_bytes = store
            .conn
            .lock()
            .expect("lock segment fixture database")
            .query_row(
                "SELECT CAST(segment_json AS BLOB) FROM export_facts WHERE export_seq=1",
                [],
                |row| row.get::<_, Vec<u8>>(0),
            )
            .expect("read raw segment_json bytes");
        assert_eq!(stored_bytes, PRE_COLUMN_REMOVAL_SEGMENT_JSON.as_bytes());

        let page = store
            .read_export_page(None, 1)
            .expect("round-trip fixture export fact");
        let round_tripped = serde_json::to_string(&page.facts[0].segment)
            .expect("serialize round-tripped fixture export fact");
        assert_eq!(
            round_tripped.as_bytes(),
            PRE_COLUMN_REMOVAL_SEGMENT_JSON.as_bytes()
        );

        drop(store);
        std::fs::remove_dir_all(root).expect("remove segment fixture directory");
    }

    #[test]
    fn fresh_schema_keeps_unique_fact_id_index_without_redundant_named_index() {
        let store = SqliteStore::open_in_memory().expect("open fresh export store");
        let conn = store.conn.lock().expect("lock export store");
        let indexes = export_fact_index_names(&conn);

        assert!(!indexes.iter().any(|name| name == "export_facts_fact_id"));
        assert!(
            indexes
                .iter()
                .any(|name| name.starts_with("sqlite_autoindex_export_facts_")),
            "the fact_id UNIQUE constraint must retain its SQLite auto-index"
        );
    }

    #[test]
    fn open_drops_redundant_fact_id_index_from_legacy_schema() {
        let root = broca_test_support::scratch_root().join(format!(
            "broca-export-index-migration-{}-{}",
            std::process::id(),
            test_fixture_nonce()
        ));
        std::fs::create_dir_all(&root).expect("create migration test directory");
        let db = root.join("store.db");
        {
            let conn = Connection::open(&db).expect("open legacy export database");
            conn.execute_batch(
                "CREATE TABLE export_facts (
                     export_seq   INTEGER PRIMARY KEY AUTOINCREMENT,
                     fact_id      TEXT NOT NULL UNIQUE,
                     session      TEXT NOT NULL,
                     run_id       TEXT NOT NULL,
                     segment_json TEXT NOT NULL
                 );
                 CREATE INDEX export_facts_fact_id ON export_facts(fact_id);
                 CREATE INDEX export_facts_run_id ON export_facts(run_id);",
            )
            .expect("create legacy export schema");
            assert!(
                export_fact_index_names(&conn)
                    .iter()
                    .any(|name| name == "export_facts_fact_id"),
                "the fixture must contain the legacy duplicate index"
            );
        }

        let store = SqliteStore::open(&db).expect("open and migrate legacy export database");
        {
            let conn = store.conn.lock().expect("lock migrated export store");
            let indexes = export_fact_index_names(&conn);
            assert!(!indexes.iter().any(|name| name == "export_facts_fact_id"));
            assert!(indexes.iter().any(|name| name == "export_facts_run_id"));
            assert!(
                indexes
                    .iter()
                    .any(|name| name.starts_with("sqlite_autoindex_export_facts_")),
                "migration must preserve fact_id uniqueness"
            );
        }
        drop(store);
        std::fs::remove_dir_all(root).expect("remove migration test directory");
    }

    #[test]
    fn emits_idempotent_multi_segment_page_and_persists_high_water() {
        let store = SqliteStore::open_in_memory().unwrap();
        let run_id = RunId("run-export".into());
        let records = records(&run_id.0, 2);
        store.emit_export_run(&records, &run_id).unwrap();
        assert_eq!(store.high_water(), 2);
        store.emit_export_run(&records, &run_id).unwrap();
        assert_eq!(store.high_water(), 2);

        let page = store.read_export_page(None, 1).unwrap();
        assert_eq!(page.facts.len(), 1);
        assert_eq!(page.facts[0].export_seq, 1);
        assert_eq!(
            page.facts[0].segment.as_session().unwrap().segment_ordinal,
            0
        );
        assert_eq!(
            page.facts[0].segment.as_session().unwrap().charge_basis,
            None,
            "a new fact records no charge basis"
        );
        assert_eq!(
            page.facts[0]
                .segment
                .as_session()
                .unwrap()
                .usage_policy_version,
            Some(2)
        );
        let segment_json = serde_json::to_value(&page.facts[0].segment).unwrap();
        assert_eq!(
            segment_json["usage_policy_version"], 2,
            "the persisted export fact must expose a queryable numeric policy version"
        );

        let mut legacy_json = segment_json;
        legacy_json
            .as_object_mut()
            .unwrap()
            .remove("usage_policy_version");
        let legacy: broca_core::SpendSegment = serde_json::from_value(legacy_json).unwrap();
        assert_eq!(legacy.usage_policy_version, None);
        assert!(
            serde_json::to_value(&legacy)
                .unwrap()
                .get("usage_policy_version")
                .is_none(),
            "reading an old fact must not back-stamp the field on re-export"
        );
        assert_eq!(
            page.facts[0]
                .segment
                .as_session()
                .unwrap()
                .usage
                .input_tokens,
            Some(10)
        );
        assert_eq!(
            page.next,
            Some(ExportCursor {
                source_instance_id: page.source_instance_id.clone(),
                source_epoch: 1,
                export_seq: 1
            })
        );
        assert_eq!(page.high_water, 2);

        let second = store.read_export_page(page.next, 1).unwrap();
        assert_eq!(second.facts.len(), 1);
        assert_eq!(second.facts[0].export_seq, 2);
        assert_eq!(
            second.facts[0]
                .segment
                .as_session()
                .unwrap()
                .segment_ordinal,
            1
        );
        assert_eq!(
            second.facts[0]
                .segment
                .as_session()
                .unwrap()
                .usage_policy_version,
            Some(2)
        );
        assert_eq!(
            second.next,
            Some(ExportCursor {
                source_instance_id: second.source_instance_id.clone(),
                source_epoch: 1,
                export_seq: 2
            })
        );

        let legacy_segment_json = serde_json::to_string(&legacy).unwrap();
        {
            let conn = store.conn.lock().unwrap();
            conn.execute(
                "UPDATE export_facts SET segment_json=?1 WHERE export_seq=1",
                [&legacy_segment_json],
            )
            .unwrap();
        }
        store.emit_export_run(&records, &run_id).unwrap();
        let stored_segment_json = store
            .conn
            .lock()
            .unwrap()
            .query_row(
                "SELECT segment_json FROM export_facts WHERE export_seq=1",
                [],
                |row| row.get::<_, String>(0),
            )
            .unwrap();
        assert_eq!(
            stored_segment_json, legacy_segment_json,
            "re-emitting a run must not back-stamp or rewrite an immutable existing fact"
        );
        assert_eq!(store.high_water(), 2);
    }

    #[test]
    fn high_water_and_source_identity_survive_reopen() {
        let path = broca_test_support::scratch_root().join(format!(
            "broca-export-reopen-{}-{}.db",
            std::process::id(),
            1
        ));
        let _ = std::fs::remove_file(&path);
        let run_id = RunId("run-reopen".into());
        let source_instance_id;
        {
            let store = SqliteStore::open(&path).unwrap();
            source_instance_id = store.source_instance_id().to_string();
            store
                .emit_export_run(&records(&run_id.0, 1), &run_id)
                .unwrap();
            assert_eq!(store.high_water(), 1);
        }
        let reopened = SqliteStore::open(&path).unwrap();
        assert_eq!(reopened.source_instance_id(), source_instance_id);
        assert_eq!(reopened.high_water(), 1);
        assert_eq!(reopened.read_export_page(None, 10).unwrap().facts.len(), 1);
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn source_identity_getters_use_the_open_time_cache() {
        let store = SqliteStore::open_in_memory().unwrap();
        let source_instance_id = store.source_instance_id().to_string();
        let source_epoch = store.source_epoch();
        {
            let conn = store.conn.lock().unwrap();
            conn.execute(
                "UPDATE export_meta SET source_instance_id='changed', source_epoch=42 WHERE id=1",
                [],
            )
            .unwrap();
        }

        assert_eq!(store.source_instance_id(), source_instance_id);
        assert_eq!(store.source_epoch(), source_epoch);
    }

    #[test]
    fn stale_epoch_is_typed_and_collision_keeps_original() {
        let store = SqliteStore::open_in_memory().unwrap();
        let run_id = RunId("run-collision".into());
        let records = records(&run_id.0, 1);
        store.emit_export_run(&records, &run_id).unwrap();
        let original = store.read_export_page(None, 10).unwrap().facts[0]
            .segment
            .clone();
        {
            let conn = store.conn.lock().unwrap();
            conn.execute("UPDATE export_meta SET source_epoch=2 WHERE id=1", [])
                .unwrap();
        }
        let error = store
            .read_export_page(
                Some(ExportCursor {
                    source_instance_id: store.source_instance_id().to_string(),
                    source_epoch: 1,
                    export_seq: 0,
                }),
                10,
            )
            .unwrap_err();
        assert_eq!(
            error,
            ExportError::EpochChanged {
                source_instance_id: store.source_instance_id().to_string(),
                source_epoch: 2,
                high_water: 1
            }
        );

        // A fact an older build stored with its charge basis keeps those bytes when this build
        // derives it again without the retired fields.
        let mut stamped = serde_json::to_value(original.as_session().unwrap()).unwrap();
        stamped["charge_basis"] = serde_json::json!("metered_api");
        stamped["charge_basis_mapping_version"] = serde_json::json!(6);
        stamped["charge_basis_overrides"] = serde_json::json!("none");
        let stamped: SpendSegment = serde_json::from_value(stamped).unwrap();
        let stamped_bytes = serde_json::to_string(&stamped).unwrap();
        store
            .conn
            .lock()
            .unwrap()
            .execute(
                "UPDATE export_facts SET segment_json=?1 WHERE export_seq=1",
                [&stamped_bytes],
            )
            .unwrap();
        let current = compute_segments_for_run(&records, &run_id, store.source_instance_id());
        assert_eq!(
            classify_collision(&stamped_bytes, &serde_json::to_string(&current[0]).unwrap()),
            CollisionKind::ChargeBasisRetired {
                retired: vec![
                    "charge_basis".into(),
                    "charge_basis_mapping_version".into(),
                    "charge_basis_overrides".into()
                ],
                added: vec![],
            }
        );
        store.emit_export_run(&records, &run_id).unwrap();
        let rows = export_fact_rows(&store.conn.lock().unwrap());
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].3, stamped_bytes.as_bytes());
        assert_eq!(store.high_water(), 1);
    }

    /// A run that ended before it chose a sign-in sent no request, so its segment is written
    /// counted in attempts. An older build stored that segment unmarked and stamped with a
    /// charge basis. Re-deriving it over those bytes would retire the charge-basis group with
    /// `usage_in_attempts` as an added key, quietly. The export does not even get that far:
    /// it finds the stored segment unmarked and keeps the run unmarked, a plain retirement.
    /// Either way the stored bytes stay.
    #[test]
    fn a_stamped_pre_sign_in_segment_retires_quietly_and_keeps_its_bytes() {
        let store = SqliteStore::open_in_memory().unwrap();
        let run_id = RunId("run-pre-sign-in".into());
        let mut records = records(&run_id.0, 0);
        let BillingEvent::RunStarted { config, .. } = &mut records[0].event else {
            panic!("the run starts first");
        };
        config.auth_selection = None;
        store
            .emit_export_run_with_attempts(&records, &run_id, &[])
            .unwrap();
        let fresh = store.read_export_page(None, 10).unwrap().facts;
        assert_eq!(fresh.len(), 1);
        let current = fresh[0].segment.as_session().unwrap().clone();
        assert!(current.auth_selection.is_none() && current.usage_in_attempts);
        let current_bytes = serde_json::to_string(&current).unwrap();
        let stamped = |digest: Option<&str>| {
            let mut stamped = current.clone();
            stamped.usage_in_attempts = false;
            stamped.charge_basis = Some(broca_core::ChargeBasis::Unknown);
            stamped.charge_basis_mapping_version = Some(6);
            stamped.charge_basis_overrides = digest.map(str::to_owned);
            serde_json::to_string(&stamped).unwrap()
        };
        for (digest, retired) in [
            (Some("none"), &CHARGE_BASIS_GROUP[..]),
            (None, &CHARGE_BASIS_GROUP[..2]),
        ] {
            assert_eq!(
                classify_collision(&stamped(digest), &current_bytes),
                CollisionKind::ChargeBasisRetired {
                    retired: retired.iter().map(|key| (*key).to_string()).collect(),
                    added: vec!["usage_in_attempts".into()],
                }
            );
        }

        let stamped_bytes = stamped(Some("none"));
        store
            .conn
            .lock()
            .unwrap()
            .execute(
                "UPDATE export_facts SET segment_json=?2 WHERE fact_id=?1",
                rusqlite::params![current.fact_id, stamped_bytes],
            )
            .unwrap();
        let stored = export_fact_rows(&store.conn.lock().unwrap());
        assert_eq!(stored.len(), 1);
        store
            .emit_export_run_with_attempts(&records, &run_id, &[])
            .unwrap();
        store.emit_export_run(&records, &run_id).unwrap();
        assert_eq!(export_fact_rows(&store.conn.lock().unwrap()), stored);
        assert_eq!(store.high_water(), 1);
    }
}

#[cfg(test)]
mod collision_tests {
    use super::{classify_collision, CollisionKind};

    /// The measured production case for the BENIGN arm: a fact predating an added field, where
    /// the stored bytes are a strict subset of the current segment.
    #[test]
    fn a_fact_predating_an_added_field_is_evolution_not_a_disagreement() {
        let stored = r#"{"fact_id":"a","input_tokens":13,"account_ref":"d4bc9dbc"}"#;
        let current = r#"{"fact_id":"a","input_tokens":13,"account_ref":"d4bc9dbc","resolved_credential_id":"apikey:openai"}"#;
        assert_eq!(
            classify_collision(stored, current),
            CollisionKind::SchemaEvolution
        );
    }

    /// The arm the warning exists for: same identity, same field, different answer.
    #[test]
    fn a_changed_value_names_its_field_and_stays_loud() {
        let stored = r#"{"fact_id":"a","input_tokens":13}"#;
        let current = r#"{"fact_id":"a","input_tokens":99}"#;
        assert_eq!(
            classify_collision(stored, current),
            CollisionKind::ValueDisagreement {
                fields: vec!["input_tokens".to_string()]
            }
        );
    }

    /// Key iteration is lexicographic, so a derivation stamp can sort before usage.
    /// Report every differing field: returning at the stamp would hide usage disagreements.
    #[test]
    fn a_real_disagreement_is_reported_even_when_a_stamp_sorts_ahead_of_it() {
        let stored = r#"{"charge_basis_mapping_version":3,"usage":{"input_tokens":13}}"#;
        let current = r#"{"charge_basis_mapping_version":4,"usage":{"input_tokens":99}}"#;
        let CollisionKind::ValueDisagreement { fields } = classify_collision(stored, current)
        else {
            panic!("a changed usage must be loud even beside a moved derivation stamp");
        };
        assert!(
            fields.iter().any(|f| f == "usage"),
            "the masked field must be named; got {fields:?}"
        );
        assert!(
            fields.iter().any(|f| f == "charge_basis_mapping_version"),
            "the stamp belongs beside it, so a reader can see it is incidental; got {fields:?}"
        );
    }

    /// A mapping-version change with identical usage is not a value disagreement.
    /// It takes a separate classification arm from a newly added field.
    #[test]
    fn a_moved_derivation_stamp_alone_is_expected_rather_than_a_disagreement() {
        let stored = r#"{"charge_basis_mapping_version":3,"usage":{"input_tokens":13}}"#;
        let current = r#"{"charge_basis_mapping_version":4,"usage":{"input_tokens":13}}"#;
        assert_eq!(
            classify_collision(stored, current),
            CollisionKind::DerivationVersionChange {
                stamps: vec!["charge_basis_mapping_version".to_string()],
                added: vec![],
            }
        );
    }

    /// A field the current segment NO LONGER emits is not the benign direction: the current
    /// derivation would ship less than what already shipped under this identity.
    #[test]
    fn a_dropped_field_is_loud_because_shipping_less_is_not_evolution() {
        let stored = r#"{"fact_id":"a","input_tokens":13,"account_ref":"d4bc9dbc"}"#;
        let current = r#"{"fact_id":"a","input_tokens":13}"#;
        assert_eq!(
            classify_collision(stored, current),
            CollisionKind::ValueDisagreement {
                fields: vec!["account_ref".to_string()]
            }
        );
    }

    /// Byte-identical is the overwhelming majority and must not reach any log arm.
    #[test]
    fn identical_segments_say_nothing() {
        let same = r#"{"fact_id":"a","input_tokens":13}"#;
        assert_eq!(classify_collision(same, same), CollisionKind::Identical);
    }

    /// Fail toward loud: an unparseable stored segment is not an added field, and treating it
    /// as evolution would silence a genuinely corrupt row.
    #[test]
    fn an_unparseable_segment_is_loud_rather_than_assumed_benign() {
        assert_eq!(
            classify_collision("not json", r#"{"fact_id":"a"}"#),
            CollisionKind::ValueDisagreement {
                fields: vec!["<unparseable segment>".to_string()]
            }
        );
    }

    /// Bytes differ, maps are EQUAL, nothing was added. Reporting this as the added-field case
    /// would name a schema change that did not happen.
    ///
    /// Unreachable while `serde_json::Map` is a `BTreeMap` -- which is a fact about another
    /// crate's feature resolution, not about this code, so it is asserted here rather than
    /// assumed. Enabling `preserve_order` anywhere in the tree makes it live immediately.
    #[test]
    fn equal_maps_in_different_bytes_are_not_the_added_field_case() {
        let stored = r#"{"a":1,"b":2}"#;
        let current = r#"{"b":2,"a":1}"#;
        assert_eq!(
            classify_collision(stored, current),
            CollisionKind::EquivalentBytes
        );
    }

    /// The control that keeps the arm above honest: a genuine addition must still be evolution,
    /// so the new branch cannot be satisfied by routing everything to EquivalentBytes.
    #[test]
    fn a_genuine_addition_is_still_evolution_not_equivalent_bytes() {
        let stored = r#"{"a":1}"#;
        let current = r#"{"a":1,"b":2}"#;
        assert_eq!(
            classify_collision(stored, current),
            CollisionKind::SchemaEvolution
        );
    }

    /// An override swap that leaves this fact's basis alone moves only the override digest.
    /// That is the same actionless event as a shipped-table bump, so it takes the same arm.
    #[test]
    fn a_moved_override_digest_alone_is_a_derivation_stamp_change() {
        let stored = r#"{"charge_basis":"metered_api","charge_basis_mapping_version":4,"charge_basis_overrides":"none","usage":{"input_tokens":13}}"#;
        let current = r#"{"charge_basis":"metered_api","charge_basis_mapping_version":4,"charge_basis_overrides":"2d711642b726b04401627ca9fbac32f5c8530fb1903cc4db02258717921a4881","usage":{"input_tokens":13}}"#;
        assert_eq!(
            classify_collision(stored, current),
            CollisionKind::DerivationVersionChange {
                stamps: vec!["charge_basis_overrides".to_string()],
                added: vec![],
            }
        );
    }

    /// An override that changed THIS fact's answer moves the digest and `charge_basis`
    /// together. The digest being a stamp must not quiet that: `charge_basis` is a value.
    #[test]
    fn a_moved_override_digest_beside_a_changed_charge_basis_stays_loud() {
        let stored = r#"{"charge_basis":"subscription_included","charge_basis_mapping_version":4,"charge_basis_overrides":"none","usage":{"input_tokens":13}}"#;
        let current = r#"{"charge_basis":"metered_api","charge_basis_mapping_version":4,"charge_basis_overrides":"2d711642b726b04401627ca9fbac32f5c8530fb1903cc4db02258717921a4881","usage":{"input_tokens":13}}"#;
        assert_eq!(
            classify_collision(stored, current),
            CollisionKind::ValueDisagreement {
                fields: vec![
                    "charge_basis".to_string(),
                    "charge_basis_overrides".to_string()
                ]
            }
        );
    }

    /// THE MEASURED PRODUCTION SHAPE: the stamp moved AND a field was added, together. Before
    /// this was carried the message said the fact differed ONLY on the stamp, which was the
    /// fourth instance in this one function of an arm asserting more than its condition
    /// established -- and unlike the other three, it was the case that actually occurs.
    #[test]
    fn a_stamp_and_an_addition_together_name_both_rather_than_only_the_stamp() {
        let stored = r#"{"charge_basis_mapping_version":3,"usage":{"input_tokens":13}}"#;
        let current = r#"{"charge_basis_mapping_version":4,"resolved_credential_id":"x","usage":{"input_tokens":13}}"#;
        assert_eq!(
            classify_collision(stored, current),
            CollisionKind::DerivationVersionChange {
                stamps: vec!["charge_basis_mapping_version".to_string()],
                added: vec!["resolved_credential_id".to_string()],
            }
        );
    }

    fn keys(names: &[&str]) -> Vec<String> {
        names.iter().map(|name| (*name).to_string()).collect()
    }

    const GROUP: [&str; 3] = [
        "charge_basis",
        "charge_basis_mapping_version",
        "charge_basis_overrides",
    ];

    /// A segment stored with the whole group re-derives without it: the retirement.
    #[test]
    fn a_stamped_segment_rederived_without_the_group_is_retired() {
        let stored = r#"{"charge_basis":"metered_api","charge_basis_mapping_version":6,"charge_basis_overrides":"none","fact_id":"a","usage":{"input_tokens":13}}"#;
        let current = r#"{"fact_id":"a","usage":{"input_tokens":13}}"#;
        assert_eq!(
            classify_collision(stored, current),
            CollisionKind::ChargeBasisRetired {
                retired: keys(&GROUP),
                added: vec![],
            }
        );
    }

    /// A segment from before the override digest carries only the basis and version; it
    /// retires those two, and a field the current segment adds rides in the same result.
    #[test]
    fn a_pre_digest_segment_retires_its_basis_and_version_with_added_fields() {
        let stored = r#"{"charge_basis":"unknown","charge_basis_mapping_version":1,"fact_id":"a","usage":{"input_tokens":13}}"#;
        let current = r#"{"fact_id":"a","resolved_credential_id":"x","usage":{"input_tokens":13}}"#;
        assert_eq!(
            classify_collision(stored, current),
            CollisionKind::ChargeBasisRetired {
                retired: keys(&["charge_basis", "charge_basis_mapping_version"]),
                added: keys(&["resolved_credential_id"]),
            }
        );
        // The pre-digest reader also accepted a null digest; that key retires with the rest.
        let stored = r#"{"charge_basis":"unknown","charge_basis_mapping_version":1,"charge_basis_overrides":null,"fact_id":"a"}"#;
        assert_eq!(
            classify_collision(stored, r#"{"fact_id":"a"}"#),
            CollisionKind::ChargeBasisRetired {
                retired: keys(&GROUP),
                added: vec![],
            }
        );
    }

    /// An attempt fact was only ever written with the whole group, so only that shape retires.
    #[test]
    fn an_attempt_retires_only_a_complete_group() {
        let current = r#"{"fact_id":"a","kind":"model_attempt"}"#;
        let complete = r#"{"charge_basis":"subscription_included","charge_basis_mapping_version":6,"charge_basis_overrides":"none","fact_id":"a","kind":"model_attempt"}"#;
        assert_eq!(
            classify_collision(complete, current),
            CollisionKind::ChargeBasisRetired {
                retired: keys(&GROUP),
                added: vec![],
            }
        );
        for stored in [
            r#"{"charge_basis":"metered_api","charge_basis_mapping_version":6,"fact_id":"a","kind":"model_attempt"}"#,
            r#"{"charge_basis":"metered_api","charge_basis_mapping_version":6,"charge_basis_overrides":null,"fact_id":"a","kind":"model_attempt"}"#,
        ] {
            assert!(
                matches!(
                    classify_collision(stored, current),
                    CollisionKind::ValueDisagreement { .. }
                ),
                "{stored}"
            );
        }
    }

    /// Dropping part of the stored group is not the retirement: the current fact keeps some of
    /// the answer and loses the rest.
    #[test]
    fn a_partly_dropped_group_is_a_disagreement() {
        let stored = r#"{"charge_basis":"metered_api","charge_basis_mapping_version":6,"charge_basis_overrides":"none","fact_id":"a"}"#;
        assert_eq!(
            classify_collision(
                stored,
                r#"{"charge_basis":"metered_api","charge_basis_mapping_version":6,"fact_id":"a"}"#
            ),
            CollisionKind::ValueDisagreement {
                fields: keys(&["charge_basis_overrides"])
            }
        );
        assert_eq!(
            classify_collision(stored, r#"{"charge_basis_overrides":"none","fact_id":"a"}"#),
            CollisionKind::ValueDisagreement {
                fields: keys(&["charge_basis", "charge_basis_mapping_version"])
            }
        );
        // A stamp dropped while another moves is not a moved stamp either.
        assert_eq!(
            classify_collision(
                stored,
                r#"{"charge_basis":"metered_api","charge_basis_mapping_version":7,"fact_id":"a"}"#
            ),
            CollisionKind::ValueDisagreement {
                fields: keys(&["charge_basis_mapping_version", "charge_basis_overrides"])
            }
        );
    }

    /// The retirement beside any other difference is loud, and the list names every differing
    /// key, the retired ones included.
    #[test]
    fn a_retirement_beside_another_change_lists_every_differing_key() {
        let stored = r#"{"account_ref":"acct","charge_basis":"metered_api","charge_basis_mapping_version":6,"charge_basis_overrides":"none","fact_id":"a","usage":{"input_tokens":13}}"#;
        assert_eq!(
            classify_collision(
                stored,
                r#"{"account_ref":"acct","fact_id":"a","resolved_credential_id":"x","usage":{"input_tokens":99}}"#
            ),
            CollisionKind::ValueDisagreement {
                fields: keys(&[
                    "charge_basis",
                    "charge_basis_mapping_version",
                    "charge_basis_overrides",
                    "usage"
                ])
            }
        );
        assert_eq!(
            classify_collision(
                stored,
                r#"{"account_ref":"other","fact_id":"a","usage":{"input_tokens":13}}"#
            ),
            CollisionKind::ValueDisagreement {
                fields: keys(&[
                    "account_ref",
                    "charge_basis",
                    "charge_basis_mapping_version",
                    "charge_basis_overrides"
                ])
            }
        );
        assert_eq!(
            classify_collision(stored, r#"{"fact_id":"a","usage":{"input_tokens":13}}"#),
            CollisionKind::ValueDisagreement {
                fields: keys(&[
                    "account_ref",
                    "charge_basis",
                    "charge_basis_mapping_version",
                    "charge_basis_overrides"
                ])
            }
        );
    }

    /// A stored group no build wrote is not retired quietly, even when the current fact drops
    /// all of it: a missing basis, a basis outside the enum, or a version that is not a number.
    #[test]
    fn a_malformed_stored_group_stays_loud() {
        let current = r#"{"fact_id":"a"}"#;
        for (stored, fields) in [
            (
                r#"{"charge_basis_mapping_version":6,"charge_basis_overrides":"none","fact_id":"a"}"#,
                keys(&["charge_basis_mapping_version", "charge_basis_overrides"]),
            ),
            (
                r#"{"charge_basis":"metered_api","fact_id":"a"}"#,
                keys(&["charge_basis"]),
            ),
            (
                r#"{"charge_basis":"free","charge_basis_mapping_version":6,"charge_basis_overrides":"none","fact_id":"a"}"#,
                keys(&GROUP),
            ),
            (
                r#"{"charge_basis":"metered_api","charge_basis_mapping_version":"6","charge_basis_overrides":"none","fact_id":"a"}"#,
                keys(&GROUP),
            ),
            (
                r#"{"charge_basis":"metered_api","charge_basis_mapping_version":6,"charge_basis_overrides":7,"fact_id":"a"}"#,
                keys(&GROUP),
            ),
        ] {
            assert_eq!(
                classify_collision(stored, current),
                CollisionKind::ValueDisagreement { fields },
                "{stored}"
            );
        }
    }

    /// The arms the retirement must not widen: a basis present on both sides with another
    /// answer is loud, and a current fact that adds the group to a stored fact without it (an
    /// older build re-deriving a newer fact) is the added-field case.
    #[test]
    fn retirement_leaves_the_other_charge_basis_arms_alone() {
        assert_eq!(
            classify_collision(
                r#"{"charge_basis":"metered_api","charge_basis_mapping_version":6,"charge_basis_overrides":"none"}"#,
                r#"{"charge_basis":"unknown","charge_basis_mapping_version":6,"charge_basis_overrides":"none"}"#
            ),
            CollisionKind::ValueDisagreement {
                fields: keys(&["charge_basis"])
            }
        );
        assert_eq!(
            classify_collision(
                r#"{"fact_id":"a"}"#,
                r#"{"charge_basis":"metered_api","charge_basis_mapping_version":6,"charge_basis_overrides":"none","fact_id":"a"}"#
            ),
            CollisionKind::SchemaEvolution
        );
    }
}

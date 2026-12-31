//! The durable intake for provider-held calls: which calls are registered with which provider
//! feed, what each feed's cursor and owed ack are, and a receipt per entry already settled.
//!
//! Feed ownership is decided from this store alone, never from `run-index.db`: that is a
//! rebuildable projection, and an entry must still be classed when its lineage is not indexed.
//! Every write is one synced transaction, so a crash leaves either the whole change or none.

use std::{
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

use broca_core::tool_plane::{LateResultRegistration, LateResultsIntake};
use broca_protocol::canonical_module;
use broca_store::older_copy::CopyNumber;
use cortexkit_role_tool_provider::late_results::{Cursor, IntakeKey};
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use serde::{Deserialize, Serialize};

mod shared_commit;
pub mod spending;
use shared_commit::{Change, SharedCommits};

pub(crate) const REGISTRATION_MARKER: &str = "late-results-registered";
pub const REBUILD_REQUIRED_MARKER: &str = "late-results-rebuild-required";

/// The schema number of `late-results.db`, which `release-manifest.json` declares under `stores`:
/// `ck` copies the database before an upgrade that changes it.
pub const SCHEMA_VERSION: i64 = 1;
/// The `broca_store::schema_digest` of the schema numbered [`SCHEMA_VERSION`].
#[cfg(test)]
const SCHEMA_DIGEST: &str = "8e54ca60fc31846d8535a0da297dfe2deb5eac78b61f1ca8bea7eed0acd34b28";

// subc-protocol 0.33.4 defines these two route-open refusals for a missing or ended
// scope. Keep the durable outbox states unchanged: even old failed rows are diagnostic
// rather than health failures, without making any completed attempt eligible for retry.
// A provider answer, including a refused answer, is not a route-open refusal.
const WITHDRAWAL_SCOPE_GONE: &str = "COALESCE(json_extract(detail, '$.code') IN ('scope_not_live', 'scope_ended') AND json_type(detail, '$.answer') IS NULL, 0)";

fn sync_marker(root: &Path, name: &str) -> Result<(), String> {
    let marker = root.join(name);
    broca_store::create_private_sqlite(&marker).map_err(|error| error.to_string())?;
    std::fs::OpenOptions::new()
        .write(true)
        .open(marker)
        .and_then(|file| broca_session_store::durable::sync(&file))
        .map_err(|error| error.to_string())?;
    broca_session_store::durable::sync_dir(root).map_err(|error| error.to_string())
}

/// A missing late-results.db is harmless only on a root that has never registered a held call:
/// one without the registration marker, which is written before a root's first registration. An
/// existing but unreadable database cannot prove that a lineage is unregistered.
pub(crate) fn retention_block_reason(
    root: &Path,
    lineage: &str,
) -> Result<Option<&'static str>, String> {
    if root
        .join(REBUILD_REQUIRED_MARKER)
        .try_exists()
        .map_err(|e| e.to_string())?
        || root
            .join("late-results.db.rebuild")
            .try_exists()
            .map_err(|e| e.to_string())?
    {
        return Ok(Some("provider_held_intake_unknown"));
    }
    let path = root.join("late-results.db");
    if !path.try_exists().map_err(|e| e.to_string())? {
        let prior_registration = root
            .join(REGISTRATION_MARKER)
            .try_exists()
            .map_err(|e| e.to_string())?;
        return Ok(prior_registration.then_some("provider_held_intake_unknown"));
    }
    let connection = Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
        .map_err(|error| error.to_string())?;
    let registered: bool = connection
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM registrations WHERE lineage = ?1)",
            [lineage],
            |row| row.get(0),
        )
        .map_err(|error| error.to_string())?;
    if registered {
        return Ok(Some("provider_held_registered"));
    }
    // Withdrawals can outlive their feed registration. The durable copy of the registration
    // identifies its lineage even after the session is gone.
    let has_withdrawals: bool = connection
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='held_withdrawals')",
            [],
            |row| row.get(0),
        )
        .map_err(|error| error.to_string())?;
    if !has_withdrawals {
        return Ok(None);
    }
    let unsettled: bool = connection
        .query_row(
            &format!(
                "SELECT EXISTS(SELECT 1 FROM held_withdrawals
                WHERE state IN ('watching','pending','failed') AND NOT ({WITHDRAWAL_SCOPE_GONE})
                  AND json_extract(registration, '$.lineage') = ?1)"
            ),
            [lineage],
            |row| row.get(0),
        )
        .map_err(|error| error.to_string())?;
    Ok(unsettled.then_some("provider_held_withdrawal_owed"))
}

/// The feed cursor as this store keeps it: the provider's incarnation plus the sequence the
/// provider said that incarnation's entries had reached.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FeedPosition {
    pub provider_incarnation: String,
    pub seq: u64,
}

impl FeedPosition {
    pub fn cursor(&self) -> Cursor {
        Cursor {
            provider_incarnation: self.provider_incarnation.clone(),
            seq: self.seq,
        }
    }
}

/// What the intake knows about one provider module's feed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FeedRow {
    pub module: String,
    pub position: Option<FeedPosition>,
    /// The module has entries to acknowledge on this feed.
    pub ack_owed: bool,
}

/// The most an entry's disposition says about it, for the receipt record.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Disposition {
    Delivered,
    NoOp,
}

impl Disposition {
    pub fn as_str(self) -> &'static str {
        match self {
            Disposition::Delivered => "delivered",
            Disposition::NoOp => "no_op",
        }
    }
}

/// Whether a registered call still needs its feed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RegistrationState {
    /// An older registration or one rebuilt from the chat. The epoch can be the run's.
    Registered,
    /// The registered scope is the dispatch route's, not a reconstruction from the run.
    DispatchScoped,
    /// A terminal was written for the call, or its batch commit barrier or seal was recorded, so
    /// the feed no longer has to wait for it. The row is kept so a later entry is still classed.
    Settled,
}

impl RegistrationState {
    fn from_str(value: &str) -> Self {
        match value {
            "registered" => RegistrationState::Registered,
            "settled" => RegistrationState::Settled,
            // Only a known older state can use the wider epoch check. Earlier readers
            // treat any non-settled state as registered and require an exact match.
            _ => RegistrationState::DispatchScoped,
        }
    }
}

/// One registered call, as the store holds it.
#[derive(Clone, Debug, PartialEq)]
pub struct RegistrationRow {
    pub call: LateResultRegistration,
    pub state: RegistrationState,
}

pub struct LateResultsStore {
    connection: Arc<Mutex<Connection>>,
    /// The writes of running turns. Everything else locks the connection itself.
    shared: Arc<SharedCommits>,
    spending: Mutex<spending::Bookkeeping>,
    path: PathBuf,
    held_history: std::sync::atomic::AtomicBool,
    /// The providers with a registered call that ended since their feed was last read for such
    /// calls. A provider can list the answer of every registered call in its feed, also of one it
    /// answered on the call itself, and keeps it until it is acknowledged. Only in memory: after a
    /// restart the next call to the provider names it again.
    ended_calls: Mutex<std::collections::BTreeSet<String>>,
}

impl LateResultsStore {
    /// Retention retires a whole lineage, including receipts whose registrations were already
    /// pruned. Feed positions and ack debt belong to the module, not to the deleted session.
    pub fn remove_lineage(&self, lineage: &str) -> Result<(), String> {
        let mut connection = self.lock()?;
        let transaction = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|error| error.to_string())?;
        transaction
            .execute("DELETE FROM registrations WHERE lineage = ?1", [lineage])
            .map_err(|error| error.to_string())?;
        let has_withdrawals: bool = transaction
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='held_withdrawals')",
                [],
                |row| row.get(0),
            )
            .map_err(|error| error.to_string())?;
        if has_withdrawals {
            transaction.execute("DELETE FROM held_withdrawals WHERE substr(call_key, 1, length(?1) + 1) = ?1 || ':'", [lineage]).map_err(|error| error.to_string())?;
        }
        transaction
            .execute(
                "DELETE FROM receipts WHERE substr(call_key, 1, length(?1) + 1) = ?1 || ':'",
                [lineage],
            )
            .map_err(|error| error.to_string())?;
        transaction.commit().map_err(|error| error.to_string())
    }

    /// Publish completeness only after all rebuilt rows have committed with synchronous FULL.
    /// A crash before the directory sync may leave the fence present, which safely repeats
    /// the rebuild; it must never publish a partial scan as complete.
    pub fn finish_rebuild(&self) -> Result<(), String> {
        self.finish_rebuild_with_sync(|root| {
            broca_session_store::durable::sync_dir(root).map_err(|error| error.to_string())
        })
    }

    fn finish_rebuild_with_sync(
        &self,
        sync: impl FnOnce(&Path) -> Result<(), String>,
    ) -> Result<(), String> {
        let root = self.path.parent().ok_or("intake store has no state root")?;
        match std::fs::remove_file(root.join(REBUILD_REQUIRED_MARKER)) {
            Ok(()) => sync(root),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => sync(root),
            Err(error) => Err(error.to_string()),
        }
    }

    /// Open the intake projection in `path`, creating it when absent.
    ///
    /// The caller owns rebuilding a missing projection before enabling feed intake: a store that
    /// was just created here holds no registration, so its answers are only safe once the
    /// rebuild scan has filled it.
    pub fn open(path: &Path) -> Result<Self, String> {
        Self::open_with_wal_recovery(path, false)
    }

    /// Open the store over the file at `path`, moving any write-ahead log SQLite left beside it
    /// out of the way instead of replaying it. A store being rebuilt replays the file's own
    /// journal: the frames there are the projection's last transaction, and replaying them
    /// over the replaced file would resurrect content the rebuild exists to regenerate.
    pub fn open_with_wal_recovery(path: &Path, replay_journal: bool) -> Result<Self, String> {
        let opened_at = std::time::Instant::now();
        let path = path.to_path_buf();
        if !path.try_exists().map_err(|error| error.to_string())? {
            let root = path.parent().ok_or("intake store has no state root")?;
            if retention_block_reason(root, "")?.is_some() {
                // A newly created database is not a completed rebuild. Keep retention fenced
                // across its creation; only a verified full scan can discharge this marker.
                sync_marker(root, REBUILD_REQUIRED_MARKER)?;
            }
        }
        if !replay_journal {
            for suffix in ["-wal", "-shm"] {
                let mut side = path.clone().into_os_string();
                side.push(suffix);
                let side = std::path::PathBuf::from(side);
                if side.exists() {
                    std::fs::remove_file(&side).map_err(|error| error.to_string())?;
                }
            }
        }
        // The store names sessions and late results, so like every other file under the state
        // root it is owner-only: created that way here, before SQLite opens it through the
        // process umask.
        broca_store::create_private_sqlite(&path)
            .map_err(|error| format!("create {} owner-only: {error}", path.display()))?;
        let prepared_at = std::time::Instant::now();
        #[cfg(test)]
        boot_io::record(|counts| counts.opens += 1);
        let copy_number = CopyNumber::of(&path);
        let mut connection = broca_store::open_sqlite_writer(&path, rusqlite::OpenFlags::default())
            .map_err(|error| error.to_string())?;
        let schema_at = std::time::Instant::now();
        tracing::debug!(target: "lifecycle",
            prepare_ms = prepared_at.duration_since(opened_at).as_millis() as u64,
            sqlite_open_ms = schema_at.duration_since(prepared_at).as_millis() as u64,
            "startup late-results schema begin");
        #[cfg(test)]
        boot_io::record(|counts| counts.schema_batches += 1);
        let older_copy = Self::initialize_schema(&mut connection, &copy_number)?;
        if older_copy {
            // A call registered since the copy was made is missing here, and an answer for it would
            // be acknowledged as nobody's. The fence comes before the new number, which would
            // otherwise make the copy look sound to the next start if this one stopped in between.
            let root = path.parent().ok_or("intake store has no state root")?;
            sync_marker(root, REBUILD_REQUIRED_MARKER)?;
            copy_number.renew(&connection)?;
            tracing::warn!(target: "late_results", path = %path.display(),
                "the late-results store is older than the chats beside it, so its calls are read from the chats again");
        }
        tracing::debug!(target: "lifecycle", elapsed_ms = schema_at.elapsed().as_millis() as u64,
            "startup late-results schema complete");
        let connection = Arc::new(Mutex::new(connection));
        let root = path.parent().ok_or("intake store has no state root")?;
        let store = Self {
            shared: SharedCommits::new(Arc::clone(&connection), root.to_path_buf(), copy_number),
            connection,
            spending: Mutex::default(),
            path,
            held_history: std::sync::atomic::AtomicBool::new(false),
            ended_calls: Mutex::default(),
        };
        // Backfill the rows Broca needs to send cancellation requests to providers after
        // a crash. Databases without call registrations need no writes for this.
        let calls: Vec<_> = store
            .unpruned_registration_rows()?
            .into_iter()
            .map(|row| row.call)
            .collect();
        store.register_calls(&calls)?;
        Ok(store)
    }

    /// Creates the tables that are missing. Returns whether the database is an older copy.
    fn initialize_schema(
        connection: &mut Connection,
        copy_number: &CopyNumber,
    ) -> Result<bool, String> {
        connection
            .execute_batch("PRAGMA journal_mode = DELETE; PRAGMA synchronous = FULL;")
            .map_err(|error| error.to_string())?;
        // Commit the fresh schema once without weakening the sync policy.
        let schema = connection
            .transaction()
            .map_err(|error| error.to_string())?;
        schema
            .execute_batch(
                "CREATE TABLE IF NOT EXISTS registrations (
                 module TEXT NOT NULL,
                 call_key TEXT NOT NULL,
                 lineage TEXT NOT NULL,
                 registration TEXT NOT NULL,
                 state TEXT NOT NULL DEFAULT 'registered',
                 PRIMARY KEY (module, call_key)
             );
             CREATE TABLE IF NOT EXISTS feeds (
                 module TEXT PRIMARY KEY,
                 provider_incarnation TEXT,
                 seq INTEGER,
                 ack_owed INTEGER NOT NULL DEFAULT 0
             );
             CREATE TABLE IF NOT EXISTS receipts (
                 provider TEXT NOT NULL,
                 custodian TEXT NOT NULL,
                 call_key TEXT NOT NULL,
                 event_id TEXT NOT NULL,
                 kind TEXT NOT NULL,
                 disposition TEXT NOT NULL,
                 PRIMARY KEY (provider, custodian, call_key, event_id)
             );",
            )
            .map_err(|error| error.to_string())?;
        // An entry of a call that isn't registered any more is settled without looking for its
        // receipt, so that receipt serves nothing. One is left behind when an ack reached the
        // provider and its answer was lost: the provider doesn't list the entry again.
        schema
            .execute(
                "DELETE FROM receipts WHERE NOT EXISTS (
                     SELECT 1 FROM registrations
                     WHERE registrations.module = receipts.provider
                       AND registrations.call_key = receipts.call_key)",
                [],
            )
            .map_err(|error| error.to_string())?;
        #[cfg(test)]
        if boot_io::INTERRUPT_SCHEMA.with(|pending| pending.replace(false)) {
            return Err("interrupted before committing the late-results schema".into());
        }
        let older_copy = copy_number
            .is_older_copy(&schema)
            .map_err(|error| error.to_string())?;
        schema.commit().map_err(|error| error.to_string())?;
        Ok(older_copy)
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Registration and feed snapshots already needed by boot discover history without a
    /// second marker probe or schema query. Feed rows survive registration pruning.
    pub fn has_held_history(&self) -> bool {
        self.held_history.load(std::sync::atomic::Ordering::Acquire)
    }

    /// The providers whose feed may hold answers of ended calls that nobody has read.
    pub(crate) fn providers_with_ended_calls(&self) -> Vec<String> {
        let ended = self.ended_calls.lock().expect("ended calls");
        ended.iter().cloned().collect()
    }

    pub(crate) fn note_ended_calls<'a>(&self, modules: impl IntoIterator<Item = &'a str>) {
        let mut ended = self.ended_calls.lock().expect("ended calls");
        ended.extend(modules.into_iter().map(|m| canonical_module(m).to_owned()));
    }

    /// Forget that calls to `module` ended, just before its feed is read: a call that ends during
    /// the read names the provider again.
    pub(crate) fn forget_ended_calls(&self, module: &str) {
        let mut ended = self.ended_calls.lock().expect("ended calls");
        ended.remove(canonical_module(module));
    }

    pub fn recovery_snapshot(
        &self,
    ) -> Result<
        (
            Vec<LateResultRegistration>,
            std::collections::BTreeSet<String>,
        ),
        String,
    > {
        let calls = self.registrations()?;
        let mut modules: std::collections::BTreeSet<_> =
            self.feeds()?.into_iter().map(|feed| feed.module).collect();
        modules.extend(
            calls
                .iter()
                .map(|call| canonical_module(&call.module).to_owned()),
        );
        Ok((calls, modules))
    }

    fn lock(&self) -> Result<std::sync::MutexGuard<'_, Connection>, String> {
        self.connection.lock().map_err(|error| error.to_string())
    }

    /// Every registration, in a stable order.
    pub fn registrations(&self) -> Result<Vec<LateResultRegistration>, String> {
        Ok(self
            .registration_rows()?
            .into_iter()
            .map(|row| row.call)
            .collect())
    }

    /// Every registration with its state.
    pub fn registration_rows(&self) -> Result<Vec<RegistrationRow>, String> {
        self.unpruned_registration_rows()
    }

    /// A bounded maintenance page, without probing every registration's log or tombstone.
    /// The cursor is process-local; deleting settled rows cannot skip a surviving key.
    pub fn registration_page(
        &self,
        after: Option<&(String, String)>,
        limit: usize,
    ) -> Result<Vec<RegistrationRow>, String> {
        let connection = self.lock()?;
        let mut statement = connection
            .prepare(
                "SELECT registration, state FROM registrations
             WHERE ?1 IS NULL OR (module, call_key) > (?1, ?2)
             ORDER BY module, call_key LIMIT ?3",
            )
            .map_err(|error| error.to_string())?;
        let rows = statement
            .query_map(
                params![
                    after.map(|key| canonical_module(&key.0)),
                    after.map(|key| key.1.as_str()),
                    i64::try_from(limit)
                        .map_err(|_| "registration page limit exceeds SQLite INTEGER")?
                ],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
            )
            .map_err(|error| error.to_string())?;
        rows.map(|row| {
            let (json, state) = row.map_err(|error| error.to_string())?;
            Ok(RegistrationRow {
                call: serde_json::from_str(&json).map_err(|error| error.to_string())?,
                state: RegistrationState::from_str(&state),
            })
        })
        .collect()
    }

    fn unpruned_registration_rows(&self) -> Result<Vec<RegistrationRow>, String> {
        #[cfg(test)]
        boot_io::record(|counts| counts.reads += 1);
        let connection = self.lock()?;
        let mut statement = connection
            .prepare(
                "SELECT registration, state FROM registrations
                 ORDER BY module, lineage, call_key",
            )
            .map_err(|error| error.to_string())?;
        let rows = statement
            .query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })
            .map_err(|error| error.to_string())?;
        let rows: Vec<_> = rows
            .map(|row| {
                let (json, state) = row.map_err(|error| error.to_string())?;
                Ok(RegistrationRow {
                    call: serde_json::from_str(&json).map_err(|error| error.to_string())?,
                    state: RegistrationState::from_str(&state),
                })
            })
            .collect::<Result<_, String>>()?;
        if !rows.is_empty() {
            self.held_history
                .store(true, std::sync::atomic::Ordering::Release);
        }
        Ok(rows)
    }

    pub fn registration(
        &self,
        module: &str,
        call_key: &str,
    ) -> Result<Option<RegistrationRow>, String> {
        let connection = self.lock()?;
        connection
            .query_row(
                "SELECT registration, state FROM registrations WHERE module = ?1 AND call_key = ?2",
                params![canonical_module(module), call_key],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
            )
            .optional()
            .map_err(|error| error.to_string())?
            .map(|(json, state)| {
                Ok::<_, String>(RegistrationRow {
                    call: serde_json::from_str(&json).map_err(|error| error.to_string())?,
                    state: RegistrationState::from_str(&state),
                })
            })
            .transpose()
    }

    /// The call `call_key` at `module` as it was registered before its key was sent: its
    /// registration, or the withdrawal watch that can outlast it.
    pub(crate) fn registered_call(
        &self,
        module: &str,
        call_key: &str,
    ) -> Result<Option<LateResultRegistration>, String> {
        if let Some(row) = self.registration(module, call_key)? {
            return Ok(Some(row.call));
        }
        self.watched_registration(module, call_key)?
            .map(|json| serde_json::from_str(&json).map_err(|error| error.to_string()))
            .transpose()
    }

    /// The registration that the withdrawal row of the call holds, in any state. A store that never
    /// registered a call has no withdrawal table yet.
    fn watched_registration(&self, module: &str, call_key: &str) -> Result<Option<String>, String> {
        let connection = self.lock()?;
        let exists: bool = connection
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='held_withdrawals')",
                [],
                |row| row.get(0),
            )
            .map_err(|error| error.to_string())?;
        if !exists {
            return Ok(None);
        }
        connection
            .query_row(
                "SELECT registration FROM held_withdrawals WHERE module=?1 AND call_key=?2",
                params![canonical_module(module), call_key],
                |row| row.get(0),
            )
            .optional()
            .map_err(|error| error.to_string())
    }

    /// Registrations on one provider module, under either id of a renamed module. Read by the
    /// table's key, so an idle poll of one module doesn't decode every other module's rows.
    pub fn registrations_for(&self, module: &str) -> Result<Vec<RegistrationRow>, String> {
        let connection = self.lock()?;
        let mut statement = connection
            .prepare(
                "SELECT registration, state FROM registrations WHERE module = ?1
                 ORDER BY lineage, call_key",
            )
            .map_err(|error| error.to_string())?;
        let rows = statement
            .query_map(params![canonical_module(module)], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })
            .map_err(|error| error.to_string())?;
        let rows: Vec<_> = rows
            .map(|row| {
                let (json, state) = row.map_err(|error| error.to_string())?;
                Ok(RegistrationRow {
                    call: serde_json::from_str(&json).map_err(|error| error.to_string())?,
                    state: RegistrationState::from_str(&state),
                })
            })
            .collect::<Result<_, String>>()?;
        if !rows.is_empty() {
            self.held_history
                .store(true, std::sync::atomic::Ordering::Release);
        }
        Ok(rows)
    }

    /// Forget a registration: its call is settled for good (terminal and batch commit durable),
    /// or its lineage was deleted with its session.
    pub fn remove(&self, module: &str, call_key: &str) -> Result<(), String> {
        let connection = self.lock()?;
        connection
            .execute(
                "DELETE FROM registrations WHERE module = ?1 AND call_key = ?2",
                params![canonical_module(module), call_key],
            )
            .map_err(|error| error.to_string())?;
        Ok(())
    }

    /// Every feed row, in module order.
    pub fn feeds(&self) -> Result<Vec<FeedRow>, String> {
        #[cfg(test)]
        boot_io::record(|counts| counts.reads += 1);
        let connection = self.lock()?;
        let mut statement = connection
            .prepare(
                "SELECT module, provider_incarnation, seq, ack_owed FROM feeds
                 ORDER BY module",
            )
            .map_err(|error| error.to_string())?;
        let rows = statement
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, Option<String>>(1)?,
                    row.get::<_, Option<i64>>(2)?,
                    row.get::<_, i64>(3)?,
                ))
            })
            .map_err(|error| error.to_string())?;
        let rows: Vec<_> = rows
            .map(|row| {
                let (module, incarnation, seq, ack_owed) =
                    row.map_err(|error| error.to_string())?;
                Ok(FeedRow {
                    module,
                    position: incarnation.zip(seq).map(|(provider_incarnation, seq)| {
                        FeedPosition {
                            provider_incarnation,
                            seq: seq as u64,
                        }
                    }),
                    ack_owed: ack_owed != 0,
                })
            })
            .collect::<Result<_, String>>()?;
        if !rows.is_empty() {
            self.held_history
                .store(true, std::sync::atomic::Ordering::Release);
        }
        Ok(rows)
    }

    pub fn feed(&self, module: &str) -> Result<Option<FeedRow>, String> {
        let module = canonical_module(module);
        Ok(self.feeds()?.into_iter().find(|row| row.module == module))
    }

    /// Create a feed row for a module a rebuild found a held call on. An existing row keeps its
    /// cursor and ack state; only the owed ack is raised.
    pub fn ensure_feed(&self, module: &str, ack_owed: bool) -> Result<(), String> {
        let connection = self.lock()?;
        connection
            .execute(
                "INSERT INTO feeds (module, ack_owed) VALUES (?1, ?2)
                 ON CONFLICT (module) DO UPDATE SET
                     ack_owed = CASE WHEN ?2 != 0 THEN 1 ELSE feeds.ack_owed END",
                params![canonical_module(module), ack_owed as i64],
            )
            .map_err(|error| error.to_string())?;
        Ok(())
    }

    /// Store the cursor an ack went through, clear the owed ack, and drop the receipts of the
    /// `covered` entries, all in one transaction: nothing reads those entries again once the
    /// cursor is past them, so nothing would drop their receipts later.
    pub fn record_ack(
        &self,
        module: &str,
        through: &FeedPosition,
        covered: &[IntakeKey],
    ) -> Result<(), String> {
        let mut connection = self.lock()?;
        let transaction = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|error| error.to_string())?;
        transaction
            .execute(
                "INSERT INTO feeds (module, provider_incarnation, seq, ack_owed)
                 VALUES (?1, ?2, ?3, 0)
                 ON CONFLICT (module) DO UPDATE SET
                     provider_incarnation = ?2, seq = ?3, ack_owed = 0",
                params![
                    canonical_module(module),
                    through.provider_incarnation,
                    through.seq as i64
                ],
            )
            .map_err(|error| error.to_string())?;
        for key in covered {
            transaction
                .execute(
                    "DELETE FROM receipts
                     WHERE provider = ?1 AND custodian = ?2 AND call_key = ?3 AND event_id = ?4",
                    params![
                        canonical_module(&key.provider),
                        key.custodian,
                        key.call_key,
                        key.event_id
                    ],
                )
                .map_err(|error| error.to_string())?;
        }
        transaction.commit().map_err(|error| error.to_string())
    }

    /// Raise the owed ack: an entry was handed over or classified and no ack covers it yet.
    pub fn set_ack_owed(&self, module: &str, owed: bool) -> Result<(), String> {
        let connection = self.lock()?;
        connection
            .execute(
                "INSERT INTO feeds (module, ack_owed) VALUES (?1, ?2)
                 ON CONFLICT (module) DO UPDATE SET ack_owed = ?2",
                params![canonical_module(module), owed as i64],
            )
            .map_err(|error| error.to_string())?;
        Ok(())
    }

    /// Forget a cursor the provider refused, keeping ack willingness: the reader re-reads from
    /// the start of the provider's new incarnation and dedupes on the receipt keys.
    pub fn forget_cursor(&self, module: &str) -> Result<(), String> {
        let connection = self.lock()?;
        connection
            .execute(
                "UPDATE feeds SET provider_incarnation = NULL, seq = NULL WHERE module = ?1",
                params![canonical_module(module)],
            )
            .map_err(|error| error.to_string())?;
        Ok(())
    }

    /// Whether a receipt already covers this entry.
    pub fn receipt(&self, key: &IntakeKey) -> Result<Option<Disposition>, String> {
        let connection = self.lock()?;
        let disposition = connection
            .query_row(
                "SELECT disposition FROM receipts
                 WHERE provider = ?1 AND custodian = ?2 AND call_key = ?3 AND event_id = ?4",
                params![
                    canonical_module(&key.provider),
                    key.custodian,
                    key.call_key,
                    key.event_id
                ],
                |row| row.get::<_, String>(0),
            )
            .optional()
            .map_err(|error| error.to_string())?;
        Ok(disposition.map(|value| {
            if value == Disposition::Delivered.as_str() {
                Disposition::Delivered
            } else {
                Disposition::NoOp
            }
        }))
    }

    /// Record that an entry is settled. A delivered receipt is only ever added: once an entry has
    /// been delivered, a later re-read must not record it as a no-op. A delivered receipt is
    /// written only after its terminal is synced, and a no-op's before the ack that covers it, so
    /// a receipt never stands in for a missing terminal.
    pub fn record_receipt(
        &self,
        key: &IntakeKey,
        kind: &str,
        disposition: Disposition,
    ) -> Result<(), String> {
        self.record_receipts(&[(key.clone(), kind.to_owned())], disposition)
    }

    /// [`Self::record_receipt`] for several entries, each with its kind, in one synced write. A
    /// page of a feed can hold a hundred entries that need no delivery, and a write for each of
    /// them would flush the disk as often.
    pub fn record_receipts(
        &self,
        entries: &[(IntakeKey, String)],
        disposition: Disposition,
    ) -> Result<(), String> {
        if entries.is_empty() {
            return Ok(());
        }
        #[cfg(test)]
        boot_io::record(|counts| counts.receipt_writes += 1);
        let mut connection = self.lock()?;
        let transaction = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|error| error.to_string())?;
        for (key, kind) in entries {
            transaction
                .execute(
                    "INSERT INTO receipts (provider, custodian, call_key, event_id, kind, disposition)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)
                 ON CONFLICT (provider, custodian, call_key, event_id) DO UPDATE SET
                     kind = excluded.kind,
                     disposition = CASE
                         WHEN receipts.disposition = 'delivered' THEN 'delivered'
                         ELSE excluded.disposition
                     END",
                    params![
                        canonical_module(&key.provider),
                        key.custodian,
                        key.call_key,
                        key.event_id,
                        kind,
                        disposition.as_str()
                    ],
                )
                .map_err(|error| error.to_string())?;
        }
        transaction.commit().map_err(|error| error.to_string())
    }
}

impl LateResultsStore {
    /// Write every registration of one dispatch group in one synced transaction. A repeated
    /// registration must name exactly the same lineage and scope: an issued key is never
    /// retargeted to another session.
    pub fn register_calls(&self, calls: &[LateResultRegistration]) -> Result<(), String> {
        if calls.is_empty() {
            return Ok(());
        }
        mark_registered(self.path.parent().ok_or("intake store has no state root")?)?;
        let mut connection = self.lock()?;
        self.shared.renew_copy_number(&connection)?;
        #[cfg(test)]
        boot_io::record(|counts| counts.writes += 1);
        let transaction = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|error| error.to_string())?;
        // Backfill and recovery must never certify a run's epoch as a dispatch epoch.
        insert_calls(&transaction, calls, Origin::Recovery)?;
        transaction.commit().map_err(|error| error.to_string())?;
        self.held_history
            .store(true, std::sync::atomic::Ordering::Release);
        Ok(())
    }

    /// Every withdrawal not done, with its state and attempts. Recovery distinguishes failures
    /// with no usable scope (`scope_gone`) and final `withdraw_not_permitted` refusals from
    /// failures it may ask again. Both distinctions come from the stored reply code.
    pub fn withdrawal_rows(&self) -> Result<Vec<(LateResultRegistration, String, u32)>, String> {
        let connection = self.lock()?;
        #[cfg(test)]
        boot_io::record(|counts| counts.reads += 1);
        let exists: bool = connection
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='held_withdrawals')",
                [],
                |row| row.get(0),
            )
            .map_err(|error| error.to_string())?;
        if !exists {
            return Ok(Vec::new());
        }
        #[cfg(test)]
        boot_io::record(|counts| counts.reads += 1);
        let mut query = connection
            .prepare(&format!(
                "SELECT registration, CASE \
                 WHEN state='failed' AND ({WITHDRAWAL_SCOPE_GONE}) THEN 'scope_gone' \
                 WHEN state='failed' AND json_extract(detail, '$.code') = 'withdraw_not_permitted' \
                 THEN 'not_permitted' ELSE state END, attempts FROM held_withdrawals \
                 WHERE state != 'done'"
            ))
            .map_err(|error| error.to_string())?;
        let rows = query
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, u32>(2)?,
                ))
            })
            .map_err(|error| error.to_string())?;
        rows.map(|row| {
            let (json, state, attempts) = row.map_err(|error| error.to_string())?;
            Ok((
                serde_json::from_str(&json).map_err(|error| error.to_string())?,
                state,
                attempts,
            ))
        })
        .collect()
    }

    /// Keep that the held call `call_key` at `module` is to be withdrawn because its run's scope
    /// ended, before its provider is asked. After a cancel the run's records show that a withdrawal
    /// is owed; here only this row does, so it says so through every attempt.
    pub async fn owe_withdrawal_after_scope_end(
        &self,
        module: &str,
        call_key: &str,
    ) -> Result<(), String> {
        let change = Change::OweAfterScopeEnd {
            module: module.to_owned(),
            call_key: call_key.to_owned(),
        };
        self.shared.commit(change).await
    }

    /// The keys of those of `calls` whose withdrawal is owed because their run's scope ended.
    pub(crate) fn owed_after_scope_end(
        &self,
        calls: &[LateResultRegistration],
    ) -> Result<std::collections::HashSet<String>, String> {
        let connection = self.lock()?;
        let mut query = connection
            .prepare(
                "SELECT 1 FROM held_withdrawals WHERE module=?1 AND call_key=?2
                 AND json_extract(detail, '$.closed_by') = 'scope_end'",
            )
            .map_err(|error| error.to_string())?;
        let mut owed = std::collections::HashSet::new();
        for call in calls {
            if query
                .exists(params![canonical_module(&call.module), call.call_key])
                .map_err(|error| error.to_string())?
            {
                owed.insert(call.call_key.clone());
            }
        }
        Ok(owed)
    }

    /// Since when, in milliseconds since the epoch, the withdrawal of `call` is owed because its
    /// run's scope ended. `None` for one that a person's stop owes, and for a call without a row.
    pub(crate) fn owed_since_scope_end(
        &self,
        call: &LateResultRegistration,
    ) -> Result<Option<u64>, String> {
        let since: Option<Option<i64>> = self
            .lock()?
            .query_row(
                "SELECT json_extract(detail, '$.owed_since_ms') FROM held_withdrawals
                 WHERE module=?1 AND call_key=?2
                 AND json_extract(detail, '$.closed_by') = 'scope_end'",
                params![canonical_module(&call.module), call.call_key],
                |row| row.get(0),
            )
            .optional()
            .map_err(|error| error.to_string())?;
        Ok(since.map(|since| {
            since
                .and_then(|since| u64::try_from(since).ok())
                .unwrap_or_else(crate::actor::epoch_ms)
        }))
    }

    /// Records how far the withdrawal of `call` got. That it is owed since its run's scope ended,
    /// and since when, stays in a row that says so ([`Self::owe_withdrawal_after_scope_end`]). One
    /// that doesn't say since when gets the time of now.
    pub fn record_withdrawal(
        &self,
        call: &LateResultRegistration,
        state: &str,
        attempts: u32,
        detail: &serde_json::Value,
    ) -> Result<(), String> {
        let changed = self.lock()?.execute("UPDATE held_withdrawals SET state=?3, attempts=?4, detail=CASE WHEN json_extract(detail, '$.closed_by') IS NULL THEN ?5 ELSE json_set(?5, '$.closed_by', json_extract(detail, '$.closed_by'), '$.owed_since_ms', COALESCE(json_extract(detail, '$.owed_since_ms'), ?6)) END WHERE module=?1 AND call_key=?2",
            params![canonical_module(&call.module), call.call_key, state, attempts, detail.to_string(), crate::actor::epoch_ms() as i64]).map_err(|error| error.to_string())?;
        if changed != 1 {
            return Err("held withdrawal registration was removed".into());
        }
        Ok(())
    }

    /// Whether a withdrawal owns the call `call_key` at `module`: its row is in any state but
    /// `watching`. A store that never registered a call has no withdrawal table yet, and so no
    /// withdrawal owns anything in it.
    pub fn withdrawal_owns(&self, module: &str, call_key: &str) -> Result<bool, String> {
        let connection = self.lock()?;
        let exists: bool = connection
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='held_withdrawals')",
                [],
                |row| row.get(0),
            )
            .map_err(|error| error.to_string())?;
        if !exists {
            return Ok(false);
        }
        connection
            .query_row(
                "SELECT state FROM held_withdrawals WHERE module=?1 AND call_key=?2",
                params![canonical_module(module), call_key],
                |row| row.get::<_, String>(0),
            )
            .optional()
            .map(|state| state.is_some_and(|state| state != "watching"))
            .map_err(|error| error.to_string())
    }

    /// Read one outbox key, including done rows, while a per-call active guard is held.
    pub fn withdrawal_state(
        &self,
        module: &str,
        call_key: &str,
    ) -> Result<Option<(String, u32)>, String> {
        self.lock()?
            .query_row(
                "SELECT state, attempts FROM held_withdrawals WHERE module=?1 AND call_key=?2",
                params![canonical_module(module), call_key],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(|error| error.to_string())
    }

    pub fn withdrawal_call(
        &self,
        module: &str,
        call_key: &str,
    ) -> Result<Option<LateResultRegistration>, String> {
        let json: Option<String> = self.lock()?.query_row(
            "SELECT registration FROM held_withdrawals WHERE module=?1 AND call_key=?2 AND state NOT IN ('done','failed')",
            params![canonical_module(module), call_key], |row| row.get(0),
        ).optional().map_err(|error| error.to_string())?;
        json.map(|json| serde_json::from_str(&json).map_err(|error| error.to_string()))
            .transpose()
    }

    pub fn withdrawal_counts(&self) -> Result<(usize, usize, usize, usize), String> {
        self.lock()?.query_row(
            &format!("SELECT count(CASE WHEN state='watching' THEN 1 END), count(CASE WHEN state='pending' THEN 1 END), count(CASE WHEN state='failed' AND NOT ({WITHDRAWAL_SCOPE_GONE}) THEN 1 END), count(CASE WHEN state='failed' AND ({WITHDRAWAL_SCOPE_GONE}) THEN 1 END) FROM held_withdrawals"),
            [], |row| {
                let count = |column: usize| {
                    let value: i64 = row.get(column)?;
                    usize::try_from(value)
                        .map_err(|_| rusqlite::Error::IntegralValueOutOfRange(column, value))
                };
                Ok((count(0)?, count(1)?, count(2)?, count(3)?))
            },
        ).map_err(|error| error.to_string())
    }

    /// Removes the registrations of calls no withdrawal can be owed for (calls that finished with
    /// a result, calls no provider ever held, and calls whose session is gone), with their
    /// unattempted withdrawal watches, in one transaction. A watch a withdrawal already attempted
    /// stays, so withdrawal recovery can finish it after a crash.
    pub fn remove_spent_calls(&self, calls: &[(String, String)]) -> Result<usize, String> {
        if calls.is_empty() {
            return Ok(0);
        }
        let mut connection = self.lock()?;
        let transaction = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|error| error.to_string())?;
        let removed = delete_spent_calls(&transaction, calls)?;
        transaction.commit().map_err(|error| error.to_string())?;
        Ok(removed)
    }

    /// Retires the withdrawal watches of calls that can never owe a withdrawal. Only a watch
    /// no withdrawal has been attempted for goes; registrations are left to intake.
    pub fn retire_watches(&self, calls: &[(String, String)]) -> Result<usize, String> {
        if calls.is_empty() {
            return Ok(0);
        }
        let mut connection = self.lock()?;
        let transaction = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|error| error.to_string())?;
        let mut removed = 0;
        for (module, key) in calls {
            removed += transaction.execute("DELETE FROM held_withdrawals WHERE module=?1 AND call_key=?2 AND state='watching' AND attempts=0", params![canonical_module(module), key]).map_err(|error| error.to_string())?;
        }
        transaction.commit().map_err(|error| error.to_string())?;
        Ok(removed)
    }

    pub fn withdrawal_details(&self, scope_gone: bool) -> Result<Vec<serde_json::Value>, String> {
        let connection = self.lock()?;
        let mut query = connection.prepare(&format!("SELECT detail FROM held_withdrawals WHERE state='failed' AND ({WITHDRAWAL_SCOPE_GONE}) = ?1 ORDER BY module, call_key LIMIT 10")).map_err(|error| error.to_string())?;
        let rows = query
            .query_map([scope_gone], |row| row.get::<_, String>(0))
            .map_err(|error| error.to_string())?;
        rows.map(|row| {
            serde_json::from_str(&row.map_err(|error| error.to_string())?)
                .map_err(|error| error.to_string())
        })
        .collect()
    }

    /// Forget several registrations in one synced transaction. Each pair is `(module, call_key)`.
    pub fn remove_calls(&self, calls: &[(String, String)]) -> Result<(), String> {
        if calls.is_empty() {
            return Ok(());
        }
        let mut connection = self.lock()?;
        let transaction = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|error| error.to_string())?;
        delete_calls(&transaction, calls)?;
        transaction.commit().map_err(|error| error.to_string())
    }
}

/// Keeps durable evidence in `root` that a call was registered, before the first registration is.
/// The database may later be deleted to be rebuilt, and then its absence no longer proves that
/// this root never registered a call that a provider could hold.
fn mark_registered(root: &Path) -> Result<(), String> {
    sync_marker(root, REGISTRATION_MARKER)
}

enum Origin {
    Dispatch,
    Recovery,
}

fn insert_calls(
    transaction: &Connection,
    calls: &[LateResultRegistration],
    origin: Origin,
) -> Result<(), String> {
    transaction
        .execute_batch(
            "CREATE TABLE IF NOT EXISTS held_withdrawals (
                module TEXT NOT NULL, call_key TEXT NOT NULL, registration TEXT NOT NULL,
                state TEXT NOT NULL DEFAULT 'watching', attempts INTEGER NOT NULL DEFAULT 0,
                detail TEXT, PRIMARY KEY (module, call_key));",
        )
        .map_err(|error| error.to_string())?;
    for call in calls {
        let json = serde_json::to_string(call).map_err(|error| error.to_string())?;
        let state = if matches!(origin, Origin::Dispatch) && call.scope.is_some() {
            "dispatch_scoped"
        } else {
            "registered"
        };
        // A repeated registration must name exactly the same lineage and scope. Never
        // retarget an already-issued provider key to a different session.
        let changed = transaction.execute(
            "INSERT INTO registrations (module, call_key, lineage, registration, state) VALUES (?1, ?2, ?3, ?4, ?5)
                 ON CONFLICT (module, call_key) DO UPDATE SET registration = excluded.registration
                 WHERE registrations.registration = excluded.registration",
            params![canonical_module(&call.module), call.call_key, call.lineage, json, state],
        ).map_err(|error| error.to_string())?;
        if changed != 1 {
            return Err("late-results key already registered to another session or scope".into());
        }
        // Keep the registration independently of intake pruning: a cancel seal can be
        // durable just before a crash, before any withdrawal has been sent.
        let changed = transaction
            .execute(
                "INSERT INTO held_withdrawals (module, call_key, registration) VALUES (?1, ?2, ?3)
                ON CONFLICT (module, call_key) DO UPDATE SET registration = excluded.registration
                WHERE held_withdrawals.registration = excluded.registration",
                params![canonical_module(&call.module), call.call_key, json],
            )
            .map_err(|error| error.to_string())?;
        if changed != 1 {
            return Err("withdrawal key already registered to another session or scope".into());
        }
        transaction
            .execute(
                "INSERT INTO feeds (module, ack_owed) VALUES (?1, 0)
                     ON CONFLICT (module) DO NOTHING",
                params![canonical_module(&call.module)],
            )
            .map_err(|error| error.to_string())?;
    }
    Ok(())
}

/// A compare-and-swap on both copies. Never recreate a pruned key, take over another
/// chat's registration, or move a withdrawal that has already started.
fn advance_unsent(
    transaction: &Connection,
    original: &LateResultRegistration,
    epoch: u64,
) -> Result<(), String> {
    let mut updated = original.clone();
    let scope = updated.scope.as_mut().ok_or("unsent call has no scope")?;
    if epoch <= scope.scope_epoch {
        return Err("unsent call needs a later epoch".into());
    }
    scope.scope_epoch = epoch;
    let before = serde_json::to_string(original).map_err(|error| error.to_string())?;
    let after = serde_json::to_string(&updated).map_err(|error| error.to_string())?;
    for sql in [
        "UPDATE registrations SET registration=?4, state='dispatch_scoped' WHERE module=?1 AND call_key=?2
          AND registration=?3 AND state IN ('registered', 'dispatch_scoped')",
        "UPDATE held_withdrawals SET registration=?4 WHERE module=?1 AND call_key=?2
         AND registration=?3 AND state='watching' AND attempts=0",
    ] {
        let changed = transaction
            .execute(
                sql,
                params![
                    canonical_module(&original.module),
                    original.call_key,
                    before,
                    after
                ],
            )
            .map_err(|error| error.to_string())?;
        if changed != 1 {
            return Err("the unsent call's registration changed".into());
        }
    }
    Ok(())
}

/// A withdrawal already begun is left as it is.
fn owe_after_scope_end(
    transaction: &Connection,
    module: &str,
    call_key: &str,
) -> Result<(), String> {
    let changed = transaction
        .execute(
            "UPDATE held_withdrawals SET state='pending', detail=?3
             WHERE module=?1 AND call_key=?2 AND state='watching'",
            params![
                canonical_module(module),
                call_key,
                serde_json::json!({
                    "closed_by": "scope_end",
                    "owed_since_ms": crate::actor::epoch_ms(),
                })
                .to_string()
            ],
        )
        .map_err(|error| error.to_string())?;
    let begun = changed == 1
        || transaction
            .query_row(
                "SELECT 1 FROM held_withdrawals WHERE module=?1 AND call_key=?2",
                params![canonical_module(module), call_key],
                |_| Ok(()),
            )
            .optional()
            .map_err(|error| error.to_string())?
            .is_some();
    if begun {
        Ok(())
    } else {
        Err("held withdrawal registration was removed".into())
    }
}

fn delete_calls(transaction: &Connection, calls: &[(String, String)]) -> Result<(), String> {
    for (module, call_key) in calls {
        transaction
            .execute(
                "DELETE FROM registrations WHERE module = ?1 AND call_key = ?2",
                params![canonical_module(module), call_key],
            )
            .map_err(|error| error.to_string())?;
    }
    Ok(())
}

/// The number of withdrawal watches that went with the calls.
fn delete_spent_calls(
    transaction: &Connection,
    calls: &[(String, String)],
) -> Result<usize, String> {
    delete_calls(transaction, calls)?;
    let mut removed = 0;
    for (module, key) in calls {
        removed += transaction.execute("DELETE FROM held_withdrawals WHERE module=?1 AND call_key=?2 AND state='watching' AND attempts=0", params![canonical_module(module), key]).map_err(|error| error.to_string())?;
    }
    Ok(removed)
}

#[async_trait::async_trait]
impl LateResultsIntake for LateResultsStore {
    async fn register_group(&self, calls: &[LateResultRegistration]) -> Result<(), String> {
        if calls.is_empty() {
            return Ok(());
        }
        self.shared.commit(Change::Register(calls.into())).await?;
        self.held_history
            .store(true, std::sync::atomic::Ordering::Release);
        Ok(())
    }

    async fn advance_unsent(
        &self,
        original: &LateResultRegistration,
        epoch: u64,
    ) -> Result<(), String> {
        self.shared
            .commit(Change::AdvanceUnsent(Box::new(original.clone()), epoch))
            .await
    }

    async fn prune(&self, calls: &[(String, String)]) -> Result<(), String> {
        if calls.is_empty() {
            return Ok(());
        }
        self.shared.commit(Change::Forget(calls.into())).await?;
        self.note_ended_calls(calls.iter().map(|(module, _)| module.as_str()));
        Ok(())
    }

    async fn prune_inline(&self, calls: &[(String, String)]) -> Result<(), String> {
        if calls.is_empty() {
            return Ok(());
        }
        self.shared
            .commit(Change::ForgetSpent(calls.into()))
            .await?;
        self.note_ended_calls(calls.iter().map(|(module, _)| module.as_str()));
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn call(key: &str) -> LateResultRegistration {
        serde_json::from_value(serde_json::json!({
            "lineage":"lineage", "call_key":key, "module":"provider",
            "bind":{"project_root":"/project", "harness":"broca", "session":"session"},
            "scope":null
        }))
        .unwrap()
    }

    fn scratch(name: &str) -> PathBuf {
        broca_test_support::scratch_root().join(name)
    }

    #[test]
    fn the_late_results_schema_matches_its_number() {
        let root = scratch("late-results-schema-digest");
        std::fs::create_dir_all(&root).unwrap();
        let store = LateResultsStore::open(&root.join("late-results.db")).unwrap();
        // The first registration creates the withdrawal table.
        store.register_calls(&[call("lineage:1")]).unwrap();
        broca_store::schema_digest::assert_recorded(
            &store.lock().unwrap(),
            "late-results.db",
            SCHEMA_DIGEST,
        );
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn late_results_sqlite_writer_uses_full_flush() {
        let root = scratch("late-results-full-flush");
        broca_owner_only::create_dir_all(&root).unwrap();
        let store = LateResultsStore::open(&root.join("late-results.db")).unwrap();
        let conn = store.lock().unwrap();
        for pragma in ["fullfsync", "checkpoint_fullfsync"] {
            let value: i64 = conn
                .pragma_query_value(None, pragma, |row| row.get(0))
                .unwrap();
            assert_eq!(value, 1, "PRAGMA {pragma}");
        }
    }

    #[test]
    fn late_results_cold_bootstrap_matches_legacy_schema() {
        let root = scratch("late-results-bootstrap-schema");
        broca_owner_only::create_dir_all(&root).unwrap();
        let path = root.join("late-results.db");
        drop(LateResultsStore::open(&path).unwrap());
        let conn = Connection::open(path).unwrap();
        let actual: String = conn
            .query_row(
                "SELECT group_concat(type || '|' || name || '|' || tbl_name || '|' || coalesce(sql, ''), char(10))
                 FROM (SELECT type, name, tbl_name, sql FROM sqlite_master ORDER BY type, name)",
                [],
                |row| row.get(0),
            )
            .unwrap();
        let legacy = include_str!("../tests/fixtures/late-results-bootstrap.sqlite-master");
        assert_eq!(
            actual.lines().collect::<Vec<_>>(),
            legacy.lines().collect::<Vec<_>>()
        );
    }

    #[test]
    fn interrupted_late_results_cold_bootstrap_leaves_no_schema() {
        let root = scratch("late-results-bootstrap-interrupted");
        broca_owner_only::create_dir_all(&root).unwrap();
        let path = root.join("late-results.db");
        boot_io::INTERRUPT_SCHEMA.with(|pending| pending.set(true));
        assert_eq!(
            LateResultsStore::open(&path).err().as_deref(),
            Some("interrupted before committing the late-results schema")
        );
        let conn = Connection::open(&path).unwrap();
        let objects: i64 = conn
            .query_row("SELECT count(*) FROM sqlite_master", [], |row| row.get(0))
            .unwrap();
        assert_eq!(
            objects, 0,
            "first open must not leave partial tables or indexes"
        );
        drop(conn);
        LateResultsStore::open(&path).unwrap();
    }

    struct NoWithdrawal;
    #[async_trait::async_trait]
    impl crate::held_withdrawals::WithdrawTransport for NoWithdrawal {
        async fn withdraw(
            &self,
            _: &LateResultRegistration,
            _: bool,
        ) -> crate::held_withdrawals::Withdrawal {
            panic!("a never-held root has no withdrawal work")
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn review_regression_dormant_boot_keeps_the_sqlite_transaction_budget() {
        let root = scratch("dormant-boot-io");
        std::fs::create_dir_all(&root).unwrap();
        let path = root.join("late-results.db");
        drop(LateResultsStore::open(&path).unwrap());
        boot_io::reset();
        let store = std::sync::Arc::new(LateResultsStore::open(&path).unwrap());
        let (calls, modules) = store.recovery_snapshot().unwrap();
        assert!(calls.is_empty() && modules.is_empty());
        let service =
            crate::held_withdrawals::HeldWithdrawals::new(store, std::sync::Arc::new(NoWithdrawal));
        service.bind_stopping_signal(tokio_util::sync::CancellationToken::new());
        service.recover().await.unwrap();
        // Fixture setup is excluded. Count SQLite connection opens and each SELECT's
        // autocommit read-transaction boundary, not OS open/read/write syscalls.
        assert_eq!(
            boot_io::counts(),
            boot_io::Counts {
                opens: 1,
                reads: 3,
                writes: 0,
                schema_batches: 1,
                receipt_writes: 0,
            }
        );
        assert!(!root.join(REGISTRATION_MARKER).exists());
        assert!(!root.join(REBUILD_REQUIRED_MARKER).exists());
    }

    /// Calls registered under a module's old id and under its new one share one feed and one
    /// set of rows: the puller keyed by either id sees both, and a remove under either id
    /// reaches a row written under the other.
    #[test]
    fn a_renamed_modules_calls_and_feed_meet_under_either_id() {
        let root = scratch("renamed-module-rows");
        std::fs::create_dir_all(&root).unwrap();
        let store = LateResultsStore::open(&root.join("late-results.db")).unwrap();
        let mut before = call("lineage:before");
        before.module = "prefrontal-core".into();
        let mut after = call("lineage:after");
        after.module = "prefrontal".into();
        store
            .register_calls(&[before.clone(), after.clone()])
            .unwrap();

        for id in ["prefrontal-core", "prefrontal"] {
            let mut keys = store
                .registrations_for(id)
                .unwrap()
                .into_iter()
                .map(|row| row.call.call_key)
                .collect::<Vec<_>>();
            keys.sort();
            assert_eq!(keys, ["lineage:after", "lineage:before"], "{id}");
        }
        assert!(store.registrations_for("prefrontal2").unwrap().is_empty());
        let (_, modules) = store.recovery_snapshot().unwrap();
        assert_eq!(
            modules.into_iter().collect::<Vec<_>>(),
            ["prefrontal-core"],
            "one feed, so one puller"
        );

        store
            .record_ack(
                "prefrontal",
                &FeedPosition {
                    provider_incarnation: "inc".into(),
                    seq: 4,
                },
                &[],
            )
            .unwrap();
        let feed = store.feed("prefrontal-core").unwrap().unwrap();
        assert_eq!(feed.position.map(|position| position.seq), Some(4));

        store.remove("prefrontal", &before.call_key).unwrap();
        store.remove("prefrontal-core", &after.call_key).unwrap();
        assert!(store.registrations_for("prefrontal").unwrap().is_empty());
    }

    #[test]
    fn a_retained_feed_keeps_held_history_after_its_registrations_are_pruned() {
        let root = scratch("pruned-outbox-history");
        std::fs::create_dir_all(&root).unwrap();
        let path = root.join("late-results.db");
        let store = LateResultsStore::open(&path).unwrap();
        let deleted = call("lineage:1");
        store
            .register_calls(std::slice::from_ref(&deleted))
            .unwrap();
        store.remove("provider", &deleted.call_key).unwrap();
        drop(store);
        let store = std::sync::Arc::new(LateResultsStore::open(&path).unwrap());
        assert!(!store.has_held_history());
        let (calls, modules) = store.recovery_snapshot().unwrap();
        assert!(calls.is_empty());
        assert!(modules.contains("provider"));
        assert!(
            store.has_held_history(),
            "feed rows retain history when intake registrations are pruned"
        );
        assert_eq!(store.withdrawal_rows().unwrap().len(), 1);
    }

    #[test]
    fn withdrawal_diagnostics_are_separated_bounded_and_keep_provider_refusals_failed() {
        let path = scratch("withdrawal-diagnostics.db");
        let store = LateResultsStore::open(&path).unwrap();
        for (prefix, code) in [
            ("scope", "scope_not_live"),
            ("failure", "scope_not_carrier"),
        ] {
            for index in 0..12 {
                let call = call(&format!("{prefix}:{index}"));
                store.register_calls(std::slice::from_ref(&call)).unwrap();
                store
                    .record_withdrawal(&call, "failed", 1, &serde_json::json!({"code":code}))
                    .unwrap();
            }
        }
        let refused = call("provider:refused");
        store
            .register_calls(std::slice::from_ref(&refused))
            .unwrap();
        store
            .record_withdrawal(
                &refused,
                "failed",
                1,
                &serde_json::json!({
                    "answer":"refused", "reason":"scope_ended", "code":"scope_ended"
                }),
            )
            .unwrap();
        assert_eq!(store.withdrawal_counts().unwrap(), (0, 0, 13, 12));
        for (scope_gone, code) in [(true, "scope_not_live"), (false, "scope_not_carrier")] {
            let details = store.withdrawal_details(scope_gone).unwrap();
            assert_eq!(details.len(), 10);
            assert!(details.iter().all(|detail| detail["code"] == code));
        }
    }

    #[test]
    fn review_regression_unlink_sync_failure_retries_the_directory_barrier() {
        let root = scratch("unlink-sync-retry");
        std::fs::create_dir_all(&root).unwrap();
        let store = LateResultsStore::open(&root.join("late-results.db")).unwrap();
        std::fs::write(root.join(REBUILD_REQUIRED_MARKER), b"").unwrap();
        let calls = std::cell::Cell::new(0);
        assert!(store
            .finish_rebuild_with_sync(|_| {
                calls.set(calls.get() + 1);
                Err("injected directory sync failure".into())
            })
            .is_err());
        assert!(!root.join(REBUILD_REQUIRED_MARKER).exists());
        store
            .finish_rebuild_with_sync(|_| {
                calls.set(calls.get() + 1);
                Ok(())
            })
            .unwrap();
        assert_eq!(
            calls.get(),
            2,
            "an absent marker does not prove its unlink was synced"
        );
    }

    /// An attempt overwrites what the row says of the one before, but not why the call is to be
    /// withdrawn: a later start still has to know that. A watch that is retired meanwhile keeps
    /// such a row, and a withdrawal under way isn't begun again.
    #[tokio::test]
    async fn a_row_keeps_that_its_withdrawal_is_owed_since_the_scopes_end() {
        let root = scratch("owed-after-scope-end");
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        let store = LateResultsStore::open(&root.join("late-results.db")).unwrap();
        let calls = [call("lineage:1"), call("lineage:2")];
        store.register_calls(&calls).unwrap();
        let owe = |key| store.owe_withdrawal_after_scope_end("provider", key);
        let owed = || store.owed_after_scope_end(&calls).unwrap();
        let first = std::collections::HashSet::from(["lineage:1".to_owned()]);
        owe("lineage:1").await.unwrap();
        assert_eq!(owed(), first);

        let keys = calls
            .each_ref()
            .map(|call| ("provider".to_owned(), call.call_key.clone()));
        store.retire_watches(&keys).unwrap();
        let refused = serde_json::json!({"code": "target_unavailable"});
        store
            .record_withdrawal(&calls[0], "failed", 3, &refused)
            .unwrap();
        owe("lineage:1").await.unwrap();
        assert_eq!(
            store.withdrawal_state("provider", "lineage:1").unwrap(),
            Some(("failed".into(), 3))
        );
        assert_eq!(owed(), first);
        assert_eq!(
            store.withdrawal_details(false).unwrap()[0]["code"],
            refused["code"]
        );
        assert!(owe("lineage:2").await.is_err(), "its row is gone");
    }

    fn intake_key(event: &str) -> IntakeKey {
        IntakeKey {
            provider: "provider".into(),
            custodian: "reserved:broca".into(),
            call_key: "lineage:1".into(),
            event_id: event.into(),
        }
    }

    #[tokio::test]
    async fn dispatch_group_registrations_survive_reopen() {
        let path = scratch("late-results-reopen.db");
        let expected = vec![call("lineage:1"), call("lineage:2")];
        {
            let store = LateResultsStore::open(&path).unwrap();
            assert_eq!(
                store
                    .lock()
                    .unwrap()
                    .pragma_query_value(None, "synchronous", |row| row.get::<_, i64>(0))
                    .unwrap(),
                2
            );
            store.register_group(&expected).await.unwrap();
            store.register_group(&expected).await.unwrap();
        }
        let reopened = LateResultsStore::open(&path).unwrap();
        assert_eq!(reopened.registrations().unwrap(), expected);
    }

    /// The store is created owner-only, and a write leaves no file in its directory that group or
    /// world can read: the database, and any journal SQLite made for the write, carry the
    /// database's own mode.
    #[cfg(unix)]
    #[tokio::test]
    async fn the_store_and_its_journal_are_owner_only() {
        use std::os::unix::fs::PermissionsExt;
        let dir = scratch("late-results-mode");
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        // Under a umask that already strips group and world bits, every file lands owner-only
        // whatever this code does, so the check could not fail: refuse instead of passing.
        let ambient = dir.join("ambient-control");
        std::fs::File::create(&ambient).unwrap();
        let ambient_mode = std::fs::metadata(&ambient).unwrap().permissions().mode() & 0o777;
        std::fs::remove_file(&ambient).unwrap();
        assert_ne!(
            ambient_mode & 0o077,
            0,
            "the ambient umask already yields {ambient_mode:o}, so this test cannot tell an \
             explicit mode from the default"
        );
        let path = dir.join("late-results.db");
        let store = LateResultsStore::open(&path).unwrap();
        store.register_group(&[call("lineage:1")]).await.unwrap();
        let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600, "late-results.db is {mode:o}");
        for entry in std::fs::read_dir(&dir).unwrap() {
            let entry = entry.unwrap();
            let mode = entry.metadata().unwrap().permissions().mode() & 0o777;
            assert_eq!(mode & 0o077, 0, "{} is {mode:o}", entry.path().display());
        }
    }

    #[tokio::test]
    async fn dispatch_group_is_atomic_and_cannot_retarget_an_issued_key() {
        let path = scratch("late-results-atomic.db");
        let store = LateResultsStore::open(&path).unwrap();
        store.register_group(&[call("lineage:2")]).await.unwrap();
        let mut conflicting = call("lineage:2");
        conflicting.bind.session = "another-session".into();
        assert!(store
            .register_group(&[call("lineage:1"), conflicting])
            .await
            .is_err());
        assert_eq!(store.registrations().unwrap(), vec![call("lineage:2")]);
    }

    /// A batch commit prunes its calls' registrations in one transaction; a call not named is
    /// kept.
    #[tokio::test]
    async fn a_prune_forgets_exactly_the_named_registrations() {
        let path = scratch("late-results-prune.db");
        let _ = std::fs::remove_file(&path);
        let store = LateResultsStore::open(&path).unwrap();
        store
            .register_group(&[call("lineage:1"), call("lineage:2")])
            .await
            .unwrap();
        store
            .prune(&[("provider".into(), "lineage:1".into())])
            .await
            .unwrap();
        assert_eq!(store.registrations().unwrap(), vec![call("lineage:2")]);
    }

    #[tokio::test]
    async fn inline_pruning_retires_its_watch_but_ordinary_pruning_preserves_cancellation_recovery()
    {
        let root = scratch("inline-prune");
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        let store = LateResultsStore::open(&root.join("late-results.db")).unwrap();
        let inline = call("lineage:1");
        let held = call("lineage:2");
        store.register_calls(&[inline, held]).unwrap();
        store
            .prune_inline(&[("provider".into(), "lineage:1".into())])
            .await
            .unwrap();
        store
            .prune(&[("provider".into(), "lineage:2".into())])
            .await
            .unwrap();
        assert!(store.registrations().unwrap().is_empty());
        assert_eq!(
            store.withdrawal_state("provider", "lineage:1").unwrap(),
            None
        );
        assert_eq!(
            store.withdrawal_state("provider", "lineage:2").unwrap(),
            Some(("watching".into(), 0))
        );
    }

    #[test]
    fn an_ack_stores_the_cursors_position_and_clears_the_owed_ack() {
        let path = scratch("late-results-ack.db");
        let store = LateResultsStore::open(&path).unwrap();
        store.ensure_feed("provider", true).unwrap();
        let raised = store.feed("provider").unwrap().unwrap();
        assert!(raised.ack_owed);
        assert_eq!(raised.position, None);
        store
            .record_ack(
                "provider",
                &FeedPosition {
                    provider_incarnation: "inc-2".into(),
                    seq: 7,
                },
                &[],
            )
            .unwrap();
        let acked = store.feed("provider").unwrap().unwrap();
        assert!(!acked.ack_owed);
        let position = acked.position.clone().expect("a position was stored");
        assert_eq!(position.seq, 7);
        assert_eq!(
            position.cursor(),
            Cursor {
                provider_incarnation: "inc-2".into(),
                seq: 7
            }
        );
    }

    #[test]
    fn a_receipt_remembers_the_disposition_and_goes_with_the_ack_that_covers_it() {
        let path = scratch("late-results-receipt.db");
        let store = LateResultsStore::open(&path).unwrap();
        let key = intake_key("ev-1");
        assert_eq!(store.receipt(&key).unwrap(), None);
        store
            .record_receipt(&key, "result", Disposition::Delivered)
            .unwrap();
        assert_eq!(store.receipt(&key).unwrap(), Some(Disposition::Delivered));
        // A re-read of the same entry must not turn a delivery into a no-op, because the
        // delivery already wrote its terminal.
        store
            .record_receipt(&key, "result", Disposition::NoOp)
            .unwrap();
        assert_eq!(store.receipt(&key).unwrap(), Some(Disposition::Delivered));
        let later = intake_key("ev-2");
        store
            .record_receipt(&later, "result", Disposition::NoOp)
            .unwrap();
        let through = FeedPosition {
            provider_incarnation: "inc-1".into(),
            seq: 1,
        };
        store
            .record_ack("provider", &through, std::slice::from_ref(&key))
            .unwrap();
        assert_eq!(store.receipt(&key).unwrap(), None);
        assert_eq!(store.receipt(&later).unwrap(), Some(Disposition::NoOp));
    }

    /// Cut between its two halves, an ack leaves both undone: the entries are read and settled
    /// again, and then their receipts go.
    #[test]
    fn an_ack_moves_the_cursor_only_together_with_the_receipts_it_covers() {
        let path = scratch("late-results-ack-cut.db");
        let _ = std::fs::remove_file(&path);
        let store = LateResultsStore::open(&path).unwrap();
        let key = intake_key("ev-1");
        store
            .record_receipt(&key, "result", Disposition::NoOp)
            .unwrap();
        store.set_ack_owed("provider", true).unwrap();
        let fault = |sql: &str| store.lock().unwrap().execute_batch(sql).unwrap();
        fault(
            "CREATE TEMP TRIGGER cut BEFORE DELETE ON receipts
             BEGIN SELECT RAISE(ABORT, 'cut'); END",
        );
        let through = FeedPosition {
            provider_incarnation: "inc-1".into(),
            seq: 1,
        };
        let ack = || store.record_ack("provider", &through, std::slice::from_ref(&key));
        assert!(ack().is_err());
        let feed = store.feed("provider").unwrap().unwrap();
        assert_eq!((feed.position, feed.ack_owed), (None, true));
        assert_eq!(store.receipt(&key).unwrap(), Some(Disposition::NoOp));

        fault("DROP TRIGGER cut");
        ack().unwrap();
        let feed = store.feed("provider").unwrap().unwrap();
        assert_eq!((feed.position, feed.ack_owed), (Some(through), false));
        assert_eq!(store.receipt(&key).unwrap(), None);
    }

    /// Receipts that no ack covered any more used to pile up for good. A start drops those of
    /// calls that are registered no longer, and keeps the others: their entries may be read again.
    #[test]
    fn a_start_drops_the_receipts_of_calls_that_are_not_registered() {
        let path = scratch("late-results-stale-receipts.db");
        let _ = std::fs::remove_file(&path);
        let store = LateResultsStore::open(&path).unwrap();
        store.register_calls(&[call("lineage:1")]).unwrap();
        let waiting = intake_key("ev-1");
        let mut stale = intake_key("ev-2");
        stale.call_key = "lineage:2".into();
        for key in [&waiting, &stale] {
            store
                .record_receipt(key, "result", Disposition::Delivered)
                .unwrap();
        }
        drop(store);
        let store = LateResultsStore::open(&path).unwrap();
        assert_eq!(
            store.receipt(&waiting).unwrap(),
            Some(Disposition::Delivered)
        );
        assert_eq!(store.receipt(&stale).unwrap(), None);
    }

    #[test]
    fn forgetting_a_refused_cursor_keeps_the_owed_ack() {
        let path = scratch("late-results-incarnation.db");
        let store = LateResultsStore::open(&path).unwrap();
        store
            .record_ack(
                "provider",
                &FeedPosition {
                    provider_incarnation: "inc-1".into(),
                    seq: 4,
                },
                &[],
            )
            .unwrap();
        store.ensure_feed("provider", true).unwrap();
        store.forget_cursor("provider").unwrap();
        let row = store.feed("provider").unwrap().unwrap();
        assert_eq!(row.position, None);
        assert!(row.ack_owed, "an owed ack survives an incarnation change");
    }

    #[test]
    fn retention_cleanup_keeps_shared_feed_and_other_lineages() {
        let path = scratch("late-results-retention/late-results.db");
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let store = LateResultsStore::open(&path).unwrap();
        let deleted = call("lineage:1");
        let mut other = call("lineage-other:1");
        other.lineage = "lineage-other".into();
        other.bind.session = "other-session".into();
        store.register_calls(&[deleted, other.clone()]).unwrap();
        let position = FeedPosition {
            provider_incarnation: "inc-1".into(),
            seq: 42,
        };
        store.record_ack("provider", &position, &[]).unwrap();
        store.set_ack_owed("provider", true).unwrap();
        let deleted_receipt = intake_key("deleted");
        let mut unregistered_receipt = intake_key("pruned");
        unregistered_receipt.call_key = "lineage:2".into();
        let mut other_receipt = intake_key("other");
        other_receipt.call_key = other.call_key.clone();
        for key in [&deleted_receipt, &unregistered_receipt, &other_receipt] {
            store
                .record_receipt(key, "result", Disposition::NoOp)
                .unwrap();
        }
        store.remove_lineage("lineage").unwrap();
        drop(store);
        let store = LateResultsStore::open(&path).unwrap();
        assert_eq!(store.registrations().unwrap(), vec![other]);
        assert_eq!(store.receipt(&deleted_receipt).unwrap(), None);
        assert_eq!(store.receipt(&unregistered_receipt).unwrap(), None);
        assert_eq!(
            store.receipt(&other_receipt).unwrap(),
            Some(Disposition::NoOp)
        );
        assert_eq!(
            store.feed("provider").unwrap(),
            Some(FeedRow {
                module: "provider".into(),
                position: Some(position),
                ack_owed: true,
            })
        );
    }
}

#[cfg(test)]
pub(crate) mod boot_io {
    #[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
    pub struct Counts {
        pub opens: usize,
        pub reads: usize,
        pub writes: usize,
        pub schema_batches: usize,
        pub receipt_writes: usize,
    }
    thread_local! { static COUNTS: std::cell::Cell<Counts> = const { std::cell::Cell::new(Counts { opens: 0, reads: 0, writes: 0, schema_batches: 0, receipt_writes: 0 }) }; }
    thread_local! { pub static INTERRUPT_SCHEMA: std::cell::Cell<bool> = const { std::cell::Cell::new(false) }; }
    pub fn record(update: impl FnOnce(&mut Counts)) {
        COUNTS.with(|counts| {
            let mut value = counts.get();
            update(&mut value);
            counts.set(value);
        });
    }
    pub fn reset() {
        COUNTS.with(|counts| counts.set(Counts::default()));
    }
    pub fn counts() -> Counts {
        COUNTS.with(std::cell::Cell::get)
    }
}

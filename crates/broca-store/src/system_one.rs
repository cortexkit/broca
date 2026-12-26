//! The durable batch record of System One, broca's one-pass decision and extraction models.
//!
//! A model-batch call (`classify.run` or `extract.run`) admits a batch under a caller's
//! `batch_id` and records each item's outcome before it replies, so a re-send of the same
//! batch serves the stored outcomes and asks the provider only for items still needing one.
//! `system-one.db` is the authority for these batches. It keeps them separate from the run
//! index and its session-scope reservations, which likewise cannot be rebuilt from logs.
//! Nothing here reads or writes a session, a lease or the session's log.
//!
//! Two tables:
//!
//! - `batch`: one row per admitted batch, keyed by role and `batch_id`. It holds the body
//!   identity the batch was admitted with (the role's own digest structure, as JSON), the
//!   catalog facts frozen at admission and the trust id of the catalog they came from (null when
//!   no id is known; whatever replaces the facts sets the id too), the spend ceiling, the spend
//!   recorded so far, and the single-flight state: `running` with the owning process and its
//!   start time, or `idle`.
//! - `item_outcome`: one row per item that has a stored outcome, either the provider's answer
//!   text exactly as it came, or an item error.
//!
//! Every write is one short `IMMEDIATE` transaction on the one writer connection, which uses
//! the store's shared busy handler. The file uses SQLite's rollback journal rather than its
//! WAL mode: the store has one connection and no concurrent readers, so WAL mode would buy
//! nothing, and a rollback journal leaves no `-wal` sidecar that could be mistaken for a
//! session log.

use std::collections::HashMap;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

use rusqlite::{Connection, OptionalExtension, TransactionBehavior};
use sha2::{Digest, Sha256};

/// How long a batch and its outcomes are kept after the batch was first admitted. A re-send
/// after this is a new batch and is sent to the provider (and billed) again.
pub const RETENTION_MS: i64 = 7 * 24 * 60 * 60 * 1000;

/// The schema number of `system-one.db`, which `release-manifest.json` declares under `stores`:
/// `ck` copies the database before an upgrade that changes it.
pub const SCHEMA_VERSION: i64 = 1;
/// The [`crate::schema_digest`] of the schema numbered [`SCHEMA_VERSION`].
#[cfg(test)]
const SCHEMA_DIGEST: &str = "3e448f300f7118be269bbb611480a9568cd3dab91d75ccbb6f5cec183103a7e7";

#[derive(Debug)]
pub struct SystemOneStoreError(pub String);

impl std::fmt::Display for SystemOneStoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for SystemOneStoreError {}

impl From<rusqlite::Error> for SystemOneStoreError {
    fn from(error: rusqlite::Error) -> Self {
        Self(error.to_string())
    }
}

type Result<T> = std::result::Result<T, SystemOneStoreError>;

/// Attribution supplied by a daemon-stamped route, never by the batch body. A flow is
/// deliberately a separate identity: its owner's agent must not receive its spend.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(untagged)]
pub enum BatchScope {
    Flow { flow_id: String },
    Run { agent_id: String, run_id: String },
}

/// What a call presents when it asks to hold a batch.
#[derive(Clone, Debug)]
pub struct BatchClaim<'a> {
    /// The role the batch belongs to (`classifier`, `extractor`): batch ids are the caller's,
    /// so two roles may use the same one.
    pub role: &'a str,
    pub batch_id: &'a str,
    pub model: &'a str,
    /// The role's body identity as JSON, recorded at first admission.
    pub identity: &'a str,
    /// The role's replay digest: classifier hashes `identity`, while `llm.classify` hashes
    /// its validated arguments, including the caller's ceiling.
    pub body_digest: &'a str,
    /// The catalog facts the batch is priced and checked by, frozen at first admission.
    pub frozen_row: &'a str,
    /// The trust id of the catalog used at admission, or `None` when its id is not known.
    pub trust_id: Option<&'a str>,
    pub scope: &'a BatchScope,
    /// The ceiling this call sent, in nanodollars (rounded down). `None` sends no ceiling.
    pub ceiling_nanos: Option<u64>,
    /// The process holding the batch while this call runs. Use a fresh launch identity, never
    /// a PID alone or an identity reused by a later process.
    pub owner: &'a str,
    pub now_ms: i64,
}

/// A batch as recorded, at the moment a call claimed it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BatchRecord {
    pub model: String,
    pub identity: String,
    pub frozen_row: String,
    /// The trust id of the catalog used at admission. `None` means no id is known,
    /// never that the row is trusted.
    pub trust_id: Option<String>,
    /// The recorded ceiling after this call's claim: the lower of the recorded one and the
    /// call's own.
    pub ceiling_nanos: Option<u64>,
    pub spent_nanos: u64,
    pub admitted_at_ms: i64,
    pub outcomes: Vec<StoredOutcome>,
}

/// A read-only snapshot of a batch and its stored outcomes. Looking it up neither claims the
/// batch nor changes its state, so a re-sent call can be compared with what was recorded
/// before anything is written.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredBatch {
    pub model: String,
    /// The scope the batch was first admitted under. `None` for a row written before batches
    /// recorded a scope; such a row matches no caller.
    pub scope: Option<BatchScope>,
    /// The role's body identity as JSON, as recorded at first admission.
    pub identity: String,
    /// The request digest recorded at first admission (the claim's `body_digest`). The
    /// `llm.classify` tool records its `args_digest` here.
    pub args_digest: String,
    /// The batch's admitted pricing and catalog facts, as JSON.
    pub frozen_row: String,
    /// The trust id of the catalog used at admission. `None` means no id is known,
    /// never that the row is trusted.
    pub trust_id: Option<String>,
    pub ceiling_nanos: Option<u64>,
    pub spent_nanos: u64,
    /// The time the batch's seven-day retention runs from.
    pub admitted_at_ms: i64,
    /// Whether a call holds the batch right now.
    pub running: bool,
    pub outcomes: Vec<StoredOutcome>,
}

/// How a claim went.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Claimed {
    /// Routed content has expired. Cleanup owns it until retention releases the id.
    Expired,
    /// No batch had this id: it is now recorded as running, with this call's ceiling.
    Fresh,
    /// The same body was recorded before: it is now running under this call, and its ceiling
    /// is tightened to this call's when that is lower. Nothing else changed.
    Resumed(BatchRecord),
    /// The batch is still held; this call did not take it or change its contents.
    InProgress,
    /// The id names a batch with a different body. Nothing was written; the recorded identity
    /// is returned so the caller can name the first field that differs.
    Reuse { recorded_identity: String },
    /// A retry keeps its first scope so stored outcomes and spend cannot be assigned to
    /// a different caller, even when the request body matches.
    ScopeMismatch,
}

/// One item's stored outcome.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredOutcome {
    pub index: u64,
    pub outcome: Outcome,
    pub input_tokens: Option<u64>,
    pub output_tokens: Option<u64>,
}

/// Credential and billing identity resolved for the attempt that actually answered, not a
/// later vault lookup that might select another account during outbox recovery.
pub struct FactContext {
    pub source_instance_id: String,
    pub provider: String,
    pub model: String,
    pub auth_selection: Option<String>,
    pub account_ref: Option<String>,
    /// Nanodollars counted in health after export, independent of the batch's budget hold.
    pub spend_nanos: u64,
}

pub struct PaidRecord<'a> {
    pub spend_nanos: u64,
    pub now_ms: i64,
    pub fact: Option<&'a FactContext>,
}

pub struct PendingFact {
    pub fact: broca_core::system_one_fact::SystemOneFact,
    pub spend_nanos: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// The provider's answers, as the exact JSON text it sent.
    Answered(String),
    /// An item error, as its wire JSON.
    Failed(String),
}

/// What the retention sweep removed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SweepCounts {
    pub batches: usize,
    pub outcomes: usize,
}

pub struct SystemOneStore {
    conn: Mutex<Connection>,
    fact_generation: AtomicU64,
    owner_dir: Option<PathBuf>,
    owner_prefix: String,
    /// The state root's feature floor, raised before a trust id is first stored.
    feature_floor: Option<PathBuf>,
    /// Each owner keeps its OS lock until the owning store is dropped. An executing call
    /// holds the store alive; killing its process releases the lock without requiring Drop.
    owner_lifetimes: Mutex<HashMap<String, File>>,
}

mod routing;
pub use routing::{FrozenChoice, RoutingRecord};

fn to_i64(value: u64) -> i64 {
    i64::try_from(value).unwrap_or(i64::MAX)
}

fn to_u64(value: Option<i64>) -> Option<u64> {
    value.map(|value| u64::try_from(value).unwrap_or(0))
}

impl SystemOneStore {
    /// Install a new admission for the unanswered work of a held, non-routed batch.
    /// Recorded answers, spend, ceiling and identity are not part of the update.
    pub fn relist(
        &self,
        role: &str,
        batch_id: &str,
        owner: &str,
        row: FrozenChoice<'_>,
    ) -> Result<bool> {
        if row.trust_id.is_some() {
            self.raise_trust_id_floor()?;
        }
        Ok(self.lock().execute(
            "UPDATE batch SET model=?4, frozen_row=?5, trust_id=?6
             WHERE role=?1 AND batch_id=?2 AND owner=?3 AND state='running'
               AND routing_choice IS NULL",
            rusqlite::params![
                role,
                batch_id,
                owner,
                row.model,
                row.frozen_row,
                row.trust_id
            ],
        )? != 0)
    }

    /// Open (creating when absent) the store file, owner-only.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let opened_at = std::time::Instant::now();
        let path = path.as_ref();
        #[cfg(windows)]
        super::prepare_private_sqlite(path).map_err(|e| SystemOneStoreError(e.to_string()))?;
        #[cfg(unix)]
        {
            let mut options = broca_owner_only::OpenOptions::new();
            options.write(true).create(true).truncate(false);
            options
                .open(path)
                .map_err(|e| SystemOneStoreError(format!("create {}: {e}", path.display())))?;
        }
        let prepared_at = std::time::Instant::now();
        super::sqlite_open_observed();
        let conn = crate::open_sqlite_writer(path, rusqlite::OpenFlags::default())?;
        let canonical =
            broca_owner_only::by_real_path(&|path| path.canonicalize(), |name| name(path))
                .map_err(|error| SystemOneStoreError(error.to_string()))?;
        let name = canonical.file_name().expect("a database file has a name");
        let owner_dir = canonical
            .parent()
            .expect("a canonical path has a parent")
            .to_path_buf();
        let owner_prefix = format!("{}.owner-", name.to_string_lossy());
        tracing::debug!(target: "lifecycle",
            prepare_ms = prepared_at.duration_since(opened_at).as_millis() as u64,
            sqlite_open_and_canonicalize_ms = prepared_at.elapsed().as_millis() as u64,
            "startup classifier schema begin");
        Self::from_connection(conn, Some((owner_dir, owner_prefix)))
    }

    pub fn open_in_memory() -> Result<Self> {
        Self::from_connection(Connection::open_in_memory()?, None)
    }

    fn from_connection(
        mut conn: Connection,
        owner_location: Option<(PathBuf, String)>,
    ) -> Result<Self> {
        crate::busy::configure_writer_connection(&mut conn)?;
        Self::initialize_schema(&mut conn)?;
        let (owner_dir, owner_prefix) = match owner_location {
            Some((dir, prefix)) => (Some(dir), prefix),
            None => (None, String::new()),
        };
        Ok(Self {
            conn: Mutex::new(conn),
            fact_generation: AtomicU64::new(0),
            owner_dir,
            owner_prefix,
            feature_floor: None,
            owner_lifetimes: Mutex::new(HashMap::new()),
        })
    }

    /// Name the feature floor of the state root that holds this store. Without one, a write that
    /// carries a trust id is refused.
    pub fn with_feature_floor(mut self, path: impl Into<PathBuf>) -> Self {
        self.feature_floor = Some(path.into());
        self
    }

    /// Raise the state root's feature floor for a write that carries a trust id. The writes that
    /// take an id do this themselves; call it before storing opaque text that names one, such as
    /// a routing journal. When this fails, nothing that names an id may be written.
    pub fn raise_trust_id_floor(&self) -> Result<()> {
        crate::trust_floor::raise_for_trust_id(self.feature_floor.as_deref())
            .map_err(SystemOneStoreError)
    }

    fn initialize_schema(conn: &mut Connection) -> Result<()> {
        let schema_at = std::time::Instant::now();
        conn.execute_batch("PRAGMA journal_mode=DELETE; PRAGMA synchronous=FULL;")?;
        // CREATE and all column checks and additions share one durable commit. Keep
        // the checks inside the transaction so they describe the schema being changed.
        let schema = conn.transaction()?;
        schema.execute_batch(
            "CREATE TABLE IF NOT EXISTS batch (
                 role TEXT NOT NULL,
                 batch_id TEXT NOT NULL,
                 model TEXT NOT NULL,
                 identity TEXT NOT NULL,
                 body_digest TEXT NOT NULL,
                 frozen_row TEXT NOT NULL,
                 ceiling_nanos INTEGER,
                 spent_nanos INTEGER NOT NULL DEFAULT 0,
                 state TEXT NOT NULL CHECK (state IN ('idle', 'running')),
                 owner TEXT,
                 started_at_ms INTEGER,
                 admitted_at_ms INTEGER NOT NULL,
                 PRIMARY KEY (role, batch_id)
             );
             CREATE INDEX IF NOT EXISTS batch_admitted ON batch (admitted_at_ms);
             CREATE TABLE IF NOT EXISTS item_outcome (
                 role TEXT NOT NULL,
                 batch_id TEXT NOT NULL,
                 item_index INTEGER NOT NULL,
                 kind TEXT NOT NULL CHECK (kind IN ('answered', 'failed')),
                 body TEXT NOT NULL,
                 input_tokens INTEGER,
                 output_tokens INTEGER,
                 recorded_at_ms INTEGER NOT NULL,
                 PRIMARY KEY (role, batch_id, item_index)
              );
              CREATE TABLE IF NOT EXISTS usage_outbox (
                  fact_id TEXT PRIMARY KEY,
                  fact_json TEXT NOT NULL,
                  spend_nanos INTEGER NOT NULL
              );",
        )?;
        let migrations_at = std::time::Instant::now();
        tracing::debug!(target: "lifecycle", elapsed_ms = migrations_at.duration_since(schema_at).as_millis() as u64,
            "startup classifier schema create complete");
        let has_scope = schema.prepare("SELECT scope_json FROM batch").is_ok();
        if !has_scope {
            schema.execute("ALTER TABLE batch ADD COLUMN scope_json TEXT", [])?;
        }
        for column in [
            "routing_choice TEXT",
            "routing_runs TEXT",
            "routing_pending INTEGER",
            "trust_id TEXT",
        ] {
            let name = column.split_once(' ').expect("a column has a type").0;
            if schema
                .prepare(&format!("SELECT {name} FROM batch"))
                .is_err()
            {
                schema.execute(&format!("ALTER TABLE batch ADD COLUMN {column}"), [])?;
            }
        }
        tracing::debug!(target: "lifecycle", elapsed_ms = migrations_at.elapsed().as_millis() as u64,
            "startup classifier schema migrations complete");
        let commit_at = std::time::Instant::now();
        schema.commit()?;
        tracing::debug!(target: "lifecycle", elapsed_ms = commit_at.elapsed().as_millis() as u64,
            "startup classifier schema commit complete");
        Ok(())
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Connection> {
        self.conn
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn owner_path(&self, owner: &str) -> Option<PathBuf> {
        self.owner_dir.as_ref().map(|dir| {
            dir.join(format!(
                "{}{:x}.lock",
                self.owner_prefix,
                Sha256::digest(owner.as_bytes())
            ))
        })
    }

    fn hold_owner_lifetime(&self, owner: &str) -> Result<()> {
        let Some(path) = self.owner_path(owner) else {
            return Ok(());
        };
        let mut held = self
            .owner_lifetimes
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if held.contains_key(owner) {
            return Ok(());
        }
        broca_owner_only::create_dir_all(path.parent().expect("an owner lock has a parent"))
            .map_err(|error| {
                SystemOneStoreError(format!("create batch-owner lock directory: {error}"))
            })?;
        let mut options = broca_owner_only::OpenOptions::new();
        options.read(true).write(true).create(true).truncate(false);
        let file = options
            .open(&path)
            .map_err(|error| SystemOneStoreError(format!("open batch-owner lock: {error}")))?;
        file.try_lock()
            .map_err(|error| SystemOneStoreError(format!("hold batch-owner lifetime: {error}")))?;
        held.insert(owner.into(), file);
        Ok(())
    }

    /// A pre-existing marker with an acquirable OS lock proves that its owner no longer
    /// executes. Missing/unreadable markers and failed lock attempts are unknown, never dead.
    fn dead_owner_proof(path: &Path) -> Option<File> {
        let mut options = broca_owner_only::OpenOptions::new();
        options.read(true).write(true);
        let file = options
            .open(path)
            .inspect_err(|error| {
                tracing::debug!(target: "system_one", marker = ?path.file_name(), %error,
                    "could not open batch-owner marker during recovery");
            })
            .ok()?;
        file.try_lock()
            .inspect_err(|error| {
                tracing::debug!(target: "system_one", marker = ?path.file_name(), %error,
                    "could not acquire batch-owner lock during recovery");
            })
            .ok()?;
        Some(file)
    }

    /// Release only batches whose owner-lifetime locks prove they are abandoned. A live or
    /// unidentifiable owner keeps its claim, so another process receives the transient refusal.
    pub fn release_abandoned(&self) -> Result<usize> {
        self.release_abandoned_counting()
            .map(|(released, _)| released)
    }

    /// [`Self::release_abandoned`], run again until no batch is left running under an owner
    /// whose lock is still held, for at most `wait`. A broca process starts only once it holds
    /// the state root's exclusive lock (`broca.lock`), which a broca keeps until it exits,
    /// so at start every owner still holding its batch-owner lock is a previous process on its
    /// way out. A killed process closes its files one by one and can let go of the state-root
    /// lock before its batch-owner lock: a release run in that gap alone would leave its
    /// batches claimed until a later re-send. An owner without a marker
    /// can't be proven dead or alive and isn't waited for. Answers the batches released and
    /// those still claimed by an owner whose lock was held when `wait` ran out.
    pub fn release_abandoned_within(&self, wait: std::time::Duration) -> Result<(usize, usize)> {
        let deadline = std::time::Instant::now() + wait;
        let mut released = 0;
        loop {
            let (now, held) = self.release_abandoned_counting()?;
            released += now;
            if held == 0 || std::time::Instant::now() >= deadline {
                return Ok((released, held));
            }
            std::thread::sleep(std::time::Duration::from_millis(25));
        }
    }

    /// Releases what [`Self::release_abandoned`] releases, and counts the running batches whose
    /// owner has a marker and holds its lock.
    fn release_abandoned_counting(&self) -> Result<(usize, usize)> {
        let mut conn = self.lock();
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let owners = {
            let mut statement = tx.prepare(
                "SELECT DISTINCT owner FROM batch WHERE state='running' AND owner IS NOT NULL",
            )?;
            let owners = statement
                .query_map([], |row| row.get::<_, String>(0))?
                .collect::<std::result::Result<Vec<_>, _>>()?;
            owners
        };
        let owners = owners
            .into_iter()
            .filter_map(|owner| self.owner_path(&owner).map(|path| (path, owner)))
            .collect::<HashMap<_, _>>();
        let mut paths = owners.keys().cloned().collect::<Vec<_>>();
        // Also collect dead owners whose calls finished normally. Those markers have no
        // running row left, but must be reclaimed just like markers left by a crash.
        if let Some(entries) = self
            .owner_dir
            .as_ref()
            .and_then(|dir| std::fs::read_dir(dir).ok())
        {
            for entry in entries.flatten() {
                let name = entry.file_name();
                let Some(digest) = name
                    .to_str()
                    .and_then(|name| name.strip_prefix(&self.owner_prefix))
                    .and_then(|name| name.strip_suffix(".lock"))
                else {
                    continue;
                };
                if digest.len() == 64
                    && digest
                        .bytes()
                        .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
                    && !owners.contains_key(&entry.path())
                {
                    paths.push(entry.path());
                }
            }
        }
        let mut proofs = Vec::new();
        let mut released = 0;
        let mut held = 0;
        for path in paths {
            if let Some(proof) = Self::dead_owner_proof(&path) {
                if let Some(owner) = owners.get(&path) {
                    released += tx.execute(
                        "UPDATE batch SET state='idle', owner=NULL, started_at_ms=NULL WHERE state='running' AND owner=?1",
                        [owner],
                    )?;
                }
                proofs.push((path, proof));
            } else if let Some(owner) = owners.get(&path).filter(|_| path.exists()) {
                held += tx.query_row(
                    "SELECT COUNT(*) FROM batch WHERE state='running' AND owner=?1",
                    [owner],
                    |row| row.get::<_, i64>(0),
                )? as usize;
            }
        }
        tx.commit()?;
        for (path, proof) in proofs {
            // Close before unlinking for Windows. Launch identities are never reused, so no
            // future owner can acquire this abandoned identity between close and removal.
            drop(proof);
            match std::fs::remove_file(path) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => {
                    return Err(SystemOneStoreError(format!(
                        "remove abandoned batch-owner marker: {error}"
                    )))
                }
            }
        }
        Ok((released, held))
    }

    /// Run one abandoned-owner recovery pass if this batch is still held by another owner.
    /// Returns whether the pass ran, not whether it released the batch: a held or missing
    /// marker is not proof of death. Callers must re-read or re-claim the batch to tell.
    pub fn recover_foreign_claim(&self, role: &str, batch_id: &str, owner: &str) -> Result<bool> {
        let foreign: bool = self.lock().query_row(
            "SELECT EXISTS(SELECT 1 FROM batch WHERE role=?1 AND batch_id=?2
                           AND state='running' AND owner<>?3)",
            rusqlite::params![role, batch_id, owner],
            |row| row.get(0),
        )?;
        if foreign {
            self.release_abandoned()?;
        }
        Ok(foreign)
    }

    /// Hold a batch for one call. A claim can recover a batch left running by a dead owner.
    /// `Fresh` and `Resumed` reserve the batch in one transaction, so the tightened ceiling
    /// is durable before the call sends anything. A fresh batch's retention runs from `now_ms`.
    pub fn claim(&self, claim: &BatchClaim<'_>) -> Result<Claimed> {
        self.claim_admitted_at(claim, claim.now_ms)
    }

    /// [`Self::claim`], with a fresh batch's retention running from `admitted_at_ms` rather
    /// than the claim time. A call admitted earlier and executed later (one held for the
    /// person's consent, say) keeps one seven-day window for everything it stored, counted
    /// from its first admission. A batch already recorded keeps the admission time it was
    /// first recorded with.
    pub fn claim_admitted_at(
        &self,
        claim: &BatchClaim<'_>,
        admitted_at_ms: i64,
    ) -> Result<Claimed> {
        self.claim_admitted_at_mode(claim, admitted_at_ms, false)
    }

    /// Reserve routed admission atomically with the claim. A null JSON choice is an
    /// interrupted admission, not permission to fall back to a legacy fixed credential.
    pub fn claim_routed(&self, claim: &BatchClaim<'_>, admitted_at_ms: i64) -> Result<Claimed> {
        self.claim_admitted_at_mode(claim, admitted_at_ms, true)
    }

    fn claim_admitted_at_mode(
        &self,
        claim: &BatchClaim<'_>,
        admitted_at_ms: i64,
        routed: bool,
    ) -> Result<Claimed> {
        self.hold_owner_lifetime(claim.owner)?;
        if let Some(claimed) = self.claim_once(claim, admitted_at_ms, routed)? {
            return Ok(claimed);
        }
        // Startup can finish while a previous launch still holds its marker. Try recovery
        // outside the completed claim transaction, then re-check the batch once.
        self.recover_foreign_claim(claim.role, claim.batch_id, claim.owner)?;
        Ok(self
            .claim_once(claim, admitted_at_ms, routed)?
            .unwrap_or(Claimed::InProgress))
    }

    /// A matching batch held by another owner returns `None` so the caller can try recovery.
    fn claim_once(
        &self,
        claim: &BatchClaim<'_>,
        admitted_at_ms: i64,
        routed: bool,
    ) -> Result<Option<Claimed>> {
        let mut conn = self.lock();
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let existing = tx
            .query_row(
                "SELECT model, identity, body_digest, frozen_row, ceiling_nanos, spent_nanos,
                        state, admitted_at_ms, scope_json, routing_choice IS NOT NULL, owner,
                        trust_id
                   FROM batch WHERE role = ?1 AND batch_id = ?2",
                rusqlite::params![claim.role, claim.batch_id],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                        row.get::<_, String>(3)?,
                        row.get::<_, Option<i64>>(4)?,
                        row.get::<_, i64>(5)?,
                        row.get::<_, String>(6)?,
                        row.get::<_, i64>(7)?,
                        row.get::<_, Option<String>>(8)?,
                        row.get::<_, bool>(9)?,
                        row.get::<_, Option<String>>(10)?,
                        row.get::<_, Option<String>>(11)?,
                    ))
                },
            )
            .optional()?;
        let scope_json = serde_json::to_string(claim.scope)
            .map_err(|error| SystemOneStoreError(error.to_string()))?;
        let Some((
            model,
            identity,
            digest,
            frozen_row,
            ceiling,
            spent,
            state,
            admitted,
            scope,
            was_routed,
            owner,
            trust_id,
        )) = existing
        else {
            if claim.trust_id.is_some() {
                self.raise_trust_id_floor()?;
            }
            tx.execute(
                "INSERT INTO batch (role, batch_id, model, identity, body_digest, frozen_row,
                                    ceiling_nanos, spent_nanos, state, owner, started_at_ms,
                                     admitted_at_ms, scope_json, routing_choice, routing_runs, routing_pending,
                                     trust_id)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, 0, 'running', ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15)",
                rusqlite::params![
                    claim.role,
                    claim.batch_id,
                    claim.model,
                    claim.identity,
                    claim.body_digest,
                    claim.frozen_row,
                    claim.ceiling_nanos.map(to_i64),
                    claim.owner,
                    claim.now_ms,
                    admitted_at_ms,
                    scope_json,
                    routed.then_some("null"),
                    routed.then_some("{}"),
                    routed.then_some(1),
                    claim.trust_id,
                ],
            )?;
            tx.commit()?;
            return Ok(Some(Claimed::Fresh));
        };
        if was_routed && claim.now_ms.saturating_sub(admitted) >= RETENTION_MS {
            return Ok(Some(Claimed::Expired));
        }
        // Legacy unscoped rows are refused too; adopting them would silently assign old work
        // to a new caller. Retention eventually removes them under the ordinary batch rules.
        if scope.as_deref() != Some(scope_json.as_str()) {
            return Ok(Some(Claimed::ScopeMismatch));
        }
        if digest != claim.body_digest {
            return Ok(Some(Claimed::Reuse {
                recorded_identity: identity,
            }));
        }
        if state == "running" {
            return if owner.as_deref().is_some_and(|owner| owner != claim.owner) {
                Ok(None)
            } else {
                Ok(Some(Claimed::InProgress))
            };
        }
        // A caller can tighten the ceiling and never loosen it: the recorded ceiling after
        // this call is the lower of the two.
        let recorded = to_u64(ceiling);
        let ceiling = match (recorded, claim.ceiling_nanos) {
            (Some(recorded), Some(sent)) => Some(recorded.min(sent)),
            (one, None) | (None, one) => one,
        };
        tx.execute(
            "UPDATE batch SET ceiling_nanos = ?3, state = 'running', owner = ?4,
                              started_at_ms = ?5
              WHERE role = ?1 AND batch_id = ?2",
            rusqlite::params![
                claim.role,
                claim.batch_id,
                ceiling.map(to_i64),
                claim.owner,
                claim.now_ms
            ],
        )?;
        let outcomes = read_outcomes(&tx, claim.role, claim.batch_id)?;
        tx.commit()?;
        Ok(Some(Claimed::Resumed(BatchRecord {
            model,
            identity,
            frozen_row,
            trust_id,
            ceiling_nanos: ceiling,
            spent_nanos: to_u64(Some(spent)).unwrap_or(0),
            admitted_at_ms: admitted,
            outcomes,
        })))
    }

    /// Record one item's outcome and add `spend_nanos` to the batch's recorded spend, in one
    /// transaction, only while `owner` still holds the batch. Returns false (and writes
    /// nothing) when it does not.
    pub fn record(
        &self,
        role: &str,
        batch_id: &str,
        owner: &str,
        outcome: &StoredOutcome,
        spend_nanos: u64,
        now_ms: i64,
    ) -> Result<bool> {
        self.record_paid(
            role,
            batch_id,
            owner,
            outcome,
            &PaidRecord {
                spend_nanos,
                now_ms,
                fact: None,
            },
        )
    }

    /// Commit the outcome and its export intent together. Publishing to run-index.db happens
    /// later, but a restart can never observe a paid outcome without its measurement.
    pub fn record_paid(
        &self,
        role: &str,
        batch_id: &str,
        owner: &str,
        outcome: &StoredOutcome,
        paid: &PaidRecord<'_>,
    ) -> Result<bool> {
        self.record_paid_routed(role, batch_id, owner, outcome, paid, None)
    }

    /// Commit routed-run progress in the same transaction as the item and export intent.
    /// Recovery can therefore report measured usage without guessing whether a paid item
    /// committed before the process stopped.
    pub fn record_paid_routed(
        &self,
        role: &str,
        batch_id: &str,
        owner: &str,
        outcome: &StoredOutcome,
        paid: &PaidRecord<'_>,
        runs: Option<&str>,
    ) -> Result<bool> {
        let PaidRecord {
            spend_nanos,
            now_ms,
            fact,
        } = paid;
        let mut conn = self.lock();
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let held = tx.execute(
            "UPDATE batch SET spent_nanos = CASE WHEN spent_nanos > 9223372036854775807 - ?4
                  THEN 9223372036854775807 ELSE spent_nanos + ?4 END
              WHERE role = ?1 AND batch_id = ?2 AND state = 'running' AND owner = ?3",
            rusqlite::params![role, batch_id, owner, to_i64(*spend_nanos)],
        )?;
        if held == 0 {
            return Ok(false);
        }
        if let Some(runs) = runs {
            tx.execute(
                "UPDATE batch SET routing_runs=?3, routing_pending=1 WHERE role=?1 AND batch_id=?2",
                rusqlite::params![role, batch_id, runs],
            )?;
        }
        let (kind, body) = match &outcome.outcome {
            Outcome::Answered(text) => ("answered", text),
            Outcome::Failed(text) => ("failed", text),
        };
        tx.execute(
            "INSERT INTO item_outcome (role, batch_id, item_index, kind, body, input_tokens,
                                       output_tokens, recorded_at_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
             ON CONFLICT (role, batch_id, item_index) DO UPDATE SET
                 kind = excluded.kind, body = excluded.body,
                 input_tokens = excluded.input_tokens, output_tokens = excluded.output_tokens,
                 recorded_at_ms = excluded.recorded_at_ms",
            rusqlite::params![
                role,
                batch_id,
                to_i64(outcome.index),
                kind,
                body,
                outcome.input_tokens.map(to_i64),
                outcome.output_tokens.map(to_i64),
                now_ms,
            ],
        )?;
        if let Some(context) = fact {
            use broca_core::system_one_fact::{SystemOneFact, SystemOneUsage};
            use sha2::{Digest, Sha256};
            let (scope, admitted): (String, i64) = tx.query_row(
                "SELECT scope_json, admitted_at_ms FROM batch WHERE role=?1 AND batch_id=?2",
                rusqlite::params![role, batch_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )?;
            let scope: BatchScope =
                serde_json::from_str(&scope).map_err(|e| SystemOneStoreError(e.to_string()))?;
            let mut identity = Sha256::new();
            for value in [
                "system_one/v1",
                &context.source_instance_id,
                role,
                batch_id,
                &admitted.to_string(),
                &outcome.index.to_string(),
            ] {
                identity.update((value.len() as u64).to_le_bytes());
                identity.update(value.as_bytes());
            }
            let (agent_id, run_id, flow_id) = match scope {
                BatchScope::Run { agent_id, run_id } => (Some(agent_id), Some(run_id), None),
                BatchScope::Flow { flow_id } => (None, None, Some(flow_id)),
            };
            let fact = SystemOneFact {
                fact_id: format!("{:x}", identity.finalize()),
                batch_id: batch_id.into(),
                item_index: outcome.index,
                provider: context.provider.clone(),
                model: context.model.clone(),
                auth_selection: context.auth_selection.clone(),
                account_ref: context.account_ref.clone(),
                agent_id,
                run_id,
                admission_id: None,
                flow_id,
                // The spending tracker values new usage, so new facts carry no charge basis.
                charge_basis: None,
                charge_basis_mapping_version: None,
                charge_basis_overrides: None,
                usage: SystemOneUsage {
                    input_tokens: outcome.input_tokens,
                    output_tokens: outcome.output_tokens,
                },
                occurred_at_ms: u64::try_from(*now_ms).unwrap_or(0),
            };
            let json =
                serde_json::to_string(&fact).map_err(|e| SystemOneStoreError(e.to_string()))?;
            let inserted = tx.execute(
                "INSERT INTO usage_outbox (fact_id, fact_json, spend_nanos) VALUES (?1, ?2, ?3)
                 ON CONFLICT (fact_id) DO NOTHING",
                rusqlite::params![fact.fact_id, json, to_i64(context.spend_nanos)],
            )?;
            if inserted == 0 {
                let same: bool = tx.query_row(
                    "SELECT fact_json = ?2 AND spend_nanos = ?3 FROM usage_outbox WHERE fact_id = ?1",
                    rusqlite::params![fact.fact_id, json, to_i64(context.spend_nanos)],
                    |row| row.get(0),
                )?;
                if !same {
                    return Err(SystemOneStoreError(format!(
                        "conflicting usage fact {}",
                        fact.fact_id
                    )));
                }
                // This paid outcome already committed. Undo the attempted batch and item
                // updates too, so replay cannot consume the budget a second time.
                tx.rollback()?;
                return Ok(true);
            }
        }
        tx.commit()?;
        if fact.is_some() {
            self.fact_generation.fetch_add(1, Ordering::Release);
        }
        Ok(true)
    }

    /// Changes only when this store commits a new usage fact to the outbox.
    pub fn fact_generation(&self) -> u64 {
        self.fact_generation.load(Ordering::Acquire)
    }

    pub fn pending_facts(&self) -> Result<Vec<PendingFact>> {
        let conn = self.lock();
        let mut statement =
            conn.prepare("SELECT fact_json, spend_nanos FROM usage_outbox ORDER BY rowid")?;
        let rows = statement.query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
        })?;
        rows.map(|row| {
            let (json, spend) = row?;
            Ok(PendingFact {
                fact: serde_json::from_str(&json)
                    .map_err(|e| SystemOneStoreError(e.to_string()))?,
                spend_nanos: to_u64(Some(spend)).unwrap_or(0),
            })
        })
        .collect()
    }

    pub fn acknowledge_fact(&self, fact_id: &str) -> Result<()> {
        self.lock()
            .execute("DELETE FROM usage_outbox WHERE fact_id=?1", [fact_id])?;
        Ok(())
    }

    /// End `owner`'s hold on a batch; its record stays.
    pub fn release(&self, role: &str, batch_id: &str, owner: &str) -> Result<()> {
        let mut conn = self.lock();
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        // Expiry leaves the old incarnation held until deletion and release can be one
        // transaction. A later call in this process must never be released by this hold.
        tx.execute(
            "DELETE FROM batch WHERE role=?1 AND batch_id=?2 AND owner=?3
             AND state='running' AND routing_pending=0 AND routing_runs=?4",
            rusqlite::params![role, batch_id, owner, routing::EMPTY_EXPIRED_JOURNAL],
        )?;
        tx.execute(
            "UPDATE batch SET state = 'idle', owner = NULL, started_at_ms = NULL
              WHERE role = ?1 AND batch_id = ?2 AND owner = ?3",
            rusqlite::params![role, batch_id, owner],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Remove a batch this call created when the call ends up refused, so the refusal writes
    /// nothing. Only a batch `owner` holds with no stored outcome is removed.
    pub fn discard_fresh(&self, role: &str, batch_id: &str, owner: &str) -> Result<()> {
        let mut conn = self.lock();
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let outcomes: i64 = tx.query_row(
            "SELECT COUNT(*) FROM item_outcome WHERE role = ?1 AND batch_id = ?2",
            rusqlite::params![role, batch_id],
            |row| row.get(0),
        )?;
        if outcomes == 0 {
            tx.execute(
                "DELETE FROM batch WHERE role = ?1 AND batch_id = ?2 AND owner = ?3",
                rusqlite::params![role, batch_id, owner],
            )?;
        } else {
            tx.execute(
                "UPDATE batch SET state = 'idle', owner = NULL, started_at_ms = NULL
                  WHERE role = ?1 AND batch_id = ?2 AND owner = ?3",
                rusqlite::params![role, batch_id, owner],
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    /// Delete every batch first admitted at or before `now_ms - RETENTION_MS`, with its
    /// outcomes. A batch a call holds right now is left for the next sweep, so a running call
    /// never loses the record it is writing to.
    pub fn sweep(&self, now_ms: i64) -> Result<SweepCounts> {
        let cutoff = now_ms.saturating_sub(RETENTION_MS);
        let mut conn = self.lock();
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let outcomes = tx.execute(
            "DELETE FROM item_outcome WHERE (role, batch_id) IN
                 (SELECT role, batch_id FROM batch
                    WHERE admitted_at_ms <= ?1 AND state = 'idle'
                      AND (routing_pending IS NULL OR routing_pending=0))",
            [cutoff],
        )?;
        let batches = tx.execute(
            "DELETE FROM batch WHERE admitted_at_ms <= ?1 AND state = 'idle'
               AND (routing_pending IS NULL OR routing_pending=0)",
            [cutoff],
        )?;
        tx.commit()?;
        Ok(SweepCounts { batches, outcomes })
    }

    /// The stored outcomes of a batch, in item order. Empty when it has none or is unknown.
    pub fn outcomes(&self, role: &str, batch_id: &str) -> Result<Vec<StoredOutcome>> {
        let conn = self.lock();
        read_outcomes(&conn, role, batch_id)
    }

    /// A batch as recorded under `role`, with its outcomes, or `None` when there is none.
    /// Reads only: the batch is not claimed and nothing is written.
    pub fn lookup(&self, role: &str, batch_id: &str) -> Result<Option<StoredBatch>> {
        self.lookup_at(role, batch_id, None, true)
    }

    /// A caller-visible snapshot never exposes expired routed content, even before cleanup.
    pub fn lookup_live(
        &self,
        role: &str,
        batch_id: &str,
        now_ms: i64,
    ) -> Result<Option<StoredBatch>> {
        self.lookup_at(role, batch_id, Some(now_ms), true)
    }

    /// Routing cleanup is already claimed by the owner and never reattributes the batch.
    /// A damaged caller scope must not stop release/report delivery or content expiry.
    pub fn lookup_for_routing_cleanup(
        &self,
        role: &str,
        batch_id: &str,
    ) -> Result<Option<StoredBatch>> {
        self.lookup_at(role, batch_id, None, false)
    }

    fn lookup_at(
        &self,
        role: &str,
        batch_id: &str,
        now_ms: Option<i64>,
        decode_scope: bool,
    ) -> Result<Option<StoredBatch>> {
        let mut conn = self.lock();
        // One read transaction, so the row and its outcomes come from the same moment even
        // when another process shares the file.
        let tx = conn.transaction()?;
        let row = tx
            .query_row(
                "SELECT model, scope_json, identity, body_digest, frozen_row, ceiling_nanos,
                        spent_nanos, admitted_at_ms, state, routing_choice IS NOT NULL,
                        trust_id
                   FROM batch WHERE role = ?1 AND batch_id = ?2",
                rusqlite::params![role, batch_id],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, Option<String>>(1)?,
                        row.get::<_, String>(2)?,
                        row.get::<_, String>(3)?,
                        row.get::<_, String>(4)?,
                        row.get::<_, Option<i64>>(5)?,
                        row.get::<_, i64>(6)?,
                        row.get::<_, i64>(7)?,
                        row.get::<_, String>(8)?,
                        row.get::<_, bool>(9)?,
                        row.get::<_, Option<String>>(10)?,
                    ))
                },
            )
            .optional()?;
        let Some((
            model,
            scope,
            identity,
            digest,
            frozen_row,
            ceiling,
            spent,
            admitted,
            state,
            routed,
            trust_id,
        )) = row
        else {
            return Ok(None);
        };
        if routed && now_ms.is_some_and(|now| now.saturating_sub(admitted) >= RETENTION_MS) {
            return Ok(None);
        }
        let scope = scope
            .filter(|_| decode_scope)
            .map(|json| serde_json::from_str::<BatchScope>(&json))
            .transpose()
            .map_err(|error| SystemOneStoreError(format!("a recorded batch scope: {error}")))?;
        let outcomes = read_outcomes(&tx, role, batch_id)?;
        tx.commit()?;
        Ok(Some(StoredBatch {
            model,
            scope,
            identity,
            args_digest: digest,
            frozen_row,
            trust_id,
            ceiling_nanos: to_u64(ceiling),
            spent_nanos: to_u64(Some(spent)).unwrap_or(0),
            admitted_at_ms: admitted,
            running: state == "running",
            outcomes,
        }))
    }

    /// The recorded ceiling and spend of a batch, when it is recorded.
    pub fn ledger(&self, role: &str, batch_id: &str) -> Result<Option<(Option<u64>, u64)>> {
        let conn = self.lock();
        Ok(conn
            .query_row(
                "SELECT ceiling_nanos, spent_nanos FROM batch WHERE role = ?1 AND batch_id = ?2",
                rusqlite::params![role, batch_id],
                |row| {
                    Ok((
                        to_u64(row.get::<_, Option<i64>>(0)?),
                        to_u64(Some(row.get::<_, i64>(1)?)).unwrap_or(0),
                    ))
                },
            )
            .optional()?)
    }
}

fn read_outcomes(conn: &Connection, role: &str, batch_id: &str) -> Result<Vec<StoredOutcome>> {
    let mut statement = conn.prepare(
        "SELECT item_index, kind, body, input_tokens, output_tokens FROM item_outcome
          WHERE role = ?1 AND batch_id = ?2 ORDER BY item_index",
    )?;
    let rows = statement.query_map(rusqlite::params![role, batch_id], |row| {
        let kind: String = row.get(1)?;
        let body: String = row.get(2)?;
        Ok(StoredOutcome {
            index: to_u64(Some(row.get::<_, i64>(0)?)).unwrap_or(0),
            outcome: if kind == "answered" {
                Outcome::Answered(body)
            } else {
                Outcome::Failed(body)
            },
            input_tokens: to_u64(row.get::<_, Option<i64>>(3)?),
            output_tokens: to_u64(row.get::<_, Option<i64>>(4)?),
        })
    })?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

#[cfg(test)]
#[path = "system_one_tests.rs"]
mod tests;

/// The read-only batch lookup and the anchored admission time.
#[cfg(test)]
mod lookup_tests {
    use super::*;

    const DAY_MS: i64 = 24 * 60 * 60 * 1000;

    fn scope(run_id: &str) -> BatchScope {
        BatchScope::Run {
            agent_id: "agent".into(),
            run_id: run_id.into(),
        }
    }

    fn claim<'a>(role: &'a str, scope: &'a BatchScope, now: i64) -> BatchClaim<'a> {
        BatchClaim {
            role,
            batch_id: "d",
            model: "typesafe/jev-1.13.0",
            identity: r#"{"items":["x"]}"#,
            body_digest: "digest-1",
            frozen_row: r#"{"input_rate_nanos":42}"#,
            trust_id: None,
            scope,
            ceiling_nanos: Some(7),
            owner: "p",
            now_ms: now,
        }
    }

    #[test]
    fn lookup_returns_the_recorded_batch_by_role_and_writes_nothing() {
        let store = SystemOneStore::open_in_memory().unwrap();
        assert_eq!(store.lookup("llm.classify", "d").unwrap(), None);
        let run = scope("run");
        assert_eq!(
            store.claim(&claim("llm.classify", &run, 1_000)).unwrap(),
            Claimed::Fresh
        );
        let outcome = StoredOutcome {
            index: 0,
            outcome: Outcome::Answered(r#"{"q":1}"#.into()),
            input_tokens: Some(5),
            output_tokens: None,
        };
        assert!(store
            .record("llm.classify", "d", "p", &outcome, 3, 1_001)
            .unwrap());
        let running = store.lookup("llm.classify", "d").unwrap().unwrap();
        assert!(running.running, "a held batch reads as running");
        store.release("llm.classify", "d", "p").unwrap();

        let found = store.lookup("llm.classify", "d").unwrap().unwrap();
        assert_eq!(
            found,
            StoredBatch {
                model: "typesafe/jev-1.13.0".into(),
                scope: Some(run.clone()),
                identity: r#"{"items":["x"]}"#.into(),
                args_digest: "digest-1".into(),
                frozen_row: r#"{"input_rate_nanos":42}"#.into(),
                trust_id: None,
                ceiling_nanos: Some(7),
                spent_nanos: 3,
                admitted_at_ms: 1_000,
                running: false,
                outcomes: vec![outcome],
            }
        );
        assert_eq!(
            store.lookup("classifier", "d").unwrap(),
            None,
            "the same batch id under another role is another batch"
        );
        // A lookup is not a claim: the batch stays free for the next caller.
        assert_eq!(store.lookup("llm.classify", "d").unwrap(), Some(found));
        assert!(matches!(
            store.claim(&claim("llm.classify", &run, 2_000)).unwrap(),
            Claimed::Resumed(_)
        ));
    }

    #[test]
    fn an_anchored_claim_dates_retention_from_the_supplied_admission() {
        let store = SystemOneStore::open_in_memory().unwrap();
        let run = scope("run");
        let admitted = 10 * DAY_MS;
        let executed = admitted + DAY_MS;
        assert_eq!(
            store
                .claim_admitted_at(&claim("llm.classify", &run, executed), admitted)
                .unwrap(),
            Claimed::Fresh
        );
        store.release("llm.classify", "d", "p").unwrap();
        let record = store.lookup("llm.classify", "d").unwrap().unwrap();
        assert_eq!(record.admitted_at_ms, admitted);

        // A later claim with another anchor keeps the first one.
        let Claimed::Resumed(resumed) = store
            .claim_admitted_at(&claim("llm.classify", &run, executed + 1), executed + 1)
            .unwrap()
        else {
            panic!("expected the recorded batch");
        };
        assert_eq!(resumed.admitted_at_ms, admitted);
        store.release("llm.classify", "d", "p").unwrap();

        assert_eq!(store.sweep(admitted + RETENTION_MS - 1).unwrap().batches, 0);
        assert_eq!(
            store.sweep(admitted + RETENTION_MS).unwrap().batches,
            1,
            "retention runs from the supplied admission, not the later claim"
        );
        assert_eq!(store.lookup("llm.classify", "d").unwrap(), None);
    }
}

#[cfg(test)]
mod owner_lifetime_tests {
    use super::*;
    use std::process::{Child, Command, Stdio};
    use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

    fn claim_for<'a>(owner: &'a str, scope: &'a BatchScope) -> BatchClaim<'a> {
        BatchClaim {
            role: "llm.classify",
            batch_id: "live",
            model: "typesafe/jev-1.13.0",
            identity: "{}",
            body_digest: "digest",
            frozen_row: "{}",
            trust_id: None,
            scope,
            ceiling_nanos: Some(1),
            owner,
            now_ms: 1,
        }
    }

    fn resend_fixture(name: &str) -> (SystemOneStore, SystemOneStore, BatchScope) {
        let root = broca_test_support::scratch_root()
            .join(format!("owner-resend-{name}-{}", std::process::id()));
        broca_owner_only::create_dir_all(&root).unwrap();
        let path = root.join("system-one.db");
        let scope = BatchScope::Run {
            agent_id: "agent".into(),
            run_id: "run".into(),
        };
        (
            SystemOneStore::open(&path).unwrap(),
            SystemOneStore::open(&path).unwrap(),
            scope,
        )
    }

    fn expect_resume(claimed: Claimed) -> BatchRecord {
        match claimed {
            Claimed::Resumed(record) => record,
            other => panic!("expected a resumed batch, got {other:?}"),
        }
    }

    #[test]
    fn resend_recovers_a_batch_held_past_startup() {
        let (previous, current, scope) = resend_fixture("past-startup");
        let mut original = claim_for("previous", &scope);
        original.ceiling_nanos = Some(10);
        assert_eq!(previous.claim(&original).unwrap(), Claimed::Fresh);
        let answer = StoredOutcome {
            index: 0,
            outcome: Outcome::Answered("{}".into()),
            input_tokens: Some(7),
            output_tokens: None,
        };
        assert!(previous
            .record(
                original.role,
                original.batch_id,
                original.owner,
                &answer,
                3,
                2
            )
            .unwrap());
        assert_eq!(
            current.release_abandoned_within(Duration::ZERO).unwrap(),
            (0, 1)
        );
        drop(previous);

        let mut resend = claim_for("current", &scope);
        resend.ceiling_nanos = Some(8);
        resend.now_ms = 3;
        let record = expect_resume(current.claim(&resend).unwrap());
        assert_eq!(record.outcomes, vec![answer]);
        assert_eq!(record.spent_nanos, 3);
        assert_eq!(record.ceiling_nanos, Some(8));
        assert_eq!(record.admitted_at_ms, original.now_ms);
    }

    #[test]
    fn resend_keeps_a_live_owners_claim_until_its_lock_is_released() {
        let (previous, current, scope) = resend_fixture("live");
        let original = claim_for("previous", &scope);
        assert_eq!(previous.claim(&original).unwrap(), Claimed::Fresh);
        let before = current.lookup(original.role, original.batch_id).unwrap();
        let mut resend = claim_for("current", &scope);
        resend.ceiling_nanos = Some(0);
        assert_eq!(current.claim(&resend).unwrap(), Claimed::InProgress);
        assert_eq!(
            current.lookup(original.role, original.batch_id).unwrap(),
            before
        );
        assert!(previous.owner_path(original.owner).unwrap().exists());
        drop(previous);

        expect_resume(current.claim(&resend).unwrap());
    }

    #[test]
    fn resend_keeps_an_unproven_claim_until_its_marker_is_restored() {
        let (previous, current, scope) = resend_fixture("missing-marker");
        let original = claim_for("previous", &scope);
        assert_eq!(previous.claim(&original).unwrap(), Claimed::Fresh);
        let marker = previous.owner_path(original.owner).unwrap();
        let hidden = marker.with_extension("hidden");
        drop(previous);
        std::fs::rename(&marker, &hidden).unwrap();

        let before = current.lookup(original.role, original.batch_id).unwrap();
        let mut resend = claim_for("current", &scope);
        resend.ceiling_nanos = Some(0);
        assert_eq!(current.claim(&resend).unwrap(), Claimed::InProgress);
        assert_eq!(
            current.lookup(original.role, original.batch_id).unwrap(),
            before
        );
        assert!(!marker.exists());
        std::fs::rename(hidden, marker).unwrap();

        expect_resume(current.claim(&resend).unwrap());
    }

    #[test]
    fn routed_resend_recovers_a_batch_held_past_startup() {
        let (previous, current, scope) = resend_fixture("routed");
        let original = claim_for("previous", &scope);
        assert_eq!(previous.claim_routed(&original, 0).unwrap(), Claimed::Fresh);
        let routing = previous
            .routing(original.role, original.batch_id)
            .unwrap()
            .unwrap();
        assert_eq!(
            current.release_abandoned_within(Duration::ZERO).unwrap(),
            (0, 1)
        );
        drop(previous);

        let resend = claim_for("current", &scope);
        let record = expect_resume(current.claim_routed(&resend, 1).unwrap());
        assert_eq!(record.admitted_at_ms, 0);
        assert_eq!(
            current.routing(original.role, original.batch_id).unwrap(),
            Some(routing)
        );
    }

    #[test]
    #[ignore = "subprocess fixture launched by owner_recovery_never_steals_a_live_process_claim"]
    fn owner_process_fixture() {
        let path =
            PathBuf::from(std::env::var_os("BROCA_BATCH_OWNER_FIXTURE").expect("fixture path"));
        let store = SystemOneStore::open(&path).unwrap();
        let owner = format!(
            "{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        );
        let scope = BatchScope::Run {
            agent_id: "agent".into(),
            run_id: "run".into(),
        };
        assert_eq!(
            store.claim(&claim_for(&owner, &scope)).unwrap(),
            Claimed::Fresh
        );
        std::fs::write(path.with_extension("ready"), owner).unwrap();
        loop {
            std::thread::park();
        }
    }

    struct Reap(Child);
    impl Drop for Reap {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    #[test]
    fn owner_recovery_never_steals_a_live_process_claim() {
        let root =
            broca_test_support::scratch_root().join(format!("owner-proof-{}", std::process::id()));
        broca_owner_only::create_dir_all(&root).unwrap();
        let path = root.join("system-one.db");
        let mut child = Reap(
            Command::new(std::env::current_exe().unwrap())
                .args([
                    "--ignored",
                    "--exact",
                    "system_one::owner_lifetime_tests::owner_process_fixture",
                ])
                .env("BROCA_BATCH_OWNER_FIXTURE", &path)
                .stdout(Stdio::null())
                .stderr(Stdio::inherit())
                .spawn()
                .unwrap(),
        );
        let deadline = Instant::now() + Duration::from_secs(15);
        while !path.with_extension("ready").exists() {
            assert!(
                child.0.try_wait().unwrap().is_none(),
                "owner fixture exited before claiming"
            );
            assert!(Instant::now() < deadline, "owner fixture never claimed");
            std::thread::sleep(Duration::from_millis(10));
        }
        let store = SystemOneStore::open(&path).unwrap();
        let scope = BatchScope::Run {
            agent_id: "agent".into(),
            run_id: "run".into(),
        };
        assert_eq!(
            store.release_abandoned().unwrap(),
            0,
            "live owner was released"
        );
        assert_eq!(
            store.claim(&claim_for("other-process", &scope)).unwrap(),
            Claimed::InProgress
        );
        child.0.kill().unwrap();
        child.0.wait().unwrap();
        assert_eq!(
            store.release_abandoned().unwrap(),
            1,
            "dead owner was not released"
        );
        assert_eq!(
            store.release_abandoned().unwrap(),
            0,
            "dead owner was released twice"
        );
        assert!(matches!(
            store.claim(&claim_for("other-process", &scope)).unwrap(),
            Claimed::Resumed(_)
        ));
    }

    /// A start that finds a batch claimed by an owner still holding its lock waits for it to
    /// let go, as a killed process does once its last files close, and then releases the
    /// batch. An owner holding on past the wait keeps its claim, and is counted.
    #[test]
    fn a_start_waits_for_a_dying_owner_to_let_go() {
        let root =
            broca_test_support::scratch_root().join(format!("owner-dying-{}", std::process::id()));
        broca_owner_only::create_dir_all(&root).unwrap();
        let path = root.join("system-one.db");
        let scope = BatchScope::Run {
            agent_id: "agent".into(),
            run_id: "run".into(),
        };
        let dying = SystemOneStore::open(&path).unwrap();
        dying.claim(&claim_for("dying", &scope)).unwrap();
        let starting = SystemOneStore::open(&path).unwrap();
        assert_eq!(
            starting
                .release_abandoned_within(Duration::from_millis(100))
                .unwrap(),
            (0, 1),
            "an owner holding its lock keeps its claim, counted"
        );
        let letting_go = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(150));
            drop(dying);
        });
        assert_eq!(
            starting
                .release_abandoned_within(Duration::from_secs(5))
                .unwrap(),
            (1, 0)
        );
        letting_go.join().unwrap();
        assert!(matches!(
            starting.claim(&claim_for("next", &scope)).unwrap(),
            Claimed::Resumed(_)
        ));
    }

    #[test]
    fn owner_markers_do_not_accumulate_across_three_restarts() {
        let root = broca_test_support::scratch_root()
            .join(format!("owner-cleanup-{}", std::process::id()));
        broca_owner_only::create_dir_all(&root).unwrap();
        let path = root.join("system-one.db");
        let unrelated = root.join("unrelated.lock");
        std::fs::write(&unrelated, b"unchanged").unwrap();
        let marker_count = || {
            std::fs::read_dir(&root)
                .unwrap()
                .filter(|entry| {
                    entry
                        .as_ref()
                        .unwrap()
                        .file_name()
                        .to_string_lossy()
                        .starts_with("system-one.db.owner-")
                })
                .count()
        };
        let scope = BatchScope::Run {
            agent_id: "agent".into(),
            run_id: "run".into(),
        };
        let mut abandoned = 0;
        for generation in 0..3 {
            let store = SystemOneStore::open(&path).unwrap();
            assert_eq!(store.release_abandoned().unwrap(), abandoned);
            assert_eq!(marker_count(), 0, "dead owner markers accumulated");
            let owner = format!("generation-{generation}");
            store.claim(&claim_for(&owner, &scope)).unwrap();
            assert_eq!(marker_count(), 1);
            let observer = SystemOneStore::open(&path).unwrap();
            assert_eq!(observer.release_abandoned().unwrap(), 0);
            assert_eq!(marker_count(), 1, "a live owner's marker was removed");
            if generation % 2 == 0 {
                store.release("llm.classify", "live", &owner).unwrap();
                abandoned = 0;
            } else {
                abandoned = 1;
            }
        }
        let store = SystemOneStore::open(&path).unwrap();
        assert_eq!(store.release_abandoned().unwrap(), abandoned);
        assert_eq!(marker_count(), 0);
        assert_eq!(std::fs::read(unrelated).unwrap(), b"unchanged");
    }

    #[test]
    fn an_unidentifiable_owner_is_not_assumed_dead() {
        let root = broca_test_support::scratch_root()
            .join(format!("owner-unknown-{}", std::process::id()));
        broca_owner_only::create_dir_all(&root).unwrap();
        let store = SystemOneStore::open(root.join("system-one.db")).unwrap();
        let scope = BatchScope::Run {
            agent_id: "agent".into(),
            run_id: "run".into(),
        };
        store.claim(&claim_for("known", &scope)).unwrap();
        store
            .lock()
            .execute("UPDATE batch SET owner='unknown-without-marker'", [])
            .unwrap();
        assert_eq!(store.release_abandoned().unwrap(), 0);
        assert!(
            store
                .lookup("llm.classify", "live")
                .unwrap()
                .unwrap()
                .running
        );
    }
}

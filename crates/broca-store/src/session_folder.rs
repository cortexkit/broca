//! Local folder evidence. It does not reserve an address or change the session's identity.
use std::{
    fmt,
    path::{Path, PathBuf},
    time::Instant,
};

use broca_core::session_refs::session_addr;
use broca_protocol::{BindIdentity, BindPrincipal, SessionScope};
use broca_records::session_storage::StorageClass;
use rusqlite::{params, types::ValueRef, Connection, OptionalExtension, Row, TransactionBehavior};

use crate::{
    busy::with_write_deadline, lock_connection, sqlite_writer::SqliteDamage, SqliteStore,
    STORE_BUSY_TIMEOUT,
};

/// A verified local session. The scope epoch is not part of the stored identity.
#[derive(Clone)]
pub struct FolderIdentity {
    pub bind: BindIdentity,
    pub class: StorageClass,
    pub session_id: [u8; 16],
    pub incarnation: [u8; 16],
    pub scope: SessionScope,
}

/// A stamped folder answer. Keep the workdir's original spelling for later comparisons.
#[derive(Clone)]
pub struct FolderStamp {
    pub epoch: u64,
    pub head: bool,
    pub workdir: Option<PathBuf>,
    /// A caller must not use a revoked path as offline evidence.
    pub usable: bool,
}

impl FolderStamp {
    /// Compare the kind and exact workdir spelling, without comparing epoch or usability.
    pub fn same_contents(&self, other: &Self) -> bool {
        self.head == other.head
            && self.workdir.as_deref().map(Path::as_os_str)
                == other.workdir.as_deref().map(Path::as_os_str)
    }
}

impl PartialEq for FolderStamp {
    fn eq(&self, other: &Self) -> bool {
        self.epoch == other.epoch && self.usable == other.usable && self.same_contents(other)
    }
}
impl Eq for FolderStamp {}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum FolderHistory {
    #[default]
    Unknown,
    Never,
    Had,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FolderValue {
    pub minimum_epoch: u64,
    pub stamp: Option<FolderStamp>,
    pub history: FolderHistory,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct FolderRevision([u8; 16]);

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FolderRecord {
    pub revision: FolderRevision,
    pub value: FolderValue,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FolderRead {
    Absent,
    Present(FolderRecord),
    IdentityMismatch,
    Unreadable,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FolderRefusal {
    RevisionConflict,
    IdentityMismatch,
    Unreadable,
    RefusedBind,
    RefusedConfirmation,
    InvalidWorkdir,
    RegressiveValue,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FolderWrite<T> {
    Applied(T),
    Refused(FolderRefusal),
}

impl<T> FolderWrite<T> {
    fn map<U>(self, f: impl FnOnce(T) -> U) -> FolderWrite<U> {
        match self {
            Self::Applied(value) => FolderWrite::Applied(f(value)),
            Self::Refused(reason) => FolderWrite::Refused(reason),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FolderRevisions {
    pub before: Option<FolderRevision>,
    pub after: Option<FolderRevision>,
}

impl FolderRevisions {
    pub fn wrote(self) -> bool {
        self.before != self.after
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FolderUpdate {
    pub minimum_epoch: u64,
    /// `None` leaves an existing stamp alone. Retirement, invalidation and clear remove it.
    pub stamp: Option<FolderStamp>,
    pub heard_folder: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FolderMarkTarget {
    /// A non-stale mark forces a new revision, even if it cannot change the stamp.
    Any,
    OlderThan(u64),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FolderMark {
    pub answer_epoch: Option<u64>,
    pub target: FolderMarkTarget,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FolderRevoke {
    pub minimum_epoch: Option<u64>,
    pub mark: Option<FolderMark>,
    pub heard_folder: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FolderRevocation {
    pub revisions: FolderRevisions,
    pub mark_stale: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FolderStoreError {
    Connection,
    Sqlite,
    DatabaseCorrupt,
    NotADatabase,
    Encoding,
    Randomness,
    Commit,
}

impl FolderStoreError {
    /// Fixed SQLite damage wording, without any error detail from the database.
    pub fn damage_message(self) -> Option<&'static str> {
        let damage = match self {
            Self::DatabaseCorrupt => SqliteDamage::Corrupt,
            Self::NotADatabase => SqliteDamage::NotADatabase,
            _ => return None,
        };
        Some(damage.message())
    }

    fn from_sqlite(error: &rusqlite::Error, otherwise: Self) -> Self {
        match SqliteDamage::from_error(error) {
            Some(SqliteDamage::Corrupt) => Self::DatabaseCorrupt,
            Some(SqliteDamage::NotADatabase) => Self::NotADatabase,
            None => otherwise,
        }
    }
}

impl fmt::Display for FolderStoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(message) = self.damage_message() {
            return write!(f, "folder observation SQLite operation failed: {message}");
        }
        f.write_str(match self {
            Self::Connection => "folder observation connection unavailable",
            Self::Sqlite | Self::DatabaseCorrupt | Self::NotADatabase => {
                "folder observation SQLite operation failed"
            }
            Self::Encoding => "folder observation encoding failed",
            Self::Randomness => "folder observation revision generation failed",
            Self::Commit => "folder observation transaction was not acknowledged",
        })
    }
}

// SQLite and JSON errors can contain stored data. Do not retain them as error sources.
impl std::error::Error for FolderStoreError {}

impl From<rusqlite::Error> for FolderStoreError {
    fn from(error: rusqlite::Error) -> Self {
        Self::from_sqlite(&error, Self::Sqlite)
    }
}

impl fmt::Debug for FolderIdentity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FolderIdentity").finish_non_exhaustive()
    }
}

impl fmt::Debug for FolderStamp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FolderStamp")
            .field("epoch", &self.epoch)
            .field("head", &self.head)
            .field("has_workdir", &self.workdir.is_some())
            .field("usable", &self.usable)
            .finish()
    }
}

impl fmt::Debug for FolderRevision {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("FolderRevision(..)")
    }
}

const TABLE: &str = "session_folder_observations";
const CREATE_TABLE: &str = "CREATE TABLE session_folder_observations (
    address TEXT PRIMARY KEY NOT NULL,
    project_root TEXT NOT NULL, harness TEXT NOT NULL, session TEXT NOT NULL,
    class TEXT NOT NULL, session_id BLOB NOT NULL, incarnation BLOB NOT NULL,
    owner_json TEXT NOT NULL, scope_ref TEXT NOT NULL, flow_id TEXT,
    sender_present INTEGER NOT NULL, sender_json TEXT,
    agent_id TEXT, run_id TEXT, agent_id_frozen INTEGER NOT NULL,
    revision BLOB NOT NULL, minimum_epoch BLOB NOT NULL, history TEXT NOT NULL,
    stamp_epoch BLOB, stamp_head INTEGER, stamp_workdir TEXT, stamp_usable INTEGER
) STRICT, WITHOUT ROWID";
const READ_ROW: &str = "SELECT * FROM session_folder_observations WHERE address = ?1";

#[cfg(test)]
thread_local! {
    static LOSE_COMMIT_ACKNOWLEDGEMENT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

fn table_exists(conn: &Connection) -> rusqlite::Result<bool> {
    // Ask SQLite for the named table's metadata instead of scanning sqlite_schema.
    conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM pragma_table_info(?1, 'main'))",
        [TABLE],
        |row| row.get(0),
    )
}

pub(super) fn clear_locked(conn: &mut Connection) -> Result<bool, FolderStoreError> {
    fn has_rows(conn: &Connection) -> rusqlite::Result<bool> {
        conn.query_row(
            "SELECT EXISTS (SELECT 1 FROM main.session_folder_observations)",
            [],
            |row| row.get(0),
        )
    }

    folder_transaction_locked(conn, |conn| {
        if !table_exists(conn)? || !has_rows(conn)? {
            return Ok((false, false));
        }
        conn.execute("DELETE FROM main.session_folder_observations", [])?;
        // A DELETE trigger can leave rows behind without reporting an error.
        if has_rows(conn)? {
            return Err(FolderStoreError::Sqlite);
        }
        Ok((true, true))
    })
}

fn folder_transaction_locked<T>(
    conn: &mut Connection,
    write: impl FnOnce(&Connection) -> Result<(T, bool), FolderStoreError>,
) -> Result<T, FolderStoreError> {
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let (result, wrote) = write(&tx)?;
    if wrote {
        tx.commit()
            .map_err(|error| FolderStoreError::from_sqlite(&error, FolderStoreError::Commit))?;
        #[cfg(test)]
        if LOSE_COMMIT_ACKNOWLEDGEMENT.take() {
            return Err(FolderStoreError::Commit);
        }
    } else {
        // Release the writer reservation without asking SQLite to commit a no-op.
        tx.rollback()?;
    }
    Ok(result)
}

fn address_for(bind: &BindIdentity) -> Option<String> {
    bind.project_root.to_str()?;
    Some(session_addr(bind))
}

fn valid_workdir(workdir: &Path) -> bool {
    workdir.is_absolute() && workdir.to_str().is_some_and(|s| !s.contains('\0'))
}

fn stored_bind_matches(row: &Row<'_>, bind: &BindIdentity) -> Option<bool> {
    let root: String = row.get("project_root").ok()?;
    let harness: String = row.get("harness").ok()?;
    let session: String = row.get("session").ok()?;
    Some(
        root.as_str() == bind.project_root.to_str()?
            && harness == bind.harness
            && session == bind.session,
    )
}

fn blob<const N: usize>(row: &Row<'_>, name: &str) -> Option<[u8; N]> {
    row.get_ref(name).ok()?.as_blob().ok()?.try_into().ok()
}

fn bit(value: i64) -> Option<bool> {
    match value {
        0 => Some(false),
        1 => Some(true),
        _ => None,
    }
}

fn decode_scope(row: &Row<'_>, scope_epoch: u64) -> Option<SessionScope> {
    let owner =
        serde_json::from_str::<BindPrincipal>(row.get_ref("owner_json").ok()?.as_str().ok()?)
            .ok()?;
    if matches!(owner, BindPrincipal::Unknown(_)) {
        return None;
    }
    // SQL NULL means no value was stored; JSON null is a present, unknown principal.
    let sender = match (
        row.get::<_, i64>("sender_present").ok()?,
        row.get::<_, Option<String>>("sender_json").ok()?,
    ) {
        (0, None) => None,
        (1, Some(json)) => Some(serde_json::from_str(&json).ok()?),
        _ => return None,
    };
    Some(SessionScope {
        owner,
        sender,
        scope_epoch,
        scope_ref: row.get("scope_ref").ok()?,
        flow_id: row.get("flow_id").ok()?,
        agent_id: row.get("agent_id").ok()?,
        run_id: row.get("run_id").ok()?,
        agent_id_frozen: bit(row.get("agent_id_frozen").ok()?)?,
    })
}

fn decode_stamp(row: &Row<'_>) -> Option<Option<FolderStamp>> {
    let epoch: Option<Vec<u8>> = row.get("stamp_epoch").ok()?;
    let head: Option<i64> = row.get("stamp_head").ok()?;
    let workdir: Option<PathBuf> = row
        .get::<_, Option<String>>("stamp_workdir")
        .ok()?
        .map(PathBuf::from);
    let usable: Option<i64> = row.get("stamp_usable").ok()?;
    match (epoch, head, workdir, usable) {
        (None, None, None, None) => Some(None),
        (Some(epoch), Some(head), workdir, Some(usable))
            if workdir.as_deref().is_none_or(valid_workdir) =>
        {
            Some(Some(FolderStamp {
                epoch: u64::from_be_bytes(epoch.try_into().ok()?),
                head: bit(head)?,
                workdir,
                usable: bit(usable)?,
            }))
        }
        _ => None,
    }
}

fn retirement_floor(row: &Row<'_>) -> rusqlite::Result<Option<u64>> {
    use ValueRef::{Blob, Null};

    // Only the epoch bytes and presence of the stamp fields matter when discarding a stamp.
    let epoch = row.get_ref("stamp_epoch")?;
    let has_head = row.get_ref("stamp_head")? != Null;
    let has_usable = row.get_ref("stamp_usable")? != Null;
    let has_workdir = row.get_ref("stamp_workdir")? != Null;
    let stamp_epoch = match (epoch, has_head, has_usable, has_workdir) {
        (Null, false, false, false) => 0,
        (Blob(epoch), true, true, _) => match epoch.try_into() {
            Ok(bytes) => u64::from_be_bytes(bytes),
            Err(_) => return Ok(None),
        },
        _ => return Ok(None),
    };
    Ok(blob(row, "minimum_epoch").map(|bytes| u64::from_be_bytes(bytes).max(stamp_epoch)))
}

fn decode_row(row: &Row<'_>, identity: &FolderIdentity) -> Option<FolderRead> {
    let bind_matches = stored_bind_matches(row, &identity.bind)?;
    let class = row.get_ref("class").ok()?.as_str().ok()?;
    let class = StorageClass::ALL.into_iter().find(|c| c.name() == class)?;
    let session_id = blob::<16>(row, "session_id")?;
    let incarnation = blob::<16>(row, "incarnation")?;
    let scope = decode_scope(row, identity.scope.scope_epoch)?;
    let revision = FolderRevision(blob(row, "revision")?);
    let minimum_epoch = u64::from_be_bytes(blob(row, "minimum_epoch")?);
    let history = match row.get_ref("history").ok()?.as_str().ok()? {
        "unknown" => FolderHistory::Unknown,
        "never" => FolderHistory::Never,
        "had" => FolderHistory::Had,
        _ => return None,
    };
    let stamp = decode_stamp(row)?;
    if history != FolderHistory::Had && stamp.as_ref().is_some_and(|s| s.workdir.is_some()) {
        return None;
    }
    if !bind_matches
        || class != identity.class
        || session_id != identity.session_id
        || incarnation != identity.incarnation
        || scope != identity.scope
    {
        return Some(FolderRead::IdentityMismatch);
    }
    Some(FolderRead::Present(FolderRecord {
        revision,
        value: FolderValue {
            minimum_epoch,
            stamp,
            history,
        },
    }))
}

fn read_row(
    conn: &Connection,
    address: &str,
    identity: &FolderIdentity,
) -> rusqlite::Result<FolderRead> {
    if !table_exists(conn)? {
        return Ok(FolderRead::Absent);
    }
    let mut statement = conn.prepare_cached(READ_ROW)?;
    // Separate SQLite execution failures from data that SQLite could read but we cannot decode.
    let mut rows = statement.query([address])?;
    Ok(match rows.next()? {
        None => FolderRead::Absent,
        Some(row) => decode_row(row, identity).unwrap_or(FolderRead::Unreadable),
    })
}

fn identity_address(identity: &FolderIdentity) -> Option<String> {
    if matches!(identity.scope.owner, BindPrincipal::Unknown(_)) {
        return None;
    }
    address_for(&identity.bind)
}

fn current_record(read: FolderRead) -> Result<Option<FolderRecord>, FolderRefusal> {
    match read {
        FolderRead::Absent => Ok(None),
        FolderRead::Present(record) => Ok(Some(record)),
        FolderRead::IdentityMismatch => Err(FolderRefusal::IdentityMismatch),
        FolderRead::Unreadable => Err(FolderRefusal::Unreadable),
    }
}

fn principal_json(principal: &BindPrincipal) -> Result<String, FolderStoreError> {
    serde_json::to_string(principal).map_err(|_| FolderStoreError::Encoding)
}

fn fresh_revision(before: Option<FolderRevision>) -> Result<FolderRevision, FolderStoreError> {
    let mut revision = [0; 16];
    loop {
        getrandom::fill(&mut revision).map_err(|_| FolderStoreError::Randomness)?;
        let next = FolderRevision(revision);
        if before != Some(next) {
            return Ok(next);
        }
    }
}

fn save_value(
    conn: &Connection,
    address: &str,
    identity: &FolderIdentity,
    before: Option<FolderRevision>,
    value: &FolderValue,
) -> Result<FolderRevision, FolderStoreError> {
    let FolderRevision(revision) = fresh_revision(before)?;
    // Epochs are full u64s, not SQLite's signed integers.
    let minimum_epoch = value.minimum_epoch.to_be_bytes();
    let history = match value.history {
        FolderHistory::Unknown => "unknown",
        FolderHistory::Never => "never",
        FolderHistory::Had => "had",
    };
    let stamp = value.stamp.as_ref();
    let epoch = stamp.map(|s| s.epoch.to_be_bytes());
    let head = stamp.map(|s| s.head);
    let workdir = stamp
        .and_then(|s| s.workdir.as_deref())
        .map(|path| path.to_str().ok_or(FolderStoreError::Encoding))
        .transpose()?;
    let usable = stamp.map(|s| s.usable);
    let rows = if before.is_some() {
        conn.execute(
            "UPDATE session_folder_observations SET revision = ?2, minimum_epoch = ?3,
               history = ?4, stamp_epoch = ?5, stamp_head = ?6, stamp_workdir = ?7, stamp_usable = ?8
             WHERE address = ?1",
            params![address, revision, minimum_epoch, history, epoch, head, workdir, usable],
        )?
    } else {
        if !table_exists(conn)? {
            conn.execute_batch(CREATE_TABLE)?;
        }
        let scope = &identity.scope;
        conn.execute(
            "INSERT INTO session_folder_observations (
                address, revision, minimum_epoch, history, stamp_epoch, stamp_head, stamp_workdir,
                stamp_usable, project_root, harness, session, class, session_id, incarnation,
                owner_json, scope_ref, flow_id, sender_present, sender_json, agent_id, run_id,
                agent_id_frozen
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16,
                       ?17, ?18, ?19, ?20, ?21, ?22)",
            params![
                address,
                revision,
                minimum_epoch,
                history,
                epoch,
                head,
                workdir,
                usable,
                identity.bind.project_root.to_str(),
                identity.bind.harness,
                identity.bind.session,
                identity.class.name(),
                identity.session_id,
                identity.incarnation,
                principal_json(&scope.owner)?,
                scope.scope_ref,
                scope.flow_id,
                scope.sender.is_some(),
                scope.sender.as_ref().map(principal_json).transpose()?,
                scope.agent_id,
                scope.run_id,
                scope.agent_id_frozen,
            ],
        )?
    };
    if rows != 1 {
        return Err(FolderStoreError::Sqlite);
    }
    Ok(FolderRevision(revision))
}

impl SqliteStore {
    /// Read the local observation without creating its table or taking a writer transaction.
    pub fn read_folder_observation(
        &self,
        identity: &FolderIdentity,
    ) -> Result<FolderRead, FolderStoreError> {
        let Some(address) = identity_address(identity) else {
            return Ok(FolderRead::Unreadable);
        };
        let mut conn = lock_connection(&self.conn).map_err(|_| FolderStoreError::Connection)?;
        // Keep the table existence check and keyed lookup on the same SQLite snapshot.
        let tx = conn.transaction_with_behavior(TransactionBehavior::Deferred)?;
        let result = read_row(&tx, &address, identity)?;
        tx.commit()?;
        Ok(result)
    }

    /// Replace the value conditional on the exact revision read, even if the value is identical.
    /// `None` expects absence, which has no revision: it cannot detect an intervening insert and
    /// invalidation. The caller must hold the local session's lifetime from the snapshot read
    /// through the end of this write, so the bind cannot be reused in between.
    pub fn compare_replace_folder_observation(
        &self,
        identity: &FolderIdentity,
        expected: Option<FolderRevision>,
        update: FolderUpdate,
    ) -> Result<FolderWrite<FolderRevisions>, FolderStoreError> {
        self.write_folder_value(identity, |current| {
            if expected != current.map(|record| record.revision) {
                return Err(FolderRefusal::RevisionConflict);
            }
            let mut value =
                current.map_or_else(FolderValue::default, |record| record.value.clone());
            if update.minimum_epoch < value.minimum_epoch {
                return Err(FolderRefusal::RegressiveValue);
            }
            value.minimum_epoch = update.minimum_epoch;
            if let Some(stamp) = update.stamp {
                if stamp.workdir.as_deref().is_some_and(|p| !valid_workdir(p)) {
                    return Err(FolderRefusal::InvalidWorkdir);
                }
                if (stamp.epoch < value.minimum_epoch && value.stamp.as_ref() != Some(&stamp))
                    || value.stamp.as_ref().is_some_and(|prior| {
                        stamp.epoch < prior.epoch
                            || (stamp.epoch == prior.epoch && !prior.same_contents(&stamp))
                    })
                {
                    return Err(FolderRefusal::RegressiveValue);
                }
                if stamp.workdir.is_some() {
                    value.history = FolderHistory::Had;
                }
                value.stamp = Some(stamp);
            }
            if update.heard_folder {
                value.history = FolderHistory::Had;
            }
            Ok((value, current.is_none(), ()))
        })
        .map(|result| result.map(|(revisions, ())| revisions))
    }

    /// Apply restrictions to the current value without requiring the caller to read it first.
    pub fn revoke_folder_observation(
        &self,
        identity: &FolderIdentity,
        revoke: FolderRevoke,
    ) -> Result<FolderWrite<FolderRevocation>, FolderStoreError> {
        self.write_folder_value(identity, |current| {
            let mut value = current.map_or_else(FolderValue::default, |record| record.value.clone());
            let mark_stale = revoke.mark.and_then(|m| m.answer_epoch).is_some_and(|epoch| {
                epoch < value.minimum_epoch || value.stamp.as_ref().is_some_and(|stamp| epoch < stamp.epoch)
            });
            let mut barrier = false;
            if let Some(mark) = revoke.mark.filter(|_| !mark_stale) {
                barrier = mark.target == FolderMarkTarget::Any;
                if let Some(stamp) = &mut value.stamp {
                    if barrier || matches!(mark.target, FolderMarkTarget::OlderThan(epoch) if stamp.epoch < epoch) {
                        stamp.usable = false;
                    }
                }
            }
            if let Some(minimum) = revoke.minimum_epoch {
                value.minimum_epoch = value.minimum_epoch.max(minimum);
            }
            if revoke.heard_folder {
                value.history = FolderHistory::Had;
            }
            Ok((value, barrier, mark_stale))
        }).map(|result| result.map(|(revisions, mark_stale)| FolderRevocation { revisions, mark_stale }))
    }

    /// Confirm only a folderless non-head start accepted at the given revision and still at or
    /// above the row's minimum epoch.
    pub fn confirm_folderless_start(
        &self,
        identity: &FolderIdentity,
        revision: FolderRevision,
    ) -> Result<FolderWrite<FolderRevisions>, FolderStoreError> {
        self.write_folder_value(identity, |current| {
            let record = current
                .filter(|record| {
                    record.revision == revision
                        && record.value.history != FolderHistory::Had
                        && record.value.stamp.as_ref().is_some_and(|s| {
                            s.usable
                                && !s.head
                                && s.workdir.is_none()
                                && s.epoch >= record.value.minimum_epoch
                        })
                })
                .ok_or(FolderRefusal::RefusedConfirmation)?;
            let mut value = record.value.clone();
            value.history = FolderHistory::Never;
            Ok((value, false, ()))
        })
        .map(|result| result.map(|(revisions, ())| revisions))
    }

    /// Retire the local permission before a head lifetime change, without dropping its epoch floor.
    /// A row belongs to this operation by exact bind, regardless of its physical session identity.
    /// Returns `Applied(false)` when there is no row and `Applied(true)` after retiring one.
    pub fn retire_folder_observation(
        &self,
        address: &str,
        bind: &BindIdentity,
    ) -> Result<FolderWrite<bool>, FolderStoreError> {
        if address_for(bind).as_deref() != Some(address) {
            return Ok(FolderWrite::Refused(FolderRefusal::RefusedBind));
        }
        self.folder_transaction(|conn| {
            if !table_exists(conn)? {
                return Ok((FolderWrite::Applied(false), false));
            }
            let row = conn
                .query_row(
                    "SELECT project_root, harness, session, minimum_epoch, revision,
                        stamp_epoch, stamp_head, stamp_workdir, stamp_usable
                 FROM session_folder_observations WHERE address = ?1",
                    [address],
                    |row| {
                        if stored_bind_matches(row, bind) != Some(true) {
                            return Ok(Err(FolderRefusal::RefusedBind));
                        }
                        let Some(floor) = retirement_floor(row)? else {
                            return Ok(Err(FolderRefusal::Unreadable));
                        };
                        Ok(Ok((floor, blob(row, "revision").map(FolderRevision))))
                    },
                )
                .optional()?;
            let (floor, before) = match row {
                None => return Ok((FolderWrite::Applied(false), false)),
                Some(Err(reason)) => return Ok((FolderWrite::Refused(reason), false)),
                Some(Ok(retirement)) => retirement,
            };
            let FolderRevision(revision) = fresh_revision(before)?;
            let rows = conn.execute(
                "UPDATE session_folder_observations SET revision = ?2, minimum_epoch = ?3,
                    history = CASE history WHEN 'had' THEN 'had' ELSE 'unknown' END,
                    stamp_epoch = NULL, stamp_head = NULL, stamp_workdir = NULL, stamp_usable = NULL
                 WHERE address = ?1",
                params![address, revision, floor.to_be_bytes()],
            )?;
            if rows != 1 {
                return Err(FolderStoreError::Sqlite);
            }
            Ok((FolderWrite::Applied(true), true))
        })
    }

    /// Drop all local evidence (including its epoch floor) for this exact address and bind.
    /// Other damaged fields cannot hide a readable different bind from this check.
    pub fn invalidate_folder_observation(
        &self,
        address: &str,
        bind: &BindIdentity,
    ) -> Result<FolderWrite<bool>, FolderStoreError> {
        if address_for(bind).as_deref() != Some(address) {
            return Ok(FolderWrite::Refused(FolderRefusal::RefusedBind));
        }
        self.folder_transaction(|conn| {
            if !table_exists(conn)? {
                return Ok((FolderWrite::Applied(false), false));
            }
            let bind_matches = conn.query_row(
                "SELECT project_root, harness, session FROM session_folder_observations WHERE address = ?1",
                [address],
                |row| Ok(stored_bind_matches(row, bind)),
            ).optional()?;
            match bind_matches {
                None => Ok((FolderWrite::Applied(false), false)),
                Some(Some(false)) => Ok((FolderWrite::Refused(FolderRefusal::RefusedBind), false)),
                Some(_) => {
                    let rows = conn.execute("DELETE FROM session_folder_observations WHERE address = ?1", [address])?;
                    if rows != 1 {
                        return Err(FolderStoreError::Sqlite);
                    }
                    Ok((FolderWrite::Applied(true), true))
                }
            }
        })
    }

    /// Clear the local folder evidence when opening an older copy of `run-index.db`.
    /// This does not touch any other tables or decide whether the index is an older copy.
    pub fn clear_folder_observations(&self) -> Result<bool, FolderStoreError> {
        let deadline = Instant::now() + STORE_BUSY_TIMEOUT;
        with_write_deadline(deadline, || {
            let mut conn = lock_connection(&self.conn).map_err(|_| FolderStoreError::Connection)?;
            clear_locked(&mut conn)
        })
    }

    fn write_folder_value<T>(
        &self,
        identity: &FolderIdentity,
        change: impl FnOnce(Option<&FolderRecord>) -> Result<(FolderValue, bool, T), FolderRefusal>,
    ) -> Result<FolderWrite<(FolderRevisions, T)>, FolderStoreError> {
        let Some(address) = identity_address(identity) else {
            return Ok(FolderWrite::Refused(FolderRefusal::Unreadable));
        };
        self.folder_transaction(|conn| {
            let current = match current_record(read_row(conn, &address, identity)?) {
                Ok(record) => record,
                Err(reason) => return Ok((FolderWrite::Refused(reason), false)),
            };
            let (value, barrier, extra) = match change(current.as_ref()) {
                Ok(change) => change,
                Err(reason) => return Ok((FolderWrite::Refused(reason), false)),
            };
            let before = current.as_ref().map(|record| record.revision);
            let changed = current.as_ref().map_or_else(
                || value != FolderValue::default(),
                |record| value != record.value,
            );
            let wrote = changed || barrier;
            let after = if wrote {
                Some(save_value(conn, &address, identity, before, &value)?)
            } else {
                before
            };
            Ok((
                FolderWrite::Applied((FolderRevisions { before, after }, extra)),
                wrote,
            ))
        })
    }

    fn folder_transaction<T>(
        &self,
        write: impl FnOnce(&Connection) -> Result<(T, bool), FolderStoreError>,
    ) -> Result<T, FolderStoreError> {
        let deadline = Instant::now() + STORE_BUSY_TIMEOUT;
        with_write_deadline(deadline, || {
            let mut conn = lock_connection(&self.conn).map_err(|_| FolderStoreError::Connection)?;
            folder_transaction_locked(&mut conn, write)
        })
    }
}

#[cfg(test)]
mod durability_tests;
#[cfg(test)]
mod retirement_tests;
#[cfg(test)]
mod revoke_tests;
#[cfg(test)]
mod tests;

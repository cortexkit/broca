//! Resolve route claims through the durable identity inventory before opening a session.

use std::collections::BTreeSet;
use std::path::Path;

use broca_protocol::BindIdentity;
use rusqlite::{Connection, OptionalExtension, TransactionBehavior};

use crate::{session_refs, SessionInventory, SqliteStore};

mod damaged;
pub(crate) mod several;

pub use several::take_back;

/// The owner and `ref` of the scope whose stamped `route.bind` reserved a new session address;
/// admission defines and compares it, and this inventory records it.
pub use broca_core::scope_admission::ScopeReservation;

/// One row per address a stamped bind reserved. The owner is stored as the principal's JSON,
/// which decodes back to the same `BindPrincipal`, including a kind this build does not know.
pub(crate) const SCOPE_RESERVATION_SCHEMA: &str =
    "CREATE TABLE IF NOT EXISTS session_scope_reservation (
    address TEXT PRIMARY KEY, owner TEXT NOT NULL, scope_ref TEXT NOT NULL
) WITHOUT ROWID";

/// Record `reservation` for `address`, inside the caller's reserving transaction. The caller
/// writes it only when the inventory had no root for the pair, so any row already at the
/// address belongs to an inventory entry that no longer exists and is replaced.
pub(crate) fn record_scope_reservation(
    conn: &Connection,
    address: &str,
    reservation: &ScopeReservation,
) -> Result<(), String> {
    let owner = serde_json::to_string(&reservation.owner).map_err(|error| error.to_string())?;
    conn.execute(
        "INSERT INTO session_scope_reservation VALUES(?1,?2,?3)
         ON CONFLICT(address) DO UPDATE SET owner=excluded.owner, scope_ref=excluded.scope_ref",
        rusqlite::params![address, owner, reservation.scope_ref],
    )
    .map_err(|error| error.to_string())?;
    Ok(())
}

/// The reservation recorded for `address`, if any. An owner that does not decode is an error,
/// never an absent reservation: admission must not open a reserved session to anyone because
/// its row could not be read.
pub(crate) fn read_scope_reservation(
    conn: &Connection,
    address: &str,
) -> Result<Option<ScopeReservation>, String> {
    let row = conn
        .query_row(
            "SELECT owner, scope_ref FROM session_scope_reservation WHERE address=?1",
            [address],
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
        )
        .optional()
        .map_err(|error| error.to_string())?;
    row.map(|(owner, scope_ref)| {
        let owner = serde_json::from_str(&owner)
            .map_err(|error| format!("scope reservation owner does not decode: {error}"))?;
        Ok(ScopeReservation { owner, scope_ref })
    })
    .transpose()
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SessionAddressError {
    Ambiguous,
    Invalid(String),
    Unavailable(InventoryUnavailable),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum InventoryUnavailable {
    IncompleteInventory,
    GapMarker,
    StoreError(String),
    WaitExpired,
    MigrationFailed(String),
    /// A move is bringing the chat here and hasn't put it in place yet.
    SessionMoving,
}

impl InventoryUnavailable {
    pub fn reason(&self) -> &'static str {
        match self {
            Self::IncompleteInventory => "incomplete_inventory",
            Self::GapMarker => "gap_marker",
            Self::StoreError(_) => "store_error",
            Self::WaitExpired => "wait_expired",
            Self::MigrationFailed(_) => "migration_failed",
            Self::SessionMoving => "session_moving",
        }
    }
}

impl SessionAddressError {
    pub fn store_error(error: impl std::fmt::Display) -> Self {
        Self::Unavailable(InventoryUnavailable::StoreError(error.to_string()))
    }
    pub fn code(&self) -> &'static str {
        match self {
            Self::Ambiguous => "session_address_ambiguous",
            Self::Invalid(_) => "invalid_bind_identity",
            Self::Unavailable(_) => "session_address_unavailable",
        }
    }
}

impl std::fmt::Display for InventoryUnavailable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::IncompleteInventory => f.write_str("incomplete inventory"),
            Self::GapMarker => f.write_str("projection gap marker is present"),
            Self::StoreError(message) => write!(f, "store error: {message}"),
            Self::WaitExpired => f.write_str("inventory readiness wait expired"),
            Self::MigrationFailed(message) => write!(f, "inventory migration failed: {message}"),
            Self::SessionMoving => f.write_str("a move is bringing this session here"),
        }
    }
}

impl std::fmt::Display for SessionAddressError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Ambiguous => f.write_str("the session-ref inventory records more than one root"),
            Self::Invalid(reason) => f.write_str(reason),
            Self::Unavailable(reason) => write!(f, "session-ref inventory unavailable: {reason}"),
        }
    }
}

impl std::error::Error for SessionAddressError {}

// This namespace is only a durable storage key, never an outgoing route folder.
fn new_unscoped_storage_root() -> &'static Path {
    Path::new(broca_protocol::session::UNSCOPED_SESSION_ROOT)
}

fn require_no_gap(root: Option<&Path>) -> Result<(), SessionAddressError> {
    if session_refs::projection_gap(root).map_err(SessionAddressError::store_error)? {
        return Err(SessionAddressError::Unavailable(
            InventoryUnavailable::GapMarker,
        ));
    }
    Ok(())
}

/// Refuses unless a pair the index doesn't name is a new one, as far as it can tell: every
/// stored session is in the index except the damaged chats at the addresses it answers.
fn require_discovered(
    conn: &Connection,
    root: Option<&Path>,
) -> Result<BTreeSet<String>, SessionAddressError> {
    require_no_gap(root)?;
    match session_refs::discovery(conn).map_err(SessionAddressError::store_error)? {
        session_refs::Discovery::Complete => Ok(BTreeSet::new()),
        session_refs::Discovery::OnlyDamaged(damaged) => Ok(damaged),
        session_refs::Discovery::Unfinished => Err(SessionAddressError::Unavailable(
            InventoryUnavailable::IncompleteInventory,
        )),
    }
}

fn known_identity(
    conn: &Connection,
    bind: &BindIdentity,
) -> Result<Option<BindIdentity>, SessionAddressError> {
    let mut query = conn
        .prepare_cached(
            "SELECT DISTINCT s.project_root FROM agent_data_session_ref_v2 v
         JOIN agent_data_session_ref s ON s.address=v.address
         WHERE v.session_ref=?1 AND s.harness=?2 AND s.session=?3 LIMIT 2",
        )
        .map_err(SessionAddressError::store_error)?;
    let roots = query
        .query_map(
            rusqlite::params![
                broca_core::agent_session_ref(bind),
                bind.harness,
                bind.session
            ],
            |row| row.get::<_, String>(0),
        )
        .map_err(SessionAddressError::store_error)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(SessionAddressError::store_error)?;
    if roots.len() > 1 {
        return Err(SessionAddressError::Ambiguous);
    }
    roots
        .first()
        .map(|root| {
            let identity = BindIdentity::new(root, &bind.harness, &bind.session);
            identity
                .validate_keyable()
                .map_err(SessionAddressError::Invalid)?;
            Ok(identity)
        })
        .transpose()
}

fn read_existing(
    conn: &mut Connection,
    root: Option<&Path>,
    bind: &BindIdentity,
) -> Result<Option<BindIdentity>, SessionAddressError> {
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Deferred)
        .map_err(SessionAddressError::store_error)?;
    let found = known_identity(&tx, bind)?;
    // A recorded pair is positive evidence even while discovery is being
    // repaired. Only absence needs a finished discovery before it can be used.
    let damaged = match found {
        Some(_) => BTreeSet::new(),
        None => require_discovered(&tx, root)?,
    };
    tx.commit().map_err(SessionAddressError::store_error)?;
    if found.is_none() {
        require_no_gap(root)?;
        damaged::require_still_damaged(root, &damaged)?;
    }
    Ok(found)
}

impl SessionInventory {
    /// Confirm the address of a creating send while its session lease is held. An existing row
    /// costs just a read snapshot. If forgetting removed the reservation, compete with new binds
    /// for the name without ever writing it at a different address than the opener leased.
    pub fn reserve_for_creation(
        &self,
        bind: &BindIdentity,
        reservation: Option<&ScopeReservation>,
    ) -> Result<(), SessionAddressError> {
        let mut conn =
            crate::lock_connection(&self.conn).map_err(SessionAddressError::store_error)?;
        let root = conn
            .path()
            .and_then(|path| Path::new(path).parent())
            .map(Path::to_path_buf);
        let check = |current: BindIdentity| {
            if &current == bind {
                Ok(())
            } else {
                Err(SessionAddressError::Ambiguous)
            }
        };
        if let Some(current) = read_existing(&mut conn, root.as_deref(), bind)? {
            return check(current);
        }
        if let Some(root) = &root {
            several::refuse_arriving(root, bind)?;
        }
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(SessionAddressError::store_error)?;
        if let Some(current) = known_identity(&tx, bind)? {
            return check(current);
        }
        let damaged = require_discovered(&tx, root.as_deref())?;
        let damaged = damaged::damaged_chat(&tx, &damaged, bind, Some(&bind.project_root))?;
        if let Some(current) = &damaged {
            check(current.clone())?;
        }
        bind.validate_keyable()
            .map_err(SessionAddressError::Invalid)?;
        let address = broca_core::session_addr(bind);
        session_refs::insert(&tx, &address, bind).map_err(SessionAddressError::store_error)?;
        if let Some(reservation) = reservation.filter(|_| damaged.is_none()) {
            record_scope_reservation(&tx, &address, reservation)
                .map_err(SessionAddressError::store_error)?;
        }
        require_no_gap(root.as_deref())?;
        tx.commit().map_err(SessionAddressError::store_error)?;
        require_no_gap(root.as_deref())
    }

    /// Existing pairs use a read snapshot, without competing for SQLite's writer
    /// lock. Only an absent pair takes a writer transaction and rechecks discovery
    /// before reserving its first root across connections and processes.
    ///
    /// A pair with several roots resolves to the one its chat is stored under, when exactly one
    /// is, and the others go. While a move brings the pair's chat here, no root is reserved for it.
    ///
    /// `reservation` is the stamp of a scoped bind. It is recorded only when this call
    /// reserves a new pair, in the same transaction; resolving an existing pair writes nothing.
    pub fn resolve_session_address(
        &self,
        bind: &BindIdentity,
        stamped_workdir: Option<&Path>,
        reservation: Option<&ScopeReservation>,
    ) -> Result<BindIdentity, SessionAddressError> {
        let mut conn =
            crate::lock_connection(&self.conn).map_err(SessionAddressError::store_error)?;
        let root = conn
            .path()
            .and_then(|path| Path::new(path).parent())
            .map(Path::to_path_buf);
        match read_existing(&mut conn, root.as_deref(), bind) {
            Ok(Some(existing)) => return Ok(existing),
            Ok(None) => {}
            Err(SessionAddressError::Ambiguous) => {
                return several::resolve(&mut conn, root.as_deref(), bind);
            }
            Err(error) => return Err(error),
        }
        if let Some(root) = &root {
            several::refuse_arriving(root, bind)?;
        }
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(SessionAddressError::store_error)?;
        let existing = known_identity(&tx, bind)?;
        let resolved = match existing {
            Some(identity) => {
                tx.commit().map_err(SessionAddressError::store_error)?;
                return Ok(identity);
            }
            None => {
                let damaged = require_discovered(&tx, root.as_deref())?;
                let own = damaged::damaged_chat(&tx, &damaged, bind, stamped_workdir)?;
                // The app's own damaged chat gets its row, so opening it reports the damage. It
                // isn't a new chat, so no scope reserves it.
                let reservation = reservation.filter(|_| own.is_none());
                let identity = own.unwrap_or_else(|| {
                    BindIdentity::new(
                        stamped_workdir.unwrap_or_else(|| new_unscoped_storage_root()),
                        &bind.harness,
                        &bind.session,
                    )
                });
                identity
                    .validate_keyable()
                    .map_err(SessionAddressError::Invalid)?;
                require_no_gap(root.as_deref())?;
                let address = broca_core::session_addr(&identity);
                session_refs::insert(&tx, &address, &identity)
                    .map_err(SessionAddressError::store_error)?;
                if let Some(reservation) = reservation {
                    record_scope_reservation(&tx, &address, reservation)
                        .map_err(SessionAddressError::store_error)?;
                }
                identity
            }
        };
        require_no_gap(root.as_deref())?;
        tx.commit().map_err(SessionAddressError::store_error)?;
        require_no_gap(root.as_deref())?;
        Ok(resolved)
    }

    /// The scope reservation recorded for `session`'s address, if a stamped bind reserved it.
    pub fn scope_reservation(
        &self,
        session: &BindIdentity,
    ) -> Result<Option<ScopeReservation>, SessionAddressError> {
        let conn = crate::lock_connection(&self.conn).map_err(SessionAddressError::store_error)?;
        read_scope_reservation(&conn, &broca_core::session_addr(session))
            .map_err(SessionAddressError::store_error)
    }
}

impl SqliteStore {
    pub fn resolve_session_address(
        &self,
        bind: &BindIdentity,
        stamped_workdir: Option<&Path>,
        reservation: Option<&ScopeReservation>,
    ) -> Result<BindIdentity, SessionAddressError> {
        SessionInventory::shared(&self.conn).resolve_session_address(
            bind,
            stamped_workdir,
            reservation,
        )
    }

    pub fn scope_reservation(
        &self,
        session: &BindIdentity,
    ) -> Result<Option<ScopeReservation>, SessionAddressError> {
        SessionInventory::shared(&self.conn).scope_reservation(session)
    }
}

#[cfg(test)]
mod tests;

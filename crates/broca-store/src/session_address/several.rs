//! Which of several addresses is a chat's own.
//!
//! An address is only a reservation until a chat is stored there. A chat that came from another
//! computer has the address it was created with there, and a bind can have reserved one with this
//! computer's folder for the same `(harness, session)` before the chat was in place.

use std::io;
use std::path::Path;

use broca_protocol::BindIdentity;
use broca_records::move_fence;
use broca_records::session_storage::{
    session_storage_class, session_storage_moves, SessionInTwoClasses,
};
use rusqlite::{Connection, TransactionBehavior};

use super::{known_identity, read_scope_reservation, InventoryUnavailable, SessionAddressError};
use crate::{session_refs, SessionInventory, StoreError};

/// The address of `bind`'s chat, whose pair the index names under more than one root.
pub(super) fn resolve(
    conn: &mut Connection,
    root: Option<&Path>,
    bind: &BindIdentity,
) -> Result<BindIdentity, SessionAddressError> {
    let Some(root) = root else {
        return Err(SessionAddressError::Ambiguous);
    };
    let reference = broca_core::agent_session_ref(bind);
    if keep_only_stored(conn, root, &reference).map_err(SessionAddressError::store_error)? {
        if let Some(found) = known_identity(conn, bind)? {
            return Ok(found);
        }
    }
    refuse_arriving(root, bind)?;
    Err(SessionAddressError::Ambiguous)
}

/// Refuses `bind` while a move is bringing its chat here: the chat comes with an address of its
/// own. A record of a move that can't be read doesn't keep new chats from being bound. Until it
/// can be read again, every write is refused anyway.
pub(super) fn refuse_arriving(root: &Path, bind: &BindIdentity) -> Result<(), SessionAddressError> {
    let reference = broca_core::agent_session_ref(bind);
    let arriving = move_fence::cut_fence(root, &reference).and_then(|cut| {
        Ok(cut.is_some() || !move_fence::waiting_imports(root, &[&reference])?.is_empty())
    });
    match arriving {
        Ok(false) => Ok(()),
        Ok(true) => Err(SessionAddressError::Unavailable(
            InventoryUnavailable::SessionMoving,
        )),
        Err(error) => {
            tracing::warn!(session_ref = %reference, %error,
                "could not check whether a move is bringing the chat of a new bind here");
            Ok(())
        }
    }
}

/// Removes the empty addresses of the chat that `reference` names, when it is stored at exactly
/// one of its addresses. Answers whether that one is left. With two stored chats, or none, nothing
/// changes, because nothing here says which address is the right one.
pub(crate) fn keep_only_stored(
    conn: &mut Connection,
    root: &Path,
    reference: &str,
) -> Result<bool, StoreError> {
    let unread = |error: io::Error| {
        tracing::warn!(session_ref = reference, %error,
            "could not check at which of its addresses a chat is stored");
        StoreError::InconsistentSnapshot("cannot check at which of its addresses a chat is stored")
    };
    // Asked without the write lock first: a chat with two stored copies is asked for again and
    // again.
    let addresses = addresses_of(conn, reference)?;
    if only_stored(root, &addresses).map_err(unread)?.is_none() {
        return Ok(false);
    }
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let addresses = addresses_of(&tx, reference)?;
    let Some(kept) = only_stored(root, &addresses).map_err(unread)? else {
        return Ok(false);
    };
    let empty: Vec<&str> = addresses
        .iter()
        .map(String::as_str)
        .filter(|address| *address != kept)
        .collect();
    for address in &empty {
        session_refs::remove(&tx, address, reference)?;
    }
    tx.commit()?;
    for address in empty {
        tracing::warn!(
            session_ref = reference,
            kept,
            removed = address,
            "removed an empty address of a chat that is stored at another one"
        );
    }
    Ok(true)
}

fn addresses_of(conn: &Connection, reference: &str) -> Result<Vec<String>, StoreError> {
    let mut query = conn.prepare(
        "SELECT DISTINCT s.address FROM agent_data_session_ref_v2 v
         JOIN agent_data_session_ref s ON s.address=v.address WHERE v.session_ref=?1",
    )?;
    let addresses = query
        .query_map([reference], |row| row.get::<_, String>(0))?
        .collect::<Result<Vec<_>, _>>()?;
    Ok(addresses)
}

/// The only one of `addresses` that holds a chat, when none of the others ever did as far as this
/// computer knows.
fn only_stored<'a>(root: &Path, addresses: &'a [String]) -> io::Result<Option<&'a str>> {
    let mut found = None;
    for address in addresses {
        if is_stored(root, address)? {
            if found.replace(address.as_str()).is_some() {
                return Ok(None);
            }
        } else if has_moved_away(root, address)? {
            return Ok(None);
        }
    }
    Ok(found)
}

fn is_stored(root: &Path, address: &str) -> io::Result<bool> {
    match session_storage_class(root, address) {
        Ok(class) => Ok(class.is_some()),
        Err(error) if SessionInTwoClasses::of(&error).is_some() => Ok(true),
        Err(error) => Err(error),
    }
}

/// Whether the chat at `address` moved to another computer or into an archive. Its name stays held
/// for it, also once the copy here is deleted.
fn has_moved_away(root: &Path, address: &str) -> io::Result<bool> {
    session_storage_moves(root)
        .join("fences")
        .join(address)
        .with_extension("moved")
        .try_exists()
}

/// Takes back the address that the import of the cut `cut_id` recorded for `session`, now that the
/// move is called off. A chat that never came must not decide the folder of one that begins here
/// under its name later.
///
/// The address stays when it means something without this import: a chat is stored there or moved
/// away from there, a scope reserved it, or another import brings the chat too.
pub fn take_back(state_root: &Path, session: &BindIdentity, cut_id: &str) -> Result<(), String> {
    let text = |error: &dyn std::fmt::Display| error.to_string();
    let address = broca_core::session_addr(session);
    let reference = broca_core::agent_session_ref(session);
    let old_reference = broca_core::session_refs::legacy_session_ref(
        &session.harness,
        &session.project_root.to_string_lossy(),
        &session.session,
    );
    let imports = move_fence::waiting_imports(state_root, &[&reference, &old_reference])
        .map_err(|error| text(&error))?;
    if imports.iter().any(|import| import != cut_id)
        || is_stored(state_root, &address).map_err(|error| text(&error))?
        || has_moved_away(state_root, &address).map_err(|error| text(&error))?
    {
        return Ok(());
    }
    let inventory =
        SessionInventory::open(state_root.join("run-index.db")).map_err(|error| text(&error))?;
    let mut conn = crate::lock_connection(&inventory.conn).map_err(|error| text(&error))?;
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(|error| text(&error))?;
    if read_scope_reservation(&tx, &address)?.is_some() {
        return Ok(());
    }
    session_refs::remove(&tx, &address, &reference).map_err(|error| text(&error))?;
    tx.commit().map_err(|error| text(&error))
}

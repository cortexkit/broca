//! What a new session's address needs to know while damaged chats are all the index lacks.
//!
//! A chat whose head is damaged, in every version kept, can't name itself, so the index can't
//! either. It would keep every new chat of this computer waiting for good. Chats' names hardly
//! ever repeat, so a new one goes on without it. Two cases still need care, and both are asked
//! only here, for a pair the index doesn't name while a damaged chat is open: the damaged chat
//! may be readable again, and the bind may come from its own app.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use broca_protocol::BindIdentity;
use rusqlite::Connection;

use super::{new_unscoped_storage_root, InventoryUnavailable, SessionAddressError};
use crate::session_refs::StoredSessions;

/// Refuses while one of the `damaged` chats no longer reads as damaged: one that was restored
/// has its name back, and one that fails to be read may be whole. The next census settles
/// either.
pub(super) fn require_still_damaged(
    root: Option<&Path>,
    damaged: &BTreeSet<String>,
) -> Result<(), SessionAddressError> {
    if damaged.is_empty() {
        return Ok(());
    }
    let sessions = root.map(StoredSessions::new);
    if sessions.is_some_and(|sessions| damaged.iter().all(|address| sessions.is_damaged(address))) {
        return Ok(());
    }
    Err(SessionAddressError::Unavailable(
        InventoryUnavailable::IncompleteInventory,
    ))
}

/// The one of the `damaged` chats that `bind` asks for, if it is one of them.
///
/// A bind doesn't say whether its app expects a chat it already has. If the app's own chat is
/// the damaged one, a new root would open an empty chat under its name, and a later repair of
/// the damaged one would leave two chats for one pair, which refuses both for good. An address
/// is a hash that includes the root, so the pair is looked for under every root known here: the
/// ones a bind can name, and those of the chats in the index. A chat whose root no other chat
/// has isn't found.
pub(super) fn damaged_chat(
    conn: &Connection,
    damaged: &BTreeSet<String>,
    bind: &BindIdentity,
    stamped_workdir: Option<&Path>,
) -> Result<Option<BindIdentity>, SessionAddressError> {
    if damaged.is_empty() {
        return Ok(None);
    }
    let mut query = conn
        .prepare("SELECT DISTINCT project_root FROM agent_data_session_ref")
        .map_err(SessionAddressError::store_error)?;
    let indexed = query
        .query_map([], |row| row.get::<_, String>(0))
        .map_err(SessionAddressError::store_error)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(SessionAddressError::store_error)?;
    Ok(stamped_workdir
        .into_iter()
        .chain([new_unscoped_storage_root(), bind.project_root.as_path()])
        .map(Path::to_path_buf)
        .chain(indexed.into_iter().map(PathBuf::from))
        .map(|root| BindIdentity::new(root, &bind.harness, &bind.session))
        .find(|identity| {
            identity.validate_keyable().is_ok()
                && damaged.contains(&broca_core::session_addr(identity))
        }))
}

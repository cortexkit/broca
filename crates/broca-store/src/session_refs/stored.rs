//! The sessions this computer keeps, as the session-ref census reads them: every session
//! folder of each storage class's session store, and the bind identity its head names.

use broca_protocol::BindIdentity;
use broca_records::session_storage::StorageClass;
use broca_session_store::backend::{BackendError, LocalBackend, SessionAddr};
use std::collections::BTreeSet;
use std::path::Path;

/// How the index's reason for an address starts when its head is damaged, rather than one that
/// couldn't be read. An address with any other reason, such as an older version's, may hold a
/// whole session.
pub(super) const DAMAGED_HEAD: &str = "damaged_head: ";

/// The session stores of one state root, one per storage class.
pub struct StoredSessions {
    stores: Vec<LocalBackend>,
}

/// What the census reads for one address.
pub(super) enum Stored {
    /// A session, created under `identity`; reading its head took `bytes`.
    Session { identity: BindIdentity, bytes: u64 },
    /// A folder with no head: a creation or a move that hasn't written its head yet, or a
    /// deletion. It holds no session, so it names none. An address without a folder holds
    /// none either.
    NoSession,
}

/// Why the session at an address can't be named.
pub(super) enum Unreadable {
    /// Its head is damaged, and so is every older version kept of it.
    Damaged(String),
    /// Reading failed, so it may be whole.
    Failed(String),
}

impl Unreadable {
    /// The reason as the index keeps it: a damaged head's starts with [`DAMAGED_HEAD`].
    pub(super) fn reason(self) -> String {
        match self {
            Self::Damaged(why) => format!("{DAMAGED_HEAD}{why}"),
            Self::Failed(why) => why,
        }
    }
}

impl From<BackendError> for Unreadable {
    fn from(error: BackendError) -> Self {
        match error {
            BackendError::Corrupt(what) => Self::Damaged(what.into()),
            error => Self::Failed(format!("{error:?}")),
        }
    }
}

/// The identity the stored `head` names, when it belongs at `address`.
fn named(head: &[u8], address: &str) -> Result<BindIdentity, Unreadable> {
    let triple = broca_session_store::head::stored_triple(head)
        .map_err(|error| Unreadable::Damaged(format!("session head is unreadable: {error:?}")))?;
    let identity = BindIdentity::new(triple.project_root, triple.harness, triple.session);
    if broca_core::session_addr(&identity) != address {
        return Err(Unreadable::Damaged(
            "session head names a session at another address".into(),
        ));
    }
    Ok(identity)
}

/// The identity at `addr` in `store`, with the bytes read, from its head or else from the newest
/// older version of it that can be read: a session keeps its identity from creation on, so
/// every version names the same one. `None` without a head.
fn identity_in(
    store: &LocalBackend,
    addr: &SessionAddr,
) -> Result<Option<(BindIdentity, u64)>, Unreadable> {
    let read = |head: Vec<u8>| -> Result<(BindIdentity, u64), Unreadable> {
        Ok((named(&head, &addr.0)?, head.len() as u64))
    };
    let damage = match store.read_stored_head(addr).map_err(Unreadable::from) {
        Ok(None) => return Ok(None),
        Ok(Some((head, _))) => match read(head) {
            Ok(found) => return Ok(Some(found)),
            Err(damage) => damage,
        },
        Err(damage) => damage,
    };
    if matches!(damage, Unreadable::Failed(_)) {
        return Err(damage);
    }
    let mut failed = None;
    for version in store.head_versions(addr)?.into_iter().rev() {
        let kept = store
            .read_head_version(addr, version)
            .map_err(Unreadable::from)
            .and_then(|head| head.map(read).transpose());
        match kept {
            Ok(Some(found)) => return Ok(Some(found)),
            Ok(None) | Err(Unreadable::Damaged(_)) => {}
            Err(error) => failed = Some(error),
        }
    }
    Err(failed.unwrap_or(damage))
}

impl StoredSessions {
    pub fn new(state_root: &Path) -> Self {
        Self {
            stores: StorageClass::ALL
                .into_iter()
                .map(|class| LocalBackend::for_state_root(class.store_root(state_root), state_root))
                .collect(),
        }
    }

    /// A stopped restore can meet a missing or unfinished inventory. In that case check the
    /// heads themselves, once for the whole incoming set, without completing the census here.
    pub fn holds_any_ref(&self, references: &BTreeSet<String>) -> Result<bool, String> {
        for address in self.addresses()? {
            if let Stored::Session { identity, .. } =
                self.identity(&address).map_err(Unreadable::reason)?
            {
                if references.contains(&broca_core::agent_session_ref(&identity)) {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    /// Every session folder's address, across the classes. Listing folders reads no head, so
    /// it stays cheap with many sessions; a folder without a head reads as
    /// [`Stored::NoSession`].
    pub(super) fn addresses(&self) -> Result<BTreeSet<String>, String> {
        let mut addresses = BTreeSet::new();
        for store in &self.stores {
            let folders = store
                .session_folders()
                .map_err(|error| format!("{error:?}"))?;
            addresses.extend(folders.into_iter().map(|folder| folder.0));
        }
        Ok(addresses)
    }

    pub(super) fn folder_may_remain(&self, address: &str) -> bool {
        let addr = SessionAddr(address.to_owned());
        self.stores
            .iter()
            .any(|store| !matches!(store.session_head_files_present(&addr), Ok(false)))
    }

    /// The identity the session at `address` was created under. The head is read without its
    /// key, as every key-free reader of heads does to name a session: the census only maps
    /// refs to sessions, and a move that follows the map opens the head with its key and
    /// refuses one that doesn't check. A head that names a session at another address is
    /// damaged, so it is refused rather than mapped. For a damaged head the newest readable
    /// older version names the session. A name that is no session's address, such
    /// as a `.DS_Store` file an older version put on the census list, holds no session, as in
    /// [`Self::addresses`].
    pub(super) fn identity(&self, address: &str) -> Result<Stored, Unreadable> {
        if !broca_records::part_names::is_address(address) {
            return Ok(Stored::NoSession);
        }
        let addr = SessionAddr(address.to_owned());
        for store in &self.stores {
            if let Some((identity, bytes)) = identity_in(store, &addr)? {
                return Ok(Stored::Session { identity, bytes });
            }
        }
        Ok(Stored::NoSession)
    }

    /// Whether the head at `address` reads as damaged now, and so does every older version kept.
    pub(crate) fn is_damaged(&self, address: &str) -> bool {
        matches!(self.identity(address), Err(Unreadable::Damaged(_)))
    }
}

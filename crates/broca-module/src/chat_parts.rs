//! The earlier parts of a chat, read beside the session that runs it now.
//!
//! A chat can move between runners. Its older messages then stay sealed in the files of the
//! runner that wrote them, and the head of the session that goes on names those parts
//! (`Session::earlier`). Every read of the chat goes to that session, so it answers for the parts
//! too:
//!
//! - A page starts in the session's own messages or in one part, by its first number, and ends at
//!   the border.
//! - A question that names something (a message id, a picture, a call) asks the session's own
//!   messages first, and then the parts from the newest to the oldest.
//!
//! **A part that can't be read is never taken for one that doesn't hold what was asked for.** The
//! answer is then `sealed_part_unreadable`, with the number the part ends at, so that a reader
//! can go on after it. The messages after the part are served as if it were there.
//!
//! **Never on the session's actor.** The actor answers from memory. A read that needs a part asks
//! the session for storage first ([`Earlier::of`]), so the actor hands it back, and it runs over
//! the session as stored, like any read of history that the actor doesn't hold.
//!
//! **Which files a part may be in** isn't the caller's to say, nor the part's: the head names a
//! store, and [`PartFolder`]s say where that store is on this computer.

use std::path::PathBuf;
use std::sync::Arc;

use broca_records::session_storage::StorageClass;
use broca_session_store::backend::{LocalBackend, SessionBackend};
use broca_session_store::head::EarlierPart;
use broca_session_store::session::{PartError, SealedPart, Session, SessionError};
use cortexkit_role_llm_runner::errors::SealedHistoryRefusal;
use cortexkit_role_llm_runner::sealed::{Formats, SealedThrough};

use crate::chat_border::{message_before, EarlierMessages};
use crate::registry::RegistryHandle;
use crate::serve::ServeError;
use crate::store_open::StoreRuntime;

pub(crate) mod closed_rows;
pub(crate) mod formats;
pub(crate) mod opened;
pub(crate) mod rows;

pub(crate) use rows::{PartRows, Rows};

/// The name of this module's own store in the parts that chats name.
pub const OWN_STORE: &str = "broca";

/// Where another module keeps its sealed parts on this computer. The folder is only read, and it
/// needn't exist: its parts are then missing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartFolder {
    /// The store's name, as a session's head names it.
    pub store: &'static str,
    pub root: PathBuf,
}

/// The stores a deployment reads parts from, and the parts that are open.
#[derive(Default)]
pub(crate) struct ChatParts {
    pub(crate) folders: Vec<PartFolder>,
    pub(crate) opened: Arc<opened::Opened>,
    /// Heads, objects and ranges of objects read from parts, in tests.
    #[cfg(all(test, feature = "test-clock"))]
    pub(crate) reads: Arc<std::sync::atomic::AtomicUsize>,
}

impl ChatParts {
    /// `backend`, for a part.
    fn counted(&self, backend: LocalBackend) -> LocalBackend {
        #[cfg(all(test, feature = "test-clock"))]
        let backend = backend
            .with_head_reads_for_test(Arc::clone(&self.reads))
            .with_object_reads_for_test(Arc::clone(&self.reads))
            .with_range_reads_for_test(Arc::clone(&self.reads));
        backend
    }
}

/// The refusal of a read that needed the part ending at `through`.
fn unreadable(through: &SealedThrough, error: PartError) -> ServeError {
    ServeError::SealedPartUnreadable {
        through: through.clone(),
        reason: error,
    }
}

fn through(named: &EarlierPart) -> SealedThrough {
    let through = &named.part.through;
    SealedThrough::new(
        through.ordinal,
        through.mid.as_str(),
        through.tag_checkpoint,
    )
}

/// The parts of one chat, for one read.
#[derive(Clone, Copy)]
pub(crate) struct Earlier<'a> {
    store: &'a StoreRuntime,
    parts: &'a [EarlierPart],
}

impl<'a> Earlier<'a> {
    /// The earlier parts of `session`'s chat, or `None` when it has none. Refuses while the
    /// session answers from memory only (see the module docs). A read that has no `store`, as of
    /// a session outside a deployment, reads the session's own messages alone.
    #[track_caller]
    pub(crate) fn of<B: SessionBackend>(
        session: &'a Session<B>,
        store: Option<&'a StoreRuntime>,
    ) -> Result<Option<Self>, SessionError> {
        let parts = session.earlier();
        if parts.is_empty() {
            return Ok(None);
        }
        session.storage_read()?;
        Ok(store.map(|store| Self { store, parts }))
    }

    /// The part that holds message `ordinal`.
    pub(crate) fn holding(&self, ordinal: u64) -> Option<&'a EarlierPart> {
        let held = |named: &&EarlierPart| {
            (named.part.first..=named.part.through.ordinal).contains(&ordinal)
        };
        self.parts.iter().find(held)
    }

    /// The part that gave part number `number`.
    pub(crate) fn numbering(&self, number: u64) -> Option<&'a EarlierPart> {
        let gave = |named: &&EarlierPart| {
            named.part.tag_before < number && number <= named.part.through.tag_checkpoint
        };
        self.parts.iter().find(gave)
    }

    pub(crate) fn newest(&self) -> &'a EarlierPart {
        self.parts.last().expect("a chat with parts names one")
    }

    pub(crate) fn newest_first(&self) -> impl Iterator<Item = &'a EarlierPart> {
        self.parts.iter().rev()
    }

    /// The last of the closed rows that follow message `ordinal` without a row of this module's
    /// own between them, `ordinal`'s part included.
    pub(crate) fn closed_through(&self, ordinal: u64) -> Option<SealedThrough> {
        let from = self
            .parts
            .iter()
            .skip_while(|named| named.part.through.ordinal < ordinal);
        let closed = from.take_while(|named| is_closed(named));
        closed.last().map(through)
    }

    /// Opens `named`, or takes it as it is open already.
    pub(crate) async fn open(&self, named: &EarlierPart) -> Result<PartRows, ServeError> {
        open_rows(self.store, named).await
    }

    /// The setup parts that `rows`' runs name, for a part this module wrote.
    pub(crate) fn setup(
        &self,
        rows: &PartRows,
    ) -> Option<&'a dyn broca_session_loop::parts::Parts> {
        let class = rows.open.class?;
        Some(self.store.parts_for(class, rows.open.part.cipher()))
    }
}

/// Asks the parts of a chat from the newest to the oldest: `$ask` with `$rows`, one part's rows,
/// gives `Ok(Some(_))` where the part holds the answer. A part that can't be read is passed over
/// while another may hold it, and then refuses the question. The value is
/// `Result<Option<_>, ServeError>`.
macro_rules! ask_parts {
    ($earlier:expr, $rows:ident => $ask:expr) => {{
        let mut unread = None;
        let mut answer = None;
        for named in $earlier.newest_first() {
            let $rows = match $earlier.open(named).await {
                Ok(rows) => rows,
                Err(refused) => {
                    unread.get_or_insert(refused);
                    continue;
                }
            };
            match $ask {
                Ok(None) => {}
                Ok(Some(found)) => {
                    answer = Some(found);
                    break;
                }
                Err(_) => {
                    unread.get_or_insert($rows.refused());
                }
            }
        }
        match (answer, unread) {
            (None, Some(refused)) => Err(refused),
            (answer, _) => Ok(answer),
        }
    }};
}
pub(crate) use ask_parts;

/// The rows of the part `named`. A refusal is logged.
pub(crate) async fn open_rows(
    store: &StoreRuntime,
    named: &EarlierPart,
) -> Result<PartRows, ServeError> {
    match opened(store, named).await {
        Ok(open) => Ok(rows_of(open, named)),
        Err(error) => {
            tracing::warn!(
                store = %named.store,
                through = named.part.through.ordinal,
                reason = error.reason(),
                "an earlier part of a chat can't be read"
            );
            Err(unreadable(&through(named), error))
        }
    }
}

/// The rows of `named`, which is open as `open`.
pub(crate) fn rows_of(open: Arc<opened::OpenPart>, named: &EarlierPart) -> PartRows {
    PartRows::new(open, through(named), is_closed(named))
}

/// Whether another module wrote the part, so that a page of it is a page of closed rows.
pub(crate) fn is_closed(named: &EarlierPart) -> bool {
    named.store != OWN_STORE
}

/// Opens the part `named`, or takes it as it is open already. It stays open for a while, so that
/// the next question about the chat needn't open it again.
pub(crate) async fn opened(
    store: &StoreRuntime,
    named: &EarlierPart,
) -> Result<Arc<opened::OpenPart>, PartError> {
    let kept = Arc::clone(&store.chat_parts.opened);
    // Boxed, because the future of an opening is large and every read would hold it.
    let open = Box::pin(open(store, named));
    kept.get(named, open).await
}

/// Opens `named` as its files are now.
pub(crate) async fn open(
    store: &StoreRuntime,
    named: &EarlierPart,
) -> Result<opened::OpenPart, PartError> {
    for (backend, class) in roots(store, named)? {
        match SealedPart::open(backend, store.deployment(), &named.part).await {
            Err(PartError::Missing) => {}
            Err(error) => return Err(error),
            Ok(part) => return Ok(opened::OpenPart::new(part, class)),
        }
    }
    Err(not_here(store, named))
}

/// The format names that a reader of `named` needs, from the head of its files as they are now.
async fn stored_features(
    store: &StoreRuntime,
    named: &EarlierPart,
) -> Result<Vec<String>, PartError> {
    for (backend, _) in roots(store, named)? {
        match SealedPart::features_of(&backend, store.deployment(), &named.part).await {
            Err(PartError::Missing) => {}
            names => return names,
        }
    }
    Err(not_here(store, named))
}

/// Why `named` can't be read when none of its files are here. While a move may still be bringing it,
/// that is a failure that passes, not that the part is gone.
fn not_here(store: &StoreRuntime, named: &EarlierPart) -> PartError {
    match crate::store_open::awaited_parts::may_come(store.state_root(), named) {
        true => PartError::Io,
        false => PartError::Missing,
    }
}

/// Where the files of `named` can be: in the folder of another module's store, or in one of the
/// roots of this module's own, whose class comes with each. The reference doesn't say which root
/// holds the session, and only one does.
fn roots(
    store: &StoreRuntime,
    named: &EarlierPart,
) -> Result<Vec<(LocalBackend, Option<StorageClass>)>, PartError> {
    let parts = &store.chat_parts;
    if is_closed(named) {
        let mut folders = parts.folders.iter();
        let folder = folders.find(|folder| folder.store == named.store);
        // A store that a later build knows.
        let folder = folder.ok_or(PartError::Unsupported)?;
        return Ok(vec![(parts.counted(LocalBackend::new(&folder.root)), None)]);
    }
    let root = |class| (parts.counted(store.class_backend(class)), Some(class));
    Ok(StorageClass::ALL.map(root).into())
}

/// The number of the chat's message with id `mid` in its earlier parts.
pub(crate) async fn message_by_id(
    earlier: Earlier<'_>,
    mid: &str,
) -> Result<Option<u64>, ServeError> {
    let found = ask_parts!(earlier, rows => rows.by_mid(mid).await)?;
    Ok(found.map(|entry| entry.ordinal))
}

/// Answers the actors of a registry's sessions about older messages, from the parts its store runtime
/// reads. It holds the registry's handle, as each of those actors does, and not the runtime.
pub(crate) struct ActorsParts(pub(crate) RegistryHandle);

#[async_trait::async_trait]
impl EarlierMessages for ActorsParts {
    async fn message_by_id(
        &self,
        parts: &[EarlierPart],
        mid: &str,
    ) -> Result<Option<u64>, SealedHistoryRefusal> {
        let Some(store) = self.0.store_runtime() else {
            return message_before(None, parts, mid).await;
        };
        let store = store.as_ref();
        match message_by_id(Earlier { store, parts }, mid).await {
            Ok(found) => Ok(found),
            Err(ServeError::SealedPartUnreadable { through, reason }) => Err(
                SealedHistoryRefusal::sealed_part_unreadable(&through, reason.reason()),
            ),
            Err(error) => {
                tracing::warn!(?error, "looking for a message in a chat's earlier parts");
                message_before(None, parts, mid).await
            }
        }
    }

    async fn formats(&self, parts: &[EarlierPart]) -> Result<Formats, PartError> {
        let store = self.0.store_runtime().ok_or(PartError::Io)?;
        formats::of_parts(&store, parts).await
    }
}

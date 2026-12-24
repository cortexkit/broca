//! The sealed files that hold a chat's messages before the ones it takes along.

use async_trait::async_trait;
use broca_session_store::backend::{LocalBackend, SessionAddr};
use broca_session_store::head::{EarlierPart, SessionBeginning, SessionStart};
use broca_session_store::session::{PageDirection, PartError, PartRef, PartThrough, SealedPart};
use cortexkit_role_compaction::read::Cursor;
use cortexkit_role_llm_runner::errors;
use cortexkit_role_llm_runner::sealed::{self, SealedThrough};
use serde_json::json;

use super::{id_repeated, invalid_package, MoveInError};
use crate::chat_parts::{self, PartRows, Rows};
use crate::store_import::ImportRefusal;
use crate::store_open::StoreRuntime;

/// The stores that hold parts, and the names that keep a part from being deleted.
#[async_trait]
pub trait PartStores: Send + Sync {
    async fn open(&self, part: &EarlierPart) -> Result<Box<dyn OpenPart>, PartError>;

    /// Records that the session at `naming` needs the ones of `parts` that this module keeps,
    /// before it does. None of them is deleted while the answer lives; it is kept until the
    /// session's head names them.
    async fn name_parts(
        &self,
        parts: &[EarlierPart],
        naming: &SessionAddr,
    ) -> Result<Box<dyn Send + Sync>, String>;
}

/// A part that opened at the state its reference names.
#[async_trait]
pub trait OpenPart: Send + Sync {
    /// Whether a message of the part has the id `mid`.
    async fn holds(&self, mid: &str) -> Result<bool, PartError>;

    /// The part's last message as `session.entries` serves it.
    async fn newest(&self) -> Result<Cursor, PartError>;
}

/// The reads of a store's backend are only known to be sendable for a named backend.
macro_rules! open_part {
    ($backend:ty) => {
        #[async_trait]
        impl OpenPart for SealedPart<$backend> {
            async fn holds(&self, mid: &str) -> Result<bool, PartError> {
                Ok(self.entry_by_mid(mid).await?.is_some())
            }

            async fn newest(&self) -> Result<Cursor, PartError> {
                let through = self.reference().through.ordinal;
                let read = self.compaction_entries(through, PageDirection::Backward, 1);
                let entry = read.await?.pop().ok_or(PartError::Damaged)?;
                let entry =
                    broca_session_loop::entries::project(&entry).map_err(|_| PartError::Damaged)?;
                Ok(Cursor::new(entry.ordinal, &entry.mid, &entry.digest))
            }
        }
    };
}

open_part!(LocalBackend);
#[cfg(test)]
open_part!(&'static broca_session_store::backend::MemoryBackend);

/// A part that another module wrote. Its messages are closed rows, and only their own reader knows
/// which blocks `session.entries` serves and with which numbers.
struct ClosedPart(PartRows);

#[async_trait]
impl OpenPart for ClosedPart {
    async fn holds(&self, mid: &str) -> Result<bool, PartError> {
        let found = self.0.by_mid(mid).await;
        Ok(found.map_err(|_| self.0.error())?.is_some())
    }

    async fn newest(&self) -> Result<Cursor, PartError> {
        let Self(rows) = self;
        let read = async {
            let newest = rows.served().newest;
            let forward = PageDirection::Forward;
            let stored = rows.compaction_entries(newest, forward, 1).await?;
            crate::store_entries::projected(rows, &stored).await
        };
        let entry = read.await.map_err(|_| rows.error())?.pop();
        let entry = entry.ok_or(PartError::Damaged)?;
        Ok(Cursor::new(entry.ordinal, &entry.mid, &entry.digest))
    }
}

#[async_trait]
impl PartStores for StoreRuntime {
    async fn open(&self, part: &EarlierPart) -> Result<Box<dyn OpenPart>, PartError> {
        // Read from its files, not taken as another read left it open: the import looks whether the
        // part is there now.
        let open = Box::pin(chat_parts::open(self, part)).await?;
        if chat_parts::is_closed(part) {
            return Ok(Box::new(ClosedPart(chat_parts::rows_of(open.into(), part))));
        }
        Ok(Box::new(open.part))
    }

    async fn name_parts(
        &self,
        parts: &[EarlierPart],
        naming: &SessionAddr,
    ) -> Result<Box<dyn Send + Sync>, String> {
        Ok(Box::new(
            StoreRuntime::name_parts(self, parts, naming).await?,
        ))
    }
}

/// Refuses because the part that ends at `through` can't be read.
fn unreadable(through: &SealedThrough, error: PartError) -> MoveInError {
    ImportRefusal::new(
        errors::SEALED_PART_UNREADABLE,
        "older messages of the chat can't be read where they are kept",
    )
    .with_detail(json!({ "through": through, "reason": error.reason() }))
    .into()
}

/// The chat's earlier parts, all of them open.
pub(crate) struct Earlier {
    pub beginning: SessionBeginning,
    open: Vec<(SealedThrough, Box<dyn OpenPart>)>,
}

/// Where a chat begins none of whose messages are sealed.
const WHOLE: SessionStart = SessionStart {
    first_ordinal: 1,
    tag_before: 0,
};

impl Earlier {
    /// Checks the list `parts` by the store's rules and opens every part. The rules that both
    /// runners have were checked with the package's header, which has the same list. An empty list
    /// is a chat that brings all its messages along.
    pub async fn open(
        stores: &dyn PartStores,
        parts: &[sealed::SealedPart],
    ) -> Result<Self, MoveInError> {
        let Some(last) = parts.last() else {
            return Ok(Self {
                beginning: SessionBeginning {
                    start: WHOLE,
                    earlier: Vec::new(),
                },
                open: Vec::new(),
            });
        };
        let invalid = || invalid_package("invalid_sealed_parts");
        let first_ordinal = last.through.ordinal.checked_add(1).ok_or_else(invalid)?;
        let beginning = SessionBeginning {
            start: SessionStart {
                first_ordinal,
                tag_before: last.through.tag_checkpoint,
            },
            earlier: parts.iter().map(stored).collect(),
        };
        beginning.check().map_err(|_| invalid())?;
        let mut open = Vec::with_capacity(parts.len());
        for (named, part) in parts.iter().zip(&beginning.earlier) {
            let opened = stores.open(part).await;
            let opened = opened.map_err(|error| unreadable(&named.through, error))?;
            open.push((named.through.clone(), opened));
        }
        Ok(Self { beginning, open })
    }

    /// The chat's last sealed message, or `None` for a chat without one.
    pub fn border(&self) -> Option<&SealedThrough> {
        self.open.last().map(|(through, _)| through)
    }

    /// Refuses if a part holds a message with one of the ids `mids`.
    pub async fn check_ids(&self, mids: impl Iterator<Item = &str>) -> Result<(), MoveInError> {
        for mid in mids {
            // An id that comes back is most likely in a recent part.
            for (through, part) in self.open.iter().rev() {
                let held = part.holds(mid).await;
                if held.map_err(|error| unreadable(through, error))? {
                    return Err(id_repeated(mid).into());
                }
            }
        }
        Ok(())
    }

    /// The message at the border as readers of compaction entries know it.
    pub async fn newest(&self) -> Result<Option<Cursor>, MoveInError> {
        let Some((through, part)) = self.open.last() else {
            return Ok(None);
        };
        let newest = part.newest().await;
        Ok(Some(newest.map_err(|error| unreadable(through, error))?))
    }
}

/// `part` as a session's head keeps it.
fn stored(part: &sealed::SealedPart) -> EarlierPart {
    EarlierPart {
        store: part.store.clone(),
        part: PartRef {
            locator: part.locator.clone(),
            incarnation: part.incarnation.clone(),
            position: part.position.clone(),
            first: part.first,
            tag_before: part.tag_before,
            through: PartThrough {
                ordinal: part.through.ordinal,
                mid: part.through.mid.clone(),
                tag_checkpoint: part.through.tag_checkpoint,
            },
        },
    }
}

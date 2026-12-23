//! What a part's own session recorded beside its messages.
//!
//! The runner that wrote a part serves its messages as it serves those of a running session, so
//! it needs what it wrote beside them: the start of the run that wrote a message, and what the
//! request behind a tool call showed the model. An archive of another program holds none of it.

use super::reader::Reader;
use crate::backend::SessionBackend;
use crate::codec::Id128;
use crate::idindex::{self, IdKind};
use crate::keys::Cipher;
use crate::record::Record;
use crate::session::import::numbers::runner_checkpoint;
use crate::session::{numbered_part, NumberedPart, SessionError, StoredEntry};

impl<B: SessionBackend> Reader<'_, '_, B> {
    pub(super) fn session_id(&self) -> Id128 {
        self.place.head.session_id
    }

    pub(super) fn cipher(&self) -> Cipher {
        self.place.head.cipher()
    }

    pub(super) fn imported(&self) -> bool {
        self.pinned.state.imported_ids.is_some()
    }

    pub(super) async fn records_by_id(
        &self,
        kind: IdKind,
        id: &str,
    ) -> Result<Vec<(u64, Record)>, SessionError> {
        let mut found = Vec::new();
        self.place
            .visit_indexed(kind, id, |seq, kept, record| {
                if kept && idindex::names(record, kind, id) {
                    found.push((seq, record.clone()));
                }
                Ok(())
            })
            .await?;
        Ok(found)
    }

    pub(super) async fn records_between(
        &self,
        first: u64,
        last: u64,
    ) -> Result<Vec<(u64, Record)>, SessionError> {
        let records = self.place.sealed_projected(first, last, 0, Some).await?;
        Ok(records.into_iter().collect())
    }

    pub(super) async fn entry_by_shown_number(
        &self,
        number: u64,
    ) -> Result<Option<StoredEntry>, SessionError> {
        let range = self.range();
        let mut memo = self.take_pages();
        let found = range
            .search_numbering(
                number,
                |entry| entry.state.facts.as_deref().and_then(runner_checkpoint),
                &mut memo,
                self.part.through.ordinal.saturating_add(1),
            )
            .await?;
        self.keep_pages(memo);
        let numbers = |entry: &StoredEntry| {
            let facts = entry.state.facts.as_ref();
            facts.is_some_and(|facts| numbered_part(facts, number) != NumberedPart::Nothing)
        };
        let Some(found) = found.filter(numbers) else {
            return Ok(None);
        };
        Ok(self.whole_turns(&range, vec![found]).await?.pop())
    }
}

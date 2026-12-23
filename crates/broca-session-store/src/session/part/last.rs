//! What a part's reference says about its last message, read from sealed history alone.
//!
//! The session that gives a reference and the reader that opens it both describe the message
//! here, so a reference is refused only when the message changed, never because two pieces of
//! code see it differently.

use std::collections::HashMap;

use broca_protocol::content::{ContentBlock, Role};

use super::numbers::highest_number;
use super::{NoPartRef, PartThrough};
use crate::backend::SessionBackend;
use crate::codec::Message as _;
use crate::directory::{PageMemo, Pages};
use crate::fold::conversation::SessionFacts;
use crate::fold::operations::{Enrollment, Operations};
use crate::record::{ImportedIds, Record};
use crate::session::enrollment::{covers, read_overlay};
use crate::session::read::{window_entries, FoldedBlock, SealedConversation, SealedRange};
use crate::session::stored::{session_facts, Place};
use crate::session::{EnrollmentOverlay, SessionError, StoredEntry};

/// What the session's sealed ledger says about reading its messages.
///
/// The head holds none of it. Every seal stores the session's operational state with the ledger
/// segment it writes, so the newest of them has it as of the last seal: at least as new as every
/// sealed message.
pub(super) struct SealedState {
    pub(super) enrolled: Option<Enrollment>,
    /// Where the map of imported message ids is.
    pub(super) imported_ids: Option<ImportedIds>,
    /// What a fold of the session's records has to know of it.
    session: SessionFacts,
}

impl SealedState {
    /// Reads the newest ledger segment's index, none of its blocks.
    pub(super) async fn read<B: SessionBackend>(place: Place<'_, B>) -> Result<Self, SessionError> {
        let key = place.key.frame_key();
        let pages = Pages {
            backend: place.backend,
            addr: place.addr,
            session: place.head.session_id,
            key: &key,
            fanout: crate::directory::FANOUT,
        };
        let newest = pages
            .find_before(place.head.ledger_dir.as_ref(), u64::MAX)
            .await
            .map_err(SessionError::Directory)?
            .ok_or(SessionError::CheckpointLost)?;
        let layout = place.layout(&newest.object, &key).await?;
        let state = layout
            .index
            .trailer
            .as_ref()
            .ok_or(SessionError::CheckpointLost)?;
        let state = Operations::decode(&state.0).map_err(SessionError::Checkpoint)?;
        // Something was sealed, so the session placed a message.
        let session = session_facts(place.head, true, &state);
        Ok(Self {
            enrolled: state.enrolled,
            imported_ids: state.imported_ids,
            session,
        })
    }

    pub(super) fn rules<B>(&self, place: &Place<'_, B>) -> SealedConversation {
        SealedConversation::new(
            place.head.appends_in_conversation.unwrap_or(false),
            self.enrolled
                .as_ref()
                .map(|enrolled| enrolled.through_ordinal),
            self.session,
        )
    }

    /// The enrollment's decisions, when they say anything about message `ordinal`: they cover
    /// only the messages placed before the session enrolled.
    pub(super) async fn overlay_for<B: SessionBackend>(
        &self,
        place: &Place<'_, B>,
        ordinal: u64,
    ) -> Result<Option<EnrollmentOverlay>, SessionError> {
        let Some(enrolled) = self
            .enrolled
            .as_ref()
            .filter(|enrolled| ordinal <= enrolled.through_ordinal)
        else {
            return Ok(None);
        };
        let key = place.key.frame_key();
        let first = self.session.messages_before + 1;
        let overlay =
            read_overlay(place.backend, place.addr, &key, &enrolled.overlay, first).await?;
        covers(&overlay, enrolled)?;
        Ok(Some(overlay))
    }
}

/// A part's last message, with the seq that stands for the part's exact state.
///
/// The seq is the highest among the records that place the message and its facts. The store never
/// gives a seq twice and never rewrites a sealed record. A message at or before this one can only
/// change by a revert that also places this one again, under a new seq. So the same seq means
/// the same history up to here, whatever else happened to the session's files.
pub(super) struct LastMessage {
    pub(super) through: PartThrough,
    pub(super) seq: u64,
}

impl LastMessage {
    /// Describes sealed message `ordinal`, reading the one block that places it.
    pub(super) async fn read<B: SessionBackend>(
        place: Place<'_, B>,
        state: &SealedState,
        ordinal: u64,
        memo: &mut PageMemo,
    ) -> Result<Self, NoPartRef> {
        let range = SealedRange::ending(place, state.rules(&place), ordinal.saturating_add(1));
        let block = range.block_of(ordinal, memo).await?;
        let mut entries = block_entries(&block, ordinal)?;
        let entry = entries
            .pop()
            .filter(|entry| entry.ordinal == ordinal)
            .ok_or_else(|| lost(ordinal))?;
        let mid = match &entry.state.facts {
            Some(facts) => facts.mid.clone(),
            None => return Err(NoPartRef::NoFacts { ordinal }),
        };
        let seq = placed_by(&block, ordinal).ok_or_else(|| lost(ordinal))?;
        if waits_for_results(&range, &entries, &entry, place.head.first_ordinal(), memo).await? {
            return Err(NoPartRef::CallsUnanswered { ordinal });
        }
        let entry = match state.overlay_for(&place, ordinal).await? {
            Some(overlay) => overlay.apply(entry),
            None => entry,
        };
        let tag_before = place.head.start.map_or(0, |start| start.tag_before);
        let tag_checkpoint = highest_number(&entry)
            .ok_or_else(|| lost(ordinal))?
            .max(tag_before);
        Ok(Self {
            through: PartThrough {
                ordinal,
                mid,
                tag_checkpoint,
            },
            seq,
        })
    }
}

fn lost(ordinal: u64) -> SessionError {
    SessionError::Fold(format!("sealed message {ordinal} doesn't read back whole"))
}

/// The entries of `block` up to message `last`.
fn block_entries(block: &FoldedBlock, last: u64) -> Result<Vec<StoredEntry>, SessionError> {
    let limit = usize::try_from(last.saturating_sub(block.first) + 1).unwrap_or(usize::MAX);
    window_entries(&block.conversation, block.first, limit)
        .map_err(|not| SessionError::NotHeld(not.ordinal))
}

/// The highest seq among the records that place message `ordinal` and its facts.
fn placed_by(block: &FoldedBlock, ordinal: u64) -> Option<u64> {
    let placed = block
        .conversation
        .window_message(ordinal)?
        .sources()
        .iter()
        .max()?;
    let facts = block.records.iter().rev().find_map(|(seq, record)| {
        matches!(record, Record::EntryFacts(facts) if facts.ordinal == ordinal).then_some(seq)
    })?;
    Some(*placed.max(facts))
}

/// Whether the tool turn that ends with `last` has a call that neither a result up to there nor a
/// stored reason settles. Only a message after `last` could answer it. A reader of a part that
/// ended here would continue with a call that has no result.
///
/// `before` are the block's entries before `last`. Older stores could cut a block, and the open
/// log, between an imported call and its result row, so the turn's start may be further back.
async fn waits_for_results<B: SessionBackend>(
    range: &SealedRange<'_, B>,
    before: &[StoredEntry],
    last: &StoredEntry,
    first_ordinal: u64,
    memo: &mut PageMemo,
) -> Result<bool, SessionError> {
    let mut results: HashMap<String, usize> = HashMap::new();
    let mut note_results = |entry: &StoredEntry| {
        let mut any = false;
        for block in &entry.message.content {
            if let ContentBlock::ToolResult(result) = block {
                *results.entry(result.tool_call_id.0.clone()).or_default() += 1;
                any = true;
            }
        }
        any
    };
    let mut entry = last.clone();
    // Back over the rows that only carry results, to the message that made the calls.
    while entry.message.role != Role::Assistant {
        if !note_results(&entry) || entry.ordinal <= first_ordinal {
            return Ok(false);
        }
        let ordinal = entry.ordinal - 1;
        entry = match before.iter().rev().find(|entry| entry.ordinal == ordinal) {
            Some(entry) => entry.clone(),
            None => {
                let (read, _) = range.scan(ordinal, 1, memo).await?;
                read.into_iter()
                    .find(|entry| entry.ordinal == ordinal)
                    .ok_or_else(|| lost(ordinal))?
            }
        };
    }
    note_results(&entry);
    let mut open: HashMap<&str, usize> = HashMap::new();
    for block in &entry.message.content {
        if let ContentBlock::ToolCall(call) = block {
            *open.entry(call.tool_call_id.0.as_str()).or_default() += 1;
        }
    }
    let settled_without_result = |id: &str| {
        entry.state.turn.as_ref().map_or(0, |turn| {
            turn.calls
                .iter()
                .filter(|call| call.tool_call_id.0 == id && call.unanswered.is_some())
                .count()
        })
    };
    Ok(open.into_iter().any(|(id, calls)| {
        let unanswered = calls.saturating_sub(results.get(id).copied().unwrap_or(0));
        unanswered > settled_without_result(id)
    }))
}

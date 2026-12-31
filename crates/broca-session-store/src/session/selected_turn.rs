use std::collections::HashSet;

use super::{operations_fold_error, stored::Place, Folds, LogReplay, SessionError};
use crate::backend::SessionBackend;
use crate::fold::operations::{FoldError, Operations};
use crate::idindex::{self, IdKind};
use crate::log::ReadLog;
use crate::record::Record;

/// Submission IDs queued or removed since the batch or live tail began. An earlier indexed
/// `QueuedSend` cannot stand for a later use of the same ID.
#[derive(Default)]
pub(super) struct QueueOrigins(HashSet<String>);

impl QueueOrigins {
    pub(super) fn indexed_target<'r>(
        &self,
        operations: &Operations,
        record: &'r Record,
    ) -> Option<&'r str> {
        if matches!(record, Record::QueuedSend(send) if send.has_selected_turn_evidence()) {
            // A new selected turn cannot share a pending ID, whatever the earlier send stored.
            return None;
        }
        let id = record.selected_turn_queue_target()?;
        (!self.0.contains(id)
            && operations
                .queue
                .iter()
                .any(|entry| entry.submission_id == id && entry.selected_turn.is_none()))
        .then_some(id)
    }

    pub(super) fn note(&mut self, record: &Record) {
        let id = match record {
            Record::QueuedSend(send) => Some(send.submission_id.as_str()),
            _ => record.removed_queued_submission(),
        };
        if let Some(id) = id {
            if !self.0.contains(id) {
                self.0.insert(id.to_owned());
            }
        }
    }
}

pub(super) fn check_ordinary_original(
    records: &[(u64, Record)],
    id: &str,
    incoming: &Record,
) -> Result<(), SessionError> {
    match original_conflict(records, id, incoming)? {
        Some(error) => Err(operations_fold_error(error)),
        None => Ok(()),
    }
}

fn original_conflict(
    records: &[(u64, Record)],
    id: &str,
    incoming: &Record,
) -> Result<Option<FoldError>, SessionError> {
    let mut found = false;
    for (_, record) in Record::current_queued_records(records, id) {
        if let Record::QueuedSend(send) = record {
            if send.is_selected_turn() {
                return Ok(Some(incoming.selected_turn_queue_refusal()));
            }
            found = true;
        }
    }
    if !found {
        return Err(operations_fold_error(FoldError::SelectedTurnQueue(
            "pending send has no current queued original",
        )));
    }
    Ok(None)
}

/// The synchronous fold checks queue markers. A session that names selected-turn support can also
/// need an earlier, sealed `QueuedSend` when a live-tail record would change an unmarked entry.
pub(super) async fn fold_log<B: SessionBackend>(
    place: Place<'_, B>,
    bytes: Vec<u8>,
    frame_key: &crate::frame::FrameKey,
    bind: &[u8],
    synced_len: u64,
    per_run: bool,
) -> Result<(ReadLog, Box<Folds>), SessionError> {
    let mut replay = LogReplay::new(
        place.head,
        &bytes,
        frame_key,
        bind,
        synced_len,
        idindex::hash_key(place.key),
        per_run,
    );
    let mut origins = QueueOrigins::default();
    while let Some(batch) = replay.next_batch()? {
        let started = replay
            .folds
            .as_mut()
            .expect("the folds start at the first batch");
        for ((seq, record), frame) in batch.records.into_iter().zip(batch.places) {
            if seq > started.covers_through {
                if let Some(id) = origins.indexed_target(&started.operations, &record) {
                    let checked = Box::pin(sealed_original_conflict(&place, id, &record))
                        .await
                        .and_then(|conflict| {
                            conflict.map_or(Ok(()), |error| Err(operations_fold_error(error)))
                        });
                    if let Err(error) = checked {
                        replay.failed = Some(error);
                        break;
                    }
                }
                origins.note(&record);
            }
            if let Err(error) = started.fold(seq, record, frame) {
                replay.failed = Some(error);
                break;
            }
        }
    }
    replay.finish()
}

/// Distinguish a confirmed conflict from missing or unreadable evidence. Only a confirmed
/// conflict can be kept without folding it when recovery may have lost a removal.
pub(super) async fn sealed_original_conflict<B: SessionBackend>(
    place: &Place<'_, B>,
    id: &str,
    incoming: &Record,
) -> Result<Option<FoldError>, SessionError> {
    let mut found = Vec::new();
    place
        .visit_indexed(IdKind::SubmissionId, id, |seq, kept, record| {
            if !kept || record.stream() != crate::record::Stream::Ledger {
                return Err(SessionError::Fold(
                    "no sealed ledger record for pending send".into(),
                ));
            }
            if idindex::names(record, IdKind::SubmissionId, id) {
                found.push((seq, record.clone()));
            }
            Ok(())
        })
        .await?;
    found.sort_unstable_by_key(|(seq, _)| *seq);
    original_conflict(&found, id, incoming)
}

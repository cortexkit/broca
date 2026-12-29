//! Read-only discovery of the records that name stored copies, without opening their objects.

use std::collections::HashSet;
use std::future::Future;
use std::task::{Context, Poll, Waker};

use broca_protocol::content::MediaRef;

use crate::backend::{BackendError, SessionBackend};
use crate::record::{MediaObject, Record};

use super::media::{may_name_media, visit_named_in};
use super::stored::{Kept, StoredRecords};
use super::{Session, SessionError};

/// A physical object and the reference a record names for it. `record_seq` is that record's
/// sequence, which may be later than `object.seq` when it points at a copy it didn't write.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredMediaCopy {
    pub record_seq: u64,
    pub reference: MediaRef,
    /// `part` is zero here: only the object's address, not its position in a message, is needed.
    pub object: MediaObject,
}

/// The stored copies a record names. A renderer can note them as each new record is appended.
pub fn stored_media_copies_in(seq: u64, record: &Record) -> Vec<StoredMediaCopy> {
    let mut copies = Vec::new();
    note_copies(&mut copies, seq, record, None);
    copies
}

fn note_copies(
    copies: &mut Vec<StoredMediaCopy>,
    record_seq: u64,
    record: &Record,
    sha256: Option<&str>,
) {
    visit_named_in(record, sha256, |reference, stored| {
        if let Some((log, generation, seq)) = stored {
            copies.push(StoredMediaCopy {
                record_seq,
                reference: reference.clone(),
                object: MediaObject {
                    part: 0,
                    log,
                    generation,
                    seq,
                },
            });
        }
    });
}

fn distinct(mut copies: Vec<StoredMediaCopy>) -> Vec<StoredMediaCopy> {
    // Keep the first occurrence of each object/reference pair, even when the ledger was walked
    // before the transcript. A different reference to the same object is a separate candidate.
    copies.sort_by_key(|copy| copy.record_seq);
    let mut seen = HashSet::new();
    let keep: Vec<_> = copies
        .iter()
        .map(|copy| {
            let object = &copy.object;
            let media = &copy.reference;
            seen.insert((
                object.log,
                object.generation,
                object.seq,
                media.sha256.as_str(),
                media.kind.as_str(),
                media.mime.as_str(),
                media.byte_size,
                media.width,
                media.height,
            ))
        })
        .collect();
    copies
        .into_iter()
        .zip(keep)
        .filter_map(|(copy, keep)| keep.then_some(copy))
        .collect()
}

impl<B: SessionBackend> Session<B> {
    /// Every distinct stored copy of `sha256` in current history, in naming record order across
    /// both streams. No media contents are read. A failed walk returns no copies.
    pub async fn stored_media_copies(
        &self,
        sha256: &str,
    ) -> Result<Vec<StoredMediaCopy>, SessionError> {
        let mut copies = Vec::new();
        self.visit_selected_records(Some(may_name_media), |seq, record| {
            note_copies(&mut copies, seq, record, Some(sha256));
        })
        .await?;
        Ok(distinct(copies))
    }
}

/// A read-only view of the records behind a render's media index, ending at that index's last
/// sequence. Its open-log map lasts only for this reader, so later readers see new appends.
pub struct MediaRecordSnapshot<'a, R> {
    records: &'a StoredRecords<R>,
    through: u64,
    kept: Kept,
}

impl<R: SessionBackend> StoredRecords<R> {
    /// Opens a fresh, bounded record reader at this location for a single render's fallback.
    /// The caller can advance `through` on the same location while its head and log stay current.
    pub fn media_snapshot(&self, through: u64) -> MediaRecordSnapshot<'_, R> {
        MediaRecordSnapshot {
            records: self,
            through,
            kept: Kept::default(),
        }
    }
}

impl<R: SessionBackend> MediaRecordSnapshot<'_, R> {
    /// Copies named by exactly `seq`, without opening an object or walking sealed history.
    pub fn media_at(&self, seq: u64) -> Result<Vec<StoredMediaCopy>, SessionError> {
        let place = self.records.uncached_place().keeping(&self.kept);
        immediately(async {
            let record = place.bounded_record(seq, self.through).await?;
            let mut copies =
                record.map_or_else(Vec::new, |record| stored_media_copies_in(seq, &record));
            self.keep_objects_through(&mut copies);
            Ok(copies)
        })
    }

    /// All copy locations named by records from `first` through this projection's bound, in
    /// sequence order. Repeated references are included with their naming sequences. The walk
    /// publishes nothing until all record reads and integrity checks succeed.
    pub fn media_between(&self, first: u64) -> Result<Vec<StoredMediaCopy>, SessionError> {
        let mut copies = self.walk(first, None)?;
        copies.sort_by_key(|copy| copy.record_seq);
        Ok(copies)
    }

    /// Distinct copies of one digest at this projection, in naming record order.
    pub fn media_copies(&self, sha256: &str) -> Result<Vec<StoredMediaCopy>, SessionError> {
        self.walk(1, Some(sha256)).map(distinct)
    }

    fn walk(&self, first: u64, sha256: Option<&str>) -> Result<Vec<StoredMediaCopy>, SessionError> {
        let mut copies = Vec::new();
        if first > self.through || self.through == 0 {
            return Ok(copies);
        }
        let place = self.records.uncached_place().keeping(&self.kept);
        immediately(async {
            place
                .visit_sealed_records(
                    first,
                    self.through,
                    0,
                    Some(may_name_media),
                    |seq, record| {
                        note_copies(&mut copies, seq, &record, sha256);
                    },
                )
                .await?;
            place
                .visit_open_records_to(first, self.through, may_name_media, |seq, record| {
                    note_copies(&mut copies, seq, &record, sha256);
                })
                .await?;
            self.keep_objects_through(&mut copies);
            Ok(copies)
        })
    }

    fn keep_objects_through(&self, copies: &mut Vec<StoredMediaCopy>) {
        // An import can point an earlier row at an object brought by a later row. A render
        // pinned between them must not use that object merely because the alias is in range.
        copies.retain(|copy| copy.object.seq <= self.through);
    }
}

/// The synchronous renderer only uses a backend that answers immediately. A pending read is a
/// storage failure, not evidence that the object or record is absent.
fn immediately<T>(read: impl Future<Output = Result<T, SessionError>>) -> Result<T, SessionError> {
    match std::pin::pin!(read).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(result) => result,
        Poll::Pending => Err(SessionError::Backend(BackendError::Io(
            std::io::Error::other("the media record read did not complete immediately"),
        ))),
    }
}

//! Record locations remembered by a media projection, never decoded records or object bytes.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Mutex, OnceLock};

use broca_protocol::MediaRef;
use broca_session_store::codec::Id128;
use broca_session_store::record::MediaObject;
use broca_session_store::session::{MediaRecordSnapshot, SessionError, StoredMediaCopy};

use super::{locked, Projection, ReadBackend, StoreMediaBytes};

#[derive(Default)]
pub(super) struct CopyNotes {
    /// The last sequence covered by a complete walk. No targeted reads can extend this bound.
    through: Option<u64>,
    walked: BTreeMap<String, Vec<StoredMediaCopy>>,
    targeted: BTreeMap<u64, (u64, Vec<StoredMediaCopy>)>,
}

impl CopyNotes {
    #[cfg(test)]
    pub(super) fn walked_through(&self) -> Option<u64> {
        self.through
    }

    pub(super) fn advance_empty(&mut self, from: u64, through: u64) {
        if self.through == Some(from) {
            self.through = Some(through);
        }
    }

    pub(super) fn held_bytes(&self) -> usize {
        use std::mem::size_of;

        fn copies(copies: &Vec<StoredMediaCopy>) -> usize {
            copies.capacity() * size_of::<StoredMediaCopy>()
                + copies
                    .iter()
                    .map(|copy| copy.reference.sha256.capacity() + copy.reference.mime.capacity())
                    .sum::<usize>()
        }

        self.walked
            .iter()
            .map(|(digest, entries)| {
                size_of::<(String, Vec<StoredMediaCopy>)>() + digest.capacity() + copies(entries)
            })
            .sum::<usize>()
            + self
                .targeted
                .values()
                .map(|(_, entries)| size_of::<(u64, u64, Vec<StoredMediaCopy>)>() + copies(entries))
                .sum::<usize>()
    }

    fn finish_walk(
        notes: &Mutex<Self>,
        first: u64,
        through: u64,
        read: Result<Vec<StoredMediaCopy>, SessionError>,
    ) -> Result<(), SessionError> {
        let copies = read?;
        let mut notes = locked(notes);
        let next = notes.next();
        if first > next || through < next {
            return Ok(());
        }
        // Another render may have successfully read some of this range while the lock was free.
        for copy in copies.into_iter().filter(|copy| copy.record_seq >= next) {
            notes
                .walked
                .entry(copy.reference.sha256.clone())
                .or_default()
                .push(copy);
        }
        notes.through = Some(through);
        notes.targeted.retain(|seq, _| *seq > through);
        Ok(())
    }

    fn next(&self) -> u64 {
        self.through.unwrap_or(0).saturating_add(1)
    }
}

pub(super) struct Fallback<'a> {
    projection: &'a Projection,
    /// Drop the open log's offset map at the end of this render, even when notes are reused.
    records: OnceLock<MediaRecordSnapshot<'a, ReadBackend>>,
}

impl<'a> Fallback<'a> {
    pub(super) fn new(projection: &'a Projection) -> Self {
        Self {
            projection,
            records: OnceLock::new(),
        }
    }

    fn records(&self) -> &MediaRecordSnapshot<'a, ReadBackend> {
        self.records.get_or_init(|| {
            self.projection
                .location
                .records
                .media_snapshot(self.projection.through)
        })
    }

    pub(super) fn through(&self) -> u64 {
        self.projection.through
    }

    pub(super) fn other_copy(
        &self,
        source: &StoreMediaBytes<'_>,
        primary: &MediaObject,
        requested: &MediaRef,
    ) -> Result<Option<Vec<u8>>, SessionError> {
        let projection = self.projection;
        let digest = &requested.sha256;
        let mut tried = Tried::new(primary, requested, source, self.through());
        let mut targeted = Vec::new();
        let hints: BTreeSet<_> = projection
            .index
            .session()
            .capture_records(digest)
            .filter(|seq| *seq <= self.through())
            .collect();
        for seq in hints {
            let noted = {
                let notes = locked(&projection.notes);
                if seq < notes.next() {
                    let copies = notes.walked.get(digest).map_or(&[][..], Vec::as_slice);
                    let first = copies.partition_point(|copy| copy.record_seq < seq);
                    Some(
                        copies[first..]
                            .iter()
                            .take_while(|copy| copy.record_seq == seq)
                            .cloned()
                            .collect(),
                    )
                } else {
                    notes
                        .targeted
                        .get(&seq)
                        .filter(|(through, _)| *through >= self.through())
                        .map(|(_, copies)| copies.clone())
                }
            };
            let copies = match noted {
                Some(copies) => copies,
                None => self.records().media_at(seq)?,
            };
            let bytes = tried.copies(&copies)?;
            targeted.push((seq, copies));
            if bytes.is_some() {
                self.note_targeted(targeted);
                return Ok(bytes);
            }
        }

        let first = locked(&projection.notes).next();
        if first <= self.through() {
            // Until the last block passes its integrity checks, none of this walk is usable.
            let read = self.records().media_between(first);
            CopyNotes::finish_walk(&projection.notes, first, self.through(), read)?;
        }
        let candidates = {
            let notes = locked(&projection.notes);
            notes
                .walked
                .get(digest)
                .into_iter()
                .flatten()
                .take_while(|copy| copy.record_seq <= self.through())
                .cloned()
                .collect::<Vec<_>>()
        };
        tried.copies(&candidates)
    }

    fn note_targeted(&self, reads: Vec<(u64, Vec<StoredMediaCopy>)>) {
        let mut notes = locked(&self.projection.notes);
        for (seq, copies) in reads {
            if seq >= notes.next()
                && notes
                    .targeted
                    .get(&seq)
                    .is_none_or(|(through, _)| *through < self.through())
            {
                notes.targeted.insert(seq, (self.through(), copies));
            }
        }
    }
}

type Physical = (Id128, Id128, u64);

fn physical(object: &MediaObject) -> Physical {
    (object.log, object.generation, object.seq)
}

struct Tried<'a, 'p> {
    primary: Physical,
    requested: &'a MediaRef,
    source: &'a StoreMediaBytes<'p>,
    through: u64,
    seen: BTreeSet<(Physical, String)>,
}

impl<'a, 'p> Tried<'a, 'p> {
    fn new(
        primary: &MediaObject,
        requested: &'a MediaRef,
        source: &'a StoreMediaBytes<'p>,
        through: u64,
    ) -> Self {
        Self {
            primary: physical(primary),
            requested,
            source,
            through,
            seen: BTreeSet::new(),
        }
    }

    fn copies(&mut self, copies: &[StoredMediaCopy]) -> Result<Option<Vec<u8>>, SessionError> {
        use futures::FutureExt as _;
        for copy in copies {
            let location = physical(&copy.object);
            let stored = &copy.reference;
            if location == self.primary
                || copy.object.seq > self.through
                || stored.sha256 != self.requested.sha256
                || stored.byte_size != self.requested.byte_size
                || !self.seen.insert((location, stored.mime.clone()))
            {
                continue;
            }
            let read = crate::upload_links::verify_copy(
                &self.requested.sha256,
                self.requested.byte_size,
                stored,
                self.source.reader.read(&copy.object, stored),
            )
            .now_or_never()
            .ok_or_else(super::waiting_for_object)??;
            if let Some((bytes, inspected)) = read {
                if inspected == *self.requested {
                    return Ok(Some(bytes));
                }
            }
        }
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn copy(seq: u64) -> StoredMediaCopy {
        StoredMediaCopy {
            record_seq: seq,
            reference: super::super::tests::reference(3),
            object: MediaObject {
                part: 0,
                log: Id128([1; 16]),
                generation: Id128([2; 16]),
                seq,
            },
        }
    }

    #[test]
    fn only_successful_walks_publish_the_uncovered_suffix_in_either_finish_order() {
        for newer_first in [true, false] {
            let notes = Mutex::new(CopyNotes::default());
            CopyNotes::finish_walk(&notes, 1, 2, Ok(vec![copy(2)])).unwrap();

            // Both walks start from the same completed prefix. In the older-first order the
            // newer walk must publish only its suffix; in the other order the older one is stale.
            let older_first_seq = locked(&notes).next();
            let newer_first_seq = locked(&notes).next();
            let older =
                || CopyNotes::finish_walk(&notes, older_first_seq, 5, Ok(vec![copy(3), copy(5)]));
            let newer = || {
                CopyNotes::finish_walk(
                    &notes,
                    newer_first_seq,
                    8,
                    Ok(vec![copy(3), copy(5), copy(7)]),
                )
            };
            if newer_first {
                newer().unwrap();
                older().unwrap();
            } else {
                older().unwrap();
                newer().unwrap();
            }

            // A failed next walk doesn't extend coverage, discard targeted locations, or
            // prevent a subsequent walk from starting at the same place.
            let start = locked(&notes).next();
            locked(&notes).targeted.insert(9, (9, vec![copy(9)]));
            let failed = Err(SessionError::Fold(
                "a later record block did not read".into(),
            ));
            assert!(matches!(
                CopyNotes::finish_walk(&notes, start, 10, failed),
                Err(SessionError::Fold(_))
            ));
            {
                let notes = locked(&notes);
                assert_eq!(notes.next(), 9);
                assert_eq!(notes.targeted.get(&9), Some(&(9, vec![copy(9)])));
                assert_eq!(
                    notes.walked.values().next().unwrap(),
                    &[copy(2), copy(3), copy(5), copy(7)]
                );
            }
            CopyNotes::finish_walk(&notes, start, 10, Ok(vec![copy(9)])).unwrap();
            let notes = locked(&notes);
            assert_eq!(notes.next(), 11);
            assert!(notes.targeted.is_empty());
            assert_eq!(
                notes.walked.values().next().unwrap(),
                &[copy(2), copy(3), copy(5), copy(7), copy(9)]
            );
        }
    }
}

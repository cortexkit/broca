//! The newest model attempt a run's signed floor is read from, and what changed since it. The
//! signed floor is the message up to which a request leaves out signed reasoning, because the
//! provider that signed it would refuse it now.
//!
//! A run starting asks for that attempt and for the run starts, refrozen configurations, applied
//! plan changes and undos recorded after it. They are a handful of records at the end of the
//! ledger, but the open log mixes its ledger with the window's messages, so finding them there
//! takes a read of the whole window while the session's actor serves nothing else. They are kept
//! in memory as the open log's records are folded, and across a seal, which moves them to sealed
//! history but changes none.

use crate::backend::SessionBackend;
use crate::record::Record;

use super::Session;

/// How many records are kept: runs that end before their first request add one each. Past it
/// they are read from storage.
const KEPT: usize = 256;

/// The ledger from its newest attempt with evidence of the signed floor on, as far as it bears on
/// that floor.
#[derive(Debug, Clone, Default)]
pub(super) struct CutTail {
    /// In seq order, the attempt first. Empty when no such attempt was seen.
    records: Vec<(u64, Record)>,
}

impl CutTail {
    pub(super) fn note(&mut self, seq: u64, record: &Record) {
        if is_floor_anchor(record) {
            self.records.clear();
        } else if self.records.is_empty() || !is_cut_boundary(record) {
            return;
        } else if self.records.len() == KEPT {
            self.records = Vec::new();
            return;
        }
        self.records.push((seq, record.clone()));
    }

    pub(super) fn records(&self) -> Option<&[(u64, Record)]> {
        (!self.records.is_empty()).then_some(&self.records)
    }
}

impl crate::held::HeldBytes for CutTail {
    fn heap_bytes(&self) -> usize {
        self.records.heap_bytes()
    }
}

impl<B: SessionBackend> Session<B> {
    /// The newest attempt that says which signed floor its request had, and the records after it
    /// that can change the floor ([`is_cut_boundary`]), in seq order. `None` when the session
    /// doesn't hold them, and a reader finds them in the ledger.
    pub fn cut_tail(&self) -> Option<&[(u64, Record)]> {
        self.window.cuts.records()
    }
}

/// Whether `record` is a model attempt that says which signed floor its request had. A restart's
/// `sealed_in_flight` attempt records spend, and its missing floor is no evidence that none
/// applied.
pub fn is_floor_anchor(record: &Record) -> bool {
    matches!(record, Record::Attempt(attempt)
        if attempt.is_cut() && attempt.outcome != "sealed_in_flight")
}

/// Whether `record` can change the signed floor of the requests after it.
pub fn is_cut_boundary(record: &Record) -> bool {
    matches!(
        record,
        Record::RunStart(_)
            | Record::ConfigRefrozen(_)
            | Record::ModelChange(_)
            | Record::RefreshApplied(_)
            | Record::TranscriptReverted(_)
    )
}

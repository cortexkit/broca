//! Predicate-bounded ledger reads, from the open tail through sealed blocks newest first.

use std::collections::{BTreeMap, HashMap};

use crate::backend::{BackendError, SessionAddr, SessionBackend};
use crate::checkpoint::Checkpoint;
use crate::codec::Id128;
use crate::directory::Pages;
use crate::fold::operations::{Operations, Run};
use crate::head::{self, Head, Residence, SessionTriple};
use crate::idindex::{self, IdKind};
use crate::keys::{Cipher, DataKey, DeploymentKey};
use crate::log::LogReader;
use crate::record::{Record, RunStart, Stream};
use crate::segment::Segment;

use super::media::AttemptTail;
use super::stored::{Kept, Place};
use super::{
    chain_base, log_bind, replay_next_seq, AttemptPosition, Position, Session, SessionError,
};

/// A read-only ledger pinned to one head version and one open-log byte boundary.
pub struct StoredLedger<B> {
    backend: B,
    addr: SessionAddr,
    head: Head,
    key: DataKey,
    position: Position,
    kept: Kept,
}

/// A validated ledger suffix and the context for looking up its runs at the same position.
pub struct LedgerTail<B> {
    ledger: StoredLedger<B>,
    records: Vec<(u64, Record)>,
    starts: HashMap<String, RunStart>,
}

/// The pinned ledger after checking that its open log replays, without loading a session view.
pub struct ReplayedLedger<B> {
    ledger: StoredLedger<B>,
    open: OpenLedger,
}

/// A checked open log with only the records needed by a reader and no conversation window.
pub struct ProjectedLedger<B> {
    ledger: StoredLedger<B>,
    records: Vec<(u64, Record)>,
    operations: Box<Operations>,
    covers_through: u64,
    next_seq: u64,
    attempts: AttemptTail,
    open_ids: BTreeMap<(IdKind, String), Vec<usize>>,
    kinds: Vec<IdKind>,
    project: fn(Record) -> Option<Record>,
    /// The times of the open log's records of both streams, kept or not.
    times: RecordTimes,
    /// The activity of the records before the open log, as its checkpoint gives it.
    checkpoint_activity_ms: Option<u64>,
}

/// The ledger of a [`ProjectedLedger`], sealed records included.
pub struct WholeLedger {
    /// The records the projection keeps, in seq order.
    pub records: Vec<(u64, Record)>,
    /// The newest time any record of the session carries, of both streams
    /// ([`Record::activity_ms`]; `Some(None)` when none carries one), as a read of every record
    /// finds it. `None` when only the sealed transcript can tell.
    pub newest_activity_ms: Option<Option<u64>>,
}

/// What the records read say about the newest time a record of the session carries.
#[derive(Clone, Copy, Default)]
struct RecordTimes {
    newest_ms: Option<u64>,
    /// A record was read after which a checkpoint's activity need not reach the newest time of
    /// the records before it: a move sets it back to the source's, and a revert starts it afresh.
    restarted: bool,
}

impl RecordTimes {
    fn note(&mut self, record: &Record) {
        self.newest_ms = self.newest_ms.max(record.activity_ms());
        self.restarted |= matches!(record, Record::Moved(_) | Record::TranscriptReverted(_));
    }
}

struct OpenRead {
    records: Vec<(u64, Record)>,
    state: Box<Checkpoint>,
    last_seq: Option<u64>,
    attempts: AttemptTail,
    confirmed_through: u64,
    /// Only noted for a projection.
    times: RecordTimes,
}

struct OpenLedger {
    covers_through: u64,
    records: Vec<(u64, Record)>,
    run: Option<Box<Run>>,
    source_lineage: Option<String>,
    harness_frozen: bool,
    session_hold_on: bool,
    confirmed_through: u64,
}

impl<B: SessionBackend> StoredLedger<B> {
    /// Pin the head, key and open-log end without loading a session view. No committed session
    /// (a missing head or an unfinished creation) is `None`; unreadable storage is an error.
    pub async fn open(
        backend: B,
        addr: SessionAddr,
        triple: &SessionTriple,
        deployment: &DeploymentKey,
    ) -> Result<Option<Self>, SessionError> {
        Self::pin(backend, addr, triple, deployment, true, None).await
    }

    /// Pin and replay the open log, including the fold checks a view makes. Only the ledger
    /// records, latest run and source lineage survive the replay.
    pub async fn open_replayed(
        backend: B,
        addr: SessionAddr,
        triple: &SessionTriple,
        deployment: &DeploymentKey,
    ) -> Result<Option<ReplayedLedger<B>>, SessionError> {
        Self::replay_at(backend, addr, triple, deployment, None).await
    }

    /// Replay the ledger at the position recorded by the actor, excluding later appends.
    pub async fn replay_at(
        backend: B,
        addr: SessionAddr,
        triple: &SessionTriple,
        deployment: &DeploymentKey,
        at: Option<Position>,
    ) -> Result<Option<ReplayedLedger<B>>, SessionError> {
        let Some(ledger) = Self::pin(backend, addr, triple, deployment, false, at).await? else {
            return Ok(None);
        };
        let open = ledger.read_open(true).await?;
        Ok(Some(ReplayedLedger { ledger, open }))
    }

    /// Validate the same checkpoint and folds as a view, discarding placed message bodies
    /// between records. `project` selects records (and may trim unused fields) after validation.
    /// It must keep the IDs on any records that readers look up by ID.
    pub async fn project_at(
        backend: B,
        addr: SessionAddr,
        triple: &SessionTriple,
        deployment: &DeploymentKey,
        at: Option<Position>,
        project: fn(Record) -> Option<Record>,
        kinds: &[IdKind],
    ) -> Result<Option<ProjectedLedger<B>>, SessionError> {
        let Some(ledger) = Self::pin(backend, addr, triple, deployment, false, at).await? else {
            return Ok(None);
        };
        let OpenRead {
            records,
            mut state,
            last_seq,
            attempts,
            times,
            ..
        } = ledger.scan_open(true, Some(project)).await?;
        let mut open_ids: BTreeMap<_, Vec<_>> = BTreeMap::new();
        for (index, (_, record)) in records
            .iter()
            .enumerate()
            .filter(|(_, (seq, _))| *seq > state.covers_through)
        {
            for (kind, id) in idindex::record_ids(record) {
                if kinds.contains(&kind) {
                    open_ids.entry((kind, id)).or_default().push(index);
                }
            }
        }
        super::stored::apply_head_floors(&ledger.head, &mut state.operational);
        Ok(Some(ProjectedLedger {
            next_seq: replay_next_seq(&ledger.head, state.next_seq, last_seq),
            ledger,
            records,
            operations: Box::new(state.operational),
            covers_through: state.covers_through,
            attempts,
            open_ids,
            kinds: kinds.to_vec(),
            project,
            times,
            checkpoint_activity_ms: state.activity_ms,
        }))
    }

    async fn pin(
        backend: B,
        addr: SessionAddr,
        triple: &SessionTriple,
        deployment: &DeploymentKey,
        require_log: bool,
        at: Option<Position>,
    ) -> Result<Option<Self>, SessionError> {
        let Some((stored, version)) = backend.read_head(&addr).await? else {
            return Ok(None);
        };
        if at.is_some_and(|at| at.version != version) {
            return Err(SessionError::Moved);
        }
        let (head, key) = head::open(&stored, deployment).map_err(SessionError::Head)?;
        if require_log && &head.triple != triple {
            return Err(SessionError::TripleMismatch);
        }
        match &head.residence {
            Residence::Local(()) | Residence::Moving(_) => {}
            Residence::Creating(_) => return Ok(None),
            Residence::Recovering(_) => return Err(SessionError::NeedsRecovery),
            Residence::Moved(moved) => {
                return Err(SessionError::SessionMoved {
                    holder: moved.holder_box.clone(),
                });
            }
            Residence::Archived(archived) => {
                return Err(SessionError::SessionArchived {
                    archive: archived.archive.clone(),
                });
            }
        }
        let Some(open) = head.open_log.as_ref() else {
            // A committed local head always names its open log. With `require_log` (the
            // held-call withdrawal check), a head without one is damage. Otherwise it reads as
            // no session, as `Session::stored_position` reports it.
            return if require_log {
                Err(BackendError::Corrupt("local head without a log").into())
            } else {
                Ok(None)
            };
        };
        if &head.triple != triple {
            return Err(SessionError::TripleMismatch);
        }
        let log = open.change;
        let len = match at {
            Some(at) if at.log != log => return Err(SessionError::Moved),
            Some(at) => at.len,
            None => backend.log_end(&addr, &log).await?,
        };
        Ok(Some(Self {
            backend,
            addr,
            head,
            key,
            position: Position { version, log, len },
            kept: Kept::default(),
        }))
    }

    pub fn position(&self) -> Position {
        self.position
    }

    pub(super) fn place(&self) -> Place<'_, B> {
        Place {
            backend: &self.backend,
            addr: &self.addr,
            head: &self.head,
            key: &self.key,
            log: &self.position.log,
            end: None,
            kept: Some(&self.kept),
        }
    }

    /// Read ledger records newest first, including the first that satisfies `stop`. The open log
    /// is validated through the pinned byte boundary in one scan; transcript records are dropped
    /// as each batch is decoded. Older sealed records are read only if the predicate needs them.
    pub async fn ledger_tail_until(
        self,
        stop: impl FnMut(&Record) -> bool,
    ) -> Result<LedgerTail<B>, SessionError> {
        let OpenLedger {
            covers_through,
            records: open,
            ..
        } = self.read_open(false).await?;
        self.tail_from_open(open, covers_through, stop, Some).await
    }

    async fn tail_from_open(
        self,
        open: Vec<(u64, Record)>,
        covers_through: u64,
        stop: impl FnMut(&Record) -> bool,
        project: fn(Record) -> Option<Record>,
    ) -> Result<LedgerTail<B>, SessionError> {
        let mut starts = HashMap::new();
        for (seq, record) in &open {
            if let Record::RunStart(start) = record {
                // Keep only starts written after the checkpoint. A start the checkpoint covers
                // is found through the sealed head's id index (`find_run_start`), even when the
                // seal copied the record into this log too, so both lookups agree.
                if *seq > covers_through && !start.run_id.is_empty() {
                    starts
                        .entry(start.run_id.clone())
                        .or_insert_with(|| (**start).clone());
                }
            }
        }
        let records = self.suffix(open, stop, project).await?;
        Ok(LedgerTail {
            ledger: self,
            records,
            starts,
        })
    }

    async fn suffix(
        &self,
        open: Vec<(u64, Record)>,
        mut stop: impl FnMut(&Record) -> bool,
        project: fn(Record) -> Option<Record>,
    ) -> Result<Vec<(u64, Record)>, SessionError> {
        let mut records = Vec::new();
        for (seq, record) in open.into_iter().rev() {
            let done = stop(&record);
            records.push((seq, record));
            if done {
                return Ok(records);
            }
        }
        self.place()
            .sealed_ledger_tail_until(&mut records, |_, record| stop(record), project)
            .await?;
        Ok(records)
    }

    async fn read_open(&self, replay: bool) -> Result<OpenLedger, SessionError> {
        let OpenRead {
            records,
            state,
            confirmed_through,
            ..
        } = self.scan_open(replay, None).await?;
        let covers_through = state.covers_through;
        let harness_frozen = replay && state.operational.harness_freeze.is_some();
        let session_hold_on =
            replay && state.operational.session_hold().is_some_and(|hold| hold.on);
        let (run, source_lineage) = if replay {
            (
                state.operational.run.map(Box::new),
                state.operational.source_lineage,
            )
        } else {
            (None, None)
        };
        Ok(OpenLedger {
            covers_through,
            records,
            run,
            source_lineage,
            harness_frozen,
            session_hold_on,
            confirmed_through,
        })
    }

    async fn scan_open(
        &self,
        replay: bool,
        project: Option<fn(Record) -> Option<Record>>,
    ) -> Result<OpenRead, SessionError> {
        let bytes = self
            .backend
            .read_log(&self.addr, &self.position.log, 0..self.position.len)
            .await?;
        let key = self.key.frame_key();
        let bind = log_bind(&self.head.session_id, &self.position.log);
        let synced_len = self
            .head
            .open_log
            .as_ref()
            .expect("pinned open log")
            .synced_len;
        read_ledger(&self.head, &bytes, &key, &bind, synced_len, replay, project)
    }
}

fn read_ledger(
    head: &Head,
    bytes: &[u8],
    key: &crate::frame::FrameKey,
    bind: &[u8],
    synced_len: u64,
    replay: bool,
    project: Option<fn(Record) -> Option<Record>>,
) -> Result<OpenRead, SessionError> {
    let mut reader = LogReader::new(bytes, key, bind, synced_len, chain_base);
    let mut records = Vec::new();
    let mut checkpoint = None;
    let mut failure = None;
    let mut attempts = AttemptTail::default();
    let mut times = RecordTimes::default();
    let mut batch_ends = Vec::new();
    while let Some(batch) = reader.next_batch()? {
        if replay && project.is_none() {
            if let (Some((seq, _)), Some(last)) = (batch.records.last(), batch.places.last()) {
                batch_ends.push((*seq, last.at + u64::from(last.len)));
            }
        }
        if replay && checkpoint.is_none() && failure.is_none() {
            match super::stored::decode_checkpoint(head, reader.checkpoint()) {
                Ok(state) => {
                    attempts = AttemptTail::new(state.next_seq);
                    checkpoint = Some(Box::new(state));
                }
                Err(error) => failure = Some(SessionError::Checkpoint(error)),
            }
        }
        for (seq, record) in batch.records {
            let ledger = record.stream() == Stream::Ledger;
            if let Some(state) = checkpoint.as_mut().filter(|_| failure.is_none()) {
                // A seal can copy already folded ledger records into this log for history.
                if !ledger || seq > state.covers_through {
                    if let Err(error) = super::apply_checked(
                        &mut state.conversation,
                        &mut state.operational,
                        seq,
                        &record,
                    ) {
                        failure = Some(match error {
                            SessionError::StepSpendQuestionFold(_) => error,
                            other => SessionError::Fold(super::fold_reason(other)),
                        });
                    }
                    if project.is_some() && !ledger {
                        state.conversation.discard_placed();
                    }
                }
            }
            if failure.is_none() {
                let record = match project {
                    Some(project) => {
                        attempts.note(seq, &record);
                        times.note(&record);
                        project(record)
                    }
                    None => ledger.then_some(record),
                };
                if let Some(record) = record {
                    records.push((seq, record));
                }
            }
        }
    }
    // As for a view, report frame and boundary errors before a fold error.
    let read = match crate::damage::verdict(
        reader.finish(),
        bytes,
        key,
        bind,
        synced_len,
        chain_base,
        None,
    )? {
        crate::damage::Verdict::Opens(read) => read,
        crate::damage::Verdict::Debris(_) => return Err(SessionError::NeedsRecovery),
        crate::damage::Verdict::Corrupt { at, durable_bound } => {
            return Err(SessionError::Corrupt { at, durable_bound });
        }
    };
    if let Some(error) = failure {
        return Err(error);
    }
    if project.is_some() && read.complete_through != bytes.len() as u64 {
        return Err(SessionError::NeedsRecovery);
    }
    let state = match checkpoint {
        Some(state) => state,
        None => {
            let state = super::stored::decode_checkpoint(head, &read.checkpoint)
                .map_err(SessionError::Checkpoint)?;
            attempts = AttemptTail::new(state.next_seq);
            Box::new(state)
        }
    };
    let confirmed_through = batch_ends
        .into_iter()
        .rev()
        .find_map(|(seq, end)| (end <= read.durable_bound).then_some(seq))
        .unwrap_or(0)
        .max(state.covers_through);
    Ok(OpenRead {
        records,
        state,
        last_seq: read.last_seq,
        attempts,
        confirmed_through,
        times,
    })
}

impl<B: SessionBackend> ProjectedLedger<B> {
    pub fn head(&self) -> &Head {
        &self.ledger.head
    }

    pub fn position(&self) -> Position {
        self.ledger.position()
    }

    pub fn operations(&self) -> &Operations {
        &self.operations
    }

    pub fn into_operations(self) -> Box<Operations> {
        self.operations
    }

    pub fn next_seq(&self) -> u64 {
        self.next_seq
    }

    /// Attempt evidence at this clean cut. Like a session view, a projection cannot attest
    /// to the writer's sync state.
    pub fn attempt_position(&self) -> AttemptPosition {
        self.attempts.position(self.head(), self.next_seq(), false)
    }

    /// Intent keys kept by this projection and filed in the open part of the id index.
    pub fn open_call_intents(&self) -> impl Iterator<Item = &str> {
        open_call_intents(&self.records, self.covers_through)
    }

    pub async fn has_sealed_call_intent(&self, key: &str) -> Result<bool, SessionError> {
        self.ledger.place().has_indexed_call_intent(key).await
    }

    /// Walk the selected ledger records newest first, applying the same selection to sealed
    /// records before testing the stop predicate. Keep `RunStart` to resolve starts in the open log.
    pub async fn ledger_tail_until(
        self,
        stop: impl FnMut(&Record) -> bool,
    ) -> Result<LedgerTail<B>, SessionError> {
        self.ledger
            .tail_from_open(self.records, self.covers_through, stop, self.project)
            .await
    }

    /// Walk the projected ledger backwards from a sequence, without visiting later runs.
    /// A seal's copies in the open log still belong to the sealed ledger.
    pub async fn visit_ledger_back_from(
        &self,
        sequence: u64,
        mut stop: impl FnMut(u64, &Record) -> bool,
    ) -> Result<(), SessionError> {
        let last = self.records.partition_point(|(seq, _)| *seq <= sequence);
        for (seq, record) in self.records[..last].iter().rev() {
            if *seq <= self.covers_through {
                break;
            }
            if record.stream() == Stream::Ledger && stop(*seq, record) {
                return Ok(());
            }
        }
        self.ledger
            .place()
            .visit_sealed_ledger_back_from(
                sequence.min(self.covers_through),
                &mut Default::default(),
                |seq, record| (self.project)(record).is_some_and(|record| stop(seq, &record)),
            )
            .await
    }

    /// Where to sync a record appended to the open log, rather than published by a seal.
    pub fn open_ledger_position(&self, sequence: u64) -> Option<Position> {
        (sequence > self.covers_through).then(|| self.position())
    }

    /// Every ledger record, sealed or open, without reading a sealed transcript segment.
    pub async fn whole_ledger(&self) -> Result<WholeLedger, SessionError> {
        let mut times = self.times;
        let mut records: Vec<_> = self
            .records
            .iter()
            .filter(|(_, record)| record.stream() == Stream::Ledger)
            .cloned()
            .collect();
        self.ledger
            .place()
            .sealed_ledger_tail_until(
                &mut records,
                |_, _| false,
                |record| {
                    times.note(&record);
                    (self.project)(record)
                },
            )
            .await?;
        records.sort_by_key(|(seq, _)| *seq);
        // The checkpoint's activity covers the sealed transcript. When a record read here is at
        // least as new, no sealed message is newer than it.
        let covered = self.head().transcript_dir.is_none()
            || (!times.restarted
                && self.checkpoint_activity_ms.is_some()
                && self.checkpoint_activity_ms <= times.newest_ms);
        Ok(WholeLedger {
            records,
            newest_activity_ms: covered.then_some(times.newest_ms),
        })
    }

    /// Read indexed receipts from sealed blocks and match only records after the checkpoint
    /// in the open log. Records copied into that log by a seal belong to the sealed index.
    pub async fn find_id(
        &self,
        kind: IdKind,
        id: &str,
    ) -> Result<Vec<(u64, Record)>, SessionError> {
        if !self.kinds.contains(&kind) {
            return Err(SessionError::NotInMemory);
        }
        let mut found = Vec::new();
        self.ledger
            .place()
            .visit_indexed(kind, id, |seq, kept, record| {
                if !kept || record.stream() != Stream::Ledger {
                    return Err(SessionError::Fold(format!("no sealed ledger record {seq}")));
                }
                if idindex::names(record, kind, id) {
                    if let Some(record) = (self.project)(record.clone()) {
                        found.push((seq, record));
                    }
                }
                Ok(())
            })
            .await?;
        found.extend(
            self.open_ids
                .get(&(kind, id.to_owned()))
                .into_iter()
                .flatten()
                .map(|index| self.records[*index].clone()),
        );
        found.sort_by_key(|(seq, _)| *seq);
        Ok(found)
    }

    pub async fn records_between(
        &self,
        first: u64,
        last: u64,
    ) -> Result<Vec<(u64, Record)>, SessionError> {
        let mut records = self
            .ledger
            .place()
            .sealed_projected(first, last, 0, self.project)
            .await?;
        let start = self.records.partition_point(|(seq, _)| *seq < first);
        records.extend(
            self.records[start..]
                .iter()
                .take_while(|(seq, _)| *seq <= last)
                .cloned(),
        );
        Ok(records.into_iter().collect())
    }
}

impl<B: SessionBackend> ReplayedLedger<B> {
    /// Ledger sequence known durable from the sealed checkpoint or an authenticated sync claim.
    /// A complete tail can be visible without a claim; observing it does not make it durable.
    #[doc(hidden)]
    pub fn confirmed_through(&self) -> u64 {
        self.open.confirmed_through
    }

    /// Whether the session is frozen for a move to another harness.
    pub fn harness_frozen(&self) -> bool {
        self.open.harness_frozen
    }

    /// Whether the replayed session hold is on.
    pub fn session_hold_on(&self) -> bool {
        self.open.session_hold_on
    }

    /// Where the session stood when it was read.
    pub fn position(&self) -> Position {
        self.ledger.position
    }

    pub fn session_id(&self) -> Id128 {
        self.ledger.head.session_id
    }

    /// The current lineage and writer generation, when an older copy could have reused its call
    /// sequences.
    pub fn replaced_call_namespace(&self) -> Option<(Id128, Id128)> {
        self.ledger.head.replaced_call_namespace()
    }

    pub fn source_lineage(&self) -> Option<&str> {
        self.open.source_lineage.as_deref()
    }

    pub fn take_run(&mut self) -> Option<Box<Run>> {
        self.open.run.take()
    }

    /// Intents filed in the open id index. Copied records belong to the sealed index instead.
    pub fn open_call_intents(&self) -> impl Iterator<Item = &str> {
        open_call_intents(&self.open.records, self.open.covers_through)
    }

    /// Whether the pinned sealed id index names a matching intent. Even when an open intent
    /// matched, check the sealed candidates so damage to an indexed record is not a miss.
    pub async fn has_sealed_call_intent(&self, key: &str) -> Result<bool, SessionError> {
        self.ledger.place().has_indexed_call_intent(key).await
    }

    /// Ledger records newest first, including the first that satisfies `stop`.
    pub async fn ledger_tail_until(
        self,
        stop: impl FnMut(&Record) -> bool,
    ) -> Result<Vec<(u64, Record)>, SessionError> {
        self.ledger.suffix(self.open.records, stop, Some).await
    }
}

fn open_call_intents(records: &[(u64, Record)], covers_through: u64) -> impl Iterator<Item = &str> {
    records.iter().filter_map(move |(seq, record)| {
        if *seq > covers_through {
            if let Record::ToolIntent(intent) = record {
                return intent.call_key.as_deref().filter(|id| !id.is_empty());
            }
        }
        None
    })
}

impl<B: SessionBackend> LedgerTail<B> {
    pub fn into_records(self) -> Vec<(u64, Record)> {
        self.records
    }

    /// Take the records while retaining the pinned context for looking up their run starts.
    pub fn take_records(&mut self) -> Vec<(u64, Record)> {
        std::mem::take(&mut self.records)
    }

    pub fn position(&self) -> Position {
        self.ledger.position()
    }

    pub fn cipher(&self) -> Cipher {
        self.ledger.head.cipher()
    }

    pub fn records(&self) -> &[(u64, Record)] {
        &self.records
    }

    /// The original run start, from the validated prefix or the pinned head's sealed id index.
    /// Calls of the same run in one batch need only look it up once.
    pub async fn find_run_start(&mut self, run_id: &str) -> Result<Option<RunStart>, SessionError> {
        if let Some(start) = self.starts.get(run_id) {
            return Ok(Some(start.clone()));
        }
        let start = self.ledger.place().find_indexed_run_start(run_id).await?;
        if let Some(start) = &start {
            self.starts.insert(run_id.to_owned(), start.clone());
        }
        Ok(start)
    }
}

impl<B: SessionBackend> Session<B> {
    /// Ledger records newest first, including the first record for which `stop` returns true.
    /// A retained open-log suffix is visited without cloning the rest of its run. If it is
    /// insufficient, the open log is read at most once, then sealed ledger segments and their
    /// bounded blocks are read newest first. No older segment is fetched after the predicate
    /// succeeds. A transcript record never satisfies the predicate or enters the result.
    pub async fn ledger_tail_until(
        &self,
        mut stop: impl FnMut(&Record) -> bool,
    ) -> Result<Vec<(u64, Record)>, SessionError> {
        self.ledger_tail_until_at(|_, record| stop(record)).await
    }

    /// [`Self::ledger_tail_until`] for a `stop` that also looks at each record's seq.
    pub async fn ledger_tail_until_at(
        &self,
        mut stop: impl FnMut(u64, &Record) -> bool,
    ) -> Result<Vec<(u64, Record)>, SessionError> {
        let (kept, whole) = self.kept.tail();
        let ledger = || {
            kept.iter()
                .rev()
                .filter(|(_, r)| r.stream() == Stream::Ledger)
        };
        let found = ledger().position(|(seq, record)| stop(*seq, record));
        if found.is_none() && (!whole || self.head.ledger_dir.is_some()) {
            // Refused before the run's records are copied: a session's actor gives such a read up
            // to storage, and the copy would hold it up for nothing.
            self.storage_read()?;
        }
        let wanted = found.map_or(usize::MAX, |last| last + 1);
        let mut out: Vec<_> = ledger().take(wanted).cloned().collect();
        if found.is_some() {
            return Ok(out);
        }
        if !whole {
            let first_kept = kept.first().map(|(seq, _)| *seq).unwrap_or(u64::MAX);
            for (seq, record) in self.place().open_log().await?.records.into_iter().rev() {
                if seq >= first_kept || record.stream() != Stream::Ledger {
                    continue;
                }
                let done = stop(seq, &record);
                out.push((seq, record));
                if done {
                    return Ok(out);
                }
            }
        }
        if self.head.ledger_dir.is_some() {
            self.place()
                .sealed_ledger_tail_until(&mut out, stop, Some)
                .await?;
        }
        Ok(out)
    }
}

/// How many sealed blocks a search for a run's start reads while reads come from memory only (see
/// `Session::in_memory`). A plan change taken at a run's start is written right after that start,
/// so its search ends in the first block or the one before it.
const RUN_START_BLOCKS_IN_MEMORY: usize = 4;

impl<B: SessionBackend> Session<B> {
    /// The start of the run the ledger record at `seq` was written in: the nearest run start
    /// before it, with its seq. Read back from `seq`, so it costs what the run wrote until then,
    /// however much the session has written since.
    pub async fn run_start_before(
        &self,
        seq: u64,
    ) -> Result<Option<(u64, RunStart)>, SessionError> {
        // Every run start of the open log is in memory: held by the id index, or kept.
        let (kept, _) = self.kept.tail();
        let kept = kept[..kept.partition_point(|(at, _)| *at < seq)]
            .iter()
            .rev()
            .find_map(|(at, record)| match record {
                Record::RunStart(start) => Some((*at, &**start)),
                _ => None,
            });
        let held = self.open_ids.held_run_start_before(seq);
        let open = kept.into_iter().chain(held).max_by_key(|(at, _)| *at);
        let floor = open.map_or(0, |(at, _)| at);
        // The open log can hold copies of older records a seal carried over, so a start found
        // there is the nearest only if none is sealed after it.
        let sealed = match &self.head.ledger_dir {
            Some(root) if root.last_seq.min(seq.saturating_sub(1)) > floor => {
                Box::pin(self.sealed_run_start_between(floor, seq)).await?
            }
            _ => None,
        };
        Ok(sealed.or_else(|| open.map(|(at, start)| (at, start.clone()))))
    }

    /// The newest sealed run start after `floor` and before `seq`, its blocks read newest first.
    async fn sealed_run_start_between(
        &self,
        floor: u64,
        seq: u64,
    ) -> Result<Option<(u64, RunStart)>, SessionError> {
        let key = self.key.frame_key();
        let pages = Pages {
            backend: &self.backend,
            addr: &self.addr,
            session: self.head.session_id,
            key: &key,
            fanout: crate::directory::FANOUT,
        };
        let mut before = seq;
        let mut read = 0;
        while let Some(cursor) = before.checked_sub(1).filter(|cursor| *cursor > floor) {
            let Some(entry) = pages
                .last_at_or_before(self.head.ledger_dir.as_ref(), cursor)
                .await
                .map_err(SessionError::Directory)?
            else {
                break;
            };
            let segment = self
                .sealed_layout(&entry.object, &key)
                .await?
                .ok_or_else(|| {
                    SessionError::Fold(format!(
                        "the directory names a missing segment {}",
                        entry.object
                    ))
                })?;
            let last = segment.block_for_seq(cursor).map_or(0, |last| last + 1);
            for position in (0..last).rev() {
                if read >= RUN_START_BLOCKS_IN_MEMORY {
                    self.storage_read()?;
                }
                read += 1;
                let block = self
                    .sealed_block(&entry.object, &segment, position, &key)
                    .await?;
                for (at, record) in block.into_iter().rev() {
                    if at <= floor {
                        return Ok(None);
                    }
                    if let Record::RunStart(start) = record {
                        if at <= cursor && entry.keeps(at) {
                            return Ok(Some((at, *start)));
                        }
                    }
                }
            }
            before = entry.first_seq;
        }
        Ok(None)
    }
}

impl<B: SessionBackend> Place<'_, B> {
    async fn sealed_ledger_tail_until(
        &self,
        out: &mut Vec<(u64, Record)>,
        mut stop: impl FnMut(u64, &Record) -> bool,
        mut project: impl FnMut(Record) -> Option<Record>,
    ) -> Result<(), SessionError> {
        let mut seen = out.iter().map(|(seq, _)| *seq).collect();
        self.visit_sealed_ledger_back_from(u64::MAX, &mut seen, |seq, record| {
            let Some(record) = project(record) else {
                return false;
            };
            let done = stop(seq, &record);
            out.push((seq, record));
            done
        })
        .await
    }

    async fn visit_sealed_ledger_back_from(
        &self,
        through: u64,
        seen: &mut std::collections::BTreeSet<u64>,
        mut stop: impl FnMut(u64, Record) -> bool,
    ) -> Result<(), SessionError> {
        let Some(root) = self.head.ledger_dir.as_ref() else {
            return Ok(());
        };
        let key = self.key.frame_key();
        let pages = Pages {
            backend: self.backend,
            addr: self.addr,
            session: self.head.session_id,
            key: &key,
            fanout: crate::directory::FANOUT,
        };
        let mut cursor = root.last_seq.min(through);
        while let Some(entry) = pages
            .last_at_or_before(Some(root), cursor)
            .await
            .map_err(SessionError::Directory)?
        {
            let bytes = self
                .backend
                .get_object(self.addr, &entry.object)
                .await?
                .ok_or_else(|| {
                    SessionError::Fold(format!(
                        "the directory names a missing segment {}",
                        entry.object
                    ))
                })?;
            let segment = Segment::open(&bytes, &key, entry.object.as_bytes())
                .map_err(SessionError::Segment)?;
            for position in (0..segment.index.blocks.len()).rev() {
                if segment.index.blocks[position].first_seq > cursor {
                    continue;
                }
                for (seq, record) in segment
                    .block(position)
                    .map_err(SessionError::Segment)?
                    .into_iter()
                    .rev()
                {
                    if seq > cursor || !entry.keeps(seq) || record.stream() != Stream::Ledger {
                        continue;
                    }
                    // A seal can retain records in the open log; never return one twice.
                    if !seen.insert(seq) {
                        continue;
                    }
                    if stop(seq, record) {
                        return Ok(());
                    }
                }
            }
            let Some(before) = entry.first_seq.checked_sub(1) else {
                break;
            };
            cursor = before;
        }
        Ok(())
    }
}

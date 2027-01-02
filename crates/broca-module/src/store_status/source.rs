//! Read status from a full fold, a transient replay, or position-checked lookup facts.

use std::collections::BTreeMap;
use std::mem::size_of;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use broca_protocol::content::{ContentBlock, Message, ToolOutput};
use broca_session_store::backend::SessionBackend;
use broca_session_store::fold::operations::Operations;
use broca_session_store::head::Head;
use broca_session_store::held::HeldBytes;
use broca_session_store::idindex::IdKind;
use broca_session_store::record::{Placement, Record, Stream};
use broca_session_store::session::{Position, ProjectedLedger, Session, SessionError};

type Records = Vec<(u64, Record)>;

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Lookup {
    Id(IdKind, String),
    Range(u64, u64),
}

const MAX_MEMO_BYTES: usize = 64 * 1024;

pub(crate) struct StatusMemo {
    head: Head,
    operations: Box<Operations>,
    position: Position,
    next_seq: u64,
    records: BTreeMap<Lookup, (usize, Records)>,
    pub(crate) bytes: usize,
}

impl StatusMemo {
    pub(crate) fn keep_previous(&mut self, previous: &Self) {
        for (key, (bytes, records)) in &previous.records {
            if self.bytes + bytes <= MAX_MEMO_BYTES && !self.records.contains_key(key) {
                self.bytes += bytes;
                self.records.insert(key.clone(), (*bytes, records.clone()));
            }
        }
    }
}

enum Data<'a, B: SessionBackend> {
    Session(&'a Session<B>),
    Ledger(&'a ProjectedLedger<B>),
    Memo(&'a StatusMemo),
}

pub(crate) struct StatusSource<'a, B: SessionBackend> {
    data: Data<'a, B>,
    recording: Mutex<Option<Box<StatusMemo>>>,
    unavailable: AtomicBool,
    pub(super) deletion_generation: u64,
    pub(super) forgotten_generation: Option<u64>,
    pub(super) cache: Option<&'a crate::cache::CacheTable>,
}

impl<'a, B: SessionBackend> StatusSource<'a, B> {
    fn new(data: Data<'a, B>) -> Self {
        Self {
            data,
            recording: Mutex::new(None),
            unavailable: AtomicBool::new(false),
            deletion_generation: 0,
            forgotten_generation: None,
            cache: None,
        }
    }

    pub(crate) fn session(session: &'a Session<B>) -> Self {
        Self::new(Data::Session(session))
    }

    pub(crate) fn ledger(ledger: &'a ProjectedLedger<B>) -> Self {
        Self::new(Data::Ledger(ledger)).recording()
    }

    pub(crate) fn memo(memo: &'a StatusMemo) -> Self {
        Self::new(Data::Memo(memo))
    }

    pub(crate) fn with_deletion_generation(mut self, generation: u64) -> Self {
        self.deletion_generation = generation;
        self
    }

    pub(crate) fn with_cache(mut self, cache: Option<&'a crate::cache::CacheTable>) -> Self {
        self.cache = cache;
        self
    }

    pub(super) fn with_forgotten_generation(mut self, forgotten: Option<u64>) -> Self {
        self.forgotten_generation = forgotten;
        self
    }

    pub(crate) fn recording(self) -> Self {
        let bytes = size_of::<StatusMemo>()
            + size_of::<Operations>()
            + self.head().heap_bytes()
            + self.operations().heap_bytes();
        if bytes <= MAX_MEMO_BYTES {
            *self.recording.lock().expect("status lookups") = Some(Box::new(StatusMemo {
                head: self.head().clone(),
                operations: Box::new(self.operations().clone()),
                position: self.position(),
                next_seq: self.next_seq(),
                records: BTreeMap::new(),
                bytes,
            }));
        }
        self
    }

    pub(crate) fn take_memo(&self) -> Option<StatusMemo> {
        (!self.missed())
            .then(|| self.recording.lock().expect("status lookups").take())
            .flatten()
            .filter(|memo| !memo.records.is_empty())
            .map(|memo| *memo)
    }

    pub(crate) fn unavailable(&self) -> SessionError {
        self.unavailable.store(true, Ordering::Relaxed);
        SessionError::NotInMemory
    }

    pub(crate) fn missed(&self) -> bool {
        self.unavailable.load(Ordering::Relaxed)
    }

    pub(crate) fn head(&self) -> &Head {
        match self.data {
            Data::Session(session) => session.head(),
            Data::Ledger(ledger) => ledger.head(),
            Data::Memo(memo) => &memo.head,
        }
    }

    pub(crate) fn operations(&self) -> &Operations {
        match self.data {
            Data::Session(session) => &session.operations,
            Data::Ledger(ledger) => ledger.operations(),
            Data::Memo(memo) => &memo.operations,
        }
    }

    pub(super) fn next_seq(&self) -> u64 {
        match self.data {
            Data::Session(session) => session.next_seq(),
            Data::Ledger(ledger) => ledger.next_seq(),
            Data::Memo(memo) => memo.next_seq,
        }
    }

    /// Whether every record read here is durable: a writer can hold some that aren't yet, and
    /// what a reader finds in the stored session is.
    pub(super) fn durable(&self) -> bool {
        self.full().is_none_or(|session| !session.unsynced())
    }

    pub(super) fn position(&self) -> Position {
        match self.data {
            Data::Session(session) => session.position(),
            Data::Ledger(ledger) => ledger.position(),
            Data::Memo(memo) => memo.position,
        }
    }

    pub(super) fn full(&self) -> Option<&Session<B>> {
        match self.data {
            Data::Session(session) => Some(session),
            _ => None,
        }
    }

    /// The full session, for a read that may take a shorter way than the lookups a memo records:
    /// `None` while this source records them, so that the memo holds every record its own reads
    /// will ask for.
    pub(super) fn unrecorded(&self) -> Option<&Session<B>> {
        self.full()
            .filter(|_| self.recording.lock().expect("status lookups").is_none())
    }

    pub(super) fn kept_run_start(&self, run_id: &str) -> Option<u64> {
        // A memo must do the same ID lookup as its source; do not skip recording the start.
        if self.recording.lock().expect("status lookups").is_some() {
            return None;
        }
        self.full()?.kept_run_start(run_id)
    }

    pub(super) async fn find_id(&self, kind: IdKind, id: &str) -> Result<Records, SessionError> {
        let key = Lookup::Id(kind, id.to_owned());
        let records = match self.data {
            Data::Session(session) => session.find_id(kind, id).await?,
            Data::Ledger(ledger) => ledger.find_id(kind, id).await?,
            Data::Memo(memo) => return self.lookup(memo, &key),
        };
        self.observe(key, &records);
        Ok(records)
    }

    pub(super) async fn records_between(
        &self,
        first: u64,
        last: u64,
        released: bool,
    ) -> Result<Records, SessionError> {
        let key = Lookup::Range(first, last);
        let records = match self.data {
            Data::Session(session) if released => {
                session.records_between_released(first, last).await?
            }
            Data::Session(session) => session.records_between(first, last).await?,
            Data::Ledger(ledger) => ledger.records_between(first, last).await?,
            Data::Memo(memo) => return self.lookup(memo, &key),
        };
        self.observe(key, &records);
        Ok(records)
    }

    fn lookup(&self, memo: &StatusMemo, key: &Lookup) -> Result<Records, SessionError> {
        memo.records
            .get(key)
            .map(|(_, records)| records.clone())
            .ok_or_else(|| self.unavailable())
    }

    fn observe(&self, key: Lookup, records: &[(u64, Record)]) {
        let mut recording = self.recording.lock().expect("status lookups");
        let Some(memo) = recording.as_mut() else {
            return;
        };
        if memo.records.contains_key(&key) {
            return;
        }
        let mut kept = Vec::new();
        let mut bytes = 2 * size_of::<(Lookup, usize, Records)>()
            + match &key {
                Lookup::Id(_, id) => id.capacity(),
                Lookup::Range(..) => 0,
            };
        for (seq, record) in records {
            if let Some(record) = project_record(record.clone()) {
                bytes += 2 * size_of::<(u64, Record)>() + record.heap_bytes();
                if memo.bytes + bytes > MAX_MEMO_BYTES {
                    return;
                }
                kept.push((*seq, record));
            }
        }
        if memo.bytes + bytes <= MAX_MEMO_BYTES {
            memo.bytes += bytes;
            memo.records.insert(key, (bytes, kept));
        }
    }
}

/// Keep transcript placement and tool identity, not the content sent to or from the model.
/// ResultAppend is an exception: legacy receipts match its text to the delivery's recorded text.
pub(crate) fn project_record(mut record: Record) -> Option<Record> {
    let ledger = record.stream() == Stream::Ledger;
    match &mut record {
        Record::Input(input) if input.placement == Placement::Steer => {
            input.message = Arc::new(Message::new(input.message.role, Vec::new()));
        }
        Record::Assistant(assistant) => {
            let calls = assistant
                .message
                .content
                .iter()
                .filter_map(|block| {
                    let ContentBlock::ToolCall(call) = block else {
                        return None;
                    };
                    let mut call = call.clone();
                    call.input = Default::default();
                    call.thought_signature = None;
                    call.provider_state = None;
                    Some(ContentBlock::ToolCall(call))
                })
                .collect();
            assistant.message = Arc::new(Message::new(assistant.message.role, calls));
        }
        Record::ToolReply(reply) => {
            reply.result.output = ToolOutput::Parts { parts: Vec::new() };
        }
        Record::Steer(steer) => steer.input = Vec::new(),
        Record::Delivery(delivery) => delivery.input = Vec::new(),
        Record::QueuedSend(send) => send.input = Vec::new(),
        Record::EntryFacts(_) | Record::ResultAppend(_) => {}
        _ if ledger => {}
        _ => return None,
    }
    Some(record)
}

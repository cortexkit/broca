use broca_session_store::fold::{conversation::Conversation, operations::Operations};
use broca_session_store::idindex::IdKind;
use broca_session_store::record::Record;
use broca_session_store::session::{SessionError, StoredEntry};

use crate::writer::Writer;

/// A storage read, separate from the state held locally by the run. Keeping each page separate
/// gives the session actor a boundary to serve incoming commands during a decision.
pub enum Query {
    Page {
        first: u64,
        last: u64,
    },
    /// The one unpaged read. It normally matches one or two records, but the decision needs
    /// every occurrence to detect an id used more than once.
    Indexed {
        kind: IdKind,
        id: String,
    },
    Ledger(u64),
    Entry(u64),
    Ordinal(String),
    AppliedViewSeq,
}

pub enum Row {
    Records(Vec<(u64, Record)>),
    Record(Option<Box<Record>>),
    Entry(Option<StoredEntry>),
    Number(Option<u64>),
}

#[allow(async_fn_in_trait)]
pub trait Evidence {
    fn conversation(&self) -> &Conversation;
    fn operations(&self) -> &Operations;
    fn next_seq(&self) -> u64;
    async fn read(&self, query: Query) -> Result<Row, SessionError>;
}

impl<W: Writer> Evidence for W {
    fn conversation(&self) -> &Conversation {
        Writer::conversation(self)
    }

    fn operations(&self) -> &Operations {
        Writer::operations(self)
    }

    fn next_seq(&self) -> u64 {
        Writer::next_seq(self)
    }

    async fn read(&self, query: Query) -> Result<Row, SessionError> {
        self.answer_evidence(query).await
    }
}

impl Row {
    pub(super) fn records(self) -> Vec<(u64, Record)> {
        match self {
            Row::Records(records) => records,
            _ => unreachable!("an evidence record range returns records"),
        }
    }

    pub(super) fn record(self) -> Option<Record> {
        match self {
            Row::Record(record) => record.map(|record| *record),
            _ => unreachable!("an evidence record lookup returns a record"),
        }
    }

    pub(super) fn entry(self) -> Option<StoredEntry> {
        match self {
            Row::Entry(entry) => entry,
            _ => unreachable!("an evidence entry lookup returns an entry"),
        }
    }

    pub(super) fn number(self) -> Option<u64> {
        match self {
            Row::Number(number) => number,
            _ => unreachable!("an evidence position lookup returns a number"),
        }
    }
}

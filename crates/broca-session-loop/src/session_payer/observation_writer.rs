use std::sync::{Arc, Mutex};

use broca_protocol::Message;
use broca_session_store::backend::SessionBackend;
use broca_session_store::fold::{conversation::Conversation, operations::Operations};
use broca_session_store::record::{EnrolledEntries, EnrollmentOverlayRef, RunStart, ToolIntent};
use broca_session_store::session::{Carry, EnrollmentOverlay, MovedThrough, Session, StoredEntry};

use crate::payer_confirmation::WriterSnapshot;
use crate::writer::{QueueBoundary, SendRecords};

use super::{Record, SessionError, Writer};

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Call {
    Append(bool),
    Note(u64),
    Snapshot,
}

pub(super) struct Counted<'a, B: SessionBackend> {
    pub session: &'a mut Session<B>,
    pub calls: &'a Mutex<Vec<Call>>,
    pub fail_snapshot: bool,
}

macro_rules! forward {
    ($(async fn $name:ident($self:ident: $receiver:ty $(, $arg:ident: $ty:ty)*) -> $ret:ty;)*) => {
        $(async fn $name($self: $receiver $(, $arg: $ty)*) -> $ret {
            Writer::$name($self.session, $($arg),*).await
        })*
    };
}

impl<B: SessionBackend> Writer for Counted<'_, B> {
    fn account_history(&self) -> broca_session_store::codec::Id128 {
        Writer::account_history(self.session)
    }

    async fn append_with(
        &mut self,
        build: &mut (dyn for<'s> FnMut(&'s Conversation, &'s Operations, u64) -> Vec<Record>
                  + Send),
        barrier: bool,
    ) -> Result<Vec<Record>, SessionError> {
        self.calls.lock().unwrap().push(Call::Append(barrier));
        self.session.append_with(build, barrier).await
    }

    async fn writer_snapshot(&self) -> Result<WriterSnapshot, SessionError> {
        self.calls.lock().unwrap().push(Call::Snapshot);
        if self.fail_snapshot {
            return Err(SessionError::NotInMemory);
        }
        self.session.writer_snapshot().await
    }

    fn record_tool_outcome_watermarks(&self, records: &mut [Record]) -> Result<(), SessionError> {
        self.session.record_tool_outcome_watermarks(records)
    }

    fn conversation(&self) -> &Conversation {
        &self.session.conversation
    }

    fn operations(&self) -> &Operations {
        &self.session.operations
    }

    fn session_id(&self) -> String {
        Writer::session_id(self.session)
    }

    fn retired_tag_floor(&self) -> u64 {
        Writer::retired_tag_floor(self.session)
    }

    fn next_seq(&self) -> u64 {
        self.session.next_seq()
    }

    fn message_id_prefix(&self) -> String {
        self.session.message_id_prefix()
    }

    fn names_selected_turn(&self) -> bool {
        self.session.names_selected_turn()
    }

    fn names_refusal_mode(&self) -> bool {
        self.session.names_refusal_mode()
    }

    fn watch_queue_boundary(&self, submission_ids: &[&str]) -> QueueBoundary {
        self.session.watch_queue_boundary(submission_ids)
    }

    forward! {
        async fn require_cycle_guidance(self: &mut Self) -> Result<(), SessionError>;
        async fn require_persistent_reasoning(self: &mut Self) -> Result<(), SessionError>;
        async fn require_chat_arrival_order(self: &mut Self) -> Result<(), SessionError>;
        async fn append(self: &mut Self, records: &[Record], barrier: bool) -> Result<u64, SessionError>;
        async fn caught_up(self: &mut Self) -> Result<(), SessionError>;
        async fn send_records(self: &mut Self, submission_id: &str) -> Result<SendRecords, SessionError>;
        async fn open_log_records(self: &Self) -> Result<Vec<(u64, Record)>, SessionError>;
        async fn run_start(self: &Self, run_id: &str) -> Result<Option<RunStart>, SessionError>;
        async fn run_starts(self: &Self, run_ids: &[String]) -> Result<Vec<Option<RunStart>>, SessionError>;
        async fn tool_intent(self: &Self, call_key: &str) -> Result<Option<ToolIntent>, SessionError>;
        async fn enrollment(self: &Self) -> Result<Option<EnrollmentOverlay>, SessionError>;
        async fn put_enrollment(self: &mut Self, entries: &EnrolledEntries) -> Result<EnrollmentOverlayRef, SessionError>;
        async fn seal_at_entry(self: &mut Self, ordinal: u64, carry: &Carry<'_>, now_ms: u64) -> Result<(), SessionError>;
        async fn seal_ledger(self: &mut Self, carry: &Carry<'_>, now_ms: u64) -> Result<(), SessionError>;
        async fn entry_by_mid(self: &Self, mid: &str) -> Result<Option<StoredEntry>, SessionError>;
        async fn entry_at(self: &Self, ordinal: u64) -> Result<Option<StoredEntry>, SessionError>;
        async fn moved_through(self: &Self) -> Result<Option<MovedThrough>, SessionError>;
        async fn in_earlier_part(self: &Self, mid: &str) -> Result<bool, SessionError>;
        async fn entries_between(self: &Self, from: u64, through: u64) -> Result<Vec<StoredEntry>, SessionError>;
        async fn window_message_whole(self: &Self, ordinal: u64) -> Result<Arc<Message>, SessionError>;
        async fn release(self: &mut Self, blocks: &[(u64, Vec<usize>)]) -> Result<(), SessionError>;
    }
}

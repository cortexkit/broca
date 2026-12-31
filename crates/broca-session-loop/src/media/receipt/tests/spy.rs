use std::{collections::HashMap, sync::Arc};

use broca_protocol::Message;
use broca_session_store::{
    fold::{conversation::Conversation, operations::Operations},
    record::{EnrolledEntries, EnrollmentOverlayRef, MediaObject, Record, RunStart, ToolIntent},
    session::{Carry, EnrollmentOverlay, NewInputMedia, SessionError, StoredEntry},
};

use crate::writer::Writer;

#[derive(Default)]
pub(super) struct Spy {
    pub(super) batches: Vec<Vec<Record>>,
    pub(super) slots: Vec<NewInputMedia>,
    pub(super) verified: HashMap<String, MediaObject>,
    fail_next: bool,
    next: u64,
}

impl Spy {
    pub(super) fn failing_next_append() -> Self {
        Self {
            fail_next: true,
            ..Self::default()
        }
    }
}

// Checking or accepting a send's batch should not read anything from the writer.
macro_rules! unused {
    () => {};
    (async fn $name:ident($($args:tt)*) -> $ret:ty; $($rest:tt)*) => {
        async fn $name($($args)*) -> $ret { unreachable!() }
        unused! { $($rest)* }
    };
    (fn $name:ident($($args:tt)*) -> $ret:ty; $($rest:tt)*) => {
        fn $name($($args)*) -> $ret { unreachable!() }
        unused! { $($rest)* }
    };
}

impl Writer for Spy {
    fn account_history(&self) -> broca_session_store::codec::Id128 {
        unreachable!("media receipts do not consult account history")
    }

    async fn append(&mut self, records: &[Record], barrier: bool) -> Result<u64, SessionError> {
        assert!(barrier);
        if std::mem::take(&mut self.fail_next) {
            return Err(SessionError::Backend(
                broca_session_store::backend::BackendError::Fenced,
            ));
        }
        let first = self.next;
        self.batches.push(records.to_vec());
        self.next += records.len() as u64;
        Ok(first)
    }

    async fn append_input_media(
        &mut self,
        records: &[Record],
        media: Vec<NewInputMedia>,
        barrier: bool,
    ) -> Result<(u64, Vec<Record>), SessionError> {
        self.slots = media;
        let seq = self.append(records, barrier).await?;
        Ok((seq, self.batches.last().unwrap().clone()))
    }

    async fn append_input_media_with_verified(
        &mut self,
        records: &[Record],
        media: Vec<NewInputMedia>,
        verified: &HashMap<String, MediaObject>,
        barrier: bool,
    ) -> Result<(u64, Vec<Record>), SessionError> {
        self.verified.clone_from(verified);
        self.append_input_media(records, media, barrier).await
    }

    fn next_seq(&self) -> u64 {
        self.next
    }

    fn names_refusal_mode(&self) -> bool {
        false
    }

    unused! {
        async fn require_cycle_guidance(&mut self) -> Result<(), SessionError>;
        async fn require_persistent_reasoning(&mut self) -> Result<(), SessionError>;
        async fn require_chat_arrival_order(&mut self) -> Result<(), SessionError>;
        fn record_tool_outcome_watermarks(&self, _: &mut [Record]) -> Result<(), SessionError>;
        async fn caught_up(&mut self) -> Result<(), SessionError>;
        fn names_selected_turn(&self) -> bool;
        fn watch_queue_boundary(&self, _: &[&str]) -> crate::writer::QueueBoundary;
        async fn send_records(&mut self, _: &str) -> Result<crate::writer::SendRecords, SessionError>;
        async fn append_with(&mut self, _: &mut (dyn for<'s> FnMut(&'s Conversation, &'s Operations, u64) -> Vec<Record> + Send), _: bool) -> Result<Vec<Record>, SessionError>;
        fn conversation(&self) -> &Conversation;
        fn operations(&self) -> &Operations;
        fn retired_tag_floor(&self) -> u64;
        fn session_id(&self) -> String;
        fn message_id_prefix(&self) -> String;
        async fn open_log_records(&self) -> Result<Vec<(u64, Record)>, SessionError>;
        async fn run_start(&self, _: &str) -> Result<Option<RunStart>, SessionError>;
        async fn run_starts(&self, _: &[String]) -> Result<Vec<Option<RunStart>>, SessionError>;
        async fn tool_intent(&self, _: &str) -> Result<Option<ToolIntent>, SessionError>;
        async fn enrollment(&self) -> Result<Option<EnrollmentOverlay>, SessionError>;
        async fn put_enrollment(&mut self, _: &EnrolledEntries) -> Result<EnrollmentOverlayRef, SessionError>;
        async fn seal_at_entry(&mut self, _: u64, _: &Carry<'_>, _: u64) -> Result<(), SessionError>;
        async fn seal_ledger(&mut self, _: &Carry<'_>, _: u64) -> Result<(), SessionError>;
        async fn entry_by_mid(&self, _: &str) -> Result<Option<StoredEntry>, SessionError>;
        async fn entry_at(&self, _: u64) -> Result<Option<StoredEntry>, SessionError>;
        async fn moved_through(&self) -> Result<Option<broca_session_store::session::MovedThrough>, SessionError>;
        async fn in_earlier_part(&self, _: &str) -> Result<bool, SessionError>;
        async fn entries_between(&self, _: u64, _: u64) -> Result<Vec<StoredEntry>, SessionError>;
        async fn window_message_whole(&self, _: u64) -> Result<Arc<Message>, SessionError>;
        async fn release(&mut self, _: &[(u64, Vec<usize>)]) -> Result<(), SessionError>;
    }
}

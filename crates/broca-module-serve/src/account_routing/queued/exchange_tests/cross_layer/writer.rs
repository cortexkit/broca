use super::*;
use broca_session_loop::entries::MessageIds;
use broca_session_loop::writer::{QueueBoundary, SendRecords};
use broca_session_store::{
    fold::conversation::Conversation,
    record::{EnrolledEntries, EnrollmentOverlayRef, RunStart, ToolIntent},
    session::{Carry, EnrollmentOverlay, MovedThrough, StoredEntry},
};

/// Submit the loop's completed batch through either real actor write path. The direct path
/// can use the current folds because this test has no concurrent appender. For a refusal,
/// change only the close after the real builder has placed the inputs and facts.
pub(super) struct StartWriter<'a> {
    actor: &'a mut ActorWriter,
    case: Case,
    pub(super) attempted: Option<(u64, u64)>,
}

impl<'a> StartWriter<'a> {
    pub(super) fn new(actor: &'a mut ActorWriter, case: Case) -> Self {
        Self {
            actor,
            case,
            attempted: None,
        }
    }
}

impl Writer for StartWriter<'_> {
    async fn append_with(
        &mut self,
        build: &mut (dyn for<'s> FnMut(&'s Conversation, &'s Operations, u64) -> Vec<Record>
                  + Send),
        barrier: bool,
    ) -> Result<Vec<Record>, SessionError> {
        let attempted = &mut self.attempted;
        let case = self.case;
        let mut build = |conversation: &Conversation, operations: &Operations, first: u64| {
            let mut records = build(conversation, operations, first);
            assert!(records.iter().any(|r| matches!(r, Record::RunStart(_))));
            assert!(attempted
                .replace((first, first + records.len() as u64 - 1))
                .is_none());
            match (case.terminal, records.last_mut().unwrap()) {
                (true, Record::RunEnd(end)) => {
                    assert_eq!(end.reason, RunFinishReason::Cancelled);
                    if case.change == Change::TerminalRetries {
                        end.retries_used = 1;
                    }
                }
                (false, Record::Pause(pause)) => {
                    assert_eq!(pause.reason, PauseReason::SpendLimit);
                    if case.change == Change::PauseRequest {
                        pause.spend_limit.as_mut().unwrap().request_id = "different-request".into();
                    }
                }
                _ => panic!("the builder did not close the fresh start in one batch"),
            }
            records
        };
        if self.case.held {
            self.actor.append_with(&mut build, barrier).await
        } else {
            self.actor.caught_up().await?;
            let first = self.actor.next_seq();
            let batch = build(self.actor.conversation(), self.actor.operations(), first);
            assert_eq!(self.actor.append(&batch, barrier).await?, first);
            Ok(batch)
        }
    }

    async fn append(&mut self, records: &[Record], barrier: bool) -> Result<u64, SessionError> {
        assert!(
            records.is_empty(),
            "the builder must send only one start batch"
        );
        self.actor.append(records, barrier).await
    }

    fn record_tool_outcome_watermarks(&self, records: &mut [Record]) -> Result<(), SessionError> {
        self.actor.record_tool_outcome_watermarks(records)
    }

    async fn require_cycle_guidance(&mut self) -> Result<(), SessionError> {
        self.actor.require_cycle_guidance().await
    }

    async fn require_persistent_reasoning(&mut self) -> Result<(), SessionError> {
        self.actor.require_persistent_reasoning().await
    }

    async fn require_chat_arrival_order(&mut self) -> Result<(), SessionError> {
        self.actor.require_chat_arrival_order().await
    }

    async fn caught_up(&mut self) -> Result<(), SessionError> {
        self.actor.caught_up().await
    }

    fn names_selected_turn(&self) -> bool {
        self.actor.names_selected_turn()
    }

    fn names_refusal_mode(&self) -> bool {
        self.actor.names_refusal_mode()
    }

    fn watch_queue_boundary(&self, submission_ids: &[&str]) -> QueueBoundary {
        self.actor.watch_queue_boundary(submission_ids)
    }

    async fn send_records(&mut self, submission: &str) -> Result<SendRecords, SessionError> {
        self.actor.send_records(submission).await
    }

    async fn open_log_records(&self) -> Result<Vec<(u64, Record)>, SessionError> {
        self.actor.open_log_records().await
    }

    fn conversation(&self) -> &Conversation {
        self.actor.conversation()
    }

    fn operations(&self) -> &Operations {
        self.actor.operations()
    }

    fn retired_tag_floor(&self) -> u64 {
        self.actor.retired_tag_floor()
    }

    fn session_id(&self) -> String {
        self.actor.session_id()
    }

    fn account_history(&self) -> broca_session_store::codec::Id128 {
        self.actor.account_history()
    }

    fn next_seq(&self) -> u64 {
        self.actor.next_seq()
    }

    fn message_id_prefix(&self) -> String {
        self.actor.message_id_prefix()
    }

    fn message_ids(&self) -> Option<MessageIds> {
        self.actor.message_ids()
    }

    async fn run_start(&self, run: &str) -> Result<Option<RunStart>, SessionError> {
        self.actor.run_start(run).await
    }

    async fn run_starts(&self, runs: &[String]) -> Result<Vec<Option<RunStart>>, SessionError> {
        self.actor.run_starts(runs).await
    }

    async fn tool_intent(&self, key: &str) -> Result<Option<ToolIntent>, SessionError> {
        self.actor.tool_intent(key).await
    }

    async fn enrollment(&self) -> Result<Option<EnrollmentOverlay>, SessionError> {
        self.actor.enrollment().await
    }

    async fn put_enrollment(
        &mut self,
        entries: &EnrolledEntries,
    ) -> Result<EnrollmentOverlayRef, SessionError> {
        self.actor.put_enrollment(entries).await
    }

    async fn seal_at_entry(
        &mut self,
        ordinal: u64,
        carry: &Carry<'_>,
        now: u64,
    ) -> Result<(), SessionError> {
        self.actor.seal_at_entry(ordinal, carry, now).await
    }

    async fn seal_ledger(&mut self, carry: &Carry<'_>, now: u64) -> Result<(), SessionError> {
        self.actor.seal_ledger(carry, now).await
    }

    async fn entry_by_mid(&self, mid: &str) -> Result<Option<StoredEntry>, SessionError> {
        self.actor.entry_by_mid(mid).await
    }

    async fn entry_at(&self, ordinal: u64) -> Result<Option<StoredEntry>, SessionError> {
        self.actor.entry_at(ordinal).await
    }

    async fn moved_through(&self) -> Result<Option<MovedThrough>, SessionError> {
        self.actor.moved_through().await
    }

    async fn in_earlier_part(&self, mid: &str) -> Result<bool, SessionError> {
        self.actor.in_earlier_part(mid).await
    }

    async fn entries_between(
        &self,
        from: u64,
        through: u64,
    ) -> Result<Vec<StoredEntry>, SessionError> {
        self.actor.entries_between(from, through).await
    }

    async fn window_message_whole(&self, ordinal: u64) -> Result<Arc<Message>, SessionError> {
        self.actor.window_message_whole(ordinal).await
    }

    async fn release(&mut self, blocks: &[(u64, Vec<usize>)]) -> Result<(), SessionError> {
        self.actor.release(blocks).await
    }
}

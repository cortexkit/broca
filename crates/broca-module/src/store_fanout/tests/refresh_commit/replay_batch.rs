use super::*;
use broca_session_loop::Writer;
use broca_session_store::{
    fold::{conversation::Conversation, operations::Operations},
    session::{Carry, SessionError, StoredEntry},
};
use tokio::sync::oneshot;

#[tokio::test]
async fn aborting_the_resumed_run_after_enqueue_keeps_the_stamp_before_step_start() {
    let (before, step) = before_step_two().await;
    let Record::StepStart(start) = &step else {
        unreachable!()
    };
    let mut target = session().await;
    target.append(&before, true).await.unwrap();
    target
        .append(
            &[
                Record::SessionRefresh(pending_refresh()),
                step.clone(),
                Record::RefreshApplied(applied_refresh()),
            ],
            true,
        )
        .await
        .unwrap();
    let fanout = fanout(&mut target);
    wait_for_projection(&fanout).await;
    let hold = fanout
        .hold_step_frames(start.run_id.clone(), 2)
        .unwrap()
        .with_durable_stamp(Some(None));
    let mut frames = fanout.publisher.lock().unwrap().ring.subscribe();
    let (mut writer, mut link) = ActorWriter::new(&target, None);
    let run = tokio::spawn(async move {
        writer
            .append_with_frame_hold(&mut |_, _, _| vec![step.clone()], true, Some(hold))
            .await
    });
    let (received, at_append) = oneshot::channel();
    let (unpause, permission) = oneshot::channel();
    let mut paused = PausedBoundary {
        session: &mut target,
        received: Some(received),
        permission,
    };
    tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
        let request = link.next().await.unwrap();
        let owner = link.serve(&mut paused, request);
        let cancel_run = async {
            at_append.await.unwrap();
            run.abort();
            assert!(run.await.unwrap_err().is_cancelled());
            unpause.send(()).unwrap();
        };
        tokio::join!(owner, cancel_run);
    })
    .await
    .expect(
        "the actor received the batch, then the run was cancelled before it published the batch",
    );
    assert_stamp(&mut frames);
    assert_step(&mut frames);
}

struct PausedBoundary<'a> {
    session: &'a mut Session<&'static MemoryBackend>,
    received: Option<oneshot::Sender<()>>,
    permission: oneshot::Receiver<()>,
}

impl Writer for PausedBoundary<'_> {
    async fn hold_step_frames(
        &self,
        run_id: &str,
        step: u64,
        stamp: Option<Option<broca_protocol::RichUiStamp>>,
    ) -> Result<Option<StepFrameHold>, SessionError> {
        self.session.hold_step_frames(run_id, step, stamp).await
    }

    async fn append(&mut self, records: &[Record], barrier: bool) -> Result<u64, SessionError> {
        self.received.take().unwrap().send(()).unwrap();
        (&mut self.permission).await.unwrap();
        self.session.append(records, barrier).await
    }

    async fn append_with(
        &mut self,
        build: &mut (dyn for<'s> FnMut(&'s Conversation, &'s Operations, u64) -> Vec<Record>
                  + Send),
        barrier: bool,
    ) -> Result<Vec<Record>, SessionError> {
        self.session.append_with(build, barrier).await
    }

    async fn caught_up(&mut self) -> Result<(), SessionError> {
        Ok(())
    }
    async fn send_records(&mut self, id: &str) -> Result<Vec<Record>, SessionError> {
        self.session.send_records(id).await
    }
    fn conversation(&self) -> &Conversation {
        &self.session.conversation
    }
    fn operations(&self) -> &Operations {
        &self.session.operations
    }
    fn retired_tag_floor(&self) -> u64 {
        self.session.retired_tag_floor()
    }
    fn session_id(&self) -> String {
        Writer::session_id(self.session)
    }
    fn next_seq(&self) -> u64 {
        self.session.next_seq()
    }
    fn message_id_prefix(&self) -> String {
        Writer::message_id_prefix(self.session)
    }
    async fn open_log_records(&self) -> Result<Vec<(u64, Record)>, SessionError> {
        self.session.open_log_records().await
    }
    async fn run_start(
        &self,
        run_id: &str,
    ) -> Result<Option<broca_session_store::record::RunStart>, SessionError> {
        Writer::run_start(self.session, run_id).await
    }
    async fn tool_intent(
        &self,
        call: &str,
    ) -> Result<Option<broca_session_store::record::ToolIntent>, SessionError> {
        Writer::tool_intent(self.session, call).await
    }
    async fn enrollment(
        &self,
    ) -> Result<Option<broca_session_store::session::EnrollmentOverlay>, SessionError> {
        Writer::enrollment(self.session).await
    }
    async fn put_enrollment(
        &mut self,
        entries: &broca_session_store::record::EnrolledEntries,
    ) -> Result<broca_session_store::record::EnrollmentOverlayRef, SessionError> {
        Writer::put_enrollment(self.session, entries).await
    }
    async fn seal_at_entry(
        &mut self,
        ordinal: u64,
        carry: &Carry<'_>,
        now: u64,
    ) -> Result<(), SessionError> {
        Writer::seal_at_entry(self.session, ordinal, carry, now).await
    }
    async fn seal_ledger(&mut self, carry: &Carry<'_>, now: u64) -> Result<(), SessionError> {
        self.session.seal_ledger(carry, now).await
    }
    async fn entry_by_mid(&self, mid: &str) -> Result<Option<StoredEntry>, SessionError> {
        self.session.entry_by_mid(mid).await
    }
    async fn entry_at(&self, ordinal: u64) -> Result<Option<StoredEntry>, SessionError> {
        self.session.entry_at(ordinal).await
    }
    async fn moved_through(&self) -> Result<Option<(String, u64)>, SessionError> {
        self.session.moved_through().await
    }
    async fn window_message_whole(
        &self,
        ordinal: u64,
    ) -> Result<Arc<broca_protocol::Message>, SessionError> {
        Writer::window_message_whole(self.session, ordinal).await
    }
    async fn release(&mut self, blocks: &[(u64, Vec<usize>)]) -> Result<(), SessionError> {
        Writer::release(self.session, blocks).await
    }
}

use super::{deployment, hold_bash, loop_failed, reload, run_batch_with_parts, steer, triple};
use super::{MemoryBackend, MemoryParts, Session, Withdrawals, Writer, ADDR};
use async_trait::async_trait;
use broca_core::tool_plane::{BatchCtx, DispatchResult, ProviderHeldLifecycle, ProviderHeldReply};
use broca_protocol::caller::PauseReason;
use broca_protocol::content::{Role, ToolCall};
use broca_protocol::{RunFinishReason, Usage};
use broca_records::floor::SPEND_RESUME_FEATURE;
use broca_session_store::backend::{BackendError, LocalBackend, SessionAddr, SessionBackend};
use broca_session_store::fold::conversation::Conversation;
use broca_session_store::fold::operations::Operations;
use broca_session_store::record::{
    EnrolledEntries, EnrollmentOverlayRef, Pause, Record, Resumed, RunStart, StepRefused,
    ToolIntent,
};
use broca_session_store::session::{
    Carry, EnrollmentOverlay, MovedThrough, OpenCallRecords, SessionError, StoredEntry,
};

use crate::run::{
    end_restart_resume_refused, end_run_with_error_and_interrupt_reason, open_run_facts,
};

mod before_append;

const RUN: &str = "early";
const REFUSED_AT: u64 = 1_800_000_000_002;
const END_AT: u64 = REFUSED_AT + 1;

struct Append {
    barrier: bool,
    first: u64,
    records: Vec<Record>,
}

struct RecordingWriter<'a, 'b> {
    session: &'a mut Session<&'b MemoryBackend>,
    appends: Vec<Append>,
    refuse_end: bool,
    marks_spend_resumes: bool,
}

impl Writer for RecordingWriter<'_, '_> {
    fn account_history(&self) -> broca_session_store::codec::Id128 {
        Writer::account_history(self.session)
    }

    fn marks_spend_resumes(&self) -> bool {
        self.marks_spend_resumes
    }

    async fn require_cycle_guidance(&mut self) -> Result<(), SessionError> {
        Writer::require_cycle_guidance(self.session).await
    }

    async fn require_persistent_reasoning(&mut self) -> Result<(), SessionError> {
        Writer::require_persistent_reasoning(self.session).await
    }

    async fn require_chat_arrival_order(&mut self) -> Result<(), SessionError> {
        Writer::require_chat_arrival_order(self.session).await
    }

    fn record_tool_outcome_watermarks(&self, records: &mut [Record]) -> Result<(), SessionError> {
        Writer::record_tool_outcome_watermarks(self.session, records)
    }

    async fn rejected_before_append(
        &mut self,
        records: &[Record],
        barrier: bool,
        error: SessionError,
    ) -> SessionError {
        self.appends.push(Append {
            barrier,
            first: self.session.next_seq(),
            records: records.to_vec(),
        });
        error
    }

    async fn append(&mut self, _: &[Record], _: bool) -> Result<u64, SessionError> {
        panic!("the close-out must be built at the writer's actual position");
    }

    async fn append_with(
        &mut self,
        build: &mut (dyn for<'s> FnMut(&'s Conversation, &'s Operations, u64) -> Vec<Record>
                  + Send),
        barrier: bool,
    ) -> Result<Vec<Record>, SessionError> {
        let mut refused = false;
        let records = Writer::append_with(
            self.session,
            &mut |conversation, operations, first| {
                let records = build(conversation, operations, first);
                refused = self.refuse_end
                    && records
                        .iter()
                        .any(|record| matches!(record, Record::RunEnd(_)));
                self.appends.push(Append {
                    barrier,
                    first,
                    records: records.clone(),
                });
                if refused {
                    Vec::new()
                } else {
                    records
                }
            },
            barrier,
        )
        .await?;
        if refused {
            return Err(SessionError::Backend(BackendError::Io(
                std::io::Error::other("terminal append refused"),
            )));
        }
        Ok(records)
    }

    fn conversation(&self) -> &Conversation {
        Writer::conversation(self.session)
    }

    fn operations(&self) -> &Operations {
        Writer::operations(self.session)
    }

    fn next_seq(&self) -> u64 {
        // Simulate a writer snapshot lagging the session by one record.
        self.session.next_seq() - 1
    }

    fn session_id(&self) -> String {
        Writer::session_id(self.session)
    }

    fn message_id_prefix(&self) -> String {
        Writer::message_id_prefix(self.session)
    }

    fn retired_tag_floor(&self) -> u64 {
        Writer::retired_tag_floor(self.session)
    }

    async fn open_log_records(&self) -> Result<Vec<(u64, Record)>, SessionError> {
        self.session.open_log_records().await
    }

    async fn open_call_records(&self) -> Result<OpenCallRecords, SessionError> {
        Writer::open_call_records(self.session).await
    }

    async fn tool_intent(&self, key: &str) -> Result<Option<ToolIntent>, SessionError> {
        Writer::tool_intent(self.session, key).await
    }

    async fn run_start(&self, run: &str) -> Result<Option<RunStart>, SessionError> {
        Writer::run_start(self.session, run).await
    }

    async fn run_starts(&self, runs: &[String]) -> Result<Vec<Option<RunStart>>, SessionError> {
        Writer::run_starts(self.session, runs).await
    }

    async fn enrollment(&self) -> Result<Option<EnrollmentOverlay>, SessionError> {
        Writer::enrollment(self.session).await
    }

    async fn put_enrollment(
        &mut self,
        entries: &EnrolledEntries,
    ) -> Result<EnrollmentOverlayRef, SessionError> {
        Writer::put_enrollment(self.session, entries).await
    }

    async fn seal_at_entry(
        &mut self,
        ordinal: u64,
        carry: &Carry<'_>,
        now_ms: u64,
    ) -> Result<(), SessionError> {
        Writer::seal_at_entry(self.session, ordinal, carry, now_ms).await
    }

    async fn seal_ledger(&mut self, carry: &Carry<'_>, now_ms: u64) -> Result<(), SessionError> {
        Writer::seal_ledger(self.session, carry, now_ms).await
    }

    async fn entry_by_mid(&self, mid: &str) -> Result<Option<StoredEntry>, SessionError> {
        Writer::entry_by_mid(self.session, mid).await
    }

    async fn entry_at(&self, ordinal: u64) -> Result<Option<StoredEntry>, SessionError> {
        Writer::entry_at(self.session, ordinal).await
    }

    async fn moved_through(&self) -> Result<Option<MovedThrough>, SessionError> {
        Writer::moved_through(self.session).await
    }

    async fn in_earlier_part(&self, mid: &str) -> Result<bool, SessionError> {
        Writer::in_earlier_part(self.session, mid).await
    }

    async fn entries_between(
        &self,
        from: u64,
        through: u64,
    ) -> Result<Vec<StoredEntry>, SessionError> {
        Writer::entries_between(self.session, from, through).await
    }

    async fn window_message_whole(
        &self,
        ordinal: u64,
    ) -> Result<std::sync::Arc<broca_protocol::Message>, SessionError> {
        Writer::window_message_whole(self.session, ordinal).await
    }

    async fn caught_up(&mut self) -> Result<(), SessionError> {
        panic!("close-out must not catch up through the writer");
    }

    fn names_selected_turn(&self) -> bool {
        self.session.names_selected_turn()
    }

    fn names_refusal_mode(&self) -> bool {
        self.session.names_refusal_mode()
    }

    fn watch_queue_boundary(&self, _: &[&str]) -> crate::writer::QueueBoundary {
        panic!("close-out must not watch the queue")
    }

    async fn send_records(&mut self, _: &str) -> Result<crate::writer::SendRecords, SessionError> {
        panic!("close-out must not load a send");
    }

    async fn release(&mut self, _: &[(u64, Vec<usize>)]) -> Result<(), SessionError> {
        panic!("close-out must not release entries");
    }
}

async fn paused_open_turn() -> (
    &'static MemoryBackend,
    Session<&'static MemoryBackend>,
    MemoryParts,
) {
    open_turn_paused_for(PauseReason::Restart).await
}

async fn open_turn_paused_for(
    reason: PauseReason,
) -> (
    &'static MemoryBackend,
    Session<&'static MemoryBackend>,
    MemoryParts,
) {
    let (backend, parts) = run_batch_with_parts(true).await;
    let mut session = reload(backend).await;
    hold_bash(&mut session).await;
    let spend_limit = (reason == PauseReason::SpendLimit).then(|| {
        let refusal_seq = session.next_seq() + 1;
        serde_json::from_value(serde_json::json!({
            "detail": {
                "limit": {"scope": "project", "id": "synthetic", "period": "day",
                    "limit_nanos": 20, "spent_nanos": 19, "resets_at_ms": END_AT + 100},
                "card_id": "synthetic-card"
            },
            "request_id": "synthetic-continuation",
            "question": {"kind": "routing_continuation", "wall_attempt_seq": refusal_seq}
        }))
        .unwrap()
    });
    session
        .append(
            &[
                steer(),
                Record::StepRefused(StepRefused {
                    run_id: RUN.into(),
                    step_id: 2,
                    usage: Usage::default(),
                    served_model: None,
                    usage_iterations: None,
                    discarded_blocks: 1,
                    schedule: serde_json::Value::Null,
                    ts_ms: Some(REFUSED_AT),
                    by_model: Vec::new(),
                    category: Some("fixture".into()),
                    credited: Some(true),
                }),
                Record::Pause(Pause {
                    run_id: RUN.into(),
                    reason,
                    ts_ms: Some(REFUSED_AT),
                    error: None,
                    account_limit: None,
                    spend_limit,
                    unsettled: None,
                    routing_admission: None,
                }),
            ],
            true,
        )
        .await
        .unwrap();
    assert!(!session.operations.run_going);
    assert_eq!(
        session.operations.pending_refusal_time,
        Some((2, REFUSED_AT))
    );
    (backend, session, parts)
}

// The old first append: it records a resume of the open turn (one model step and one answered
// call, with the other call still held) without yet syncing or closing it.
async fn record_resume(session: &mut Session<&MemoryBackend>, parts: &MemoryParts) {
    let facts = open_run_facts(session, parts).await.unwrap();
    facts
        .placed(session)
        .append_with(
            &mut |conversation, _, first| {
                vec![Record::Resumed(Resumed {
                    run_id: RUN.into(),
                    resumed_from_seq: first - 1,
                    messages: conversation.messages.len() as u64,
                    model_steps: 1,
                    tool_results: 1,
                    redone: Vec::new(),
                    indeterminate: Vec::new(),
                    terminal_batch: None,
                })]
            },
            false,
        )
        .await
        .unwrap();
    assert!(session.unsynced());
    assert!(session.operations.run_going);
    assert_eq!(session.operations.pending_refusal_time, None);
}

async fn terminal_records<B: SessionBackend>(
    session: &Session<B>,
    first: u64,
) -> Vec<(u64, Record)> {
    session
        .open_log_records()
        .await
        .unwrap()
        .into_iter()
        .filter(|(seq, _)| *seq >= first)
        .collect()
}

#[tokio::test]
async fn restart_close_out_is_one_synced_batch_with_the_same_facts_as_two_appends() {
    let (backend, _, parts) = paused_open_turn().await;
    let snapshot = backend.snapshot();
    // Both paths start with the same physical session identity and WriterOpened position.
    let mut reference = Session::load(
        &snapshot,
        SessionAddr(ADDR.into()),
        &triple(),
        &deployment(),
    )
    .await
    .unwrap();
    let mut session = reload(backend).await;
    let first = session.next_seq();
    assert_eq!(reference.next_seq(), first);
    record_resume(&mut reference, &parts).await;
    let facts = open_run_facts(&reference, &parts).await.unwrap();
    end_run_with_error_and_interrupt_reason(
        &mut reference,
        Some(facts),
        RUN,
        RunFinishReason::Interrupted,
        &loop_failed(),
        END_AT,
        Some("runner_crash".into()),
        None,
    )
    .await
    .unwrap();

    let facts = open_run_facts(&session, &parts).await.unwrap();
    let mut writer = RecordingWriter {
        session: &mut session,
        appends: Vec::new(),
        refuse_end: false,
        marks_spend_resumes: false,
    };
    end_restart_resume_refused(
        &mut writer,
        Some(facts),
        RUN,
        &loop_failed(),
        END_AT,
        true,
        None,
    )
    .await
    .unwrap();
    assert_eq!(
        writer.appends.len(),
        1,
        "restart close-out must make one append"
    );
    let append = &writer.appends[0];
    assert!(append.barrier);
    assert_eq!(append.first, first);
    assert!(
        matches!(append.records.first(), Some(Record::Resumed(resumed))
        if resumed.resumed_from_seq == first - 1)
    );

    let actual = terminal_records(&session, first).await;
    let expected = terminal_records(&reference, first).await;
    assert_eq!(actual.len(), expected.len());
    for ((seq, actual), (expected_seq, mut expected)) in actual.iter().zip(expected) {
        assert_eq!(*seq, expected_seq);
        match (actual, &mut expected) {
            (Record::EntryFacts(actual), Record::EntryFacts(expected))
                if !actual.native && !expected.native =>
            {
                // Reopening each writer picked a fresh generation for the copied message's ID.
                assert!(actual.mid == format!("{}.{seq}", session.message_id_prefix()));
                assert!(expected.mid == format!("{}.{seq}", reference.message_id_prefix()));
                std::sync::Arc::make_mut(expected)
                    .mid
                    .clone_from(&actual.mid);
            }
            _ => {}
        }
        assert!(
            *actual == expected,
            "close-out record at sequence {seq} differs"
        );
    }
    let index_of = |predicate: fn(&Record) -> bool| {
        actual
            .iter()
            .position(|(_, record)| predicate(record))
            .expect("close-out record")
    };
    let reply = index_of(|record| matches!(record, Record::ToolReply(_)));
    let outcome = index_of(|record| matches!(record, Record::ToolOutcome(_)));
    let batch_end = index_of(|record| matches!(record, Record::BatchEnd(_)));
    let placed =
        index_of(|record| matches!(record, Record::Input(input) if input.receipt_seq.is_some()));
    let end = index_of(|record| matches!(record, Record::RunEnd(_)));
    assert!(
        0 < reply && reply < outcome && outcome < batch_end && batch_end < placed && placed < end
    );
    assert!(actual
        .iter()
        .any(|(_, record)| matches!(record, Record::TurnFacts(_))));
    let entries = session.entries(1, usize::MAX).await.unwrap();
    assert!(entries.iter().any(|entry| entry.message.role == Role::Tool));
    assert!(entries.iter().all(|entry| entry.state.facts.is_some()));

    assert!(!session.unsynced());
    assert!(!session.operations.run_going);
    assert_eq!(session.operations.run_going, reference.operations.run_going);
    assert_eq!(session.operations.pending_refusal_time, None);
    assert_eq!(
        session.operations.pending_refusal_time,
        reference.operations.pending_refusal_time
    );
    assert_eq!(
        session.operations.run.as_ref().unwrap().finished,
        Some(RunFinishReason::Interrupted)
    );
}

struct CheckSyncedWithdrawal<'a> {
    backend: &'a MemoryBackend,
    calls: Withdrawals,
}

#[async_trait]
impl ProviderHeldLifecycle for CheckSyncedWithdrawal<'_> {
    async fn wait(&self, _: &BatchCtx, _: &ToolCall, _: &ProviderHeldReply) -> DispatchResult {
        panic!("a restart close-out does not wait for held results");
    }

    async fn withdraw_held(&self, reply: &ProviderHeldReply) -> Result<(), String> {
        let durable = Session::view(
            self.backend.power_loss(),
            SessionAddr(ADDR.into()),
            &triple(),
            &deployment(),
        )
        .await
        .unwrap();
        assert_eq!(
            durable.operations.run.as_ref().unwrap().finished,
            Some(RunFinishReason::Interrupted)
        );
        self.calls.withdraw_held(reply).await
    }
}

fn resume_and_end_count(records: &[(u64, Record)]) -> (usize, usize) {
    let resumes = records
        .iter()
        .filter(|(_, record)| matches!(record, Record::Resumed(resumed) if resumed.run_id == RUN))
        .count();
    let ends = records
        .iter()
        .filter(|(_, record)| matches!(record, Record::RunEnd(end) if end.run_id == RUN))
        .count();
    (resumes, ends)
}

#[tokio::test]
async fn restart_close_out_refusal_leaves_no_prefix_and_retry_keeps_the_resume_choice() {
    for (synthetic_resume, pause, opt_in) in [
        (true, PauseReason::Restart, true),
        (false, PauseReason::Restart, true),
        (true, PauseReason::SpendLimit, false),
        (true, PauseReason::SpendLimit, true),
    ] {
        let expected = (pause == PauseReason::SpendLimit && opt_in).then_some(true);
        let (backend, mut session, parts) = open_turn_paused_for(pause).await;
        if !synthetic_resume {
            // The caller already recorded its resume; closing the run must not replace it.
            record_resume(&mut session, &parts).await;
        }
        let first = session.next_seq();
        let (log, len) = session.open_log();
        let addr = SessionAddr(ADDR.into());
        let before = backend.read_log(&addr, &log, 0..len).await.unwrap();
        let lifecycle = CheckSyncedWithdrawal {
            backend,
            calls: Withdrawals::default(),
        };
        let mut writer = RecordingWriter {
            session: &mut session,
            appends: Vec::new(),
            refuse_end: true,
            marks_spend_resumes: opt_in,
        };
        let error = loop_failed();
        let facts = open_run_facts(&writer, &parts).await.unwrap();
        let refused = end_restart_resume_refused(
            &mut writer,
            Some(facts),
            RUN,
            &error,
            END_AT,
            synthetic_resume,
            Some(&lifecycle),
        )
        .await;
        assert!(
            matches!(
                &refused,
                Err(crate::LoopError::Session(SessionError::Backend(
                    BackendError::Io(error)
                ))) if error.to_string() == "terminal append refused"
            ),
            "{pause:?}, resume={synthetic_resume}, opt-in={opt_in}: {refused:?}"
        );
        assert_eq!(
            writer.session.open_log(),
            (log, len),
            "refusal writes no prefix"
        );
        assert_eq!(backend.log_end(&addr, &log).await.unwrap(), len);
        assert_eq!(backend.read_log(&addr, &log, 0..len).await.unwrap(), before);
        assert_eq!(writer.session.next_seq(), first);
        assert!(!writer.session.poisoned());
        assert!(lifecycle.calls.0.lock().unwrap().is_empty());
        assert!(!writer
            .session
            .head()
            .features
            .iter()
            .any(|name| name == SPEND_RESUME_FEATURE));
        assert_eq!(writer.appends.len(), 1, "the refused closure ran once");
        let refused_append = writer.appends.pop().unwrap();
        assert!(refused_append.barrier);
        assert_eq!(refused_append.first, first);
        if synthetic_resume {
            assert!(
                matches!(refused_append.records.first(), Some(Record::Resumed(resumed))
                if resumed.resumed_from_seq == first - 1 && resumed.terminal_batch == expected)
            );
        }

        writer.refuse_end = false;
        let facts = open_run_facts(&writer, &parts).await.unwrap();
        end_restart_resume_refused(
            &mut writer,
            Some(facts),
            RUN,
            &error,
            END_AT,
            synthetic_resume,
            Some(&lifecycle),
        )
        .await
        .unwrap();
        assert_eq!(writer.appends.len(), 1);
        assert!(writer.appends[0].barrier);
        assert_eq!(writer.appends[0].first, first);
        assert_eq!(writer.appends[0].records, refused_append.records);
        assert_eq!(*lifecycle.calls.0.lock().unwrap(), ["bash-1"]);
        assert_eq!(
            session
                .head()
                .features
                .iter()
                .any(|name| name == SPEND_RESUME_FEATURE),
            expected.is_some()
        );
        if synthetic_resume {
            assert!(
                matches!(session.ledger_record(first).await.unwrap(), Some(Record::Resumed(resumed))
                if resumed.resumed_from_seq == first - 1 && resumed.terminal_batch == expected)
            );
        }
        assert_eq!(
            resume_and_end_count(&terminal_records(&session, first).await),
            (usize::from(synthetic_resume), 1)
        );
        assert_eq!(
            resume_and_end_count(&session.open_log_records().await.unwrap()),
            (1, 1)
        );
    }
}

#[tokio::test]
async fn restart_close_out_file_has_no_partial_batch_at_any_byte_cut() {
    let (memory, prefix, parts) = paused_open_turn().await;
    let dir = broca_test_support::scratch_root().join("restart-close-out-cuts");
    let local = LocalBackend::new(&dir);
    let addr = SessionAddr(ADDR.into());
    let (id, len) = prefix.open_log();
    let (head, version) = memory.read_head(&addr).await.unwrap().unwrap();
    let bytes = memory.read_log(&addr, &id, 0..len).await.unwrap();
    // Install the test session's prefix without changing its physical session ID or call keys.
    local.write_head(&addr, &head, None, version).await.unwrap();
    local.create_log(&addr, &id, version).await.unwrap();
    local
        .append_log(&addr, &id, &bytes, 0, version, true)
        .await
        .unwrap();
    let mut session = Session::load(local, addr.clone(), &triple(), &deployment())
        .await
        .unwrap();
    let first = session.next_seq();
    let (log, start) = session.open_log();
    let facts = open_run_facts(&session, &parts).await.unwrap();
    end_restart_resume_refused(
        &mut session,
        Some(facts),
        RUN,
        &loop_failed(),
        END_AT,
        true,
        None,
    )
    .await
    .unwrap();
    let (written_log, end) = session.open_log();
    assert_eq!(log, written_log);
    assert!(start < end);
    let complete = terminal_records(&session, first).await;
    assert_eq!(resume_and_end_count(&complete), (1, 1));
    drop(session);

    let path = dir
        .join("logs")
        .join(&addr.0)
        .join(broca_session_store::codec::hex(&log.0));
    let file = std::fs::OpenOptions::new().write(true).open(path).unwrap();
    assert_eq!(file.metadata().unwrap().len(), end);
    for cut in (start..=end).rev() {
        file.set_len(cut).unwrap();
        // The read-only reopen runs the session's log reader without changing the next cut.
        let recovered = Session::view(
            LocalBackend::new(&dir),
            addr.clone(),
            &triple(),
            &deployment(),
        )
        .await
        .unwrap();
        let expected = if cut == end { complete.as_slice() } else { &[] };
        assert_eq!(
            terminal_records(&recovered, first).await,
            expected,
            "cut at byte {} of {}",
            cut - start,
            end - start
        );
    }
    drop(file);
    broca_test_support::remove_rig_dir(dir);
}

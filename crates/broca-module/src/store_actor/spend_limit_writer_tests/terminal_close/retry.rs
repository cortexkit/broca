use super::*;
use broca_records::record::RunCancelAt;
use std::time::Duration;

#[path = "retry_held.rs"]
mod held;

async fn stop(fixture: &mut Fixture) {
    let (reply, result) = oneshot::channel();
    fixture
        .actor
        .handle(LineageCmd::Cancel {
            run_id: RunId(RUN.into()),
            at: RunCancelAt::Now,
            reply,
        })
        .await;
    assert_eq!(result.await.unwrap(), CancelOutcome::Ack);
}

/// The run's result as an app reads it. While the end of a stopped run waits for its next try,
/// the answer is the run as the log has it, not a refusal.
async fn read_result(fixture: &mut Fixture) -> broca_wire::RunResultResponse {
    use crate::store_reads::{StoreReadOutcome, StoreReadReply, StoreReadRequest};
    let request = StoreReadRequest::RunResult(RunId(RUN.into()));
    let StoreReadOutcome::Served(reply) = fixture.actor.store_read(&request).await else {
        panic!("a run whose end waits for its next try can be read")
    };
    let StoreReadReply::RunResult(Ok(result)) = *reply else {
        panic!("expected a run result")
    };
    result
}

pub(super) fn saved_end(records: &[(u64, Record)]) -> (u64, &RunEnd) {
    let mut ends = records.iter().filter_map(|(seq, record)| match record {
        Record::RunEnd(end) if end.run_id == RUN => Some((*seq, end)),
        _ => None,
    });
    let end = ends.next().expect("the original run ended");
    assert!(ends.next().is_none());
    end
}

fn saved_cancels(records: &[(u64, Record)]) -> usize {
    records
        .iter()
        .filter(
            |(_, record)| matches!(record, Record::CancelRequest(cancel) if cancel.run_id == RUN),
        )
        .count()
}

async fn next_send(cards: &mut Cards) -> Withdrawal {
    broca_test_support::wait_for(
        "the owed spending withdrawal",
        cards.sent.recv(),
        String::new,
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn spending_terminal_retry_reopened_stop_cannot_claim_a_late_approval() {
    let mut fixture = Fixture::new("reopened-retry-stop", Lane::Api, pending()).await;
    let mut cards = Cards::install(&fixture, false).await;
    fixture.start().await;
    let mut fixture = fixture.reopen().await;
    let budget = fixture.executor.budget.clone();
    let requests = budget.requests.lock().unwrap().len();
    assert_eq!(requests, 2);
    budget
        .release_lookups
        .lock()
        .unwrap()
        .push_back(BudgetReply::answer(Verdict::allow_with_hold(
            "later-grant",
            RESET + 600_000,
        )));
    let before = fixture.actor.session.next_seq();
    let sends = fixture.count_sends();
    stop(&mut fixture).await;
    fixture.actor.run_current_to_end().await;
    assert_eq!(
        fixture.actor.terminal_spending.outcome(RUN),
        Some(Outcome::Refused(Class::Transient))
    );
    assert!(fixture.actor.terminal_retry_at().is_some());
    stop(&mut fixture).await;
    // Let the original spending timer fall due before local cleanup is possible.
    fixture.tick(RESET + 100_000).await;
    assert_eq!(fixture.actor.session.next_seq(), before + 1);
    cards.check_empty().await;
    cards.controller.startup_barrier().await.unwrap();
    let (stop_cards, driver) = cards.driver();
    fixture.actor.retry_terminal().await;
    fixture.actor.run_current_to_end().await;
    cards.check_send(&fixture, &format!("{RUN}:step-1")).await;
    let records = fixture.actor.session.records_from(before).await.unwrap();
    assert_eq!(saved_cancels(&records), 1);
    assert_eq!(saved_end(&records).1.reason, RunFinishReason::Cancelled);
    assert!(fixture.actor.terminal_retry_at().is_none());
    fixture
        .actor
        .release_finished_budget(&RunId(RUN.into()))
        .await;
    assert_eq!(fixture.count_sends(), sends);
    assert_eq!(budget.requests.lock().unwrap().len(), requests);
    assert_eq!(budget.release_lookups.lock().unwrap().len(), 1);
    assert!(budget.released.lock().unwrap().is_empty());
    stop_cards.cancel();
    driver.await.unwrap();
}

#[tokio::test]
async fn spending_terminal_retry_recovers_a_real_stop_after_database_contention() {
    let mut fixture = Fixture::new("stop-sqlite-retry", Lane::Api, pending()).await;
    let billing = Arc::new(broca_store::SqliteStore::open_in_memory().unwrap());
    fixture.actor.billing = Some(crate::store_billing::StoreBilling {
        index: billing.clone(),
    });
    fixture.start().await;
    let mut cards = Cards::install(&fixture, true).await;
    let (stop_cards, driver) = cards.driver();
    let before = fixture.actor.session.next_seq();
    let jobs = fixture.executor.dispatched_jobs.load(Ordering::SeqCst);
    let model_sends = fixture.count_sends();
    let contender = rusqlite::Connection::open(&cards.db).unwrap();
    contender.execute_batch("BEGIN IMMEDIATE").unwrap();
    stop(&mut fixture).await;
    assert_eq!(
        saved_cancels(&fixture.actor.session.records_from(before).await.unwrap()),
        1
    );
    fixture.actor.run_current_to_end().await;
    assert_eq!(fixture.actor.session.next_seq(), before + 1);
    assert_eq!(
        fixture.actor.terminal_spending.outcome(RUN),
        Some(Outcome::Refused(Class::Transient))
    );
    assert!(fixture.executor.budget.released.lock().unwrap().is_empty());
    assert_eq!(billing.high_water(), 0);
    assert_eq!(read_result(&mut fixture).await.state, "paused");
    assert_eq!(fixture.actor.session.next_seq(), before + 1);
    contender.execute_batch("ROLLBACK").unwrap();
    drop(contender);

    // Neither a second Stop nor a wake is needed to make progress. In particular neither
    // the one-shot close nor the idle deadline may unload the actor while it waits.
    fixture.actor.close_when_idle = true;
    assert!(!fixture.actor.closes_now().await);
    let (commands, inbox) = mpsc::unbounded_channel();
    let served = tokio::spawn(fixture.actor.serve_idle(inbox, Duration::from_millis(100)));
    let sent = next_send(&mut cards).await;
    broca_test_support::wait_until(
        "one release and one export for the retried terminal",
        || async {
            let releases = fixture.executor.budget.released.lock().unwrap().len();
            let exports = billing.read_export_page(None, 100).unwrap().facts.len();
            (releases == 1 && exports == 1)
                .then_some(())
                .ok_or_else(|| format!("releases={releases}, exports={exports}"))
        },
    )
    .await;
    drop(commands);
    let session = served.await.unwrap();
    let records = session.records_from(before).await.unwrap();
    let (seq, end) = saved_end(&records);
    assert_eq!(end.reason, RunFinishReason::Cancelled);
    assert_eq!(
        sent.end(),
        End::Run {
            terminal_sequence: seq
        }
    );
    assert_eq!(sent.request_id(), format!("{RUN}:step-1"));
    assert_eq!(saved_cancels(&records), 1);
    assert_eq!(
        records
            .iter()
            .filter(|(_, r)| matches!(r, Record::Billed(b) if b.run_id == RUN))
            .count(),
        1
    );
    assert_eq!(
        fixture.executor.dispatched_jobs.load(Ordering::SeqCst),
        jobs + 1
    );
    assert_eq!(fixture.executor.rechecks.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.executor.requests.lock().unwrap().len(), model_sends);
    assert!(cards.rows(State::Prepared).await.is_empty());
    assert_eq!(cards.rows(State::Ready).await.len(), 1);
    assert!(cards.sent.try_recv().is_err());
    stop_cards.cancel();
    driver.await.unwrap();
}

fn assert_same_terminal(saved: &RunEnd, original: &RunEnd) {
    assert_eq!(saved.reason, original.reason);
    assert_eq!(saved.interrupt_reason, original.interrupt_reason);
    assert_eq!(saved.error, original.error);
}

#[tokio::test]
async fn spending_terminal_retry_reopens_the_exact_retained_pause_and_uses_the_new_position() {
    let mut fixture = Fixture::new("retry-retained", Lane::AccountLimit, pending()).await;
    fixture.start().await;
    let mut cards = Cards::install(&fixture, true).await;
    let before = fixture.actor.session.next_seq();
    let supplied_pause = pause();
    let supplied_end = end();
    fixture.backend.fail_once(0); // Fail the spend pause's head update, before the log write.
    account_wake(
        &mut fixture,
        vec![
            Record::Pause(supplied_pause.clone()),
            Record::RunEnd(supplied_end.clone()),
        ],
    )
    .await;
    assert_eq!(
        fixture.actor.terminal_spending.outcome(RUN),
        Some(Outcome::NotWritten(Class::Transient))
    );
    assert_eq!(fixture.actor.session.next_seq(), before);
    let prepared = cards.rows(State::Prepared).await;
    let [ListedWithdrawal::Prepared(old)] = prepared.as_slice() else {
        panic!("expected one abandoned preparation")
    };
    assert_eq!(
        old.end(),
        End::Run {
            terminal_sequence: before + 1
        }
    );

    // Move the log while the timer is armed. The cancellation is not a new terminal attempt.
    let jobs = fixture.executor.dispatched_jobs.load(Ordering::SeqCst);
    stop(&mut fixture).await;
    stop(&mut fixture).await;
    assert_eq!(fixture.actor.session.next_seq(), before + 1);
    assert!(fixture.actor.run.is_none());
    fixture.actor.retry_terminal().await;
    fixture.actor.run_current_to_end().await;
    assert_eq!(
        fixture.executor.dispatched_jobs.load(Ordering::SeqCst),
        jobs
    );

    // Cut after the sync and before promotion. Read a reopened copy of the durable log.
    let backend = fixture.backend.power_loss();
    let session = Session::load(&backend, SessionAddr(ADDR.into()), &triple(), &deployment())
        .await
        .unwrap();
    let records = session.records_from(before).await.unwrap();
    let (seq, saved) = saved_end(&records);
    assert_same_terminal(saved, &supplied_end);
    assert_eq!(saved_cancels(&records), 1);
    let pauses: Vec<_> = records
        .iter()
        .filter_map(|(seq, r)| match r {
            Record::Pause(pause) => Some((*seq, pause)),
            _ => None,
        })
        .collect();
    assert_eq!(pauses, [(before + 1, &supplied_pause)]);
    assert_eq!(seq, before + 2);
    assert!(cards.rows(State::Ready).await.is_empty());
    assert_eq!(cards.rows(State::Prepared).await.len(), 2);
    // The already captured startup snapshot predates both attempts. The live handoff promotes
    // the matching terminal only; reconciliation does not confirm the old one.
    let (stop_cards, driver) = cards.driver();
    let sent = next_send(&mut cards).await;
    assert_eq!(sent.request_id(), QUESTION);
    assert_eq!(
        sent.end(),
        End::Run {
            terminal_sequence: seq
        }
    );
    assert_eq!(cards.rows(State::Prepared).await.len(), 1);
    assert!(cards.sent.try_recv().is_err());
    stop_cards.cancel();
    driver.await.unwrap();
}

#[tokio::test]
async fn spending_terminal_retry_does_not_repeat_failed_input_media() {
    use crate::store_media::tests::{bytes, input, photo};
    use broca_session_loop::PendingMedia;
    use broca_session_store::backend::BackendError;
    use broca_session_store::record::Placement;
    use broca_session_store::session::{NewInputMedia, SessionError};

    let mut fixture = Fixture::new("retry-abandoned-input", Lane::AccountLimit, pending()).await;
    fixture.start().await;
    let cards = Cards::install(&fixture, true).await;
    let before = fixture.actor.session.next_seq();
    let original_pause = pause();
    let original_end = end();
    fixture.backend.fail_once(0); // Staging the input's medium fails before any log write.
    let records = [
        input(
            RUN,
            Placement::RunInput,
            None,
            photo("abandoned placed input", 42),
        ),
        Record::Pause(original_pause.clone()),
        Record::RunEnd(original_end.clone()),
    ];
    let media = NewInputMedia {
        record: 0,
        message: 0,
        block: 1,
        part: None,
        bytes: bytes(42),
    };
    let storage_class = fixture.actor.storage_class();
    let mut appends = crate::store_media::RunAppends {
        session: &mut fixture.actor.session,
        tool_media: &PendingMedia::default(),
        index: &mut fixture.actor.media,
        parts: &fixture.parts,
        restart_continued: None,
        ended_spend_pause: None,
        terminal: Some(terminal::Writer {
            controller: cards.controller.clone(),
            storage_class,
            state: &mut fixture.actor.terminal_spending,
            carried: None,
        }),
        start_by: None,
    };
    let error = appends
        .append_input_media(&records, vec![media], true)
        .await
        .unwrap_err();
    assert!(matches!(error, SessionError::Backend(BackendError::Io(_))));
    fixture.actor.schedule_terminal_retry(&RunId(RUN.into()));
    assert_eq!(
        fixture.actor.terminal_spending.outcome(RUN),
        Some(Outcome::NotWritten(Class::Transient))
    );
    assert_eq!(fixture.actor.session.next_seq(), before);
    fixture.actor.retry_terminal().await;
    fixture.actor.run_current_to_end().await;

    let backend = fixture.backend.power_loss();
    let session = Session::load(&backend, SessionAddr(ADDR.into()), &triple(), &deployment())
        .await
        .unwrap();
    let records = session.records_from(before).await.unwrap();
    let (seq, saved) = saved_end(&records);
    assert_same_terminal(saved, &original_end);
    assert!(
        matches!(records.as_slice(), [(_, Record::Pause(pause)), (_, Record::RunEnd(_)), (_, Record::WriterOpened(_))] if pause == &original_pause)
    );
    assert_eq!(seq, before + 1);
    let rows = cards.rows(State::Prepared).await;
    assert!(rows.iter().any(|row| matches!(row, ListedWithdrawal::Prepared(row) if row.end() == (End::Run { terminal_sequence: seq }))));
    assert!(cards.rows(State::Ready).await.is_empty());
}

#[tokio::test]
async fn spending_terminal_retry_keeps_restart_inputs_and_releases_waiters_on_refusal() {
    let mut fixture = Fixture::new("restart-local-retry", Lane::Api, pending()).await;
    fixture.start().await;
    let mut cards = Cards::install(&fixture, false).await;
    let before = fixture.actor.session.next_seq();
    let start = fixture
        .actor
        .recovery_start(fixture.actor.unfinished_run().unwrap())
        .unwrap();
    let (reply, result) = oneshot::channel();
    fixture.actor.restart_waiters.push(reply);
    fixture.actor.restart_admitting = true;
    *fixture.executor.terminal_script.lock().unwrap() = Some(Script {
        mode: StoreRunMode::Resume,
        records: vec![],
    });
    fixture
        .actor
        .start_run(start, None, None, StoreRunMode::Resume)
        .await;
    fixture.actor.run_current_to_end().await;
    assert!(result
        .await
        .unwrap()
        .unwrap_err()
        .contains(terminal::REFUSAL));
    assert_eq!(fixture.actor.session.next_seq(), before);
    let disposition = fixture
        .actor
        .terminal_spending
        .disposition
        .as_ref()
        .unwrap();
    assert_eq!(
        disposition.attempt.origin,
        Origin::Restart {
            recorded_resume: false
        }
    );
    assert_eq!(disposition.outcome, Outcome::Refused(Class::Transient));
    let error = disposition.attempt.end.error.clone().unwrap();
    assert_eq!(error.parse()["provider_code"], "restart_resume_refused");
    assert!(error.parse()["message"].as_str().unwrap().contains(MESSAGE));
    let jobs = fixture.executor.dispatched_jobs.load(Ordering::SeqCst);

    cards.controller.startup_barrier().await.unwrap();
    let (stop_cards, driver) = cards.driver();
    let (commands, inbox) = mpsc::unbounded_channel();
    let served = tokio::spawn(fixture.actor.serve(inbox));
    let sent = next_send(&mut cards).await;
    drop(commands);
    let session = served.await.unwrap();
    let records = session.records_from(before).await.unwrap();
    let (seq, saved) = saved_end(&records);
    assert_eq!(saved.reason, RunFinishReason::Interrupted);
    assert_eq!(saved.interrupt_reason.as_deref(), Some("runner_crash"));
    assert_eq!(saved.error.as_ref(), Some(&error));
    let resumes: Vec<_> = records
        .iter()
        .filter_map(|(_, record)| match record {
            Record::Resumed(resumed) if resumed.run_id == RUN => Some(resumed.terminal_batch),
            _ => None,
        })
        .collect();
    assert_eq!(
        resumes,
        [Some(true)],
        "the retried append ends the paused run"
    );
    assert_eq!(
        sent.end(),
        End::Run {
            terminal_sequence: seq
        }
    );
    assert_eq!(cards.rows(State::Ready).await.len(), 1);
    assert!(cards.sent.try_recv().is_err());
    assert_eq!(
        fixture.executor.dispatched_jobs.load(Ordering::SeqCst),
        jobs
    );
    stop_cards.cancel();
    driver.await.unwrap();
}

#[tokio::test]
async fn spending_terminal_retry_uses_the_capped_deadlines_without_an_attempt_limit() {
    let mut fixture = Fixture::new("retry-backoff", Lane::Api, pending()).await;
    fixture.start().await;
    let mut cards = Cards::install(&fixture, false).await;
    // Until the startup barrier runs, every preparation is refused before it touches SQLite.
    tokio::time::pause();
    let start = broca_core::clock::SleepAwareInstant::now();
    let first = fixture.actor.session.next_seq();
    assert!(direct(&mut fixture, Origin::AccountLimit).await.is_err());
    let mut elapsed = 0;
    for due in [2, 6, 14, 30, 62, 122, 182, 242] {
        assert_eq!(
            fixture
                .actor
                .terminal_retry_at()
                .unwrap()
                .saturating_duration_since(start),
            Duration::from_secs(due)
        );
        tokio::time::advance(Duration::from_secs(due - elapsed)).await;
        fixture.actor.retry_terminal().await;
        assert!(fixture.actor.run.is_some());
        fixture.actor.run_current_to_end().await;
        assert_eq!(fixture.actor.session.next_seq(), first);
        assert_eq!(
            fixture.actor.terminal_spending.outcome(RUN),
            Some(Outcome::Refused(Class::Transient))
        );
        elapsed = due;
    }
    assert_eq!(
        fixture
            .actor
            .terminal_retry_at()
            .unwrap()
            .saturating_duration_since(start),
        Duration::from_secs(302)
    );
    // Leave the final second to the command loop. Resume real time before allowing SQLite writes.
    tokio::time::advance(Duration::from_secs(59)).await;
    tokio::time::resume();
    cards.controller.startup_barrier().await.unwrap();
    let (stop_cards, driver) = cards.driver();
    let (commands, inbox) = mpsc::unbounded_channel();
    let served = tokio::spawn(fixture.actor.serve(inbox));
    let sent = next_send(&mut cards).await;
    drop(commands);
    let session = served.await.unwrap();
    let records = session.records_from(first).await.unwrap();
    let (seq, saved) = saved_end(&records);
    assert_eq!(saved.reason, RunFinishReason::Interrupted);
    assert_eq!(
        sent.end(),
        End::Run {
            terminal_sequence: seq
        }
    );
    stop_cards.cancel();
    driver.await.unwrap();
}

#[tokio::test]
async fn spending_terminal_retry_external_triggers_keep_the_permanently_refused_inputs() {
    for (name, interrupt) in [("stop-retained", false), ("interrupt-retained", true)] {
        let mut fixture = Fixture::new(name, Lane::AccountLimit, pending()).await;
        fixture.start().await;
        let mut cards = Cards::install(&fixture, true).await;
        let (stop_cards, driver) = cards.driver();
        let first = fixture.actor.session.next_seq();
        let original_pause = pause();
        let original_end = end();
        account_wake(
            &mut fixture,
            vec![
                Record::Pause(original_pause.clone()),
                Record::RunEnd(original_end.clone()),
                Record::RunEnd(original_end.clone()),
            ],
        )
        .await;
        assert_eq!(
            fixture.actor.terminal_spending.outcome(RUN),
            Some(Outcome::Refused(Class::Permanent))
        );
        assert!(fixture.actor.terminal_retry_at().is_none());
        assert_eq!(fixture.actor.session.next_seq(), first);
        let jobs = fixture.executor.dispatched_jobs.load(Ordering::SeqCst);
        if interrupt {
            let reply = fixture
                .begin("interrupt-next", broca_protocol::Delivery::Interrupt)
                .await;
            assert!(matches!(reply.await.unwrap(), SendOutcome::Pending { .. }));
        } else {
            stop(&mut fixture).await;
        }
        assert!(fixture
            .actor
            .run
            .as_ref()
            .is_some_and(|run| run.terminal_retry.is_some()));
        fixture.actor.run_current_to_end().await;
        let records = fixture.actor.session.records_from(first).await.unwrap();
        let (seq, end) = saved_end(&records);
        assert_same_terminal(end, &original_end);
        assert_eq!(saved_cancels(&records), usize::from(!interrupt));
        assert_eq!(
            records
                .iter()
                .filter(|(_, r)| matches!(r, Record::Pause(pause) if pause == &original_pause))
                .count(),
            1
        );
        if !interrupt {
            assert_eq!(
                fixture.executor.dispatched_jobs.load(Ordering::SeqCst),
                jobs
            );
        }
        let sent = next_send(&mut cards).await;
        assert_eq!(
            sent.end(),
            End::Run {
                terminal_sequence: seq
            }
        );
        assert_eq!(sent.request_id(), QUESTION);
        assert!(cards.sent.try_recv().is_err());
        assert!(!fixture.actor.current_pending_terminal());
        stop_cards.cancel();
        driver.await.unwrap();
    }
}

#[tokio::test]
async fn spending_terminal_retry_reads_the_unread_direct_question_again() {
    use crate::store_media::tests::spending::backend::FaultBackend;
    use broca_session_store::backend::BackendError;

    let mut fixture = Fixture::new("retry-unread-pause", Lane::Api, pending()).await;
    fixture.start().await;
    fixture.actor.session.seal(None, START).await.unwrap();
    let mut cards = Cards::install(&fixture, true).await;
    let backend = Box::leak(Box::new(FaultBackend::over(fixture.backend.power_loss())));
    let session = Session::load(
        &*backend,
        SessionAddr(ADDR.into()),
        &triple(),
        &deployment(),
    )
    .await
    .unwrap();
    let mut actor = StoreActor::new(
        bind(),
        session,
        fixture.executor.clone(),
        Box::new(fixture.parts.clone()),
    );
    let before = actor.session.next_seq();
    backend.fail_object_read(BackendError::Io(std::io::Error::other(MESSAGE)));
    let refusal = direct_over(&mut actor, Origin::AccountLimit)
        .await
        .unwrap_err();
    assert!(refusal.contains(terminal::REFUSAL));
    assert!(!refusal.contains(MESSAGE));
    assert_eq!(actor.session.next_seq(), before);
    assert!(matches!(
        actor
            .terminal_spending
            .disposition
            .as_ref()
            .unwrap()
            .attempt
            .question,
        terminal::Question::Unread
    ));
    cards.check_empty().await;

    let (stop_cards, driver) = cards.driver();
    let (commands, inbox) = mpsc::unbounded_channel();
    let served = tokio::spawn(actor.serve(inbox));
    let sent = next_send(&mut cards).await;
    drop(commands);
    let session = served.await.unwrap();
    let records = session.records_from(before).await.unwrap();
    let (seq, saved) = saved_end(&records);
    assert_eq!(saved.reason, RunFinishReason::Interrupted);
    assert_eq!(saved.error.as_ref().unwrap().parse()["message"], MESSAGE);
    assert_eq!(
        sent.end(),
        End::Run {
            terminal_sequence: seq
        }
    );
    assert_eq!(sent.request_id(), format!("{RUN}:step-1"));
    assert_eq!(cards.rows(State::Ready).await.len(), 1);
    assert!(cards.sent.try_recv().is_err());
    stop_cards.cancel();
    driver.await.unwrap();
}

#[tokio::test]
async fn spending_terminal_retry_pending_stop_survives_shutdown_without_replacing_the_end() {
    let mut fixture = Fixture::new("retry-stop-shutdown", Lane::Api, pending()).await;
    fixture.start().await;
    let cards = Cards::install(&fixture, false).await;
    let before = fixture.actor.session.next_seq();
    direct(&mut fixture, Origin::FailedRun).await.unwrap();
    assert!(fixture.actor.current_pending_terminal());
    let jobs = fixture.executor.dispatched_jobs.load(Ordering::SeqCst);
    stop(&mut fixture).await;
    stop(&mut fixture).await;
    fixture.tick(RESET + 100_000).await;
    fixture.actor.end_paused().await;
    fixture.actor.drain().await;
    fixture.actor.stop_for_shutdown().await;
    let records = fixture.actor.session.records_from(before).await.unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(saved_cancels(&records), 1);
    assert!(!fixture.actor.current_pending_terminal());
    assert_eq!(
        fixture.executor.dispatched_jobs.load(Ordering::SeqCst),
        jobs
    );
    assert_eq!(fixture.executor.rechecks.load(Ordering::SeqCst), 0);

    cards.controller.startup_barrier().await.unwrap();
    let mut recovered = fixture.reopen().await;
    recovered.actor.run_current_to_end().await;
    let records = recovered.actor.session.records_from(before).await.unwrap();
    let (_, saved) = saved_end(&records);
    assert_eq!(saved.reason, RunFinishReason::Cancelled);
    assert_eq!(saved_cancels(&records), 1);
}

#[tokio::test]
async fn spending_terminal_retry_never_looks_up_a_missing_hold() {
    let mut fixture = Fixture::new(
        "retry-no-known-hold",
        Lane::Continuation,
        vec![
            BudgetReply::answer(Verdict::allow()),
            BudgetReply::answer(Verdict::allow()),
        ],
    )
    .await;
    fixture.start().await;
    assert_eq!(
        fixture.actor.unfinished_run().unwrap().paused,
        Some(PauseReason::SpendLimit)
    );
    assert!(!fixture
        .actor
        .budget_for(&RunId(RUN.into()), StoreRunMode::Resume)
        .await
        .unwrap()
        .has_hold());
    let cards = Cards::install(&fixture, false).await;
    let requests = fixture.executor.budget.requests.lock().unwrap().len();
    assert!(requests > 0);
    let before = fixture.actor.session.next_seq();
    assert!(direct(&mut fixture, Origin::AccountLimit).await.is_err());
    cards.controller.startup_barrier().await.unwrap();
    fixture.actor.retry_terminal().await;
    fixture.actor.run_current_to_end().await;
    assert_eq!(
        saved_end(&fixture.actor.session.records_from(before).await.unwrap())
            .1
            .reason,
        RunFinishReason::Interrupted
    );
    assert_eq!(
        fixture.executor.budget.requests.lock().unwrap().len(),
        requests
    );
    assert!(fixture.executor.budget.released.lock().unwrap().is_empty());
}

#[tokio::test]
async fn spending_terminal_retry_keeps_the_real_spend_wakes_terminal_without_a_second_wake() {
    let held = || BudgetReply::answer(Verdict::allow_with_hold("run-hold", RESET + 600_000));
    let mut fixture =
        Fixture::new("retry-ended-wake", Lane::Continuation, vec![held(), held()]).await;
    fixture.start().await;
    let mut cards = Cards::install(&fixture, false).await;
    let before = fixture.actor.session.next_seq();
    let original_pause = fixture
        .actor
        .session
        .newest_pause(RUN)
        .await
        .unwrap()
        .unwrap()
        .1;
    fixture
        .executor
        .list_withdrawn
        .store(true, Ordering::SeqCst);
    fixture.tick(START + 60_000).await;
    assert_eq!(
        fixture.actor.terminal_spending.outcome(RUN),
        Some(Outcome::Refused(Class::Transient))
    );
    assert!(fixture
        .actor
        .session
        .records_from(before)
        .await
        .unwrap()
        .iter()
        .all(|(_, r)| !matches!(r, Record::RunEnd(_))));
    // Routing can answer again now; neither that nor a fresh timer may get a second wake.
    fixture
        .executor
        .list_withdrawn
        .store(false, Ordering::SeqCst);
    fixture.tick(RESET + 100_000).await;
    assert_eq!(fixture.executor.walls.lock().unwrap().len(), 2);
    let sends = fixture.count_sends();
    cards.controller.startup_barrier().await.unwrap();
    let (stop_cards, driver) = cards.driver();
    fixture.actor.retry_terminal().await;
    fixture.actor.run_current_to_end().await;
    let records = fixture.actor.session.records_from(before).await.unwrap();
    let (_, saved) = saved_end(&records);
    assert_eq!(saved.reason, RunFinishReason::Error);
    assert_eq!(saved.interrupt_reason, None);
    assert_eq!(
        saved.error.as_ref().unwrap().parse(),
        serde_json::to_value(list_withdrawn()).unwrap()
    );
    assert!(records.iter().all(|(_, r)| !matches!(r, Record::Pause(_))));
    assert_eq!(fixture.executor.walls.lock().unwrap().len(), 2);
    assert_eq!(fixture.count_sends(), sends);
    cards
        .check_send(
            &fixture,
            &original_pause.spend_limit.as_ref().unwrap().request_id,
        )
        .await;
    stop_cards.cancel();
    driver.await.unwrap();
}

#[tokio::test]
async fn spending_terminal_retry_accounts_for_a_synced_end_but_does_not_confirm_uncertain_evidence()
{
    let mut fixture = Fixture::new("retry-uncertain-observation", Lane::Api, pending()).await;
    fixture.start().await;
    let index = Arc::new(broca_store::SqliteStore::open_in_memory().unwrap());
    fixture.actor.billing = Some(crate::store_billing::StoreBilling {
        index: index.clone(),
    });
    let mut cards = Cards::install(&fixture, false).await;
    assert!(direct(&mut fixture, Origin::AccountLimit).await.is_err());
    cards.controller.startup_barrier().await.unwrap();
    let before = fixture.actor.session.next_seq();
    fixture.actor.terminal_spending.after_append_fault = Some(terminal::AfterAppendFault::Missing);
    fixture.actor.retry_terminal().await;
    fixture.actor.run_current_to_end().await;
    assert_eq!(
        fixture.actor.terminal_spending.outcome(RUN),
        Some(Outcome::Uncertain)
    );
    assert!(fixture.actor.terminal_retry_at().is_none());
    let records = fixture.actor.session.records_from(before).await.unwrap();
    let (seq, saved) = saved_end(&records);
    assert_eq!(saved.reason, RunFinishReason::Interrupted);
    broca_test_support::wait_for(
        "return of the known reservation despite uncertain card evidence",
        fixture.executor.budget.release_answered.notified(),
        String::new,
    )
    .await;
    assert_eq!(
        *fixture.executor.budget.released.lock().unwrap(),
        [(RUN.into(), "run-hold".into())]
    );
    assert!(index
        .read_export_page(None, 100)
        .unwrap()
        .facts
        .iter()
        .any(|fact| fact
            .segment
            .as_session()
            .is_some_and(|session| session.run_id.0 == RUN)));
    assert!(cards.rows(State::Ready).await.is_empty());
    let rows = cards.rows(State::Prepared).await;
    let [ListedWithdrawal::Prepared(row)] = rows.as_slice() else {
        panic!("the uncertain row must still be prepared")
    };
    assert_eq!(
        row.end(),
        End::Run {
            terminal_sequence: seq
        }
    );
    assert!(cards.sent.try_recv().is_err());
}

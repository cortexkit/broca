use super::*;
use crate::store_media::tests::spending::backend::FaultBackend;

const HOLD: &str = "held-terminal-reservation";

use broca_core::tool_plane::{BatchCtx, DispatchResult, ProviderHeldLifecycle, ProviderHeldReply};
use broca_session_store::backend::BackendError;

struct Cleanup {
    started: mpsc::UnboundedSender<String>,
    stalls: bool,
}

#[async_trait::async_trait]
impl ProviderHeldLifecycle for Cleanup {
    async fn wait(
        &self,
        _: &BatchCtx,
        _: &broca_protocol::ToolCall,
        _: &ProviderHeldReply,
    ) -> DispatchResult {
        panic!("a terminal retry must not wait for a held result")
    }

    async fn withdraw_held(&self, call: &ProviderHeldReply) -> Result<(), String> {
        self.started.send(call.tool_call_id.0.clone()).unwrap();
        if self.stalls {
            std::future::pending::<()>().await;
        }
        Ok(())
    }
}

async fn held_fixture(name: &str, stalls: bool) -> (Fixture, mpsc::UnboundedReceiver<String>) {
    let mut fixture = Fixture::new(name, Lane::ToolHeld, vec![]).await;
    fixture.start().await;
    assert_eq!(
        fixture.actor.unfinished_run().unwrap().paused,
        Some(PauseReason::ToolHeld)
    );
    fixture
        .actor
        .session
        .append(&[Record::Pause(pause())], true)
        .await
        .unwrap();
    let (started, calls) = mpsc::unbounded_channel();
    *fixture.executor.held_cleanup.lock().unwrap() = Some(Arc::new(Cleanup { started, stalls }));
    (fixture, calls)
}

fn cancelled_end() -> RunEnd {
    RunEnd {
        reason: RunFinishReason::Cancelled,
        ..end()
    }
}

fn refuse_cancelled(fixture: &Fixture, original: &RunEnd) {
    *fixture.executor.terminal_script.lock().unwrap() = Some(Script {
        mode: StoreRunMode::Resume,
        records: vec![Record::RunEnd(original.clone())],
    });
}

async fn track_accounting<B: SessionBackend + Send + Sync + 'static>(
    actor: &mut StoreActor<B>,
) -> Arc<broca_store::SqliteStore> {
    let index = Arc::new(broca_store::SqliteStore::open_in_memory().unwrap());
    actor.billing = Some(crate::store_billing::StoreBilling {
        index: index.clone(),
    });
    actor
        .budget_for(&RunId(RUN.into()), StoreRunMode::Resume)
        .await
        .unwrap()
        .learn_hold(HOLD.into());
    index
}

fn assert_accounted(executor: &Executor, index: &broca_store::SqliteStore) {
    assert_eq!(
        *executor.budget.released.lock().unwrap(),
        [(RUN.into(), HOLD.into())]
    );
    let page = index.read_export_page(None, 100).unwrap();
    assert_eq!(
        page.facts
            .iter()
            .filter(|fact| fact
                .segment
                .as_session()
                .is_some_and(|session| session.run_id.0 == RUN))
            .count(),
        1
    );
}

// Scheduling the release precedes the next command. Its receipt on the spending
// service is independent of the held tool's cleanup and the card withdrawal.
async fn wait_for_release(executor: &Executor) {
    broca_test_support::wait_for(
        "return of the held turn's reservation",
        executor.budget.release_answered.notified(),
        String::new,
    )
    .await;
}

async fn check_held_facts<B: SessionBackend>(session: &Session<B>) {
    let entries = session.entries(1, usize::MAX).await.unwrap();
    let tool = entries
        .iter()
        .find(|entry| entry.message.role == broca_protocol::Role::Tool)
        .expect("the local close-out placed a tool result");
    assert!(tool.state.facts.is_some());
}

#[tokio::test]
async fn spending_terminal_retry_keeps_serving_until_shutdown_with_held_cleanup_stalled() {
    let (mut fixture, mut calls) = held_fixture("retry-stalled-held", true).await;
    let billing = track_accounting(&mut fixture.actor).await;
    let mut cards = Cards::install(&fixture, false).await;
    let original = cancelled_end();
    let before = fixture.actor.session.next_seq();
    refuse_cancelled(&fixture, &original);
    let reply = fixture
        .begin("interrupt-held", broca_protocol::Delivery::Interrupt)
        .await;
    assert!(matches!(reply.await.unwrap(), SendOutcome::Pending { .. }));
    fixture.actor.run_current_to_end().await;
    assert_eq!(
        fixture.actor.terminal_spending.outcome(RUN),
        Some(Outcome::Refused(Class::Transient))
    );
    assert!(calls.try_recv().is_err());
    let jobs = fixture.executor.dispatched_jobs.load(Ordering::SeqCst);
    let models = fixture.count_sends();
    cards.controller.startup_barrier().await.unwrap();
    let (stop_cards, driver) = cards.driver();
    let (commands, inbox) = mpsc::unbounded_channel();
    let seal = CancellationToken::new();
    let task_seal = seal.clone();
    let served = tokio::spawn(async move {
        let mut actor = fixture.actor;
        assert!(matches!(
            actor
                .serve_until_exit(&mut inbox.into(), Some(&task_seal), None, None, None)
                .await,
            Exit::Stop
        ));
        actor.stop_for_shutdown().await;
        actor.session
    });
    let sent = next_send(&mut cards).await;
    assert_eq!(
        broca_test_support::wait_for("post-sync held withdrawal", calls.recv(), String::new)
            .await
            .unwrap(),
        "c1"
    );
    let (reply, result) = oneshot::channel();
    commands.send(LineageCmd::Status { reply }).unwrap();
    broca_test_support::wait_for("status during held cleanup", result, String::new)
        .await
        .unwrap();
    wait_for_release(&fixture.executor).await;
    assert_accounted(&fixture.executor, &billing);
    seal.cancel();
    let session = broca_test_support::wait_for("shutdown during held cleanup", served, String::new)
        .await
        .unwrap();
    let records = session.records_from(before).await.unwrap();
    let (seq, saved) = saved_end(&records);
    assert_same_terminal(saved, &original);
    assert_eq!(
        records
            .iter()
            .filter(|(_, r)| matches!(r, Record::Billed(b) if b.run_id == RUN))
            .count(),
        1
    );
    assert_accounted(&fixture.executor, &billing);
    assert_eq!(
        sent.end(),
        End::Run {
            terminal_sequence: seq
        }
    );
    assert_eq!(sent.request_id(), QUESTION);
    assert!(calls.try_recv().is_err());
    assert_eq!(
        fixture.executor.dispatched_jobs.load(Ordering::SeqCst),
        jobs
    );
    assert_eq!(fixture.executor.requests.lock().unwrap().len(), models);
    let backend = fixture.backend.power_loss();
    let reopened = Session::load(&backend, SessionAddr(ADDR.into()), &triple(), &deployment())
        .await
        .unwrap();
    check_held_facts(&reopened).await;
    stop_cards.cancel();
    driver.await.unwrap();
}

#[tokio::test]
async fn spending_terminal_retry_held_close_out_classifies_pre_writer_errors_without_leaking() {
    for (name, class, error) in [
        (
            "retry-held-io",
            Class::Transient,
            BackendError::Io(std::io::Error::other(MESSAGE)),
        ),
        (
            "retry-held-corrupt",
            Class::Permanent,
            BackendError::Corrupt(MESSAGE),
        ),
    ] {
        let (fixture, mut calls) = held_fixture(name, false).await;
        let mut cards = Cards::install(&fixture, false).await;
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
        let billing = track_accounting(&mut actor).await;
        let original = cancelled_end();
        refuse_cancelled(&fixture, &original);
        assert_eq!(
            actor.cancel(&RunId(RUN.into()), RunCancelAt::Now).await,
            CancelOutcome::Ack
        );
        actor.run_current_to_end().await;
        assert_eq!(
            actor.terminal_spending.outcome(RUN),
            Some(Outcome::Refused(Class::Transient))
        );
        let before = actor.session.next_seq();
        cards.controller.startup_barrier().await.unwrap();
        backend.fail_log_read(error); // Terminal usage is read before the helper calls the writer.
        let logs = broca_test_support::LogCapture::new();
        logs.scope_future(async {
            actor.retry_terminal().await;
            actor.run_current_to_end().await;
        })
        .await;
        assert_eq!(actor.session.next_seq(), before);
        assert_eq!(
            actor.terminal_spending.outcome(RUN),
            Some(Outcome::Refused(class))
        );
        assert!(calls.try_recv().is_err());
        assert!(fixture.executor.budget.released.lock().unwrap().is_empty());
        assert!(billing
            .read_export_page(None, 100)
            .unwrap()
            .facts
            .is_empty());
        cards.check_empty().await;
        let events = logs.events();
        assert!(events
            .iter()
            .any(|e| e.message()
                == "a spending terminal retry was refused before reaching the writer"));
        for event in events {
            assert!(!event.fields.contains_key("session"));
            assert!(!event.fields.contains_key("run_id"));
            assert!(event.fields.values().all(|value| !value.contains(QUESTION)
                && !value.contains(MESSAGE)
                && !value.contains(RUN)));
        }
        if class == Class::Permanent {
            assert!(actor.terminal_retry_at().is_none());
        } else {
            assert!(
                actor
                    .terminal_retry_at()
                    .unwrap()
                    .saturating_duration_since(broca_core::clock::SleepAwareInstant::now())
                    > Duration::from_secs(3)
            );
            let (stop_cards, driver) = cards.driver();
            actor.retry_terminal().await;
            actor.run_current_to_end().await;
            let records = actor.session.records_from(before).await.unwrap();
            let (seq, saved) = saved_end(&records);
            assert_same_terminal(saved, &original);
            assert_eq!(
                next_send(&mut cards).await.end(),
                End::Run {
                    terminal_sequence: seq
                }
            );
            assert_eq!(calls.try_recv().unwrap(), "c1");
            wait_for_release(&fixture.executor).await;
            assert_accounted(&fixture.executor, &billing);
            assert_eq!(
                records
                    .iter()
                    .filter(|(_, r)| matches!(r, Record::Billed(b) if b.run_id == RUN))
                    .count(),
                1
            );
            check_held_facts(&actor.session).await;
            stop_cards.cancel();
            driver.await.unwrap();
        }
    }
}

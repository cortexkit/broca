//! Task cancellation during teardown leaves durable work for the next opener. A panic is a
//! runner failure instead, so it must still release the queue in the current process.

use std::sync::Arc;

use broca_protocol::RunFinishReason;
use broca_session_loop::parts::{MemoryParts, SharedParts};
use broca_session_loop::writer::Writer;
use broca_session_store::backend::{MemoryBackend, SessionAddr};
use broca_session_store::record::Record;
use broca_session_store::session::Session;
use tokio::sync::{mpsc, Notify};

use super::tests::{self, executor, text_step, LoopExecutor};
use super::StoreActor;
use crate::actor::{LineageCmd, SendOutcome};
use crate::executor::StoreRunMode;

struct Fixture {
    actor: StoreActor<&'static MemoryBackend>,
    backend: &'static MemoryBackend,
    parts: SharedParts,
    commands: tests::Commands,
    receiver: mpsc::UnboundedReceiver<LineageCmd>,
}

impl Fixture {
    async fn new(executor: LoopExecutor) -> Self {
        let backend: &'static MemoryBackend = Box::leak(Box::default());
        let session = Session::create(
            backend,
            SessionAddr(tests::ADDR.into()),
            tests::triple(),
            &tests::deployment(),
            false,
        )
        .await
        .unwrap();
        let parts = SharedParts::new(Box::new(MemoryParts::default()));
        let actor = StoreActor::new(
            tests::bind(),
            session,
            Arc::new(executor),
            Box::new(parts.clone()),
        );
        let (sender, receiver) = mpsc::unbounded_channel();
        Self {
            actor,
            backend,
            parts,
            commands: tests::Commands::over(sender, backend),
            receiver,
        }
    }

    async fn send(&mut self, run_id: &str) -> SendOutcome {
        let actor = &mut self.actor;
        let receiver = &mut self.receiver;
        tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
            let (answer, ()) = tokio::join!(tests::send(&self.commands, run_id, run_id), async {
                assert!(!actor.handle(receiver.recv().await.unwrap()).await);
                while actor.run.as_ref().is_some_and(|run| !run.started) {
                    let request = actor.run.as_mut().unwrap().link.next().await.unwrap();
                    actor.serve_request(request).await;
                }
            });
            answer
        })
        .await
        .expect("the actor admits the send")
    }

    async fn abort_run(&mut self) {
        let active = self.actor.run.as_mut().unwrap();
        active.done.abort();
        let end = (&mut active.done).await;
        assert!(matches!(&end, Err(error) if error.is_cancelled()));
        self.actor.finish_run(end).await;
    }

    /// Reopens the session as the next process does. A run its task left `cut` mid model step
    /// is paused for the restart by the crash seal, holding the queue: an actor with no registry
    /// never counts restart resumes as ready, so nothing more runs. Otherwise the `queued` sends
    /// run.
    async fn recover(self, cut: bool, queued: &[&str]) {
        let Self {
            actor,
            backend,
            parts,
            ..
        } = self;
        drop(actor);
        let executor = Arc::new(executor(
            queued.iter().map(|id| text_step(id, "answer")).collect(),
            None,
        ));
        let (commands, served) = tests::reopen(backend, Arc::clone(&executor), &parts).await;
        tests::idle(&commands).await;
        drop(commands);
        let session = served.await.unwrap();
        let ends: Vec<_> = session
            .open_log_records()
            .await
            .unwrap()
            .into_iter()
            .filter_map(|(_, record)| match record {
                Record::RunEnd(end) => Some(end),
                _ => None,
            })
            .collect();
        if cut {
            assert!(ends.is_empty(), "{ends:?}");
            let run = session.operations().run.as_ref().unwrap();
            assert_eq!(run.run_id, "r1");
            assert_eq!(run.paused, Some(broca_protocol::PauseReason::Restart));
            assert_eq!(session.operations().queue.len(), queued.len());
            assert!(executor.provider.inner.calls().is_empty());
            return;
        }
        assert_eq!(ends.len(), queued.len() + 1, "{ends:?}");
        assert_eq!(ends[0].run_id, "r1");
        assert_eq!(ends[0].reason, RunFinishReason::Completed);
        for (end, run_id) in ends[1..].iter().zip(queued) {
            assert_eq!(&end.run_id, run_id);
            assert_eq!(end.reason, RunFinishReason::Completed);
        }
        assert!(session.operations().queue.is_empty());
        assert_eq!(executor.provider.inner.calls().len(), queued.len());
    }
}

#[tokio::test]
async fn a_cancelled_run_task_leaves_its_end_and_queue_for_crash_recovery() {
    let mut fixture = Fixture::new(executor(Vec::new(), Some(Arc::new(Notify::new())))).await;
    assert!(matches!(
        fixture.send("r1").await,
        SendOutcome::Active { .. }
    ));
    assert!(matches!(
        fixture.send("r2").await,
        SendOutcome::Pending { .. }
    ));
    let before = fixture.actor.session.next_seq();
    fixture.abort_run().await;
    assert_eq!(
        fixture.actor.session.next_seq(),
        before,
        "no terminal or queue refusal"
    );
    assert!(
        fixture.actor.run.is_none(),
        "the cancelled handle is no longer polled"
    );
    assert!(fixture
        .actor
        .session
        .operations()
        .run
        .as_ref()
        .unwrap()
        .finished
        .is_none());
    assert_eq!(fixture.actor.session.operations().queue.len(), 1);
    fixture.actor.drain().await;
    assert_eq!(fixture.actor.session.next_seq(), before);
    fixture.recover(true, &["r2"]).await;
}

#[tokio::test]
async fn a_cancelled_drained_task_before_its_start_does_not_refuse_queued_sends() {
    let gate = Arc::new(Notify::new());
    let mut fixture =
        Fixture::new(executor(vec![text_step("a1", "first")], Some(gate.clone()))).await;
    assert!(matches!(
        fixture.send("r1").await,
        SendOutcome::Active { .. }
    ));
    assert!(matches!(
        fixture.send("r2").await,
        SendOutcome::Pending { .. }
    ));
    assert!(matches!(
        fixture.send("r3").await,
        SendOutcome::Pending { .. }
    ));
    gate.notify_one();
    fixture.actor.run_current_to_end().await;
    let active = fixture.actor.run.as_ref().unwrap();
    assert_eq!(active.run_id.0, "r2");
    assert!(!active.started);
    let before = fixture.actor.session.next_seq();
    fixture.abort_run().await;
    assert_eq!(
        fixture.actor.session.next_seq(),
        before,
        "no open_failed refusal"
    );
    assert_eq!(fixture.actor.session.operations().queue.len(), 2);
    fixture.actor.drain().await;
    assert!(
        fixture.actor.run.is_none(),
        "nothing else drains during teardown"
    );
    fixture.recover(false, &["r2", "r3"]).await;
}

#[tokio::test]
async fn a_cancelled_seal_task_leaves_the_run_for_crash_recovery() {
    let mut fixture = Fixture::new(executor(Vec::new(), Some(Arc::new(Notify::new())))).await;
    assert!(matches!(
        fixture.send("r1").await,
        SendOutcome::Active { .. }
    ));
    assert!(matches!(
        fixture.send("r2").await,
        SendOutcome::Pending { .. }
    ));
    let active = fixture.actor.run.take().unwrap();
    active.done.abort();
    let _ = active.done.await;
    let start = fixture
        .actor
        .recovery_start(fixture.actor.session.operations().run.as_ref().unwrap())
        .unwrap();
    fixture.actor.stopping = true;
    fixture
        .actor
        .start_run(
            start,
            None,
            None,
            StoreRunMode::Seal(broca_core::seal::SealCause::Shutdown),
        )
        .await;
    let before = fixture.actor.session.next_seq();
    fixture.actor.run.as_ref().unwrap().done.abort();
    fixture.actor.run_to_end().await;
    assert_eq!(fixture.actor.session.next_seq(), before);
    assert_eq!(fixture.actor.session.operations().queue.len(), 1);
    fixture.recover(true, &["r2"]).await;
}

#[tokio::test]
async fn a_panicked_run_task_still_ends_runner_error_and_drains_the_queue() {
    let mut fixture = Fixture::new(executor(Vec::new(), Some(Arc::new(Notify::new())))).await;
    assert!(matches!(
        fixture.send("r1").await,
        SendOutcome::Active { .. }
    ));
    assert!(matches!(
        fixture.send("r2").await,
        SendOutcome::Pending { .. }
    ));
    let active = fixture.actor.run.as_mut().unwrap();
    let original = std::mem::replace(
        &mut active.done,
        tokio::spawn(async { panic!("runner panic") }),
    );
    original.abort();
    let _ = original.await;
    let end = (&mut active.done).await;
    assert!(matches!(&end, Err(error) if error.is_panic()));
    fixture.actor.executor = Arc::new(executor(vec![text_step("a2", "answer")], None));
    fixture.actor.finish_run(end).await;
    fixture.actor.run_to_end().await;
    let ends: Vec<_> = fixture
        .actor
        .session
        .open_log_records()
        .await
        .unwrap()
        .into_iter()
        .filter_map(|(_, record)| match record {
            Record::RunEnd(end) => Some(end),
            _ => None,
        })
        .collect();
    assert_eq!(ends.len(), 2);
    assert_eq!(ends[0].run_id, "r1");
    assert_eq!(ends[0].reason, RunFinishReason::Error);
    let error = ends[0].error.as_ref().unwrap().parse();
    assert_eq!(error["class"], "permanent");
    assert_eq!(error["provider_code"], "runner_error");
    assert_eq!(ends[1].run_id, "r2");
    assert_eq!(ends[1].reason, RunFinishReason::Completed);
    assert!(fixture.actor.session.operations().queue.is_empty());
}

#[tokio::test]
async fn a_cancelled_media_build_does_not_deliver_a_failure_to_the_run() {
    let mut executor = executor(Vec::new(), None);
    executor.waits_for_media = true;
    let mut fixture = Fixture::new(executor).await;
    // The session's image index is being built once from its records, as an open that finds
    // no saved index starts it, so the run waits for it.
    fixture.actor.media.build_from_records(0);
    assert_eq!(fixture.actor.media.start_build(), Some(0));
    // A queued blocking job can be cancelled before its worker starts. An async pending
    // task supplies that same JoinError without depending on blocking-pool saturation.
    fixture.actor.media_build = Some(tokio::spawn(std::future::pending()));
    assert!(matches!(
        fixture.send("r1").await,
        SendOutcome::Active { .. }
    ));
    assert!(matches!(
        fixture.send("r2").await,
        SendOutcome::Pending { .. }
    ));
    let task = fixture.actor.media_build.take().unwrap();
    task.abort();
    let built = task.await;
    assert!(matches!(&built, Err(error) if error.is_cancelled()));
    let before = fixture.actor.session.next_seq();
    fixture.actor.media_built(built).await;
    assert!(
        fixture.actor.media_waiting.is_some(),
        "the run still waits for media"
    );
    assert!(
        !fixture.actor.media.ready(),
        "no failed index stands in for the build"
    );
    assert_eq!(fixture.actor.session.next_seq(), before);
    fixture.abort_run().await;
    fixture.recover(true, &["r2"]).await;
}

#[tokio::test]
async fn a_cancelled_task_before_admission_answers_transiently_and_writes_nothing() {
    let mut fixture = Fixture::new(executor(Vec::new(), None)).await;
    let commands = fixture.commands.clone();
    let send = tokio::spawn(async move { tests::send(&commands, "r1", "first").await });
    assert!(
        !fixture
            .actor
            .handle(fixture.receiver.recv().await.unwrap())
            .await
    );
    assert!(!fixture.actor.run.as_ref().unwrap().started);
    let before = fixture.actor.session.next_seq();
    fixture.abort_run().await;
    assert!(matches!(send.await.unwrap(), SendOutcome::Transient(_)));
    assert_eq!(fixture.actor.session.next_seq(), before);
    assert!(fixture.actor.session.operations().run.is_none());
}

/// The process dies after an interrupt is durable and before the run it interrupts has ended.
/// The next open ends that run once and starts the interrupt.
#[tokio::test]
async fn a_crash_after_an_interrupt_is_queued_ends_the_cut_run_once() {
    let mut fixture = Fixture::new(executor(Vec::new(), Some(Arc::new(Notify::new())))).await;
    assert!(matches!(
        fixture.send("r1").await,
        SendOutcome::Active { .. }
    ));
    let (interrupt, ()) = tokio::join!(
        tests::send_as(
            &fixture.commands,
            "i1",
            tests::request("do this instead"),
            crate::actor::SendKey::Minted,
            broca_protocol::Delivery::Interrupt,
        ),
        async {
            let command = fixture.receiver.recv().await.unwrap();
            assert!(!fixture.actor.handle(command).await);
        }
    );
    assert!(
        matches!(interrupt, SendOutcome::Pending { .. }),
        "{interrupt:?}"
    );
    let Fixture {
        actor,
        backend,
        parts,
        ..
    } = fixture;
    drop(actor);
    let executor = Arc::new(executor(vec![text_step("a1", "done")], None));
    let (commands, served) = tests::reopen(backend, Arc::clone(&executor), &parts).await;
    tests::idle(&commands).await;
    drop(commands);
    let session = served.await.expect("the actor opens the session");
    let ends: Vec<_> = session
        .open_log_records()
        .await
        .unwrap()
        .into_iter()
        .filter_map(|(_, record)| match record {
            Record::RunEnd(end) => Some((end.run_id, end.reason)),
            _ => None,
        })
        .collect();
    assert_eq!(
        ends,
        [
            ("r1".to_owned(), RunFinishReason::Cancelled),
            ("i1".to_owned(), RunFinishReason::Completed),
        ]
    );
    assert!(session.operations().queue.is_empty());
}

/// A queued send, `r2`, whose run the end of `r1` just started: the run's task is running and its
/// start isn't written yet. Returns the send's submission id.
async fn queued_send_starting(fixture: &mut Fixture) -> broca_protocol::SubmissionId {
    assert!(matches!(
        fixture.send("r1").await,
        SendOutcome::Active { .. }
    ));
    let SendOutcome::Pending { submission_id, .. } = fixture.send("r2").await else {
        panic!("a send behind a running run queues")
    };
    fixture.actor.run_current_to_end().await;
    let starting = fixture.actor.run.as_ref().expect("the queued send drains");
    assert_eq!(starting.run_id.0, "r2");
    assert!(!run_starts(fixture).await.contains(&"r2".to_owned()));
    submission_id
}

/// The runs whose start is written, in order.
async fn run_starts(fixture: &Fixture) -> Vec<String> {
    fixture
        .actor
        .session
        .open_log_records()
        .await
        .unwrap()
        .into_iter()
        .filter_map(|(_, record)| match record {
            Record::RunStart(start) => Some(start.run_id),
            _ => None,
        })
        .collect()
}

/// Serves the actor's command loop from where [`queued_send_starting`] leaves it, with `command`
/// already waiting, until the session is idle. Returns the session.
async fn serve_waiting(fixture: Fixture, command: LineageCmd) -> Session<&'static MemoryBackend> {
    let Fixture {
        actor,
        commands,
        receiver,
        ..
    } = fixture;
    commands.send(command).unwrap();
    let served = tokio::spawn(actor.serve(receiver));
    tests::idle(&commands).await;
    drop(commands);
    served.await.unwrap()
}

/// A person withdraws a queued message just as its run starts. The loop takes no command until
/// the run's start is written: before that the message is still in the queue, so a withdrawal
/// would find it there and say it is withdrawn, while the starting run goes on to send it. Taken
/// after the start, it says that the message was sent.
#[tokio::test]
async fn a_send_retracted_while_its_run_starts_already_started() {
    use crate::actor::RetractOutcome;
    let script = vec![text_step("a1", "first"), text_step("a2", "second")];
    let mut fixture = Fixture::new(executor(script, None)).await;
    let submission_id = queued_send_starting(&mut fixture).await;
    let (reply, answer) = tokio::sync::oneshot::channel();
    let retract = LineageCmd::Retract {
        submission_id,
        reply,
    };
    let session = serve_waiting(fixture, retract).await;
    assert_eq!(answer.await.unwrap(), RetractOutcome::AlreadyStarted);
    let run = session.operations().run.as_ref().unwrap();
    assert_eq!(run.run_id, "r2");
    assert_eq!(run.finished, Some(RunFinishReason::Completed));
}

/// A stop at the next step boundary reaches a run while it starts. It too waits for the run's
/// start: a stop recorded before it names a run the session doesn't have yet, and is forgotten.
/// The run then ends at its first boundary.
#[tokio::test]
async fn a_boundary_stop_of_a_starting_run_ends_it() {
    use crate::actor::CancelOutcome;
    let script = vec![
        text_step("a1", "first"),
        tests::read_step("a2"),
        text_step("a3", "second"),
    ];
    let mut fixture = Fixture::new(executor(script, None)).await;
    queued_send_starting(&mut fixture).await;
    let (reply, answer) = tokio::sync::oneshot::channel();
    let stop = LineageCmd::Cancel {
        run_id: broca_protocol::RunId("r2".into()),
        at: broca_records::record::RunCancelAt::StepBoundary,
        reply,
    };
    let session = serve_waiting(fixture, stop).await;
    assert_eq!(answer.await.unwrap(), CancelOutcome::Ack);
    let run = session.operations().run.as_ref().unwrap();
    assert_eq!(run.run_id, "r2");
    assert_eq!(run.finished, Some(RunFinishReason::Cancelled));
}

/// A request to stop everything whose caller is `reply`'s other end, recorded in `requests`.
fn stop_ask(
    requests: &Arc<broca_store::SqliteStore>,
    reply: tokio::sync::oneshot::Sender<crate::stop_all::Ended>,
) -> (crate::stop_all::Ask, tokio::sync::oneshot::Sender<()>) {
    let (held, hold) = tokio::sync::oneshot::channel();
    let ask = crate::stop_all::Ask {
        request_id: "stop".into(),
        requests: Arc::clone(requests),
        recorded: Arc::default(),
        run_id: Some(broca_protocol::RunId("r1".into())),
        sender: None,
        hold,
        reply,
    };
    (ask, held)
}

async fn assert_nothing_stopped(fixture: &Fixture) {
    let records = fixture.actor.session.open_log_records().await.unwrap();
    assert!(!records
        .iter()
        .any(|(_, record)| matches!(record, Record::CancelRequest(_))));
    let run = fixture.actor.run.as_ref().unwrap();
    assert!(!run.cancel.is_cancelled());
    assert!(!fixture.actor.leaves_runs_for_later());
}

/// Only a person can stop everything, so the turn that it ends is recorded as stopped by a person.
#[tokio::test]
async fn stopping_everything_is_a_persons_stop() {
    let mut fixture = Fixture::new(executor(Vec::new(), Some(Arc::new(Notify::new())))).await;
    fixture.send("r1").await;
    let requests = Arc::new(broca_store::SqliteStore::open_in_memory().unwrap());
    let (reply, _answer) = tokio::sync::oneshot::channel();
    let (ask, _held) = stop_ask(&requests, reply);
    fixture.actor.stop_all(ask).await;
    let records = fixture.actor.session.open_log_records().await.unwrap();
    let stops: Vec<_> = records
        .iter()
        .filter_map(|(_, record)| match record {
            Record::CancelRequest(stop) => Some((stop.run_id.as_str(), stop.reason.as_deref())),
            _ => None,
        })
        .collect();
    assert_eq!(stops, [("r1", Some("person_stopped"))]);
}

/// The caller went away before the session's writer came to its request. Its end of the hold lives on
/// here, so a writer that took it would keep the queue standing.
#[tokio::test]
async fn a_stop_that_died_in_the_mailbox_stops_and_holds_nothing() {
    let mut fixture = Fixture::new(executor(Vec::new(), Some(Arc::new(Notify::new())))).await;
    fixture.send("r1").await;
    let requests = Arc::new(broca_store::SqliteStore::open_in_memory().unwrap());
    for named in [true, false] {
        let (reply, answer) = tokio::sync::oneshot::channel();
        let (mut ask, _held) = stop_ask(&requests, reply);
        if !named {
            ask.run_id = None;
        }
        drop(answer);
        let closes = fixture
            .actor
            .handle(LineageCmd::StopAll(Box::new(ask)))
            .await;
        assert!(!closes);
        assert_nothing_stopped(&fixture).await;
    }
    let address = broca_core::session_addr(&tests::bind());
    let turn = requests.begin_stop_all(&address, "stop", "unrecorded", 1);
    assert_eq!(turn.unwrap(), "unrecorded");
}

/// The caller goes away while its run is looked up: the request isn't even recorded.
#[tokio::test]
async fn a_stop_whose_caller_left_during_the_lookup_does_nothing() {
    let mut fixture = Fixture::new(executor(Vec::new(), Some(Arc::new(Notify::new())))).await;
    fixture.send("r1").await;
    let requests = Arc::new(broca_store::SqliteStore::open_in_memory().unwrap());
    let (reply, answer) = tokio::sync::oneshot::channel();
    let (ask, _held) = stop_ask(&requests, reply);
    fixture.actor.stop_alls.looked_up = Some(Box::new(move || drop(answer)));
    fixture.actor.stop_all(ask).await;
    assert!(fixture.actor.stop_alls.looked_up.is_none());
    assert_nothing_stopped(&fixture).await;
    let address = broca_core::session_addr(&tests::bind());
    let turn = requests.begin_stop_all(&address, "stop", "unrecorded", 1);
    assert_eq!(turn.unwrap(), "unrecorded");
}

/// The caller goes away while the request is being recorded.
#[tokio::test]
async fn a_stop_whose_caller_left_during_its_record_cancels_nothing() {
    let mut fixture = Fixture::new(executor(Vec::new(), Some(Arc::new(Notify::new())))).await;
    fixture.send("r1").await;
    let path = broca_test_support::scratch_root()
        .join(format!("stop-all-caller-left-{}.db", std::process::id()));
    let _ = std::fs::remove_file(&path);
    let requests = Arc::new(broca_store::SqliteStore::open(&path).unwrap());
    // Another connection's write keeps the record waiting.
    let other = broca_store::open_sqlite_writer(&path, rusqlite::OpenFlags::default()).unwrap();
    other.execute_batch("BEGIN IMMEDIATE").unwrap();
    let (reply, answer) = tokio::sync::oneshot::channel();
    let (ask, _held) = stop_ask(&requests, reply);
    {
        let mut stopping = Box::pin(fixture.actor.stop_all(ask));
        assert!(futures::FutureExt::now_or_never(&mut stopping).is_none());
        drop(answer);
        other.execute_batch("COMMIT").unwrap();
        stopping.await;
    }
    assert_nothing_stopped(&fixture).await;
}

/// The request runs out of time before its turn is recorded. It is answered that nothing was stopped,
/// so nothing may be stopped for it afterwards, even while its caller still listens.
#[tokio::test]
async fn a_stop_given_up_before_its_record_cancels_nothing() {
    let mut fixture = Fixture::new(executor(Vec::new(), Some(Arc::new(Notify::new())))).await;
    fixture.send("r1").await;
    let requests = Arc::new(broca_store::SqliteStore::open_in_memory().unwrap());
    let (reply, answer) = tokio::sync::oneshot::channel();
    let (ask, _held) = stop_ask(&requests, reply);
    assert!(!ask.recorded.give_up());
    fixture.actor.stop_all(ask).await;
    let answer = answer.await.unwrap();
    assert!(
        !matches!(answer, crate::stop_all::Ended::Stopped(_)),
        "{answer:?}"
    );
    assert_nothing_stopped(&fixture).await;
}

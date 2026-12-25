use super::*;
use broca_session_loop::shared::Request;

impl<B: SessionBackend> StoreActor<B> {
    /// Lets the test run post its first request before the actor chooses between that request and
    /// a deferred stop. The request still goes through the actor's normal request branch.
    pub(super) async fn prefetch_due_request(
        &mut self,
    ) -> Option<(Request, oneshot::Sender<bool>)> {
        let observe = self.due_request_probe.take()?;
        let active = self.run.as_mut().filter(|active| active.started)?;
        active.link.next().await.map(|request| (request, observe))
    }

    pub(super) fn due_cancel_recorded(&self) -> bool {
        self.session
            .operations()
            .run
            .as_ref()
            .is_some_and(|run| run.cancel.is_some())
    }
}

#[cfg(feature = "test-clock")]
mod clocked {
    use super::*;
    use crate::executor::SendListCheck;
    use broca_records::record::RunCancelAt;
    use broca_session_store::backend::MemoryBackend;
    use broca_test_support::{wait_for, wait_until};
    use std::{future::Future, pin::Pin, time::Duration};
    use tokio::sync::Notify;

    use crate::store_actor::saved_reset_wait_tests::{is_pending, Fixture};
    use crate::store_actor::tests::{self, executor, send, text_step, Hold};

    struct UsableList;

    #[async_trait::async_trait]
    impl SendListCheck for UsableList {
        fn permitted_for(&self) -> Option<Duration> {
            Some(Duration::from_secs(1))
        }

        fn list_id(&self) -> Option<String> {
            None
        }

        async fn may_admit(&self, _: Duration) -> Result<(), broca_core::RunError> {
            panic!("the list is already usable")
        }
    }

    struct Rig {
        actor: StoreActor<&'static MemoryBackend>,
        commands: tests::Commands,
        receiver: mpsc::UnboundedReceiver<LineageCmd>,
        answer: Arc<Notify>,
        calls: Arc<Hold>,
        admitting: Arc<Notify>,
        resume: Arc<Notify>,
    }

    impl Rig {
        async fn new(name: &str) -> Self {
            let fixture = Fixture::new(name);
            let (_, mut actor) = fixture.actor(vec![], &[], None, false).await;
            let answer = Arc::new(Notify::new());
            let calls = Arc::<Hold>::default();
            let admitting = Arc::new(Notify::new());
            let resume = Arc::new(Notify::new());
            let steps = vec![
                text_step("answer-r1", "done"),
                text_step("answer-due", "done"),
            ];
            let mut executor = executor(steps, Some(answer.clone()));
            executor.provider.hold = Some(calls.clone());
            executor.planes.send_list = Some(Arc::new(UsableList));
            executor.drain_gate = Some((admitting.clone(), resume.clone()));
            actor.executor = Arc::new(executor);
            let (sender, receiver) = mpsc::unbounded_channel();
            Self {
                actor,
                commands: tests::Commands::over(sender, fixture.backend),
                receiver,
                answer,
                calls,
                admitting,
                resume,
            }
        }
    }

    /// Drives the actor on the test task, so the test can poll it once with admission held.
    async fn serving<S: Future, T>(actor: Pin<&mut S>, event: impl Future<Output = T>) -> T {
        wait_for(
            "the test event while the actor serves commands",
            async {
                tokio::select! {
                    biased;
                    _ = actor => panic!("the actor exited early"),
                    value = event => value,
                }
            },
            || "the event did not arrive".into(),
        )
        .await
    }

    async fn hold_due(
        mut actor: Pin<&mut impl Future>,
        commands: &tests::Commands,
        calls: &Hold,
        answer: &Notify,
        admitting: &Notify,
    ) {
        let first = serving(actor.as_mut(), send(commands, "r1", "before")).await;
        assert!(matches!(first, SendOutcome::Active { .. }), "{first:?}");
        serving(actor.as_mut(), calls.reached.notified()).await;
        let due = serving(actor.as_mut(), send(commands, "due", "next")).await;
        is_pending(&due, "due");
        answer.notify_one();
        serving(actor, admitting.notified()).await;
    }

    #[tokio::test]
    async fn a_deferred_stop_goes_before_the_due_runs_first_writer_request() {
        use futures::FutureExt as _;

        let Rig {
            mut actor,
            commands,
            receiver,
            answer,
            calls,
            admitting,
            resume,
        } = Rig::new("due-stop-priority").await;
        let (probe, observed) = oneshot::channel();
        actor.due_request_probe = Some(probe);
        let mut actor = Box::pin(tokio::task::unconstrained(actor.serve(receiver)));
        hold_due(actor.as_mut(), &commands, &calls, &answer, &admitting).await;

        let (reply, mut stopped) = oneshot::channel();
        assert!(commands
            .send(LineageCmd::Cancel {
                run_id: RunId("due".into()),
                at: RunCancelAt::Now,
                reply,
            })
            .is_ok());
        // With admission still held, one poll reads and defers the stop. Unconstrained polling
        // prevents the channel's cooperative budget from postponing that read.
        assert!(futures::poll!(actor.as_mut()).is_pending());
        assert_eq!(stopped.try_recv(), Err(oneshot::error::TryRecvError::Empty));
        resume.notify_one();

        assert!(
            serving(actor.as_mut(), observed).await.unwrap(),
            "the writer request was served before the stop was recorded"
        );
        assert!(matches!(
            serving(actor.as_mut(), stopped).await.unwrap(),
            CancelOutcome::Ack
        ));
        serving(
            actor.as_mut(),
            wait_until("the stopped run leaves the actor", || async {
                let status = tests::status(&commands).await;
                (status == LineageStatus::Idle)
                    .then_some(())
                    .ok_or(format!("{status:?}"))
            }),
        )
        .await;
        assert!(
            calls.reached.notified().now_or_never().is_none(),
            "the due run called the model"
        );

        drop(commands);
        let session = wait_for("the session to close", actor, String::new).await;
        let records = session.open_log_records().await.unwrap();
        let start = records
            .iter()
            .position(|(_, record)| {
                matches!(record,
            Record::RunStart(start) if start.run_id == "due")
            })
            .unwrap();
        let stop = records
            .iter()
            .position(|(_, record)| {
                matches!(record,
            Record::CancelRequest(stop) if stop.run_id == "due")
            })
            .unwrap();
        let end = records.iter().position(|(_, record)| matches!(record,
            Record::RunEnd(end) if end.run_id == "due" && end.reason == broca_protocol::RunFinishReason::Cancelled)).unwrap();
        assert!(start < stop && stop < end);
        assert!(!records.iter().any(|(_, record)| matches!(record,
            Record::StepStart(step) if step.run_id == "due")));
    }

    #[tokio::test]
    async fn closing_the_command_channel_waits_for_the_due_runs_start() {
        let Rig {
            actor,
            commands,
            receiver,
            answer,
            calls,
            admitting,
            resume,
        } = Rig::new("due-channel-close").await;
        let mut actor = Box::pin(tokio::task::unconstrained(actor.serve(receiver)));
        hold_due(actor.as_mut(), &commands, &calls, &answer, &admitting).await;

        drop(commands);
        // The channel is closed and the actor can see that before the run offers its start.
        assert!(futures::poll!(actor.as_mut()).is_pending());
        resume.notify_one();
        answer.notify_one();
        let session = wait_for(
            "the actor to close after the start decision",
            actor,
            String::new,
        )
        .await;
        let records = session.open_log_records().await.unwrap();
        let starts = records.iter().filter(|(_, record)| matches!(record,
            Record::RunStart(start) if start.run_id == "due" && start.submission_id.as_deref() == Some("sub-due")));
        assert_eq!(
            starts.count(),
            1,
            "the completed admission must place the send"
        );
        assert_eq!(session.operations().queue.len(), 0);
    }
}

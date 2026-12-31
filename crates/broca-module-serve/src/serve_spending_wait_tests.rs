//! What ends a spending wait that has no turn of its own: the frame loop, driven over its real
//! connection, has to stop it for a CANCEL, for a drain and when the connection ends.

use broca_module::fork_answer::ForkError;
use broca_session_loop::spend_limit::{CallSpendContext, SpendUnavailable};
use tokio_util::sync::CancellationToken;

use super::*;

/// Answers a side question like the Spending Tracker's client while the Tracker is away: it waits
/// for nothing but the call's stop signal. The test keeps the signal, because a connection that
/// ends drops the call with it.
#[derive(Default)]
struct WaitingQuestion {
    waiting: tokio::sync::Mutex<Option<tokio::sync::oneshot::Sender<CancellationToken>>>,
}

#[async_trait::async_trait]
impl ServeHandler for WaitingQuestion {
    async fn authorize_session(
        &self,
        _session: &BrocaBindIdentity,
        _principal: Option<&broca_protocol::BindPrincipal>,
    ) -> Result<(), ServeError> {
        Ok(())
    }

    async fn fork_ask(
        &self,
        _session: &BrocaBindIdentity,
        _principal: Option<&broca_protocol::BindPrincipal>,
        _request: cortexkit_role_llm_runner::fork_answer::ForkAskRequest,
    ) -> Result<cortexkit_role_llm_runner::fork_answer::ForkAskReply, ForkError> {
        let stop = CallSpendContext::current().cancel;
        let waiting = self.waiting.lock().await.take().expect("one question");
        waiting.send(stop.clone()).unwrap();
        stop.cancelled().await;
        Err(ForkError::SpendCheckUnavailable(
            SpendUnavailable::unconfirmed_placement(),
        ))
    }

    async fn send(&self, _req: SendRequest) -> Result<SendResponse, ServeError> {
        unimplemented!()
    }
    async fn retract(
        &self,
        _session: &BrocaBindIdentity,
        _submission_id: broca_protocol::SubmissionId,
    ) -> Result<RetractResponse, ServeError> {
        unimplemented!()
    }
    async fn subscribe(
        &self,
        _session: &BrocaBindIdentity,
        _from: SubscribeFrom,
        _sink: mpsc::Sender<Delivery>,
    ) -> Result<(), ServeError> {
        unimplemented!()
    }
    async fn read(&self, _req: SessionReadRequest) -> Result<SessionReadResponse, ServeError> {
        unimplemented!()
    }
    async fn cancel(
        &self,
        _session: &BrocaBindIdentity,
        _run_id: broca_protocol::RunId,
    ) -> Result<CancelResponse, ServeError> {
        unimplemented!()
    }
    async fn status(&self, _session: &BrocaBindIdentity) -> Result<StatusResponse, ServeError> {
        unimplemented!()
    }
    async fn run_status(
        &self,
        _session: &BrocaBindIdentity,
        _run_id: broca_protocol::RunId,
    ) -> Result<RunStatusResponse, ServeError> {
        unimplemented!()
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Stop {
    Cancel,
    Drain,
    Goodbye,
}

/// The question's answer says why it ended. A CANCEL doesn't replace it with `cancelled`: the
/// question may already have reached the Tracker, and its call still has to clean up behind it.
#[tokio::test]
async fn a_spending_wait_outside_a_turn_ends_with_a_cancel_a_drain_and_its_connection() {
    for stop in [Stop::Cancel, Stop::Drain, Stop::Goodbye] {
        let (mut daemon, module) = tokio::io::duplex(64 * 1024);
        let (reader, writer) = tokio::io::split(module);
        let (waiting, asked) = tokio::sync::oneshot::channel();
        let handler = Arc::new(WaitingQuestion {
            waiting: tokio::sync::Mutex::new(Some(waiting)),
        });
        let serve = tokio::spawn(serve_connection(
            reader,
            writer,
            "broca",
            handler,
            Arc::new(test_registry(LineageRegistry::new(Arc::new(
                RefusingOpener,
            )))),
            VaultGauge::not_in_use(),
        ));
        bind_test_route(&mut daemon, "side-question").await;
        test_request_with(
            &mut daemon,
            cortexkit_role_llm_runner::ops::SESSION_FORK_ASK,
            3,
            serde_json::json!({"fork_id": "fork", "ask_id": "ask", "question": "Why?"}),
        )
        .await;
        let signal = tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, asked)
            .await
            .unwrap()
            .unwrap();
        assert!(!signal.is_cancelled(), "{stop:?}");

        let frame = match stop {
            Stop::Cancel => cancel_frame(1, 3),
            Stop::Drain => Frame::build(
                FrameType::Push,
                control_flags(),
                0,
                0,
                0,
                serde_json::to_vec(&subc_protocol::session::ModuleControlCommand::Draining {
                    reason: subc_protocol::RouteCloseReason::Restart,
                    deadline_ms: u64::MAX,
                })
                .unwrap(),
            )
            .unwrap(),
            Stop::Goodbye => goodbye(4),
        };
        write_frame(&mut daemon, &frame).await.unwrap();
        tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, signal.cancelled())
            .await
            .unwrap_or_else(|_| panic!("the wait went on after {stop:?}"));
        if stop != Stop::Goodbye {
            let answer = next_daemon_frame(&mut daemon).await;
            assert_eq!(
                (answer.header.ty, answer.header.corr),
                (FrameType::Error, 3),
                "{stop:?}"
            );
            assert_eq!(error_code(&answer), SpendUnavailable::CODE, "{stop:?}");
            write_frame(&mut daemon, &goodbye(5)).await.unwrap();
        }
        assert_eq!(serve.await.unwrap().unwrap(), ServeEnd::Goodbye);
    }
}

fn goodbye(corr: u64) -> Frame {
    Frame::build(FrameType::Goodbye, control_flags(), 0, 0, corr, vec![]).unwrap()
}

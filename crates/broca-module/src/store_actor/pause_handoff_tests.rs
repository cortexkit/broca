use super::*;
use crate::store_reads::{StoreReadOutcome, StoreReadReply, StoreReadRequest};
use broca_core::tool_plane::{DispatchKey, ProviderHeldReply};
use broca_core::{
    BatchCtx, DispatchResult, StubToolPlane, ToolManifest, ToolPlane, ToolPlaneError,
};
use broca_protocol::{Delivery, ToolCall, ToolCallId};
use broca_records::record::RunCancelAt;

pub(super) struct Tools {
    stub: StubToolPlane,
    hold_calls: bool,
}

impl Tools {
    pub(super) fn new(hold_calls: bool) -> Self {
        Self {
            stub: StubToolPlane::new(),
            hold_calls,
        }
    }
}

#[async_trait::async_trait]
impl ToolPlane for Tools {
    async fn batch_started(
        &self,
        ctx: &BatchCtx,
        calls: &[ToolCall],
        manifest: &ToolManifest,
    ) -> Result<(), ToolPlaneError> {
        self.stub.batch_started(ctx, calls, manifest).await
    }

    async fn batch_finished(&self, ctx: &BatchCtx) -> Result<(), ToolPlaneError> {
        self.stub.batch_finished(ctx).await
    }

    fn dispatch_target(&self, _: &BatchCtx, _: &ToolCallId) -> Option<String> {
        self.hold_calls.then(|| "example-tools".into())
    }

    async fn dispatch(&self, ctx: &BatchCtx, call: &ToolCall) -> DispatchResult {
        self.stub.dispatch(ctx, call).await
    }

    async fn dispatch_keyed(
        &self,
        ctx: &BatchCtx,
        call: &ToolCall,
        key: DispatchKey<'_>,
    ) -> DispatchResult {
        if !self.hold_calls {
            return self.stub.dispatch(ctx, call).await;
        }
        key.held_recorder
            .unwrap()
            .sync_held(&ProviderHeldReply {
                tool_call_id: call.tool_call_id.clone(),
                call_key: key.call_key.into(),
                module: "example-tools".into(),
                reason: "running".into(),
                detail_digest: None,
            })
            .await
            .unwrap();
        // The provider handed back the call and has no late result yet.
        std::future::pending().await
    }
}

impl Fixture {
    async fn pause_before_handoff(&mut self, reason: PauseReason) -> oneshot::Sender<()> {
        let (ready, mut parked) = oneshot::channel();
        let (release, wait) = oneshot::channel();
        *self.executor.pause_return.lock().unwrap() = Some((ready, wait));
        let admission = self.begin(RUN, broca_protocol::Delivery::Queue).await;
        // The loop has returned only after the pause's barrier. Keep serving writer requests
        // until it reaches that point, but don't let its task return to the actor yet.
        loop {
            let active = self.actor.run.as_mut().unwrap();
            tokio::select! {
                ready = &mut parked => { ready.unwrap(); break; }
                req = active.link.next() => self.actor.serve_request(req.unwrap()).await,
            }
        }
        assert!(matches!(
            admission.await.unwrap(),
            SendOutcome::Active { .. }
        ));
        assert_eq!(self.actor.unfinished_run().unwrap().paused, Some(reason));
        release
    }

    async fn next_request(&mut self) -> broca_session_loop::shared::Request {
        let active = self.actor.run.as_mut().unwrap();
        active.link.next().await.unwrap()
    }

    async fn request_end(&mut self, stop: Option<RunCancelAt>) {
        if let Some(at) = stop {
            assert_eq!(
                self.actor.cancel(&RunId(RUN.into()), at).await,
                CancelOutcome::Ack
            );
        } else {
            let reply = self
                .begin("replacement", Delivery::Interrupt)
                .await
                .await
                .unwrap();
            assert!(matches!(reply, SendOutcome::Pending { .. }), "{reply:?}");
        }
    }

    async fn assert_cancelled_once(&mut self) {
        let run_id = RunId(RUN.into());
        let request = StoreReadRequest::RunStatusReply(run_id.clone());
        let reply = match self.actor.store_read(&request).await {
            StoreReadOutcome::Served(reply) => *reply,
            StoreReadOutcome::Stored {
                position,
                live_step,
                ..
            } => {
                // Once the replacement starts, the actor may send the original run's status
                // to storage. Read it at that same position, with no writer running ahead.
                assert_eq!(position, self.actor.session.position());
                let reader = crate::store_status::Reader {
                    labels: Default::default(),
                    parts: &self.parts,
                    live: true,
                    settled: None,
                    session_name: &self.actor.key.session,
                    live_step: live_step.as_deref(),
                };
                StoreReadReply::RunStatusReply(
                    reader.run_status_reply(&self.actor.session, &run_id).await,
                )
            }
            StoreReadOutcome::Refused(error) => {
                panic!("run.status refused after handoff: {error:?}")
            }
            StoreReadOutcome::Reopen => panic!("the actor closed before answering run.status"),
        };
        let StoreReadReply::RunStatusReply(Ok(broca_wire::RunStatusReply::Run { status, .. })) =
            reply
        else {
            panic!("expected a run.status response");
        };
        assert!(
            matches!(*status, broca_wire::RunStatusResponse::Cancelled { .. }),
            "{status:?}"
        );
        let records = self.actor.session.open_log_records().await.unwrap();
        let terminals: Vec<_> = records
            .iter()
            .filter_map(|(_, record)| match record {
                Record::RunEnd(end) if end.run_id == RUN => Some(end.reason),
                _ => None,
            })
            .collect();
        assert_eq!(terminals, [broca_protocol::RunFinishReason::Cancelled]);
    }
}

#[tokio::test]
async fn pause_handoff_auth_required_stop_now() {
    check(PauseReason::AuthRequired, Some(RunCancelAt::Now)).await;
}

#[tokio::test]
async fn pause_handoff_stop_now() {
    for reason in [
        PauseReason::AccountLimit,
        PauseReason::Restart,
        PauseReason::ToolHeld,
        PauseReason::SpendLimit,
        PauseReason::SpendCheck,
    ] {
        check(reason, Some(RunCancelAt::Now)).await;
    }
}

#[tokio::test]
async fn pause_handoff_stop_at_next_step() {
    for reason in PAUSES {
        check(reason, Some(RunCancelAt::StepBoundary)).await;
    }
}

#[tokio::test]
async fn pause_handoff_interrupting_send() {
    for reason in PAUSES {
        check(reason, None).await;
    }
}

const PAUSES: [PauseReason; 6] = [
    PauseReason::AuthRequired,
    PauseReason::AccountLimit,
    PauseReason::Restart,
    PauseReason::ToolHeld,
    PauseReason::SpendLimit,
    PauseReason::SpendCheck,
];

fn lane(reason: PauseReason) -> Lane {
    match reason {
        PauseReason::AuthRequired => Lane::AuthRequired,
        PauseReason::AccountLimit => Lane::AccountLimit,
        PauseReason::Restart => Lane::Restart,
        PauseReason::ToolHeld => Lane::ToolHeld,
        PauseReason::SpendLimit => Lane::Admission,
        PauseReason::SpendCheck => Lane::SpendCheck,
        PauseReason::SpendingUnsettled => {
            unreachable!("no executor lane writes an unsettled pause")
        }
    }
}

async fn check(reason: PauseReason, stop: Option<RunCancelAt>) {
    let replacement = if reason == PauseReason::SpendCheck && stop.is_none() {
        vec![BudgetReply::answer(Verdict::allow())]
    } else {
        vec![]
    };
    let mut f = Fixture::new(
        &format!("handoff-{reason:?}-{stop:?}"),
        lane(reason),
        replacement,
    )
    .await;
    let release = f.pause_before_handoff(reason).await;
    f.request_end(stop).await;
    release.send(()).unwrap();
    f.actor.run_to_end().await;
    f.assert_cancelled_once().await;
    assert!(f.actor.session.operations().queue.is_empty());
    if stop.is_none() {
        assert_eq!(
            f.actor.session.operations().run.as_ref().unwrap().run_id,
            "replacement"
        );
    }
}

#[tokio::test]
async fn pause_handoff_failed_stop_waits_for_reopen() {
    let mut f = Fixture::new("handoff-failed-stop", Lane::AuthRequired, vec![]).await;
    let release = f.pause_before_handoff(PauseReason::AuthRequired).await;
    f.request_end(Some(RunCancelAt::StepBoundary)).await;
    f.backend.fail_once(0);
    release.send(()).unwrap();
    f.actor.run_current_to_end().await;
    f.actor.run_current_to_end().await;
    assert!(
        f.actor.session.poisoned(),
        "the cancellation append must fail"
    );
    assert!(f.actor.run.is_none(), "do not start the failed job again");

    let mut f = f.reopen().await;
    f.actor.run_to_end().await;
    f.assert_cancelled_once().await;
}

#[tokio::test]
async fn pause_handoff_failed_held_interrupt_waits_for_reopen() {
    let mut f = Fixture::new("handoff-failed-interrupt", Lane::ToolHeld, vec![]).await;
    let release = f.pause_before_handoff(PauseReason::ToolHeld).await;
    f.executor.fail_cancellation.store(true, Ordering::SeqCst);
    f.request_end(None).await;
    // The accepted interrupt must record cancellation before the handoff: the queued send
    // by itself would normally wait for the provider's result.
    let records = f.actor.session.open_log_records().await.unwrap();
    assert!(records.iter().any(|(_, record)| matches!(record,
        Record::CancelRequest(request) if request.run_id == RUN && request.at == CancelPoint::Now
    )));
    release.send(()).unwrap();
    f.actor.run_current_to_end().await;
    f.actor.run_current_to_end().await;
    assert!(!f.executor.fail_cancellation.load(Ordering::SeqCst));
    assert!(f.actor.run.is_none(), "do not start the failed job again");
    assert_eq!(
        f.actor.unfinished_run().unwrap().paused,
        Some(PauseReason::ToolHeld)
    );

    let mut f = f.reopen().await;
    f.actor.run_to_end().await;
    f.assert_cancelled_once().await;
    assert!(f.actor.session.operations().queue.is_empty());
}

#[tokio::test]
async fn pause_handoff_idle_held_interrupt_is_still_refused() {
    let mut f = Fixture::new("handoff-idle-held", Lane::ToolHeld, vec![]).await;
    f.start().await;
    assert!(f.actor.run.is_none());
    let reply = f
        .begin("replacement", Delivery::Interrupt)
        .await
        .await
        .unwrap();
    assert!(
        matches!(reply, SendOutcome::RunPaused { run_id, reason: PauseReason::ToolHeld } if run_id.0 == RUN)
    );
    assert!(f.actor.session.operations().queue.is_empty());
    assert_eq!(f.actor.unfinished_run().unwrap().cancel, None);
}

/// The run decides to pause on a held call, and before its pause is written the actor accepts an
/// interrupt. The caller hears `pending`, as for any running run, so the run must end for it
/// rather than keep it waiting for the provider's late result.
#[tokio::test]
async fn pause_handoff_interrupt_accepted_before_the_held_pause_is_written() {
    let mut f = Fixture::new("handoff-before-held-pause", Lane::ToolHeld, vec![]).await;
    let _admission = f.begin(RUN, Delivery::Queue).await;
    let recorded_hold = |f: &Fixture| {
        let batch = f.actor.unfinished_run()?.open_batch.as_ref()?;
        batch.held_reply(0).cloned()
    };
    // Once the hold is recorded, only that call is left, so the run's next request asks to write
    // its pause. The actor takes the caller's interrupt first.
    let pausing = loop {
        let active = f.actor.run.as_mut().unwrap();
        let request = active.link.next().await.unwrap();
        if recorded_hold(&f).is_some() {
            break request;
        }
        f.actor.serve_request(request).await;
    };
    assert_eq!(f.actor.unfinished_run().unwrap().paused, None);
    f.request_end(None).await;
    f.actor.serve_request(pausing).await;
    f.actor.run_to_end().await;
    f.assert_cancelled_once().await;
    assert!(f.actor.session.operations().queue.is_empty());
    assert_eq!(
        f.actor.session.operations().run.as_ref().unwrap().run_id,
        "replacement"
    );
}

/// The same moment for every pause and every way to end a run: the run has asked for its pause
/// to be written, and the actor takes the caller's stop or interrupt first. A pause can follow
/// any number of the run's requests, so a first run counts them and a second, alike, is stopped
/// before the last. The spending limit is met by a run already going: one met at admission is
/// written with the run's start, before which there is no run to end.
#[tokio::test]
async fn pause_handoff_end_accepted_before_the_pause_is_written() {
    for reason in PAUSES {
        for stop in [
            Some(RunCancelAt::Now),
            Some(RunCancelAt::StepBoundary),
            None,
        ] {
            let name = format!("handoff-before-{reason:?}-{stop:?}");
            let lane = match reason {
                PauseReason::SpendLimit => Lane::Continuation,
                reason => lane(reason),
            };
            // One budget answer for each model call that could ask for one, the replacement's
            // included.
            let replies = || {
                let answer = || {
                    BudgetReply::answer(Verdict::allow_with_hold("example-hold", RESET + 600_000))
                };
                std::iter::repeat_with(answer).take(4).collect()
            };
            let mut counted = Fixture::new(&format!("{name}-counted"), lane, replies()).await;
            let _admission = counted.begin(RUN, Delivery::Queue).await;
            let mut before_pause = 0;
            loop {
                let request = counted.next_request().await;
                counted.actor.serve_request(request).await;
                if counted.actor.unfinished_run().and_then(|run| run.paused) == Some(reason) {
                    break;
                }
                before_pause += 1;
            }

            let mut f = Fixture::new(&name, lane, replies()).await;
            let _admission = f.begin(RUN, Delivery::Queue).await;
            for _ in 0..before_pause {
                let request = f.next_request().await;
                f.actor.serve_request(request).await;
            }
            let pausing = f.next_request().await;
            assert_eq!(f.actor.unfinished_run().unwrap().paused, None, "{name}");
            f.request_end(stop).await;
            f.actor.serve_request(pausing).await;
            f.actor.run_to_end().await;
            f.assert_cancelled_once().await;
            assert!(f.actor.session.operations().queue.is_empty(), "{name}");
        }
    }
}

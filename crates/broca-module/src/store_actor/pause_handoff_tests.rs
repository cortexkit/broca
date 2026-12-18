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

const PAUSES: [PauseReason; 5] = [
    PauseReason::AuthRequired,
    PauseReason::AccountLimit,
    PauseReason::Restart,
    PauseReason::ToolHeld,
    PauseReason::SpendLimit,
];

fn lane(reason: PauseReason) -> Lane {
    match reason {
        PauseReason::AuthRequired => Lane::AuthRequired,
        PauseReason::AccountLimit => Lane::AccountLimit,
        PauseReason::Restart => Lane::Restart,
        PauseReason::ToolHeld => Lane::ToolHeld,
        PauseReason::SpendLimit => Lane::Admission,
    }
}

async fn check(reason: PauseReason, stop: Option<RunCancelAt>) {
    let mut f = Fixture::new(
        &format!("handoff-{reason:?}-{stop:?}"),
        lane(reason),
        vec![],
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

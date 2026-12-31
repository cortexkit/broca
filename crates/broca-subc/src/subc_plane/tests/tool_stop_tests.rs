use super::*;
use broca_core::tool_plane::{
    DispatchSignals, LiveWithdrawalReport, ProviderHeldLifecycle, ProviderHeldReply,
};
use serde_json::{json, Value};
use subc_protocol::{Frame, FrameType};

fn rig() -> (
    SubcToolPlane,
    crate::connection::InProcessModuleEnd,
    tokio::io::DuplexStream,
) {
    let (conn, route, module) = SubcConnection::in_process_for_test(7, 1);
    let ingress = conn.test_ingress();
    let plane = SubcToolPlane::with_connection(
        Arc::new(InProcessWireConnection {
            conn,
            route,
            close_on_wire: true,
        }),
        "aft",
    );
    (plane, module, ingress)
}

struct Reports(tokio::sync::mpsc::UnboundedSender<Option<Value>>);

#[async_trait]
impl ProviderHeldLifecycle for Reports {
    async fn wait(&self, _: &BatchCtx, _: &ToolCall, _: &ProviderHeldReply) -> DispatchResult {
        unreachable!("the provider did not hold this call")
    }

    async fn live_withdrawal_finished(&self, module: &str, call_key: &str, answer: Option<Value>) {
        assert_eq!((module, call_key), ("aft", "stopped-key"));
        self.0.send(answer).unwrap();
    }
}

#[tokio::test]
async fn one_person_stop_withdrawal_is_acknowledged_on_the_dispatch_route() {
    let (plane, mut module, _ingress) = rig();
    let ctx = batch_ctx("stop-withdrawal");
    let call = call("read");
    let (report, mut reports) = tokio::sync::mpsc::unbounded_channel();
    let (steer, watch) = tokio::sync::watch::channel(Default::default());
    let cancel = CancellationToken::new();
    let signals = ToolOpenGuard::new(Some(&cancel), None)
        .with_steer_yields(Some(broca_core::tool_plane::SteerYields(watch)))
        .signals()
        .with_live_withdrawal(Some(LiveWithdrawalReport {
            lifecycle: Arc::new(Reports(report)),
            module: "aft".into(),
            federated: false,
        }));
    let stopped = async {
        let (original, _) = call_keepalive::bound_request(&mut module).await;
        steer.send_modify(|signal| signal.note_cancel_reason(Some("person_stopped".into())));
        cancel.cancel();
        let withdrawal = module.next_request().await;
        assert_eq!(withdrawal.header.channel, original.header.channel);
        let request: Value = serde_json::from_slice(&withdrawal.body).unwrap();
        assert_eq!(request["name"], "tool.withdraw");
        assert_eq!(
            request["arguments"],
            json!({"call_key":"stopped-key", "reason":"person_stopped"})
        );
        withdrawal
    };
    let (result, withdrawal) = broca_test_support::wait_for(
        "a stopped tool call and its withdrawal",
        async {
            tokio::join!(
                plane.dispatch_approved(&ctx, &call, "{}", "stopped-key", &signals),
                stopped
            )
        },
        String::new,
    )
    .await;
    assert!(
        matches!(result, DispatchResult::SentButOutcomeUnknown { reason }
        if reason == "subc transport: tool call abandoned: run cancelled or stopped")
    );
    assert_eq!(
        plane.routes.lock().unwrap().len(),
        1,
        "stopping one call must not evict its open route"
    );
    assert!(module.reply(&withdrawal, br#"{"answer":"withdrawn"}"#.to_vec()));
    assert_eq!(
        broca_test_support::wait_for(
            "the live withdrawal acknowledgement",
            reports.recv(),
            String::new
        )
        .await,
        Some(Some(json!({"answer":"withdrawn"})))
    );
    let remaining = module.take_written_for_test();
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].header.ty, FrameType::Cancel);
}

/// A stop and the end of the route can come together. The plane then forgets the route as after any
/// other end, or the next call would go out on a route that is gone, and the call still reads as
/// one that was stopped.
#[tokio::test]
async fn a_stopped_call_whose_route_ended_leaves_no_route_behind() {
    let (conn, route, mut module) = SubcConnection::in_process_for_test(7, 1);
    let wire = Arc::new(InProcessWireConnection {
        conn,
        route,
        close_on_wire: true,
    });
    let plane = SubcToolPlane::with_connection(wire.clone(), "aft");
    let ctx = batch_ctx("stop-and-route-end");
    let call = call("read");
    let cancel = CancellationToken::new();
    let signals = DispatchSignals::new(Some(&cancel), None);
    let cut = async {
        call_keepalive::bound_request(&mut module).await;
        assert_eq!(plane.routes.lock().unwrap().len(), 1);
        wire.conn.end_test_route(&route);
        cancel.cancel();
    };
    let (result, ()) = broca_test_support::wait_for(
        "the call to be cut",
        async {
            tokio::join!(
                plane.dispatch_approved(&ctx, &call, "{}", "stopped-key", &signals),
                cut
            )
        },
        String::new,
    )
    .await;
    assert!(
        matches!(&result, DispatchResult::SentButOutcomeUnknown { reason }
        if reason == "subc transport: tool call abandoned: run cancelled or stopped"),
        "{result:?}"
    );
    assert!(plane.routes.lock().unwrap().is_empty());
}

#[cfg(feature = "test-route-close")]
#[tokio::test(start_paused = true)]
async fn tool_stop_does_not_send_another_owners_pending_goodbye() {
    let (conn, route, mut module) = SubcConnection::in_process_for_test(7, 1);
    let wire = Arc::new(InProcessWireConnection {
        conn,
        route,
        close_on_wire: true,
    });
    let plane = SubcToolPlane::with_connection(wire.clone(), "aft");
    let ctx = batch_ctx("stop-during-route-close");
    let call = call("read");
    let cancel = CancellationToken::new();
    let signals = DispatchSignals::new(Some(&cancel), None);
    let dispatch = plane.dispatch_approved(&ctx, &call, "{}", "stopped-key", &signals);
    tokio::pin!(dispatch);
    broca_test_support::wait_for(
        "the tool request before its route is closed",
        async {
            tokio::select! {
                reply = &mut dispatch => panic!("the call ended before dispatch: {reply:?}"),
                _ = call_keepalive::bound_request(&mut module) => {},
            }
        },
        String::new,
    )
    .await;

    // The failed close retires the route but leaves its Goodbye pending for a retry by
    // the original closer, not by the cancelled dispatch.
    wire.conn.fail_next_goodbye_for_test();
    assert!(matches!(
        wire.conn.route_close(&route).await,
        Err(ConnError::Transport(_))
    ));
    assert!(!wire.conn.route_is_open(&route));
    cancel.cancel();
    broca_test_support::wait_for("the stopped call's outcome", dispatch, String::new).await;

    // Tokio's paused clock lets any background close write before the timeout elapses.
    let unsolicited =
        tokio::time::timeout(Duration::from_secs(1), module.next_closed_route()).await;
    assert!(
        unsolicited.is_err(),
        "dispatch cancellation sent a Goodbye owned by the route closer: {unsolicited:?}"
    );
    wire.conn.route_close(&route).await.unwrap();
    assert_eq!(module.next_closed_route().await, route.channel);
}

#[tokio::test]
async fn late_terminal_for_cancelled_call_does_not_answer_next_call_on_route() {
    let (plane, mut module, mut ingress) = rig();
    let ctx = batch_ctx("stop-then-call");
    let first = call("read");
    let cancel = CancellationToken::new();
    let signals = DispatchSignals::new(Some(&cancel), None);
    let cut = async {
        let (request, _) = call_keepalive::bound_request(&mut module).await;
        cancel.cancel();
        request
    };
    let (result, first_request) = broca_test_support::wait_for(
        "the original tool call to be cut",
        async {
            tokio::join!(
                plane.dispatch_approved(&ctx, &first, "{}", "first", &signals),
                cut
            )
        },
        String::new,
    )
    .await;
    assert!(matches!(
        result,
        DispatchResult::SentButOutcomeUnknown { .. }
    ));
    assert_eq!(
        plane.routes.lock().unwrap().len(),
        1,
        "the provider route remains cached"
    );

    let next = ToolCall {
        tool_call_id: ToolCallId("next-call".into()),
        ..first
    };
    let answers = async {
        let request = module.next_request().await;
        assert_eq!(request.header.channel, first_request.header.channel);
        assert_eq!(request.header.epoch, first_request.header.epoch);
        assert_ne!(request.header.corr, first_request.header.corr);
        let late_refusal =
            serde_json::to_vec(&subc_protocol::ErrorBody::new("cancelled", "old call")).unwrap();
        let reply = |request: &Frame, ty, body| {
            Frame::build(
                ty,
                request.header.flags,
                request.header.channel,
                request.header.epoch,
                request.header.corr,
                body,
            )
            .unwrap()
        };
        subc_transport::write_frame(
            &mut ingress,
            &reply(&first_request, FrameType::Error, late_refusal),
        )
        .await
        .unwrap();
        let ok = serde_json::to_vec(&successful_tool_reply("new call").unwrap()).unwrap();
        subc_transport::write_frame(&mut ingress, &reply(&request, FrameType::Response, ok))
            .await
            .unwrap();
    };
    let (outcome, ()) = broca_test_support::wait_for(
        "the next call's own terminal",
        async {
            let signals = DispatchSignals::default();
            tokio::join!(
                plane.dispatch_approved(&ctx, &next, "{}", "next", &signals),
                answers
            )
        },
        String::new,
    )
    .await;
    assert!(matches!(outcome, DispatchResult::Completed(result) if !result.is_error()));
}

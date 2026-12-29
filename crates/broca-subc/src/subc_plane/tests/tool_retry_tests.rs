use super::*;
use subc_protocol::{ErrorBody, Flags, Frame, FrameType, Priority};
use subc_transport::write_frame;

async fn assert_provider_refusal_is_terminal(body: subc_protocol::ErrorBody) {
    let conn = ScriptedToolPlaneConnection::new(
        vec![Vec::new(); 3],
        vec![
            Err(ConnError::Rejected(crate::connection::decode_error_body(
                &serde_json::to_vec(&body).unwrap(),
            ))),
            successful_tool_reply("must not reexecute"),
        ],
    );
    let plane = SubcToolPlane::with_connection(conn.clone(), "aft");
    let ctx = batch_ctx("provider-refusal");
    let call = call("read");
    plane
        .batch_started(
            &ctx,
            std::slice::from_ref(&call),
            &ToolManifest::from_tools(vec![request_tool("read", Some("aft"))]),
        )
        .await
        .unwrap();

    let outcome = plane.dispatch(&ctx, &call).await;
    assert_eq!(
        conn.tool_calls.load(Ordering::SeqCst),
        1,
        "provider code {} must not allow a second dispatch",
        body.code,
    );
    assert!(matches!(outcome, DispatchResult::Completed(result) if result.is_error()));
}

#[tokio::test(start_paused = true)]
async fn a_provider_using_daemon_codes_never_gets_a_second_call() {
    for code in ["module_reloading", "unknown_channel", "stale_route_epoch"] {
        assert_provider_refusal_is_terminal(subc_protocol::ErrorBody::new(code, "provider error"))
            .await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_provider_copying_the_daemon_upgrade_reason_never_gets_a_second_call() {
    if !crate::daemon_upgrade::run_in_test_child(
        module_path!(),
        "a_provider_copying_the_daemon_upgrade_reason_never_gets_a_second_call",
    ) {
        return;
    }
    // A real notice elsewhere in the process is not proof about this particular reply.
    let ceiling = Instant::now() + Duration::from_secs(30);
    crate::daemon_upgrade::announce(ceiling);
    crate::daemon_upgrade::resumed(ceiling);
    assert_provider_refusal_is_terminal(
        subc_protocol::ErrorBody::module_reloading_for_daemon_upgrade("provider error"),
    )
    .await;
    crate::daemon_upgrade::abandon();
}

#[derive(Clone, Copy)]
enum Reply {
    Refusal(&'static str, bool),
    Upgrade,
    WrongChannel,
    WrongEpoch,
    WrongCorr,
    Goodbye,
    NoAnswer,
    Disconnect,
    Success,
}

async fn wire_dispatch(target: &str, approved: bool, replies: &[Reply]) -> DispatchResult {
    let (conn, route, mut module) = SubcConnection::in_process_for_test(7, 1);
    let mut ingress = conn.test_ingress();
    let plane = SubcToolPlane::with_connection(
        Arc::new(InProcessWireConnection {
            conn,
            route,
            close_on_wire: false,
        }),
        "aft",
    )
    .with_reply_fallback_for_test(1_200);
    let ctx = batch_ctx("retry-on-wire");
    let call = call("read");
    let manifest = if approved {
        pinned_plan(target, "read")
    } else {
        ToolManifest::from_tools(vec![request_tool("read", Some(target))])
    };
    let args = r#"{"path":"notes.txt"}"#;
    let dispatch = async {
        plane
            .batch_started(&ctx, std::slice::from_ref(&call), &manifest)
            .await
            .unwrap();
        if approved {
            plane
                .dispatch_approved(&ctx, &call, args, "lineage:7", &Default::default())
                .await
        } else {
            plane.dispatch(&ctx, &call).await
        }
    };
    let peer = async {
        let mut original: Option<Frame> = None;
        for (i, reply) in replies.iter().enumerate() {
            let channel = 7 + u16::try_from(i).unwrap();
            let bind = module.next_request().await;
            assert_eq!(bind.header.channel, 0);
            let body =
                serde_json::from_slice::<subc_control::ClientControlRequest>(&bind.body).unwrap();
            assert!(
                matches!(body, subc_control::ClientControlRequest::RouteOpen {
                target: subc_protocol::RouteTarget::ToolProvider { module_id }, ..
            } if module_id == target)
            );
            let answer = subc_control::ClientControlResponse::RouteOpen {
                route_channel: channel,
                route_epoch: 1,
                request_window: None,
                watch_window: None,
            };
            write_frame(
                &mut ingress,
                &Frame::build(
                    FrameType::Response,
                    bind.header.flags,
                    0,
                    0,
                    bind.header.corr,
                    serde_json::to_vec(&answer).unwrap(),
                )
                .unwrap(),
            )
            .await
            .unwrap();

            let request = module.next_request().await;
            assert_eq!(request.header.channel, channel);
            if let Some(first) = &original {
                assert_ne!(request.header.corr, first.header.corr);
                assert_eq!(
                    request.body, first.body,
                    "the resend must use the same body"
                );
            } else if approved {
                let body: serde_json::Value = serde_json::from_slice(&request.body).unwrap();
                assert_eq!(body["tool_call_id"], call.tool_call_id.0);
                assert_eq!(body["call_key"], "lineage:7");
                assert_eq!(
                    body["arguments"],
                    serde_json::from_str::<serde_json::Value>(args).unwrap()
                );
                assert_eq!(body["preset"], "frozen-preset");
                let pin = broca_core::projection::schema_pin_text("read", &frozen_pin()).unwrap();
                assert_eq!(body["schema_pin"], pin);
            }
            if matches!(reply, Reply::Disconnect) {
                drop(ingress);
                return;
            }
            if let Some(frame) = reply.frame(&request) {
                write_frame(&mut ingress, &frame).await.unwrap();
            }
            original.get_or_insert(request);
        }
    };
    let (outcome, ()) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(dispatch, peer)
    })
    .await
    .expect("dispatch must finish after the scripted wire attempts");
    assert!(module
        .take_written_for_test()
        .iter()
        .all(|frame| frame.header.ty != FrameType::Request));
    outcome
}

impl Reply {
    fn frame(self, request: &Frame) -> Option<Frame> {
        let mut channel = request.header.channel;
        let mut epoch = request.header.epoch;
        let mut corr = request.header.corr;
        let flags = Flags::new(false, Priority::Interactive, false);
        let (ty, flags, body) = match self {
            Self::Success => (
                FrameType::Response,
                flags,
                br#"{"content":[],"isError":false}"#.to_vec(),
            ),
            Self::NoAnswer | Self::Disconnect => return None,
            Self::Goodbye => {
                corr = 0;
                (FrameType::Goodbye, flags.with_daemon_origin(), Vec::new())
            }
            other => {
                let (body, daemon_origin) = match other {
                    Self::Refusal(code, daemon_origin) => {
                        (ErrorBody::new(code, "refused"), daemon_origin)
                    }
                    Self::Upgrade => (
                        ErrorBody::module_reloading_for_daemon_upgrade("switching daemon"),
                        true,
                    ),
                    Self::WrongChannel | Self::WrongEpoch | Self::WrongCorr => {
                        match other {
                            Self::WrongChannel => channel += 1,
                            Self::WrongEpoch => epoch += 1,
                            Self::WrongCorr => corr += 1,
                            _ => unreachable!(),
                        }
                        (ErrorBody::new("unknown_channel", "not this request"), true)
                    }
                    _ => unreachable!(),
                };
                let flags = if daemon_origin {
                    flags.with_daemon_origin()
                } else {
                    flags
                };
                (FrameType::Error, flags, serde_json::to_vec(&body).unwrap())
            }
        };
        Some(Frame::build(ty, flags, channel, epoch, corr, body).unwrap())
    }
}

#[tokio::test(start_paused = true)]
async fn flagged_daemon_refusals_resend_identical_approved_wire_body() {
    for code in ["module_reloading", "unknown_channel", "stale_route_epoch"] {
        assert_completed_success(
            wire_dispatch("aft", true, &[Reply::Refusal(code, true), Reply::Success]).await,
        );
    }
}

#[tokio::test(start_paused = true)]
async fn an_upgrade_refusal_shares_the_wire_retry_budget() {
    if !crate::daemon_upgrade::run_in_test_child(
        module_path!(),
        "an_upgrade_refusal_shares_the_wire_retry_budget",
    ) {
        return;
    }
    let ceiling = Instant::now() + Duration::from_secs(30);
    crate::daemon_upgrade::announce(ceiling);
    crate::daemon_upgrade::resumed(ceiling);
    assert_completed_success(wire_dispatch("aft", true, &[Reply::Upgrade, Reply::Success]).await);
    for first in [Reply::Refusal("module_reloading", true), Reply::Upgrade] {
        let result = wire_dispatch("aft", true, &[first, Reply::Upgrade]).await;
        let DispatchResult::Completed(result) = result else {
            panic!("a second refusal should be an unavailable result, got {result:?}");
        };
        assert!(matches!(stored(result).output, ToolOutput::Error {
            code: Some(code), nothing_sent: Some(true), ..
        } if code == "module_reloading"));
    }
    crate::daemon_upgrade::abandon();
}

#[tokio::test(start_paused = true)]
async fn wrong_reply_identity_or_missing_terminal_never_resends() {
    for reply in [
        Reply::WrongChannel,
        Reply::WrongEpoch,
        Reply::WrongCorr,
        Reply::NoAnswer,
        Reply::Goodbye,
        Reply::Disconnect,
    ] {
        let result = wire_dispatch("aft", false, &[reply]).await;
        assert!(
            matches!(result, DispatchResult::SentButOutcomeUnknown { .. }),
            "{result:?}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn only_the_actual_direct_aft_target_can_refuse_before_start() {
    for code in ["route_not_bound", "route_reclaimed"] {
        let provider = Reply::Refusal(code, false);
        assert_completed_success(wire_dispatch("aft", false, &[provider, Reply::Success]).await);
        for result in [
            wire_dispatch("other-provider", false, &[provider]).await,
            wire_dispatch("aft", false, &[Reply::Refusal(code, true)]).await,
        ] {
            assert!(matches!(result, DispatchResult::Completed(result) if result.is_error()));
        }
    }
    for daemon_origin in [false, true] {
        let reply = Reply::Refusal("outcome_unknown_root_reclaimed", daemon_origin);
        assert!(matches!(
            wire_dispatch("aft", false, &[reply]).await,
            DispatchResult::SentButOutcomeUnknown { .. }
        ));
    }
}

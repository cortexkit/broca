use super::*;
use crate::connection::{ApprovedCallError, InProcessModuleEnd, ToolReplyDeadline};
use broca_core::tool_plane::{
    DispatchSignals, SteerYield, SteerYieldState, SteerYields, ToolOpenGuard,
};
use subc_protocol::FrameType;

fn assert_yield_log(
    capture: &broca_test_support::LogCapture,
    ctx: &BatchCtx,
    wire_reason: &str,
    outcome: (&str, &str),
) {
    let message = if outcome.0 == "answer" {
        "tool yield answered"
    } else {
        "tool yield skipped"
    };
    let events = capture.events();
    let events = events
        .iter()
        .filter(|event| event.target == "tool_yield" && event.message() == message)
        .collect::<Vec<_>>();
    let [event] = events.as_slice() else {
        panic!("expected one {message} event, got {events:?}");
    };
    assert_eq!(event.level, tracing::Level::INFO);
    assert_eq!(
        event.fields["session_address"],
        broca_core::session_addr(&ctx.bind)
    );
    assert_eq!(event.fields["run_id"], ctx.run_id.0);
    assert_eq!(event.fields["call_id"], "call");
    assert_eq!(event.fields["provider"], "provider");
    assert_eq!(event.fields["mechanism"], "live_yield");
    assert_eq!(event.fields["reason"], wire_reason);
    assert_eq!(event.fields[outcome.0], outcome.1);
    if outcome.0 == "answer" {
        assert!(event.fields["elapsed_ms"].parse::<u64>().is_ok());
    }
    assert!(!event
        .fields
        .values()
        .any(|value| value.contains(&ctx.bind.project_root.to_string_lossy()[..])));
}

/// Keep the real request, reply, and abandonment machinery; only route discovery is local.
struct Wire {
    conn: SubcConnection,
    route: RouteHandle,
    consumer_module_id: Option<&'static str>,
    catalog: Mutex<Option<serde_json::Value>>,
    catalog_reads: AtomicUsize,
    /// The launch the daemon lists the provider under, when it names one.
    spawn: Mutex<Option<u64>>,
    /// The provider takes catalog requests and never answers them.
    silent: AtomicBool,
}

#[async_trait]
impl ToolPlaneConnection for Wire {
    fn consumer_module_id(&self) -> Option<&str> {
        self.consumer_module_id
    }
    fn took_steer_yield(&self, call_key: &str) -> bool {
        self.conn.took_steer_yield(call_key)
    }
    async fn catalog_list(&self) -> Result<Arc<Vec<CatalogEntry>>, ConnError> {
        if self.catalog.lock().unwrap().is_some() {
            let mut listed = crate::subc_plane::tests::run_transport_tests::inventory("aft");
            if let Some(spawn) = *self.spawn.lock().unwrap() {
                listed[0].incarnation = Some("daemon".into());
                listed[0].spawn = Some(spawn);
            }
            Ok(Arc::new(listed))
        } else {
            Ok(Arc::new(Vec::new()))
        }
    }
    async fn route_open(
        &self,
        _: &str,
        _: &BindIdentity,
        _: Option<&ScopeSelector>,
    ) -> Result<RouteHandle, ConnError> {
        Ok(self.route)
    }
    async fn route_open_dispatch(
        &self,
        _: &str,
        _: &BindIdentity,
        _: Option<&ScopeSelector>,
        _: RouteShape,
        installed: bool,
        _aft_harness: Option<Arc<crate::provider_catalog::AftHarness>>,
    ) -> Result<RouteHandle, ConnError> {
        let mut route = self.route;
        route.reads_tool_result = installed;
        route.reads_held_reply = installed;
        route.declares_call_yield = installed;
        Ok(route)
    }
    async fn route_close(&self, _: &RouteHandle) -> Result<(), ConnError> {
        Ok(())
    }
    fn route_is_open(&self, _: &RouteHandle) -> bool {
        true
    }
    async fn server_capabilities(&self) -> Result<Vec<String>, ConnError> {
        Ok(vec![CAP_SCOPES_V1.into()])
    }
    async fn tool_call(
        &self,
        _: &RouteHandle,
        name: &str,
        _: &serde_json::Value,
        _: Option<&str>,
        _: Duration,
        preset: Option<&str>,
    ) -> Result<serde_json::Value, ConnError> {
        assert_eq!(name, "tool.catalog");
        assert_eq!(
            preset,
            Some("worker"),
            "AFT catalog calls need the item preset on the envelope too"
        );
        self.catalog_reads.fetch_add(1, Ordering::SeqCst);
        if self.silent.load(Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
        Ok(self.catalog.lock().unwrap().clone().unwrap())
    }
    async fn tool_call_staged(
        &self,
        route: &RouteHandle,
        call: &ToolCall,
        deadline: ToolReplyDeadline,
        preset: Option<&str>,
        key: Option<&str>,
        pin: Option<&str>,
        signals: &DispatchSignals,
    ) -> Result<serde_json::Value, ApprovedCallError> {
        self.conn
            .tool_call_raw_yieldable_guarded(
                route,
                &call.tool_name,
                &call.input.to_string(),
                Some(&call.tool_call_id.0),
                deadline.duration,
                deadline.declared,
                preset,
                key,
                pin,
                signals,
                deadline.yield_provider.as_deref(),
                deadline.yield_log,
            )
            .await
    }
}

fn wire() -> (Arc<Wire>, InProcessModuleEnd) {
    wire_with_consumer_module(Some("broca"))
}

fn wire_with_consumer_module(
    consumer_module_id: Option<&'static str>,
) -> (Arc<Wire>, InProcessModuleEnd) {
    let (conn, route, module) = SubcConnection::in_process_for_test(7, 1);
    (
        Arc::new(Wire {
            conn,
            route,
            consumer_module_id,
            catalog: Mutex::default(),
            catalog_reads: AtomicUsize::new(0),
            spawn: Mutex::default(),
            silent: AtomicBool::new(false),
        }),
        module,
    )
}

mod run_transport_store;

#[tokio::test]
async fn held_release_catches_a_steer_that_the_held_frame_beat() {
    tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
        for reason in [
            None,
            Some(SteerYield::UrgentNotice),
            Some(SteerYield::PersonMessage),
        ] {
            let (wire, mut provider) = wire();
            let rig = Rig::new(true, true, true, true);
            let plane = SubcToolPlane::with_connection(wire, "provider")
                .with_provider_held_support(rig.clone(), rig.clone());
            let ctx = ctx();
            let call = call("call");
            plane
                .batch_started(
                    &ctx,
                    std::slice::from_ref(&call),
                    &manifest_with_yield(Some("tool-result/v1"), true, true),
                )
                .await
                .unwrap();
            plane
                .register_dispatch_group(&ctx, &[registration(&call, "lineage:1", false)])
                .await
                .unwrap();
            let (steers, seen) = tokio::sync::watch::channel(SteerYieldState::default());
            steers.send_modify(|state| state.record(SteerYield::PersonMessage));
            let guard = ToolOpenGuard::default().with_steer_yields(Some(SteerYields(seen)));
            let mut dispatch = Box::pin(plane.dispatch_guarded(
                &ctx,
                &call,
                Some(DispatchKey {
                    call_key: "lineage:1",
                    held_recorder: Some(rig.as_ref()),
                }),
                &guard,
            ));
            assert!(futures::poll!(&mut dispatch).is_pending());
            let original = provider.next_request().await;
            assert!(provider.reply(
                &original,
                serde_json::to_vec(&json!({
                    "content":[{"type":"text","text":"not terminal"}],
                    "held":{"reason":"running","detail":{"ticket":1}},
                }))
                .unwrap()
            ));
            if let Some(reason) = reason {
                steers.send_modify(|state| state.record(reason));
            }
            assert!(rig.releases.lock().unwrap().is_empty());
            completed(dispatch.await);
            let releases = rig.releases.lock().unwrap();
            assert_eq!(
                releases
                    .iter()
                    .map(|release| release.reason)
                    .collect::<Vec<_>>(),
                reason.into_iter().collect::<Vec<_>>()
            );
            if let Some(release) = releases.first() {
                assert_eq!(release.call.call_key, "lineage:1");
                assert_eq!(release.call.bind, ctx.bind);
            }
            assert!(
                provider.try_frame().is_none(),
                "the final frame won the live yield race"
            );
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn stop_yields_once_on_the_original_route_and_held_final_never_cancels() {
    tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
    for final_held in [false, true] {
        let (wire, mut provider) = wire();
        let rig = Rig::new(true, true, true, true);
        let plane = SubcToolPlane::with_connection(wire, "provider")
            .with_provider_held_support(rig.clone(), rig.clone());
        let ctx = ctx();
        let call = call("call");
        plane.batch_started(&ctx, std::slice::from_ref(&call), &manifest_with_yield(Some("tool-result/v1"), true, true)).await.unwrap();
        plane.register_dispatch_group(&ctx, &[registration(&call, "lineage:1", false)]).await.unwrap();
        let stop = CancellationToken::new();
        let guard = ToolOpenGuard::new(None, Some(&stop));
        let mut dispatch = Box::pin(plane.dispatch_guarded(&ctx, &call, Some(DispatchKey { call_key: "lineage:1", held_recorder: Some(rig.as_ref()) }), &guard));
        assert!(futures::poll!(&mut dispatch).is_pending());
        let original = provider.next_request().await;
        stop.cancel();
        assert!(futures::poll!(&mut dispatch).is_pending());
        let yielding = provider.next_request().await;
        assert_eq!((yielding.header.channel, yielding.header.epoch), (original.header.channel, original.header.epoch));
        let body: serde_json::Value = serde_json::from_slice(&yielding.body).unwrap();
        assert_eq!(body["name"], "tool.yield");
        assert_eq!(body["arguments"], json!({"call_key":"lineage:1","reason":"runner_restart"}));
        assert!(body.get("call_key").is_none());
        assert!(provider.reply(&yielding, br#"{"answer":"accepted"}"#.to_vec()));
        assert!(futures::poll!(&mut dispatch).is_pending());
        assert!(futures::poll!(&mut dispatch).is_pending());
        assert!(provider.try_frame().is_none(), "stop emits exactly one yield");
        let final_frame = if final_held {
            json!({"content":[{"type":"text","text":"running"}],"held":{"reason":"running","yielded":true,"detail":{"id":"opaque"}}})
        } else { json!({"content":[{"type":"text","text":"ready"}]}) };
        let decoded: cortexkit_role_tool_provider::result::ToolResult = serde_json::from_value(final_frame.clone()).unwrap();
        cortexkit_role_tool_provider::result::validate(&decoded).unwrap();
        assert!(provider.reply(&original, serde_json::to_vec(&final_frame).unwrap()));
        let result = completed(dispatch.await);
        assert_eq!(result.output, ToolOutput::Text { text: (if final_held { "late terminal" } else { "ready" }).into() });
        assert_eq!(rig.held_synced.load(Ordering::SeqCst), final_held);
        assert!(provider.try_frame().is_none(), "a final frame disarms CANCEL");
    }
    }).await.unwrap();
}

#[tokio::test]
async fn refused_or_silent_yield_keeps_abort_and_cancel() {
    tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
        for answer in ["not_yieldable", "unknown_call", "accepted"] {
            let (wire, mut provider) = wire();
            let rig = Rig::new(true, true, true, true);
            let plane = SubcToolPlane::with_connection(wire, "provider")
                .with_provider_held_support(rig.clone(), rig.clone());
            let ctx = ctx();
            let call = call("call");
            plane
                .batch_started(
                    &ctx,
                    std::slice::from_ref(&call),
                    &manifest_with_yield(Some("tool-result/v1"), true, true),
                )
                .await
                .unwrap();
            plane
                .register_dispatch_group(&ctx, &[registration(&call, "lineage:1", false)])
                .await
                .unwrap();
            let stop = CancellationToken::new();
            let guard = ToolOpenGuard::new(None, Some(&stop));
            let mut dispatch = Box::pin(plane.dispatch_guarded(
                &ctx,
                &call,
                Some(DispatchKey {
                    call_key: "lineage:1",
                    held_recorder: Some(rig.as_ref()),
                }),
                &guard,
            ));
            assert!(futures::poll!(&mut dispatch).is_pending());
            let original = provider.next_request().await;
            stop.cancel();
            assert!(futures::poll!(&mut dispatch).is_pending());
            let yielding = provider.next_request().await;
            assert!(provider.reply(
                &yielding,
                serde_json::to_vec(&json!({"answer":answer})).unwrap()
            ));
            let capture = broca_test_support::LogCapture::new();
            capture
                .scope_future(async {
                    assert!(futures::poll!(&mut dispatch).is_pending());
                })
                .await;
            assert_yield_log(&capture, &ctx, "runner_restart", ("answer", answer));
            drop(dispatch);
            let cancel = provider
                .try_frame()
                .expect("grace expiry abandons original wait");
            assert_eq!(cancel.header.ty, FrameType::Cancel);
            assert_eq!(cancel.header.corr, original.header.corr);
            assert!(provider.try_frame().is_none());
            assert!(!rig.held_synced.load(Ordering::SeqCst));
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn missing_frozen_yield_facts_never_send_yield() {
    tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
        for (format, late, tagged, cause) in [
            (Some("tool-result/v1"), true, false, "tool_not_yieldable"),
            (
                Some("tool-result/v1"),
                false,
                true,
                "provider_lacks_late_results",
            ),
            (Some("content/v1"), true, true, "tool_lacks_result_v1"),
        ] {
            let (wire, mut provider) = wire();
            let rig = Rig::new(true, true, true, late);
            let plane = SubcToolPlane::with_connection(wire, "provider")
                .with_provider_held_support(rig.clone(), rig.clone());
            let ctx = ctx();
            let call = call("call");
            plane
                .batch_started(
                    &ctx,
                    std::slice::from_ref(&call),
                    &manifest_with_yield(format, late, tagged),
                )
                .await
                .unwrap();
            plane
                .register_dispatch_group(&ctx, &[registration(&call, "lineage:1", false)])
                .await
                .unwrap();
            let stop = CancellationToken::new();
            let (steers, seen) = tokio::sync::watch::channel(SteerYieldState::default());
            let guard =
                ToolOpenGuard::new(None, Some(&stop)).with_steer_yields(Some(SteerYields(seen)));
            let mut dispatch = Box::pin(plane.dispatch_guarded(
                &ctx,
                &call,
                Some(DispatchKey {
                    call_key: "lineage:1",
                    held_recorder: Some(rig.as_ref()),
                }),
                &guard,
            ));
            assert!(futures::poll!(&mut dispatch).is_pending());
            let original = provider.next_request().await;
            let capture = broca_test_support::LogCapture::new();
            capture
                .in_scope(|| steers.send_modify(|state| state.record(SteerYield::PersonMessage)));
            assert_yield_log(&capture, &ctx, "person_message", ("cause", cause));
            stop.cancel();
            assert!(futures::poll!(&mut dispatch).is_pending());
            assert!(provider.try_frame().is_none());
            drop(dispatch);
            let cancel = provider.try_frame().unwrap();
            assert_eq!(cancel.header.ty, FrameType::Cancel);
            assert_eq!(cancel.header.corr, original.header.corr);
        }
    })
    .await
    .unwrap();
}

/// The person's steer asks a waiting call to hand back once, and the held reply answering it
/// closes the call with its interim content: the call is never held, so nothing pauses the run.
/// A steer already included in the model request asks nothing. The batch's end keeps the call's
/// registration, since its provider still owes the terminal that becomes the notice.
#[tokio::test]
async fn a_person_steer_hands_the_call_back_once_and_its_interim_content_closes_it() {
    assert_steer_hands_back_once(SteerYield::PersonMessage, "person_message", false).await;
}

#[tokio::test]
async fn an_urgent_notice_hands_the_call_back_once_and_its_interim_content_closes_it() {
    assert_steer_hands_back_once(SteerYield::UrgentNotice, "urgent_notice", false).await;
}

#[tokio::test]
async fn a_person_message_during_the_model_reply_hands_back_the_command_it_starts() {
    assert_steer_hands_back_once(SteerYield::PersonMessage, "person_message", true).await;
}

#[tokio::test]
async fn an_urgent_notice_before_dispatch_hands_back_the_next_call_of_this_step() {
    assert_steer_hands_back_once(SteerYield::UrgentNotice, "urgent_notice", true).await;
}

async fn assert_steer_hands_back_once(
    reason: SteerYield,
    wire_reason: &str,
    before_dispatch: bool,
) {
    tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
        let (wire, mut provider) = wire();
        let rig = Rig::new(true, true, true, true);
        let plane = SubcToolPlane::with_connection(wire, "provider")
            .with_provider_held_support(rig.clone(), rig.clone());
        let ctx = ctx();
        let call = call("call");
        plane
            .batch_started(
                &ctx,
                std::slice::from_ref(&call),
                &manifest_with_yield(Some("tool-result/v1"), true, true),
            )
            .await
            .unwrap();
        plane
            .register_dispatch_group(&ctx, &[registration(&call, "lineage:1", false)])
            .await
            .unwrap();
        let (steers, seen) = tokio::sync::watch::channel(SteerYieldState::default());
        steers.send_modify(|state| state.record(reason));
        let guard = ToolOpenGuard::new(None, None)
            .with_steer_yields(Some(SteerYields(seen)))
            .at_step_start();
        if before_dispatch {
            steers.send_modify(|state| state.record(reason));
        }
        let mut dispatch = Box::pin(plane.dispatch_guarded(
            &ctx,
            &call,
            Some(DispatchKey {
                call_key: "lineage:1",
                held_recorder: Some(rig.as_ref()),
            }),
            &guard,
        ));
        let capture = broca_test_support::LogCapture::new();
        assert!(futures::poll!(&mut dispatch).is_pending());
        let original = provider.next_request().await;
        assert!(futures::poll!(&mut dispatch).is_pending());
        let yielding = if before_dispatch {
            provider
                .try_frame()
                .expect("a waiting steer must not need a second message")
        } else {
            assert!(
                provider.try_frame().is_none(),
                "the model already saw the first steer"
            );
            steers.send_modify(|state| state.record(reason));
            assert!(futures::poll!(&mut dispatch).is_pending());
            provider.next_request().await
        };
        assert_eq!(
            (yielding.header.channel, yielding.header.epoch),
            (original.header.channel, original.header.epoch)
        );
        let body: serde_json::Value = serde_json::from_slice(&yielding.body).unwrap();
        assert_eq!(body["name"], "tool.yield");
        assert_eq!(
            body["arguments"],
            json!({"call_key":"lineage:1","reason":wire_reason})
        );
        assert!(provider.reply(&yielding, br#"{"answer":"accepted"}"#.to_vec()));
        capture
            .scope_future(async {
                assert!(futures::poll!(&mut dispatch).is_pending());
            })
            .await;
        assert_yield_log(&capture, &ctx, wire_reason, ("answer", "accepted"));
        let other = match reason {
            SteerYield::PersonMessage => SteerYield::UrgentNotice,
            SteerYield::UrgentNotice => SteerYield::PersonMessage,
        };
        capture.in_scope(|| steers.send_modify(|state| state.record(other)));
        assert_yield_log(
            &capture,
            &ctx,
            other.as_str(),
            ("cause", "yield_already_requested"),
        );
        assert!(futures::poll!(&mut dispatch).is_pending());
        assert!(provider.try_frame().is_none(), "a call is handed back once");
        let interim = json!({"content":[{"type":"text","text":"still building"}],
            "held":{"reason":"running","yielded":true,"detail":{"id":"opaque"}}});
        assert!(provider.reply(&original, serde_json::to_vec(&interim).unwrap()));
        match dispatch.await {
            DispatchResult::Yielded { result, carrier } => {
                assert_eq!(carrier, "provider");
                assert_eq!(
                    crate::content_v1::stored(result).output,
                    ToolOutput::Text {
                        text: "still building".into()
                    }
                );
            }
            other => panic!("expected a handed-back call, got {other:?}"),
        }
        assert!(
            !rig.held_synced.load(Ordering::SeqCst),
            "a handed-back call is never recorded as held"
        );
        assert!(
            provider.try_frame().is_none(),
            "a final frame disarms CANCEL"
        );
        plane.batch_finished(&ctx).await.unwrap();
        assert!(
            rig.pruned.lock().unwrap().is_empty(),
            "the batch's end keeps a handed-back call's registration"
        );
    })
    .await
    .unwrap();
}

/// The call keys a batch keeps for its end (an inline answer's, a handed-back call's) are kept
/// per batch, so a session that closes before its batch ends forgets them rather than holding
/// them for the plane's life.
#[tokio::test]
async fn a_closed_session_forgets_the_call_keys_its_unfinished_batch_kept() {
    tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
        let (wire, mut provider) = wire();
        let rig = Rig::new(true, true, true, true);
        let plane = SubcToolPlane::with_connection(wire, "provider")
            .with_provider_held_support(rig.clone(), rig.clone());
        let ctx = ctx();
        let (inline, handed_back) = (call("inline"), call("handed-back"));
        plane
            .batch_started(
                &ctx,
                &[inline.clone(), handed_back.clone()],
                &manifest_with_yield(Some("tool-result/v1"), true, true),
            )
            .await
            .unwrap();
        plane
            .register_dispatch_group(
                &ctx,
                &[
                    registration(&inline, "lineage:1", false),
                    registration(&handed_back, "lineage:2", false),
                ],
            )
            .await
            .unwrap();
        let guard = ToolOpenGuard::new(None, None);
        let mut dispatch = Box::pin(plane.dispatch_guarded(
            &ctx,
            &inline,
            Some(DispatchKey {
                call_key: "lineage:1",
                held_recorder: Some(rig.as_ref()),
            }),
            &guard,
        ));
        assert!(futures::poll!(&mut dispatch).is_pending());
        let original = provider.next_request().await;
        let answer = json!({"content":[{"type":"text","text":"done"}]});
        assert!(provider.reply(&original, serde_json::to_vec(&answer).unwrap()));
        assert!(matches!(dispatch.await, DispatchResult::Completed(_)));

        let (steers, seen) = tokio::sync::watch::channel(SteerYieldState::default());
        let guard = ToolOpenGuard::new(None, None).with_steer_yields(Some(SteerYields(seen)));
        let mut dispatch = Box::pin(plane.dispatch_guarded(
            &ctx,
            &handed_back,
            Some(DispatchKey {
                call_key: "lineage:2",
                held_recorder: Some(rig.as_ref()),
            }),
            &guard,
        ));
        assert!(futures::poll!(&mut dispatch).is_pending());
        let original = provider.next_request().await;
        steers.send_modify(|state| state.record(SteerYield::PersonMessage));
        assert!(futures::poll!(&mut dispatch).is_pending());
        let yielding = provider.next_request().await;
        assert!(provider.reply(&yielding, br#"{"answer":"accepted"}"#.to_vec()));
        let interim = json!({"content":[{"type":"text","text":"still building"}],
            "held":{"reason":"running","yielded":true}});
        assert!(provider.reply(&original, serde_json::to_vec(&interim).unwrap()));
        assert!(matches!(dispatch.await, DispatchResult::Yielded { .. }));
        assert!(!plane.inline_keys.lock().unwrap().is_empty());
        assert!(!plane.yielded_keys.lock().unwrap().is_empty());

        plane.close_session_routes(&ctx.bind).await;
        assert!(
            plane.inline_keys.lock().unwrap().is_empty(),
            "the inline answer's key outlived its session"
        );
        assert!(
            plane.yielded_keys.lock().unwrap().is_empty(),
            "the handed-back call's key outlived its session"
        );
    })
    .await
    .unwrap();
}

/// A provider may send the call's yielded final frame before its answer to the yield request,
/// since the two travel as separate frames. The call is still handed back: what makes it so is
/// that broca asked it to yield for the person, not the order the provider's frames arrive in.
#[tokio::test]
async fn a_handed_back_call_closes_even_when_its_final_frame_beats_the_yield_answer() {
    tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
        let (wire, mut provider) = wire();
        let rig = Rig::new(true, true, true, true);
        let plane = SubcToolPlane::with_connection(wire, "provider")
            .with_provider_held_support(rig.clone(), rig.clone());
        let ctx = ctx();
        let call = call("call");
        plane
            .batch_started(
                &ctx,
                std::slice::from_ref(&call),
                &manifest_with_yield(Some("tool-result/v1"), true, true),
            )
            .await
            .unwrap();
        plane
            .register_dispatch_group(&ctx, &[registration(&call, "lineage:1", false)])
            .await
            .unwrap();
        let (steers, seen) = tokio::sync::watch::channel(SteerYieldState::default());
        let guard = ToolOpenGuard::new(None, None).with_steer_yields(Some(SteerYields(seen)));
        let mut dispatch = Box::pin(plane.dispatch_guarded(
            &ctx,
            &call,
            Some(DispatchKey {
                call_key: "lineage:1",
                held_recorder: Some(rig.as_ref()),
            }),
            &guard,
        ));
        assert!(futures::poll!(&mut dispatch).is_pending());
        let original = provider.next_request().await;
        steers.send_modify(|state| state.record(SteerYield::PersonMessage));
        assert!(futures::poll!(&mut dispatch).is_pending());
        let yielding = provider.next_request().await;
        let body: serde_json::Value = serde_json::from_slice(&yielding.body).unwrap();
        assert_eq!(body["arguments"]["reason"], "person_message");
        let interim = json!({"content":[{"type":"text","text":"still building"}],
            "held":{"reason":"running","yielded":true}});
        assert!(provider.reply(&original, serde_json::to_vec(&interim).unwrap()));
        let (result, capture) = {
            let capture = broca_test_support::LogCapture::new();
            (capture.scope_future(dispatch).await, capture)
        };
        assert_yield_log(
            &capture,
            &ctx,
            "person_message",
            ("answer", "answer_unobserved"),
        );
        match result {
            DispatchResult::Yielded { result, carrier } => {
                assert_eq!(carrier, "provider");
                assert_eq!(
                    crate::content_v1::stored(result).output,
                    ToolOutput::Text {
                        text: "still building".into()
                    }
                );
            }
            other => panic!("expected a handed-back call, got {other:?}"),
        }
        assert!(
            !rig.held_synced.load(Ordering::SeqCst),
            "a handed-back call is never recorded as held"
        );
    })
    .await
    .unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_refused_notice_gets_another_chance_without_another_message() {
    retry_refused_steer(false).await;
}

#[tokio::test(start_paused = true)]
async fn a_live_yield_can_reach_the_provider_before_it_registers_the_call() {
    registration_race(Registration::AfterFirstLookup).await;
}

#[tokio::test(start_paused = true)]
async fn an_unknown_live_call_is_not_polled_indefinitely() {
    registration_race(Registration::Never).await;
}

#[tokio::test(start_paused = true)]
async fn a_final_reply_crossing_an_unknown_live_yield_settles_the_call() {
    registration_race(Registration::AlreadyFinished).await;
}

#[derive(Clone, Copy)]
enum Registration {
    AfterFirstLookup,
    Never,
    AlreadyFinished,
}

async fn registration_race(registration_time: Registration) {
    let (wire, mut provider) = wire();
    let rig = Rig::new(true, true, true, true);
    let plane = SubcToolPlane::with_connection(wire, "provider")
        .with_provider_held_support(rig.clone(), rig.clone());
    let ctx = ctx();
    let call = call("call");
    plane
        .batch_started(
            &ctx,
            std::slice::from_ref(&call),
            &manifest_with_yield(Some("tool-result/v1"), true, true),
        )
        .await
        .unwrap();
    plane
        .register_dispatch_group(&ctx, &[registration(&call, "lineage:1", false)])
        .await
        .unwrap();
    let (steers, seen) = tokio::sync::watch::channel(SteerYieldState::default());
    let guard = ToolOpenGuard::new(None, None)
        .with_steer_yields(Some(SteerYields(seen)))
        .at_step_start();
    steers.send_modify(|s| s.record(SteerYield::PersonMessage));
    let mut dispatch = Box::pin(plane.dispatch_guarded(
        &ctx,
        &call,
        Some(DispatchKey {
            call_key: "lineage:1",
            held_recorder: Some(rig.as_ref()),
        }),
        &guard,
    ));
    assert!(futures::poll!(&mut dispatch).is_pending());
    let original = provider.try_frame().expect("tool dispatched");
    let body: serde_json::Value = serde_json::from_slice(&original.body).unwrap();
    assert_eq!(body["call_key"], "lineage:1");
    let mut asking = provider.try_frame().expect("first hand-back");
    let check = |frame: &subc_protocol::Frame| {
        assert_eq!(frame.header.ty, FrameType::Request);
        assert_eq!(frame.header.channel, original.header.channel);
        assert_eq!(frame.header.epoch, original.header.epoch);
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&frame.body).unwrap(),
            json!({"name":"tool.yield","arguments":{"call_key":"lineage:1","reason":"person_message"}})
        );
    };
    check(&asking);
    let unknown = br#"{"answer":"unknown_call"}"#;
    let repeats = match registration_time {
        Registration::AfterFirstLookup => 1,
        Registration::Never => 3,
        Registration::AlreadyFinished => 0,
    };
    for _ in 0..repeats {
        assert!(provider.reply(&asking, unknown.to_vec()));
        assert!(futures::poll!(&mut dispatch).is_pending());
        tokio::time::advance(Duration::from_millis(99)).await;
        assert!(futures::poll!(&mut dispatch).is_pending());
        assert!(provider.try_frame().is_none());
        tokio::time::advance(Duration::from_millis(1)).await;
        assert!(futures::poll!(&mut dispatch).is_pending());
        asking = provider
            .try_frame()
            .expect("the provider may have registered the original call by now");
        check(&asking);
    }
    if matches!(registration_time, Registration::AfterFirstLookup) {
        assert!(provider.reply(&asking, br#"{"answer":"accepted"}"#.to_vec()));
        assert!(futures::poll!(&mut dispatch).is_pending());
        tokio::time::advance(Duration::from_secs(1)).await;
        assert!(futures::poll!(&mut dispatch).is_pending());
        assert!(provider.try_frame().is_none());
        let interim = json!({"content":[{"type":"text","text":"running"}],"held":{"reason":"running","yielded":true}});
        assert!(provider.reply(&original, serde_json::to_vec(&interim).unwrap()));
        assert!(matches!(dispatch.await, DispatchResult::Yielded { .. }));
    } else {
        assert!(provider.reply(&asking, unknown.to_vec()));
        assert!(futures::poll!(&mut dispatch).is_pending());
        if matches!(registration_time, Registration::Never) {
            tokio::time::advance(Duration::from_secs(6)).await;
            assert!(futures::poll!(&mut dispatch).is_pending());
            assert!(provider.try_frame().is_none());
        }
        assert!(provider.reply(&original, br#"{"content":[]}"#.to_vec()));
        assert!(matches!(dispatch.await, DispatchResult::Completed(_)));
    }
    tokio::time::advance(Duration::from_secs(6)).await;
    assert!(
        provider.try_frame().is_none(),
        "no more requests or cancellation"
    );
}

#[tokio::test(start_paused = true)]
async fn a_message_during_a_refused_yield_is_not_lost() {
    retry_refused_steer(true).await;
}

async fn retry_refused_steer(during: bool) {
    let (wire, mut provider) = wire();
    let rig = Rig::new(true, true, true, true);
    let plane = SubcToolPlane::with_connection(wire, "provider")
        .with_provider_held_support(rig.clone(), rig.clone());
    let ctx = ctx();
    let call = call("call");
    plane
        .batch_started(
            &ctx,
            std::slice::from_ref(&call),
            &manifest_with_yield(Some("tool-result/v1"), true, true),
        )
        .await
        .unwrap();
    plane
        .register_dispatch_group(&ctx, &[registration(&call, "lineage:1", false)])
        .await
        .unwrap();
    let (steers, seen) = tokio::sync::watch::channel(SteerYieldState::default());
    let guard = ToolOpenGuard::new(None, None).with_steer_yields(Some(SteerYields(seen)));
    let mut dispatch = Box::pin(plane.dispatch_guarded(
        &ctx,
        &call,
        Some(DispatchKey {
            call_key: "lineage:1",
            held_recorder: Some(rig.as_ref()),
        }),
        &guard,
    ));
    assert!(futures::poll!(&mut dispatch).is_pending());
    let original = provider.try_frame().expect("tool dispatched");
    let check = |frame: &subc_protocol::Frame, reason: &str| {
        assert_eq!(frame.header.ty, FrameType::Request);
        assert_eq!(frame.header.channel, original.header.channel);
        assert_eq!(frame.header.epoch, original.header.epoch);
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&frame.body).unwrap(),
            json!({"name":"tool.yield","arguments":{"call_key":"lineage:1","reason":reason}})
        );
    };
    let refused = br#"{"answer":"not_yieldable","reason":"not_waiting"}"#;
    steers.send_modify(|s| s.record(SteerYield::UrgentNotice));
    assert!(futures::poll!(&mut dispatch).is_pending());
    let first = provider.try_frame().expect("first hand-back");
    check(&first, "urgent_notice");
    if during {
        steers.send_modify(|s| s.record(SteerYield::PersonMessage));
        assert!(futures::poll!(&mut dispatch).is_pending());
        assert!(provider.try_frame().is_none(), "do not overlap requests");
    }
    assert!(provider.reply(&first, refused.to_vec()));
    assert!(futures::poll!(&mut dispatch).is_pending());
    if !during {
        tokio::time::advance(Duration::from_millis(1999)).await;
        assert!(futures::poll!(&mut dispatch).is_pending());
        assert!(provider.try_frame().is_none(), "no immediate polling");
        tokio::time::advance(Duration::from_millis(1)).await;
        assert!(futures::poll!(&mut dispatch).is_pending());
    }
    let second = provider.try_frame().expect("retry a temporary refusal");
    check(
        &second,
        if during {
            "person_message"
        } else {
            "urgent_notice"
        },
    );
    assert!(provider.reply(&second, refused.to_vec()));
    assert!(futures::poll!(&mut dispatch).is_pending());
    let capture = broca_test_support::LogCapture::new();
    capture.in_scope(|| steers.send_modify(|s| s.record(SteerYield::PersonMessage)));
    assert!(capture
        .events()
        .iter()
        .all(|e| e.message() != "tool yield skipped"));
    assert!(futures::poll!(&mut dispatch).is_pending());
    let third = provider.try_frame().expect("later person message asks now");
    check(&third, "person_message");
    assert!(provider.reply(&third, br#"{"answer":"accepted"}"#.to_vec()));
    assert!(futures::poll!(&mut dispatch).is_pending());
    steers.send_modify(|s| s.record(SteerYield::UrgentNotice));
    tokio::time::advance(Duration::from_secs(2)).await;
    assert!(futures::poll!(&mut dispatch).is_pending());
    assert!(provider.try_frame().is_none(), "stop after acceptance");
    let interim = json!({"content":[{"type":"text","text":"running"}],
        "held":{"reason":"running","yielded":true}});
    assert!(provider.reply(&original, serde_json::to_vec(&interim).unwrap()));
    assert!(matches!(dispatch.await, DispatchResult::Yielded { .. }));
    assert!(
        provider.try_frame().is_none(),
        "no second dispatch or cancel"
    );
}

/// A provider that can't hand a call back at the first moment is asked again, or one call would
/// hold a restart up for its whole drain. A restart takes over from a refused steer and
/// gets a held call, not an interim result, even when the steer retry is due.
#[tokio::test(start_paused = true)]
async fn a_restart_asks_again_until_the_call_can_be_handed_back() {
    for steered_first in [false, true] {
        let (wire, mut provider) = wire();
        let rig = Rig::new(true, true, true, true);
        let plane = SubcToolPlane::with_connection(wire, "provider")
            .with_provider_held_support(rig.clone(), rig.clone());
        let ctx = ctx();
        let call = call("call");
        plane
            .batch_started(
                &ctx,
                std::slice::from_ref(&call),
                &manifest_with_yield(Some("tool-result/v1"), true, true),
            )
            .await
            .unwrap();
        plane
            .register_dispatch_group(&ctx, &[registration(&call, "lineage:1", false)])
            .await
            .unwrap();
        let (steers, seen) = tokio::sync::watch::channel(SteerYieldState::default());
        let stop = CancellationToken::new();
        let guard =
            ToolOpenGuard::new(None, Some(&stop)).with_steer_yields(Some(SteerYields(seen)));
        let mut dispatch = Box::pin(plane.dispatch_guarded(
            &ctx,
            &call,
            Some(DispatchKey {
                call_key: "lineage:1",
                held_recorder: Some(rig.as_ref()),
            }),
            &guard,
        ));
        let refusal = br#"{"answer":"not_yieldable","reason":"inputs_uploading"}"#;
        assert!(futures::poll!(&mut dispatch).is_pending());
        let original = provider.next_request().await;
        let capture = broca_test_support::LogCapture::new();
        capture
            .scope_future(async {
                let reason = |frame: &subc_protocol::Frame| {
                    serde_json::from_slice::<serde_json::Value>(&frame.body).unwrap()["arguments"]
                        ["reason"]
                        .clone()
                };
                if steered_first {
                    steers.send_modify(|state| state.record(SteerYield::PersonMessage));
                    assert!(futures::poll!(&mut dispatch).is_pending());
                    let asked = provider.next_request().await;
                    assert_eq!(reason(&asked), "person_message");
                    assert!(provider.reply(&asked, refusal.to_vec()));
                    assert!(futures::poll!(&mut dispatch).is_pending());
                    tokio::time::advance(Duration::from_secs(2)).await;
                    assert!(futures::poll!(&mut dispatch).is_pending());
                    let retry = provider.try_frame().expect("repeat the refused steer");
                    assert_eq!(reason(&retry), "person_message");
                    assert!(provider.reply(&retry, refusal.to_vec()));
                    assert!(futures::poll!(&mut dispatch).is_pending());
                    tokio::time::advance(Duration::from_secs(2)).await;
                }
                stop.cancel();
                for _ in 0..3 {
                    assert!(futures::poll!(&mut dispatch).is_pending());
                    // Not `next_request`, which waits forever for a call that isn't asked again.
                    let asked = std::iter::from_fn(|| provider.try_frame())
                        .find(|frame| frame.header.ty == subc_protocol::FrameType::Request)
                        .expect("asked to hand the call back");
                    assert_eq!(reason(&asked), "runner_restart");
                    assert!(provider.reply(&asked, refusal.to_vec()));
                    assert!(futures::poll!(&mut dispatch).is_pending());
                    assert!(provider.try_frame().is_none(), "not asked again at once");
                    tokio::time::advance(Duration::from_secs(5)).await;
                }
                assert!(futures::poll!(&mut dispatch).is_pending());
                let asked = provider.next_request().await;
                assert!(provider.reply(&asked, br#"{"answer":"accepted"}"#.to_vec()));
                assert!(futures::poll!(&mut dispatch).is_pending());
                tokio::time::advance(Duration::from_secs(6)).await;
                assert!(futures::poll!(&mut dispatch).is_pending());
                assert!(
                    provider.try_frame().is_none(),
                    "an accepted call is left alone"
                );
            })
            .await;
        let answers = capture
            .events()
            .iter()
            .filter(|event| event.message() == "tool yield answered")
            .map(|event| {
                (
                    event.fields["reason"].clone(),
                    event.fields["answer"].clone(),
                    event.fields.get("refusal").cloned(),
                )
            })
            .collect::<Vec<_>>();
        let refused = |reason: &str| {
            (
                reason.to_owned(),
                "not_yieldable".to_owned(),
                Some("inputs_uploading".to_owned()),
            )
        };
        let mut expected = vec![
            refused("runner_restart"),
            ("runner_restart".into(), "accepted".into(), None),
        ];
        if steered_first {
            expected.insert(0, refused("person_message"));
        }
        assert_eq!(answers, expected, "repeated refusals are logged once");
        let interim = json!({"content":[{"type":"text","text":"running"}],
            "held":{"reason":"running","yielded":true,"detail":{"id":"opaque"}}});
        assert!(provider.reply(&original, serde_json::to_vec(&interim).unwrap()));
        let result = completed(dispatch.await);
        assert_eq!(
            result.output,
            ToolOutput::Text {
                text: "late terminal".into()
            }
        );
        assert!(rig.held_synced.load(Ordering::SeqCst));
    }
}

/// Without a hand-back asked for the person, a yielded held reply (a restart's) still goes the
/// held path: only the person's yield turns interim content into the call's result.
#[tokio::test]
async fn a_restart_yield_still_holds_the_call() {
    tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
        let (wire, mut provider) = wire();
        let rig = Rig::new(true, true, true, true);
        let plane = SubcToolPlane::with_connection(wire, "provider")
            .with_provider_held_support(rig.clone(), rig.clone());
        let ctx = ctx();
        let call = call("call");
        plane
            .batch_started(
                &ctx,
                std::slice::from_ref(&call),
                &manifest_with_yield(Some("tool-result/v1"), true, true),
            )
            .await
            .unwrap();
        plane
            .register_dispatch_group(&ctx, &[registration(&call, "lineage:1", false)])
            .await
            .unwrap();
        let (_steers, seen) = tokio::sync::watch::channel(SteerYieldState::default());
        let stop = CancellationToken::new();
        let guard =
            ToolOpenGuard::new(None, Some(&stop)).with_steer_yields(Some(SteerYields(seen)));
        let mut dispatch = Box::pin(plane.dispatch_guarded(
            &ctx,
            &call,
            Some(DispatchKey {
                call_key: "lineage:1",
                held_recorder: Some(rig.as_ref()),
            }),
            &guard,
        ));
        assert!(futures::poll!(&mut dispatch).is_pending());
        let original = provider.next_request().await;
        stop.cancel();
        assert!(futures::poll!(&mut dispatch).is_pending());
        let yielding = provider.next_request().await;
        let body: serde_json::Value = serde_json::from_slice(&yielding.body).unwrap();
        assert_eq!(body["arguments"]["reason"], "runner_restart");
        assert!(provider.reply(&yielding, br#"{"answer":"accepted"}"#.to_vec()));
        let interim = json!({"content":[{"type":"text","text":"running"}],
            "held":{"reason":"running","yielded":true,"detail":{"id":"opaque"}}});
        assert!(provider.reply(&original, serde_json::to_vec(&interim).unwrap()));
        let result = completed(dispatch.await);
        assert_eq!(
            result.output,
            ToolOutput::Text {
                text: "late terminal".into()
            }
        );
        assert!(rig.held_synced.load(Ordering::SeqCst));
    })
    .await
    .unwrap();
}

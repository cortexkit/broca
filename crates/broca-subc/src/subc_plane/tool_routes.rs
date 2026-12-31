//! A call whose plan selects another provider keeps the default provider's contract.

use super::*;
use broca_core::tool_plane::DispatchKey;
use cortexkit_role_tool_provider::catalog::CatalogRequest;

pub(crate) const FEDERATION_NEVER_SENT: &[&str] = &[
    "fed_bad_call",
    "fed_bad_route",
    "fed_busy",
    "fed_claim_unsupported",
    "fed_deferred_quota_full",
    "fed_duplicate_effect",
    "fed_effects_unsupported",
    "fed_ledger_full",
    "fed_limits_unsupported",
    "fed_mutability_stale",
    "fed_not_authorized",
    "fed_not_deferrable",
    "fed_not_ready",
    "fed_not_sent",
    "fed_payload_not_accepted",
    "fed_payload_too_large",
    "fed_peer_away",
    "fed_subscription_limit",
    "fed_subscription_unsupported",
    "fed_tombstoned",
    "fed_unknown_module",
];

pub(super) fn federation_refusal(code: &str, reason: String) -> DispatchResult {
    if FEDERATION_NEVER_SENT.contains(&code) {
        DispatchResult::NotSent { reason }
    } else {
        DispatchResult::SentButOutcomeUnknown { reason }
    }
}

pub(super) fn resolve_routed_call(call: &ToolCall, manifest: &ToolManifest) -> Option<ToolRoute> {
    match manifest.route_call(call) {
        Ok(Some(routed)) if routed.fact.is_some() => Some(ToolRoute::Routed {
            module: routed.target,
            default: manifest.get(&call.tool_name)?.module.clone()?,
        }),
        Err(reason) => Some(ToolRoute::Failure(reason)),
        _ => None,
    }
}

impl SubcToolPlane {
    pub(super) fn contract_module(&self, ctx: &BatchCtx, id: &ToolCallId, module: &str) -> String {
        self.routed_default(ctx, id)
            .unwrap_or_else(|| module.to_owned())
    }

    pub(super) fn routed_default(&self, ctx: &BatchCtx, id: &ToolCallId) -> Option<String> {
        let routes = self.batch_routes.lock().unwrap();
        match routes
            .get(&Self::batch_route_key(ctx))
            .and_then(|routes| routes.get(id))
        {
            Some(ToolRoute::Routed { default, .. }) => Some(default.clone()),
            _ => None,
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn dispatch_routed(
        &self,
        ctx: &BatchCtx,
        call: &ToolCall,
        module: &str,
        default: &str,
        key: Option<DispatchKey<'_>>,
        guard: &ToolOpenGuard,
        fence: FenceKey,
    ) -> DispatchResult {
        if let Some(drained) = self.stopped_by_scope_end(ctx) {
            return drained;
        }
        let frozen = self.frozen_contract(ctx, default);
        let mut shape = frozen.route_shape();
        // The default provider may share another role's session identity. That does not make
        // the selected provider a compactor or hook; the original bind and scope still apply.
        let manifest = self
            .batch_manifests
            .lock()
            .unwrap()
            .get(&Self::batch_route_key(ctx))
            .cloned();
        let Some(manifest) = manifest else {
            return DispatchResult::NotSent {
                reason: "routed call has no frozen manifest".into(),
            };
        };
        shape.session_identity = manifest.uses_session_identity(module);
        let lifecycle = self.capture_session_lifecycle_token(&ctx.bind);
        let (route, semaphore) = match self
            .ensure_result_route_for_lifecycle_inner(
                &ctx.bind,
                ctx.scope.as_ref(),
                module,
                &lifecycle,
                guard.deadline,
                guard,
                TOOL_DISPATCH_PATIENCE,
                shape,
            )
            .await
        {
            Ok(opened) => opened,
            Err(error) => {
                let error = map_tool_open_refusal(error, module);
                self.latch_open_refusal(ctx, &error);
                if let Some(reason) = ctx.scope.as_ref().and_then(|_| error.ended_scope_reason()) {
                    return DispatchResult::ScopeDrained {
                        reason: reason.into(),
                        sent: false,
                    };
                }
                return DispatchResult::NotSent {
                    reason: tool_refusals::model_not_sent_reason(error),
                };
            }
        };
        if frozen.call_keepalive && !route.call_keepalive
            || frozen.tool_result_v1 && !route.reads_tool_result
            || frozen.late_results && self.held_reply_declared() && !route.reads_held_reply
            || yieldable(&manifest, default, &call.tool_name) && !route.declares_call_yield
        {
            return DispatchResult::NotSent {
                reason: format!("{module} cannot honour the frozen tool route capabilities"),
            };
        }
        let scope = ctx.scope.as_ref();
        let stamp = self.cached_stamp(&ctx.bind, scope, module, route);
        let route_key = Self::route_key(&ctx.bind, scope, module);
        // Keep the catalog probe and execution under one semaphore permit, so later
        // calls on a serial provider cannot pass this call while it probes.
        let Ok(permit) = Arc::clone(&semaphore).acquire_owned().await else {
            return DispatchResult::NotSent {
                reason: "route semaphore closed".into(),
            };
        };
        let unusable = || {
            if let Some(drained) = self.stopped_by_scope_end(ctx) {
                return Some(drained);
            }
            if !self.route_is_current(&route_key, route, &semaphore) {
                return Some(DispatchResult::NotSent {
                    reason: "routed handle changed before send".into(),
                });
            }
            if scope.is_some() {
                let current = self.cached_stamp(&ctx.bind, scope, module, route);
                if !stamp
                    .as_ref()
                    .zip(current.as_ref())
                    .is_some_and(|(original, actual)| may_resend_under(original, actual))
                {
                    self.forget_route(ctx, module, route);
                    return Some(DispatchResult::ScopeDrained {
                        reason: if stamp.is_some() && current.is_some() {
                            SCOPE_AGENT_CHANGED.into()
                        } else {
                            "scope stamp unavailable".into()
                        },
                        sent: false,
                    });
                }
            }
            None
        };
        if let Some(refusal) = unusable() {
            return refusal;
        }
        if let Err(error) = self
            .check_routed_transport(ctx, &manifest, call, module, default, frozen, &route)
            .await
        {
            self.latch_open_refusal(ctx, &error);
            if let Some(reason) = scope.and_then(|_| error.ended_scope_reason()) {
                return DispatchResult::ScopeDrained {
                    reason: reason.into(),
                    sent: false,
                };
            }
            return DispatchResult::NotSent {
                reason: tool_refusals::model_not_sent_reason(error),
            };
        }
        if let Some(refusal) = unusable() {
            return refusal;
        }
        let deadline = self.reply_deadline(ctx, default, call);
        let outcome = match self
            .send_call(
                ctx,
                module,
                &route,
                stamp.as_ref(),
                call,
                deadline,
                key,
                &guard.signals(),
            )
            .await
        {
            SendAttempt::NotSent { reason } => return DispatchResult::NotSent { reason },
            SendAttempt::Reply(outcome) => outcome,
        };
        // Never retry a routed call after the request may have reached the federation layer.
        self.finish_dispatch(ctx, call, module, fence, route, stamp, outcome, key, permit)
            .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn check_routed_transport(
        &self,
        ctx: &BatchCtx,
        manifest: &ToolManifest,
        call: &ToolCall,
        module: &str,
        default: &str,
        frozen: FrozenContract,
        route: &RouteHandle,
    ) -> Result<(), ToolPlaneError> {
        let tool = &call.tool_name;
        let result_format = manifest
            .provider_declarations(default)
            .and_then(|declarations| declarations.result_formats.as_ref()?.get(tool));
        let yieldable = yieldable(manifest, default, tool);
        if !frozen.call_keepalive && !frozen.late_results && !yieldable && result_format.is_none() {
            return Ok(());
        }
        let mut request = CatalogRequest::new(manifest.routed_catalog_params(default));
        if let Some(preset) = manifest.provider_preset(default) {
            request = request.with_preset(preset.to_owned());
        }
        let current = self.routed_transport(ctx, module, &request, route).await?;
        if (!frozen.call_keepalive || current.call_keepalive == Some(true))
            && (!frozen.late_results || current.late_results == Some(true))
            && (!yieldable
                || current
                    .yield_tools
                    .as_ref()
                    .is_some_and(|tools| tools.contains(tool)))
            && result_format.is_none_or(|format| {
                current
                    .result_formats
                    .as_ref()
                    .and_then(|formats| formats.get(tool))
                    == Some(format)
            })
        {
            Ok(())
        } else {
            Err(ToolPlaneError::Unavailable(format!(
                "{module} cannot honour the frozen transport declarations for {tool}"
            )))
        }
    }
}

fn yieldable(manifest: &ToolManifest, provider: &str, tool: &str) -> bool {
    manifest
        .provider_declarations(provider)
        .and_then(|declarations| declarations.yield_tools.as_ref())
        .is_some_and(|tools| tools.contains(tool))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::subc_plane::tests::refusal_intake_tests::run_one;
    use broca_session_store::record::CallOutcome;
    use serde_json::{json, Value};
    use std::sync::atomic::{AtomicUsize, Ordering};

    const TARGET: &str = "fed:0123456789abcdef0123456789abcdef:aft";

    #[test]
    fn tool_routes_federation_refusals_match_callosum_table() {
        // Callosum's local-caller-outcomes v1.0 cases.json, copied verbatim from the release.
        let cases: serde_json::Value =
            serde_json::from_str(include_str!("tool_routes/cases.json")).unwrap();
        let mut never_sent = BTreeSet::new();
        for case in cases["cases"].as_array().unwrap() {
            let code = case["error"]["code"].as_str().unwrap();
            let not_sent = case["class"] == "never sent";
            if not_sent {
                assert!(never_sent.insert(code), "duplicate code {code}");
            }
            let outcome = federation_refusal(code, code.into());
            assert_eq!(
                matches!(outcome, DispatchResult::NotSent { .. }),
                not_sent,
                "{case}"
            );
            assert_eq!(
                matches!(outcome, DispatchResult::SentButOutcomeUnknown { .. }),
                !not_sent,
                "{case}"
            );
        }
        assert_eq!(never_sent.len(), FEDERATION_NEVER_SENT.len());
        assert_eq!(never_sent, FEDERATION_NEVER_SENT.iter().copied().collect());
    }

    #[derive(Default)]
    struct FedConnection {
        code: &'static str,
        daemon_origin: bool,
        target: Option<&'static str>,
        attempts: AtomicUsize,
        catalog_fails: std::sync::atomic::AtomicBool,
        daemon_catalogs: AtomicUsize,
        provider_catalogs: AtomicUsize,
        target_missing_on_first_catalog: bool,
        fail_first_provider_catalog: bool,
        oversize_refusal: bool,
        open_refusal: Option<Value>,
        call_refusal: Option<Value>,
    }

    #[async_trait]
    impl ToolPlaneConnection for FedConnection {
        async fn catalog_list(&self) -> Result<Arc<Vec<CatalogEntry>>, ConnError> {
            let read = self.daemon_catalogs.fetch_add(1, Ordering::SeqCst);
            if self.catalog_fails.load(Ordering::SeqCst) {
                return Err(ConnError::Transport("catalog offline".into()));
            }
            if read == 0 && self.target_missing_on_first_catalog {
                return Ok(Arc::new(Vec::new()));
            }
            Ok(Arc::new(vec![CatalogEntry::new(
                self.target.unwrap_or(TARGET),
                Vec::new(),
                Vec::new(),
            )
            .with_ready(true)]))
        }

        async fn route_open(
            &self,
            module: &str,
            bind: &BindIdentity,
            scope: Option<&ScopeSelector>,
        ) -> Result<RouteHandle, ConnError> {
            assert_eq!(module, self.target.unwrap_or(TARGET));
            assert_eq!(bind.harness, "runner");
            assert_eq!(bind.session, "session");
            assert!(scope.is_none());
            if let Some(refusal) = &self.open_refusal {
                return Err(ConnError::Rejected(crate::connection::decode_error_body(
                    &serde_json::to_vec(refusal).unwrap(),
                )));
            }
            Ok(RouteHandle::synthetic(7))
        }

        async fn route_close(&self, _: &RouteHandle) -> Result<(), ConnError> {
            Ok(())
        }
        async fn server_capabilities(&self) -> Result<Vec<String>, ConnError> {
            Ok(Vec::new())
        }
        fn route_is_open(&self, _: &RouteHandle) -> bool {
            true
        }

        async fn tool_call(
            &self,
            _: &RouteHandle,
            name: &str,
            _: &Value,
            _: Option<&str>,
            _: Duration,
            _: Option<&str>,
        ) -> Result<Value, ConnError> {
            assert_eq!(name, broca_fetch_plan::CATALOG_OP);
            let read = self.provider_catalogs.fetch_add(1, Ordering::SeqCst);
            if read == 0 && self.fail_first_provider_catalog {
                return Err(ConnError::Transport(
                    "provider catalog temporarily unavailable".into(),
                ));
            }
            Ok(json!({"generation":"1", "catalog_digest":"transport", "tools":[]}))
        }

        async fn tool_call_staged(
            &self,
            _: &RouteHandle,
            call: &ToolCall,
            _: crate::connection::ToolReplyDeadline,
            _: Option<&str>,
            _: Option<&str>,
            schema_pin: Option<&str>,
            _: &broca_core::tool_plane::DispatchSignals,
        ) -> Result<Value, crate::connection::ApprovedCallError> {
            self.attempts.fetch_add(1, Ordering::SeqCst);
            assert_eq!(call.input.parse(), json!({"path":"notes.txt"}));
            assert_eq!(
                schema_pin,
                Some("tp1:read:923b083c9bcab2e3d3e07c7d9b4401688ad9f3d5e2c2f0c48fcd43052bdcb71b:1")
            );
            if self.code == "stale handle before push" {
                return Err(crate::connection::ApprovedCallError::BeforePush(
                    ConnError::StaleRouteHandle(RouteHandle::synthetic(7)).into(),
                ));
            }
            let message = if self.oversize_refusal {
                "x".repeat(65_537)
            } else {
                "refused".into()
            };
            let error = json!({"code":self.code,"message":message,"detail":{"tool":"read","expected":"from-default","current":"on-target"}});
            let body = if self.code == "fed_peer_away bare text" {
                self.code.as_bytes().to_vec()
            } else {
                serde_json::to_vec(self.call_refusal.as_ref().unwrap_or(&error)).unwrap()
            };
            let refusal = if self.daemon_origin {
                crate::connection::daemon_tool_refusal_for_test(&body)
            } else {
                crate::connection::decode_error_body(&body)
            };
            Err(crate::connection::ApprovedCallError::AfterPush(
                ConnError::Rejected(refusal),
            ))
        }

        async fn tool_call_approved(
            &self,
            route: &RouteHandle,
            call: &ToolCall,
            deadline: crate::connection::ToolReplyDeadline,
            preset: Option<&str>,
            args: &ApprovedArgs,
            pin: Option<&str>,
        ) -> Result<Value, crate::connection::ApprovedCallError> {
            assert_eq!(args.bytes, r#"{"path":"notes.txt"}"#);
            let mut call = call.clone();
            call.input = serde_json::from_str::<Value>(&args.bytes).unwrap().into();
            self.tool_call_staged(
                route,
                &call,
                deadline,
                preset,
                Some(&args.key),
                pin,
                &args.signals,
            )
            .await
        }
    }

    fn routed_fixture() -> (Value, ToolManifest, BatchCtx) {
        routed_fixture_to(TARGET)
    }

    fn routed_fixture_to(target: &str) -> (Value, ToolManifest, BatchCtx) {
        routed_fixture_with_result_format(target, None)
    }

    fn routed_fixture_with_result_format(
        target: &str,
        format: Option<&str>,
    ) -> (Value, ToolManifest, BatchCtx) {
        let (fixture, manifest) = routed_plan(target, format);
        let tools = ToolManifest::from_shared_tools(manifest.tools.clone())
            .with_plan_manifest(&manifest)
            .unwrap();
        let ctx = BatchCtx {
            batch_id: BatchId("batch".into()),
            bind: BindIdentity::new("/project", "runner", "session"),
            run_id: RunId("run".into()),
            scope: None,
            media_capture: None,
        };
        (fixture, tools, ctx)
    }

    fn routed_plan(
        target: &str,
        format: Option<&str>,
    ) -> (Value, broca_records::record::PlanManifest) {
        let mut fixture: Value = serde_json::from_str(
            cortexkit_role_llm_runner::vectors::file("tool-routes.json").unwrap(),
        )
        .unwrap();
        fixture["plan"]["tool_items"][0]["routes"]["values"][0]["provider"] = json!(target);
        let mut plan = json!({
            "plan":fixture["plan"].to_string(),"plan_identity":"p","composition_digest":"c",
            "route_providers":["aft"],
            "tools":[{"name":"read","module":"aft","description":"","input_schema":fixture["marked"]["offered_schema"]}],
            "fetches":[{"provider":"aft","tools":[], "catalog_digest":"c", "declarations_frozen":{
                "routed_tools":["read"], "schema_pins":{"read":{"schema_digest":fixture["marked"]["tool"]["schema_digest"], "semantics":1}}
            }}], "system_text":"", "system_digest":"s", "join_version":1, "role_versions":{}
        });
        if let Some(format) = format {
            plan["fetches"][0]["declarations_frozen"]["result_formats"] = json!({"read":format});
        }
        (fixture, serde_json::from_value(plan).unwrap())
    }

    fn call(input: Value) -> ToolCall {
        ToolCall {
            tool_name: "read".into(),
            tool_call_id: ToolCallId("test".into()),
            input: input.into(),
            thought_signature: None,
            provider_state: None,
        }
    }

    #[tokio::test]
    async fn routed_provider_refusal_projects_model_text_but_stores_full_detail() {
        const LOCAL_TARGET: &str = "alternate-aft";
        let pins = json!({
            "tool":"read",
            "expected":"tp1:read:923b083c9bcab2e3d3e07c7d9b4401688ad9f3d5e2c2f0c48fcd43052bdcb71b:1",
            "current":format!("tp1:read:{}:2", "b".repeat(64)),
            "nested":{"causes":["nested tool data"]},
        });
        let mut with_causes = pins.clone();
        with_causes["causes"] = json!(["app only"]);
        let code = "tool_major_changed";
        for detail in [pins.clone(), with_causes] {
            let conn = Arc::new(FedConnection {
                target: Some(LOCAL_TARGET),
                call_refusal: Some(
                    json!({"code":code,"message":"Read changed major","detail":detail}),
                ),
                ..Default::default()
            });
            let plane = SubcToolPlane::with_connection(conn.clone(), "aft");
            let (fixture, plan) = routed_plan(LOCAL_TARGET, None);
            let (result, outcome) =
                run_one(&plane, plan, call(fixture["model_arguments"].clone())).await;
            let expected = ToolOutput::Error {
                message: "Read changed major\n\nRan on laptop.".into(),
                module: Some(LOCAL_TARGET.into()),
                code: Some(code.into()),
                detail: Some(pins.to_string()),
                nothing_sent: None,
                retry: None,
            };
            assert!(result.is_error);
            assert_eq!(result.output.model_text(), expected.model_text());
            assert_eq!(outcome.outcome, CallOutcome::Completed);
            assert_eq!(outcome.reason.as_deref(), Some(code));
            assert_eq!(
                outcome.detail.unwrap().parse(),
                json!({
                    "provider":LOCAL_TARGET,"refusal":detail,"routed_target":true,
                })
            );
            assert_eq!(conn.attempts.load(Ordering::SeqCst), 1);
        }
    }

    #[tokio::test]
    async fn fed_unknown_outcome_keeps_model_text_and_is_not_resent() {
        let plain = json!({"code":"fed_deadline","message":"refused"});
        let mut with_causes = plain.clone();
        with_causes["detail"] = json!({"causes":["app only"],"other":"not previously rendered"});
        for body in [plain, with_causes] {
            let conn = Arc::new(FedConnection {
                call_refusal: Some(body),
                ..Default::default()
            });
            let plane = SubcToolPlane::with_connection(conn.clone(), "aft");
            let (fixture, plan) = routed_plan(TARGET, None);
            let call = call(fixture["model_arguments"].clone());
            let expected = broca_core::tool_results::live_outcome_unknown_result(
                &call.tool_call_id,
                "fed_deadline — refused",
            );
            let (result, outcome) = run_one(&plane, plan, call).await;
            assert!(result.is_error);
            assert_eq!(result.output.model_text(), expected.output.model_text());
            assert_eq!(outcome.outcome, CallOutcome::Unknown);
            assert!(outcome.detail.is_none());
            assert_eq!(conn.attempts.load(Ordering::SeqCst), 1);
        }
    }

    #[tokio::test]
    async fn routed_role_refusal_during_open_keeps_its_not_sent_text() {
        let (fixture, plan) = routed_plan(TARGET, None);
        let mut refusal = serde_json::to_value(
            cortexkit_role_tool_provider::errors::tool_role_not_declared(None),
        )
        .unwrap();
        refusal["detail"]["causes"] = json!(["app only"]);
        let conn = Arc::new(FedConnection {
            open_refusal: Some(refusal),
            ..Default::default()
        });
        let plane = SubcToolPlane::with_connection(conn.clone(), "aft");
        let (result, outcome) =
            run_one(&plane, plan, call(fixture["model_arguments"].clone())).await;
        assert!(result.is_error);
        assert_eq!(
            result.output.model_text(),
            r#"tool not dispatched: permanent tool-provider refusal: tool_role_not_declared — {"declared":null,"role":"tool-provider"}"#
        );
        assert_eq!(outcome.outcome, CallOutcome::NotDispatched);
        assert_eq!(conn.attempts.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn tool_routes_actual_fed_dispatch_does_not_reopen_after_federation_errors() {
        let (fixture, tools, ctx) = routed_fixture();
        for (code, daemon_origin) in [
            ("fed_peer_away", false),
            ("fed_deadline", false),
            ("fed_future_code", false),
            ("tool_schema_changed", false),
            ("tool_major_changed", false),
            ("executor_error", false),
            ("outcome_unknown_root_reclaimed", true),
            ("fed_peer_away bare text", false),
            ("route_not_bound", false),
            ("route_reclaimed", false),
            ("stale_route_epoch", false),
            ("module_reloading", false),
            ("unknown_channel", false),
            ("stale_route_epoch", true),
            ("module_reloading", true),
            ("unknown_channel", true),
            ("stale handle before push", false),
        ] {
            let conn = Arc::new(FedConnection {
                code,
                daemon_origin,
                attempts: AtomicUsize::new(0),
                catalog_fails: false.into(),
                ..Default::default()
            });
            let plane = SubcToolPlane::with_connection(conn.clone(), "aft");
            let mut call = call(fixture["model_arguments"].clone());
            plane
                .batch_started(&ctx, std::slice::from_ref(&call), &tools)
                .await
                .unwrap();
            assert_eq!(
                plane.dispatch_target(&ctx, &call.tool_call_id).as_deref(),
                Some(TARGET)
            );
            call.input = fixture["dispatch"]["arguments"].clone().into();
            let actual = plane.dispatch(&ctx, &call).await;
            match code {
                "fed_peer_away" | "stale handle before push" => assert!(
                    matches!(actual, DispatchResult::NotSent { .. }),
                    "{actual:?}"
                ),
                "stale_route_epoch" | "module_reloading" | "unknown_channel" if daemon_origin => {
                    assert!(
                        matches!(actual, DispatchResult::NotSent { .. }),
                        "{actual:?}"
                    );
                }
                "fed_deadline"
                | "fed_future_code"
                | "fed_peer_away bare text"
                | "outcome_unknown_root_reclaimed" => assert!(
                    matches!(actual, DispatchResult::SentButOutcomeUnknown { .. }),
                    "{actual:?}"
                ),
                "tool_schema_changed" | "tool_major_changed" => assert!(matches!(actual,
                    DispatchResult::Refused { code: reported, detail, .. } if reported == code && detail["routed_target"] == true)),
                _ => {
                    assert!(
                        matches!(actual, DispatchResult::Completed(result) if result.is_error())
                    )
                }
            }
            assert_eq!(conn.attempts.load(Ordering::SeqCst), 1, "{code}");
        }
    }

    #[tokio::test]
    async fn tool_routes_approved_uses_frozen_target_and_stripped_bytes() {
        let (fixture, tools, ctx) = routed_fixture();
        let conn = Arc::new(FedConnection {
            code: "executor_error",
            attempts: AtomicUsize::new(0),
            catalog_fails: false.into(),
            ..Default::default()
        });
        let plane = SubcToolPlane::with_connection(conn.clone(), "aft");
        let call = call(fixture["model_arguments"].clone());
        plane
            .batch_started(&ctx, std::slice::from_ref(&call), &tools)
            .await
            .unwrap();
        let actual = plane
            .dispatch_approved_inner(
                &ctx,
                &call,
                r#"{"path":"notes.txt"}"#,
                DispatchKey {
                    call_key: "lineage:1",
                    held_recorder: None,
                },
                &ToolOpenGuard::default().signals(),
            )
            .await;
        assert!(matches!(actual, DispatchResult::Completed(result) if result.is_error()));
        assert_eq!(conn.attempts.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn tool_routes_missing_resumed_route_cannot_fall_back_when_catalog_recovers() {
        let (fixture, tools, ctx) = routed_fixture();
        let conn = Arc::new(FedConnection {
            code: "executor_error",
            attempts: AtomicUsize::new(0),
            catalog_fails: true.into(),
            ..Default::default()
        });
        let plane = SubcToolPlane::with_connection(conn.clone(), "aft");
        let original = call(fixture["model_arguments"].clone());
        assert!(plane
            .batch_started(&ctx, &[original], &tools)
            .await
            .is_err());
        conn.catalog_fails.store(false, Ordering::SeqCst);
        let unsent = call(fixture["dispatch"]["arguments"].clone());
        let actual = plane
            .dispatch_to_recorded_target(
                &ctx,
                &unsent,
                TARGET,
                DispatchKey {
                    call_key: "lineage:2",
                    held_recorder: None,
                },
                &ToolOpenGuard::default(),
            )
            .await;
        assert!(
            matches!(actual, DispatchResult::NotSent { reason } if reason == "recorded tool target could not be verified")
        );
        assert_eq!(conn.attempts.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn tool_routes_transport_snapshot_is_run_local_without_evicting_the_catalog() {
        let (_, _, mut ctx) = routed_fixture();
        ctx.bind.session = "transport-cache".into();
        let conn = Arc::new(FedConnection::default());
        let plane = SubcToolPlane::with_connection(conn.clone(), "aft");
        plane.catalog_snapshot().await.unwrap();
        let request = CatalogRequest::new(Default::default());
        let route = RouteHandle::synthetic(7);
        for _ in 0..2 {
            plane
                .routed_transport(&ctx, TARGET, &request, &route)
                .await
                .unwrap();
        }
        assert_eq!(conn.provider_catalogs.load(Ordering::SeqCst), 1);
        ctx.run_id = RunId("next".into());
        plane
            .routed_transport(&ctx, TARGET, &request, &route)
            .await
            .unwrap();
        assert_eq!(conn.provider_catalogs.load(Ordering::SeqCst), 2);
        assert_eq!(conn.daemon_catalogs.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn tool_routes_failed_probe_does_not_poison_the_same_key_after_a_catalog_miss() {
        let (_, _, mut ctx) = routed_fixture();
        ctx.bind.session = "transport-recovery".into();
        let conn = Arc::new(FedConnection {
            target_missing_on_first_catalog: true,
            fail_first_provider_catalog: true,
            ..Default::default()
        });
        let plane = SubcToolPlane::with_connection(conn.clone(), "aft");
        assert!(plane.catalog_snapshot().await.unwrap().is_empty());
        let request = CatalogRequest::new(Default::default());
        let route = RouteHandle::synthetic(7);
        assert!(
            matches!(plane.routed_transport(&ctx, TARGET, &request, &route).await, Err(error)
            if error.to_string().contains("provider catalog temporarily unavailable"))
        );
        plane
            .routed_transport(&ctx, TARGET, &request, &route)
            .await
            .unwrap();
        plane
            .routed_transport(&ctx, TARGET, &request, &route)
            .await
            .unwrap();
        assert_eq!(conn.provider_catalogs.load(Ordering::SeqCst), 2);
        assert_eq!(conn.daemon_catalogs.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn tool_routes_an_unstructured_nonfederated_reply_does_not_prove_the_target_answered() {
        let target = "office-provider";
        let (fixture, tools, ctx) = routed_fixture_to(target);
        let conn = Arc::new(FedConnection {
            target: Some(target),
            code: "fed_peer_away bare text",
            ..Default::default()
        });
        let plane = SubcToolPlane::with_connection(conn.clone(), "aft");
        let original = call(fixture["model_arguments"].clone());
        plane
            .batch_started(&ctx, &[original], &tools)
            .await
            .unwrap();
        let sent = call(fixture["dispatch"]["arguments"].clone());
        assert!(matches!(
            plane.dispatch(&ctx, &sent).await,
            DispatchResult::SentButOutcomeUnknown { .. }
        ));
        assert_eq!(conn.attempts.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn tool_routes_unusable_held_reply_after_send_is_unknown() {
        let (fixture, tools, ctx) = routed_fixture_with_result_format(TARGET, Some("content/v1"));
        let plane = SubcToolPlane::with_connection(Arc::new(FedConnection::default()), "aft");
        let original = call(fixture["model_arguments"].clone());
        plane
            .batch_started(&ctx, &[original], &tools)
            .await
            .unwrap();
        let call = call(fixture["dispatch"]["arguments"].clone());
        let mut route = RouteHandle::synthetic(7);
        route.reads_tool_result = true;
        route.reads_held_reply = true;
        let permit = Arc::new(Semaphore::new(1)).acquire_owned().await.unwrap();
        let key = (
            SubcToolPlane::session_key(&ctx.bind),
            call.tool_call_id.clone(),
        );
        let reply = plane.finish_dispatch(&ctx, &call, TARGET, key, route, None,
            DispatchedReply { result: Ok(json!({"content":[{"type":"text","text":"interim, not a result"}],"held":{"reason":"running"}})), signals: Default::default(), schema_pin: None }, None, permit).await;
        assert!(
            matches!(reply, DispatchResult::SentButOutcomeUnknown { reason } if reason == "the routed call returned an unusable held reply")
        );
    }

    #[tokio::test]
    async fn tool_routes_oversized_refusal_preserves_the_targets_answer() {
        let (fixture, tools, ctx) = routed_fixture();
        let conn = Arc::new(FedConnection {
            code: "permission_denied",
            oversize_refusal: true,
            ..Default::default()
        });
        let plane = SubcToolPlane::with_connection(conn.clone(), "aft");
        let original = call(fixture["model_arguments"].clone());
        plane
            .batch_started(&ctx, &[original], &tools)
            .await
            .unwrap();
        let call = call(fixture["dispatch"]["arguments"].clone());
        let DispatchResult::Completed(result) = plane.dispatch(&ctx, &call).await else {
            panic!("an oversized refusal replied after send");
        };
        let result = crate::content_v1::stored(result);
        assert!(result.is_error);
        assert_eq!(
            result.provider_error_code.as_deref(),
            Some("permission_denied")
        );
        let expected = broca_protocol::content::ResultCut::new(0, 14_337);
        assert_eq!(result.cut, Some(expected));
        let note = cortexkit_role_llm_runner::tool_result_limit::cut_note(&expected);
        assert!(
            matches!(result.output, ToolOutput::Error { message, nothing_sent: None, .. }
            if message == format!("{}\n{note}", "x".repeat(51_200)))
        );
        assert_eq!(conn.attempts.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn tool_routes_oversized_refusal_from_a_reloading_route_is_never_sent() {
        let (fixture, tools, ctx) = routed_fixture();
        let conn = Arc::new(FedConnection {
            code: subc_protocol::error_codes::MODULE_RELOADING,
            daemon_origin: true,
            oversize_refusal: true,
            ..Default::default()
        });
        let plane = SubcToolPlane::with_connection(conn.clone(), "aft");
        let original = call(fixture["model_arguments"].clone());
        plane
            .batch_started(&ctx, &[original], &tools)
            .await
            .unwrap();
        let call = call(fixture["dispatch"]["arguments"].clone());
        assert!(
            matches!(plane.dispatch(&ctx, &call).await, DispatchResult::NotSent { reason } if reason.len() < 65_537)
        );
        assert_eq!(conn.attempts.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn tool_routes_catalog_refresh_failure_keeps_the_last_good_snapshot_for_ordinary_calls() {
        let conn = Arc::new(FedConnection {
            target: Some("aft"),
            ..Default::default()
        });
        let plane = SubcToolPlane::with_connection(conn.clone(), "aft");
        let before = plane.catalog_snapshot().await.unwrap();
        conn.catalog_fails.store(true, Ordering::SeqCst);
        assert!(plane.refresh_catalog_snapshot().await.is_err());
        let ordinary = plane.catalog_snapshot().await.unwrap();
        assert!(Arc::ptr_eq(&ordinary, &before));
        assert_eq!(conn.daemon_catalogs.load(Ordering::SeqCst), 2);
        conn.catalog_fails.store(false, Ordering::SeqCst);
        let refreshed = plane.refresh_catalog_snapshot().await.unwrap();
        assert!(!Arc::ptr_eq(&refreshed, &before));
        assert!(Arc::ptr_eq(
            &plane.catalog_snapshot().await.unwrap(),
            &refreshed
        ));
        assert_eq!(conn.daemon_catalogs.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn tool_routes_a_defaulted_marked_tool_refuses_a_selector_in_approved_bytes() {
        let (fixture, tools, ctx) = routed_fixture();
        let conn = Arc::new(FedConnection {
            target: Some("aft"),
            ..Default::default()
        });
        let plane = SubcToolPlane::with_connection(conn.clone(), "aft");
        let original = call(fixture["dispatch"]["arguments"].clone());
        plane
            .batch_started(&ctx, std::slice::from_ref(&original), &tools)
            .await
            .unwrap();
        assert_eq!(
            plane
                .dispatch_target(&ctx, &original.tool_call_id)
                .as_deref(),
            Some("aft")
        );
        let actual = plane
            .dispatch_approved_inner(
                &ctx,
                &original,
                r#"{"machine":"laptop","path":"notes.txt"}"#,
                DispatchKey {
                    call_key: "lineage:1",
                    held_recorder: None,
                },
                &ToolOpenGuard::default().signals(),
            )
            .await;
        assert!(
            matches!(actual, DispatchResult::NotSent { reason } if reason == "approval_args_invalid")
        );
        assert_eq!(conn.attempts.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn tool_routes_resolve_duplicate_ids_using_the_owning_occurrence_only() {
        let (fixture, tools, _) = routed_fixture();
        let selected = call(fixture["model_arguments"].clone());
        let default = call(fixture["default_dispatch"]["model_arguments"].clone());
        let routes = resolve_batch_routes(&[selected.clone(), default.clone()], &tools, &[], None);
        assert!(
            matches!(&routes[&selected.tool_call_id], ToolRoute::Routed { module, default } if module == TARGET && default == "aft")
        );
        let routes = resolve_batch_routes(&[default.clone(), selected], &tools, &[], None);
        assert!(
            matches!(&routes[&default.tool_call_id], ToolRoute::Module(module) if module == "aft")
        );
        assert!(tools.route_call(&default).unwrap().unwrap().fact.is_none());
    }

    #[tokio::test]
    async fn tool_routes_do_not_reach_a_route_after_the_run_scope_is_latched_ended() {
        let (fixture, tools, mut ctx) = routed_fixture();
        let conn = Arc::new(FedConnection::default());
        let plane = SubcToolPlane::with_connection(conn.clone(), "aft");
        let call = call(fixture["model_arguments"].clone());
        plane
            .batch_started(&ctx, std::slice::from_ref(&call), &tools)
            .await
            .unwrap();
        ctx.scope = Some(SessionScope {
            owner: broca_protocol::BindPrincipal::Reserved {
                module_id: "owner".into(),
            },
            agent_id_frozen: false,
            scope_ref: "scope".into(),
            scope_epoch: 1,
            flow_id: None,
            sender: None,
            agent_id: None,
            run_id: None,
        });
        plane.latch_run(
            &ctx,
            RunScopeLatch::Drained {
                reason: "scope_ended".into(),
            },
        );
        let out = plane.dispatch(&ctx, &call).await;
        assert!(
            matches!(out, DispatchResult::ScopeDrained { sent: false, reason } if reason == "scope_ended")
        );
        assert_eq!(conn.attempts.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn tool_routes_recheck_the_cached_handle_after_waiting_for_credit() {
        let (fixture, tools, ctx) = routed_fixture();
        let conn = Arc::new(FedConnection::default());
        let plane = SubcToolPlane::with_connection(conn.clone(), "aft");
        let original = call(fixture["model_arguments"].clone());
        plane
            .batch_started(&ctx, &[original], &tools)
            .await
            .unwrap();
        let lifecycle = plane.capture_session_lifecycle_token(&ctx.bind);
        let guard = ToolOpenGuard::default();
        let (route, sem) = plane
            .ensure_result_route_for_lifecycle_inner(
                &ctx.bind,
                None,
                TARGET,
                &lifecycle,
                None,
                &guard,
                TOOL_DISPATCH_PATIENCE,
                RouteShape::default(),
            )
            .await
            .map_err(RouteEnsureError::into_plane)
            .unwrap();
        let held = sem
            .clone()
            .acquire_many_owned(sem.available_permits().try_into().unwrap())
            .await
            .unwrap();
        let stripped = call(fixture["dispatch"]["arguments"].clone());
        let send = plane.dispatch(&ctx, &stripped);
        tokio::pin!(send);
        assert!(futures::poll!(&mut send).is_pending());
        plane.forget_route(&ctx, TARGET, route);
        drop(held);
        assert!(
            matches!(send.await, DispatchResult::NotSent { reason } if reason == "routed handle changed before send")
        );
        assert_eq!(conn.attempts.load(Ordering::SeqCst), 0);
    }

    struct RoutedV1ReplyConnection {
        inner: FedConnection,
        reply: Value,
        calls: AtomicUsize,
    }

    #[async_trait::async_trait]
    impl ToolPlaneConnection for RoutedV1ReplyConnection {
        async fn catalog_list(&self) -> Result<Arc<Vec<CatalogEntry>>, ConnError> {
            self.inner.catalog_list().await
        }
        async fn route_open(
            &self,
            module: &str,
            bind: &BindIdentity,
            scope: Option<&ScopeSelector>,
        ) -> Result<RouteHandle, ConnError> {
            self.inner.route_open(module, bind, scope).await
        }
        async fn route_open_dispatch(
            &self,
            module: &str,
            bind: &BindIdentity,
            scope: Option<&ScopeSelector>,
            shape: crate::connection::RouteShape,
            installed: bool,
            aft_harness: Option<Arc<crate::provider_catalog::AftHarness>>,
        ) -> Result<RouteHandle, ConnError> {
            let mut route = self
                .inner
                .route_open_dispatch(module, bind, scope, shape, installed, aft_harness)
                .await?;
            route.reads_tool_result = shape.tool_result_v1;
            Ok(route)
        }
        async fn route_close(&self, route: &RouteHandle) -> Result<(), ConnError> {
            self.inner.route_close(route).await
        }
        fn route_is_open(&self, route: &RouteHandle) -> bool {
            self.inner.route_is_open(route)
        }
        async fn server_capabilities(&self) -> Result<Vec<String>, ConnError> {
            self.inner.server_capabilities().await
        }
        async fn tool_call(
            &self,
            _: &RouteHandle,
            name: &str,
            _: &Value,
            _: Option<&str>,
            _: Duration,
            _: Option<&str>,
        ) -> Result<Value, ConnError> {
            assert_eq!(name, broca_fetch_plan::CATALOG_OP);
            // Transport probe before a routed call: the target also declares `tool-result/v1`.
            Ok(json!({
                "generation": "1",
                "catalog_digest": "transport",
                "tools": [{
                    "name": "read",
                    "description": "Read",
                    "input_schema": {"type": "object"},
                    "capabilities": [],
                    "result_format": "tool-result/v1"
                }]
            }))
        }
        async fn tool_call_staged(
            &self,
            _: &RouteHandle,
            _: &ToolCall,
            _: crate::connection::ToolReplyDeadline,
            _: Option<&str>,
            _: Option<&str>,
            _: Option<&str>,
            _: &broca_core::tool_plane::DispatchSignals,
        ) -> Result<Value, crate::connection::ApprovedCallError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Ok(self.reply.clone())
        }
    }

    #[tokio::test]
    async fn routed_tool_result_v1_short_error_keeps_its_code() {
        let (fixture, tools, ctx) =
            routed_fixture_with_result_format(TARGET, Some("tool-result/v1"));
        let long_text = "x".repeat(51_201);
        for (reply, expected_code, cut_text) in [
            (
                json!({"content":[{"type":"text","text":"target failed"}],"isError":true,"errorCode":"remote_not_found"}),
                Some("remote_not_found"),
                false,
            ),
            (
                json!({"content":[{"type":"text","text":long_text}],"isError":true,"errorCode":"remote_not_found"}),
                Some("remote_not_found"),
                true,
            ),
            (
                json!({"content":[{"type":"text","text":"target failed"}],"isError":true,"errorCode":"a".repeat(129)}),
                None,
                false,
            ),
        ] {
            let conn = Arc::new(RoutedV1ReplyConnection {
                inner: FedConnection {
                    target: Some(TARGET),
                    ..Default::default()
                },
                reply,
                calls: AtomicUsize::new(0),
            });
            let plane = SubcToolPlane::with_connection(conn.clone(), "aft");
            let original = call(fixture["model_arguments"].clone());
            plane
                .batch_started(&ctx, std::slice::from_ref(&original), &tools)
                .await
                .unwrap();
            assert_eq!(
                plane
                    .dispatch_target(&ctx, &original.tool_call_id)
                    .as_deref(),
                Some(TARGET)
            );
            let mut target_call = call(fixture["dispatch"]["arguments"].clone());
            target_call.tool_call_id = original.tool_call_id.clone();
            let dispatched = plane.dispatch(&ctx, &target_call).await;
            let DispatchResult::Completed(result) = dispatched else {
                panic!("expected completed routed result, got {dispatched:?}")
            };
            assert_eq!(conn.calls.load(Ordering::SeqCst), 1);
            let stored = crate::content_v1::stored(result);
            assert!(stored.is_error);
            assert_eq!(stored.cut.is_some(), cut_text);
            assert_eq!(stored.provider_error_code.as_deref(), expected_code);
            assert!(!stored.output.model_text().contains("remote_not_found"));
            if cut_text {
                assert_eq!(
                    stored.cut,
                    Some(broca_protocol::content::ResultCut::new(0, 1))
                );
                assert!(stored.output.model_text().starts_with(&"x".repeat(51_200)));
            } else {
                assert_eq!(
                    stored.output,
                    broca_protocol::ToolOutput::error("target failed")
                );
            }
        }
    }
}

use super::*;
use broca_core::tool_plane::{
    DispatchKey, DispatchRegistration, HeldRelease, LateResultRegistration, LateResultsIntake,
    ProviderHeldLifecycle, ProviderHeldRecorder, ProviderHeldReply,
};
use broca_records::{
    record::FetchOutcome, record::FrozenProviderDeclarations, record::FrozenResultFormat,
    record::OpaqueJson, record::PlanManifest, record::ProviderFetch,
};
use serde_json::json;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

#[path = "tests/dropped_media_tests.rs"]
mod dropped_media_tests;

#[path = "tests/call_yield_tests.rs"]
mod call_yield_tests;

mod error_code;
mod hook_data;
mod late_files;
mod program_only;

struct Rig {
    identity: bool,
    declared_route: bool,
    provides_role: AtomicBool,
    reply: Mutex<serde_json::Value>,
    late_reply: Mutex<Option<serde_json::Value>>,
    sent: Mutex<Vec<(Option<String>, Option<String>)>>,
    /// The schema pin each staged request carried, in send order.
    sent_pins: Mutex<Vec<Option<String>>>,
    /// Refused before delivery, as a module that began draining answers, instead of replying.
    refuse_next_as_reloading: AtomicBool,
    groups: Mutex<Vec<Vec<LateResultRegistration>>>,
    pruned: Mutex<Vec<(String, String)>>,
    held_synced: AtomicBool,
    releases: Mutex<Vec<HeldRelease>>,
    waits: AtomicUsize,
    fail_sync: AtomicBool,
    /// Whether a person's steer had the call handed back.
    person_yield: AtomicBool,
    block_registration: AtomicBool,
    registering: tokio::sync::Notify,
    release_registration: tokio::sync::Notify,
    /// Whether each tool route this rig opened was asked to declare the held-reply capabilities.
    opened_declaring: Mutex<Vec<bool>>,
    opened_result: Mutex<Vec<bool>>,
    /// Whether each tool route this rig opened declared `tool-provider: v1`.
    opened_role: Mutex<Vec<bool>>,
    /// Whether each tool route this rig opened bound the session's own harness.
    opened_session_identity: Mutex<Vec<bool>>,
}

impl Rig {
    /// The declarations each test needs come with its batch's frozen plan
    /// (`manifest_declaring`), so the fixture keeps no catalog of its own.
    fn new(identity: bool, declared_route: bool, _opt_in: bool, _late_results: bool) -> Arc<Self> {
        Arc::new(Self {
            identity,
            declared_route,
            provides_role: AtomicBool::new(true),
            reply: Mutex::new(json!({"content":[{"type":"text","text":"terminal"}]})),
            late_reply: Mutex::new(None),
            sent: Mutex::new(Vec::new()),
            sent_pins: Mutex::new(Vec::new()),
            refuse_next_as_reloading: AtomicBool::new(false),
            groups: Mutex::new(Vec::new()),
            pruned: Mutex::new(Vec::new()),
            held_synced: AtomicBool::new(false),
            releases: Mutex::default(),
            waits: AtomicUsize::new(0),
            fail_sync: AtomicBool::new(false),
            person_yield: AtomicBool::new(false),
            block_registration: AtomicBool::new(false),
            registering: tokio::sync::Notify::new(),
            opened_declaring: Mutex::new(Vec::new()),
            opened_result: Mutex::new(Vec::new()),
            opened_role: Mutex::new(Vec::new()),
            opened_session_identity: Mutex::new(Vec::new()),
            release_registration: tokio::sync::Notify::new(),
        })
    }
    fn plane(self: &Arc<Self>, installed: bool) -> SubcToolPlane {
        let plane = SubcToolPlane::with_connection(self.clone(), "provider");
        if installed {
            plane.with_provider_held_support(self.clone(), self.clone())
        } else {
            plane
        }
    }
    fn held(&self) {
        *self.reply.lock().unwrap() = json!({"content":[{"type":"text","text":"SECRET INTERIM"}],"held":{"reason":"running","detail":{"id":"opaque"}}});
    }
}

#[async_trait]
impl ToolPlaneConnection for Rig {
    fn consumer_module_id(&self) -> Option<&str> {
        self.identity.then_some("broca")
    }
    fn took_steer_yield(&self, _: &str) -> bool {
        self.person_yield.load(Ordering::SeqCst)
    }
    async fn catalog_list(&self) -> Result<Arc<Vec<CatalogEntry>>, ConnError> {
        let mut entry = CatalogEntry::new("provider", Vec::new(), Vec::new()).with_ready(true);
        if self.provides_role.load(Ordering::SeqCst) {
            entry.capabilities = Some(
                serde_json::from_value(json!({
                    "provides": ["tool-provider/v1"]
                }))
                .unwrap(),
            );
        }
        // AFT lets the chat's own harness on its routes, for its notices about background work.
        let mut aft = CatalogEntry::new("aft", Vec::new(), Vec::new()).with_ready(true);
        let provides = json!({"provides": ["tool-provider/v1", "scope-background-tasks/v1"]});
        aft.capabilities = Some(serde_json::from_value(provides).unwrap());
        Ok(Arc::new(vec![entry, aft]))
    }
    async fn route_open(
        &self,
        _: &str,
        _: &BindIdentity,
        _: Option<&ScopeSelector>,
    ) -> Result<RouteHandle, ConnError> {
        Ok(RouteHandle::synthetic(7))
    }
    async fn route_open_dispatch(
        &self,
        _: &str,
        _: &BindIdentity,
        _: Option<&ScopeSelector>,
        shape: RouteShape,
        installed: bool,
        _aft_harness: Option<Arc<crate::provider_catalog::AftHarness>>,
    ) -> Result<RouteHandle, ConnError> {
        let RouteShape {
            tool_result_v1,
            call_keepalive,
            tool_provider_v1,
            session_identity,
        } = shape;
        self.opened_session_identity
            .lock()
            .unwrap()
            .push(session_identity);
        self.opened_declaring.lock().unwrap().push(installed);
        self.opened_result.lock().unwrap().push(tool_result_v1);
        self.opened_role.lock().unwrap().push(tool_provider_v1);
        let mut route = RouteHandle::synthetic(7);
        route.reads_tool_result = (tool_result_v1 || installed) && self.declared_route;
        route.reads_held_reply = installed && self.declared_route;
        route.call_keepalive = call_keepalive;
        route.tool_provider_v1 = tool_provider_v1;
        route.session_identity = session_identity;
        Ok(route)
    }
    async fn route_close(&self, _: &RouteHandle) -> Result<(), ConnError> {
        Ok(())
    }
    fn route_is_open(&self, _: &RouteHandle) -> bool {
        true
    }
    async fn server_capabilities(&self) -> Result<Vec<String>, ConnError> {
        Ok(Vec::new())
    }
    async fn tool_call(
        &self,
        _: &RouteHandle,
        _: &str,
        _: &serde_json::Value,
        _: Option<&str>,
        _: Duration,
        _: Option<&str>,
    ) -> Result<serde_json::Value, ConnError> {
        panic!("dispatch must retain send certainty through the staged seam")
    }
    #[allow(clippy::too_many_arguments)]
    async fn tool_call_staged(
        &self,
        _: &RouteHandle,
        _: &ToolCall,
        _: crate::connection::ToolReplyDeadline,
        _: Option<&str>,
        key: Option<&str>,
        schema_pin: Option<&str>,
        _: &broca_core::tool_plane::DispatchSignals,
    ) -> Result<serde_json::Value, crate::connection::ApprovedCallError> {
        self.sent_pins
            .lock()
            .unwrap()
            .push(schema_pin.map(str::to_owned));
        if self.refuse_next_as_reloading.swap(false, Ordering::SeqCst) {
            return Err(crate::connection::ApprovedCallError::AfterPush(
                ConnError::Rejected(crate::connection::daemon_tool_refusal_for_test(
                    br#"{"code":"module_reloading","message":"draining endpoint"}"#,
                )),
            ));
        }
        self.sent
            .lock()
            .unwrap()
            .push((key.map(str::to_owned), None));
        Ok(self.reply.lock().unwrap().clone())
    }
    async fn tool_call_approved(
        &self,
        _: &RouteHandle,
        _: &ToolCall,
        _: crate::connection::ToolReplyDeadline,
        _: Option<&str>,
        args: &ApprovedArgs,
        _schema_pin: Option<&str>,
    ) -> Result<serde_json::Value, crate::connection::ApprovedCallError> {
        self.sent
            .lock()
            .unwrap()
            .push((Some(args.key.clone()), Some(args.bytes.clone())));
        Ok(self.reply.lock().unwrap().clone())
    }
}

#[async_trait]
impl LateResultsIntake for Rig {
    async fn register_group(&self, calls: &[LateResultRegistration]) -> Result<(), String> {
        self.groups.lock().unwrap().push(calls.to_vec());
        if self.block_registration.load(Ordering::SeqCst) {
            self.registering.notify_one();
            self.release_registration.notified().await;
        }
        Ok(())
    }
    async fn prune(&self, calls: &[(String, String)]) -> Result<(), String> {
        self.pruned.lock().unwrap().extend_from_slice(calls);
        Ok(())
    }
}
#[async_trait]
impl ProviderHeldRecorder for Rig {
    async fn sync_held(&self, held: &ProviderHeldReply) -> Result<(), String> {
        assert_eq!(held.call_key, "lineage:1");
        assert_eq!(held.module, "provider");
        assert_eq!(held.reason, "running");
        assert_eq!(held.detail_digest.as_ref().unwrap().len(), 64);
        if self.fail_sync.load(Ordering::SeqCst) {
            return Err("injected sync failure".into());
        }
        self.held_synced.store(true, Ordering::SeqCst);
        Ok(())
    }
}
#[async_trait]
impl ProviderHeldLifecycle for Rig {
    fn release_held(&self, release: HeldRelease) {
        assert!(
            self.held_synced.load(Ordering::SeqCst),
            "release preceded the held sync"
        );
        self.releases.lock().unwrap().push(release);
    }

    async fn wait(&self, _: &BatchCtx, call: &ToolCall, _: &ProviderHeldReply) -> DispatchResult {
        assert!(
            self.held_synced.load(Ordering::SeqCst),
            "lifecycle acted before the held record sync"
        );
        self.waits.fetch_add(1, Ordering::SeqCst);
        if let Some(body) = self.late_reply.lock().unwrap().clone() {
            use cortexkit_role_tool_provider::late_results::{kinds, LateEntry};
            let entry = LateEntry::new(
                kinds::RESULT,
                "provider",
                "ref-1",
                1,
                "reserved:broca",
                "lineage:1",
                "ev-late",
                1_761_220_000_000,
            )
            .with_result(body);
            return crate::late_results::late_entry_tool_result(&call.tool_call_id, &entry)
                .map(DispatchResult::Completed)
                .unwrap_or_else(|| DispatchResult::SentButOutcomeUnknown {
                    reason: "late entry did not settle the held call".into(),
                });
        }
        DispatchResult::Completed(
            ToolResult {
                tool_call_id: call.tool_call_id.clone(),
                output: ToolOutput::Text {
                    text: "late terminal".into(),
                },
                cut: None,
                provider_error_code: None,
                refused: false,
                is_error: false,
            }
            .into(),
        )
    }
}

fn ctx() -> BatchCtx {
    BatchCtx {
        media_capture: None,
        batch_id: BatchId("batch".into()),
        bind: BindIdentity {
            project_root: "/project".into(),
            harness: "broca".into(),
            session: "session".into(),
        },
        run_id: broca_protocol::RunId("run".into()),
        scope: None,
    }
}
fn call(id: &str) -> ToolCall {
    ToolCall {
        tool_call_id: ToolCallId(id.into()),
        tool_name: "tool".into(),
        input: json!({}).into(),
        thought_signature: None,
        provider_state: None,
    }
}
/// The batch's frozen plan as the run freezes it: a module in the plan, the tool it offers,
/// and whatever declarations the provider answered at admission.
fn manifest_declaring(opt_in: bool, late_results: bool) -> ToolManifest {
    manifest_format(opt_in.then_some("content/v1"), late_results)
}

fn manifest_format(format: Option<&str>, late_results: bool) -> ToolManifest {
    manifest_with_yield(format, late_results, false)
}

fn manifest_with_yield(format: Option<&str>, late_results: bool, yieldable: bool) -> ToolManifest {
    let declarations = FrozenProviderDeclarations {
        routed_tools: None,
        yield_tools: yieldable.then(|| std::collections::BTreeSet::from(["tool".into()])),
        call_keepalive: None,
        result_formats: format.map(|format| {
            std::collections::BTreeMap::from([(
                "tool".to_owned(),
                FrozenResultFormat(format.to_owned()),
            )])
        }),
        late_results: late_results.then_some(true),
        call_key: false,
        schema_pins: None,
    };
    let plan = PlanManifest {
        route_providers: Vec::new(),
        rich_ui: None,
        declarations: Vec::new(),
        plan: OpaqueJson::from_json_text(
            json!({"tool_items":[{"provider":"provider"}]}).to_string(),
        )
        .unwrap(),
        plan_identity: String::new(),
        composition_digest: String::new(),
        fetches: vec![ProviderFetch {
            provider: "provider".into(),
            outcome: FetchOutcome::Answered {
                catalog_digest: "digest".into(),
                tools: Vec::new().into(),
                text: None,
                result_ops: None,
                reply: None,
                declarations_frozen: Some(Box::new(declarations)),
                reference_slots: None,
            },
        }],
        tools: Vec::new().into(),
        system_text: String::new(),
        system_digest: String::new(),
        join_version: 1,
        role_versions: Default::default(),
    };
    ToolManifest::from_tools(vec![serde_json::from_value(json!({"name":"tool","description":"","input_schema":{},"module":"provider","execution_mode":"parallel"})).unwrap()])
        .with_plan_manifest(&plan)
        .unwrap()
}

fn manifest() -> ToolManifest {
    manifest_declaring(false, false)
}

#[tokio::test]
async fn tool_routes_registration_marks_actual_selection_not_a_federated_default() {
    let default = "fed:0123456789abcdef0123456789abcdef:aft";
    let remote = "fed:abcdef0123456789abcdef0123456789:aft";
    let plan: PlanManifest = serde_json::from_value(json!({
        "plan":json!({"tool_items":[{"provider":default,"routes":{"argument":"machine","description":"Paired computer",
            "values":[{"value":"here","provider":default},{"value":"remote","provider":remote}]}}]}).to_string(),
        "route_providers":[default],"plan_identity":"p","composition_digest":"c","system_text":"","system_digest":"s","join_version":1,"role_versions":{},
        "tools":[{"name":"tool","module":default,"description":"","input_schema":{}}],
        "fetches":[{"provider":default,"tools":[],"catalog_digest":"c","declarations_frozen":{"routed_tools":["tool"],"late_results":true}}],
    })).unwrap();
    let tools = ToolManifest::from_shared_tools(plan.tools.clone())
        .with_plan_manifest(&plan)
        .unwrap();
    let rig = Rig::new(true, true, true, true);
    let plane = rig.plane(true);
    let ctx = ctx();
    let mut local = call("local");
    local.input = json!({"machine":"here"}).into();
    let mut other = call("other");
    other.input = json!({"machine":"remote"}).into();
    assert!(tools.route_call(&local).unwrap().unwrap().fact.is_none());
    assert!(tools.route_call(&other).unwrap().unwrap().fact.is_some());
    plane
        .batch_started(&ctx, &[local.clone(), other.clone()], &tools)
        .await
        .unwrap();
    plane
        .register_dispatch_group(
            &ctx,
            &[
                registration(&local, "lineage:1", false),
                registration(&other, "lineage:2", false),
            ],
        )
        .await
        .unwrap();
    let groups = rig.groups.lock().unwrap();
    assert_eq!(groups.len(), 1);
    assert_eq!(
        groups[0]
            .iter()
            .map(|r| (r.module.as_str(), r.routed))
            .collect::<Vec<_>>(),
        [(default, false), (remote, true)]
    );
}
fn registration(call: &ToolCall, key: &str, approved: bool) -> DispatchRegistration {
    DispatchRegistration {
        tool_call_id: call.tool_call_id.clone(),
        call_key: key.into(),
        approved,
    }
}
fn completed(result: DispatchResult) -> ToolResult {
    let DispatchResult::Completed(result) = result else {
        panic!("expected completed result, got {result:?}")
    };
    crate::content_v1::stored(result)
}

#[tokio::test]
async fn late_results_plain_keys_require_identity_and_installed_seams() {
    for installed in [false, true] {
        for identity in [false, true] {
            for late in [false, true] {
                let rig = Rig::new(identity, true, true, late);
                let plane = rig.plane(installed);
                let ctx = ctx();
                let call = call("call");
                plane
                    .batch_started(
                        &ctx,
                        std::slice::from_ref(&call),
                        &manifest_declaring(true, late),
                    )
                    .await
                    .unwrap();
                plane
                    .register_dispatch_group(&ctx, &[registration(&call, "lineage:1", false)])
                    .await
                    .unwrap();
                completed(
                    plane
                        .dispatch_keyed(
                            &ctx,
                            &call,
                            DispatchKey {
                                call_key: "lineage:1",
                                held_recorder: Some(rig.as_ref()),
                            },
                        )
                        .await,
                );
                let expected = (installed && identity && late).then(|| "lineage:1".to_owned());
                assert_eq!(rig.sent.lock().unwrap()[0].0, expected);
                assert_eq!(
                    rig.groups.lock().unwrap().len(),
                    usize::from(installed && identity && late)
                );
                assert_eq!(
                    rig.waits.load(Ordering::SeqCst),
                    0,
                    "ordinary registration must not start intake"
                );
            }
        }
    }
}

#[tokio::test]
async fn an_inline_registration_is_pruned_after_the_durable_batch_finishes() {
    let rig = Rig::new(true, true, true, true);
    let plane = rig.plane(true);
    let ctx = ctx();
    let call = call("inline");
    plane
        .batch_started(
            &ctx,
            std::slice::from_ref(&call),
            &manifest_declaring(true, true),
        )
        .await
        .unwrap();
    plane
        .register_dispatch_group(&ctx, &[registration(&call, "lineage:1", false)])
        .await
        .unwrap();
    completed(
        plane
            .dispatch_keyed(
                &ctx,
                &call,
                DispatchKey {
                    call_key: "lineage:1",
                    held_recorder: Some(rig.as_ref()),
                },
            )
            .await,
    );
    assert!(
        rig.pruned.lock().unwrap().is_empty(),
        "a provider reply alone is not durable"
    );
    // The run calls batch_finished only after syncing its terminals and batch commit.
    plane.batch_finished(&ctx).await.unwrap();
    assert_eq!(
        *rig.pruned.lock().unwrap(),
        vec![("provider".to_owned(), "lineage:1".to_owned())]
    );
}

/// Installing the runtime enables held negotiation and eligible plain-call keys on every build.
/// Without it, calls stay unkeyed and unregistered. Ordinary terminal text stays unchanged.
#[tokio::test]
async fn installing_the_runtime_declares_held_replies_and_stages_eligible_calls() {
    for installed in [false, true] {
        let rig = Rig::new(true, true, true, true);
        let plane = SubcToolPlane::with_connection(rig.clone(), "provider");
        let plane = if installed {
            plane.with_provider_held_support(rig.clone(), rig.clone())
        } else {
            plane
        };
        let ctx = ctx();
        let call = call("call");
        plane
            .batch_started(
                &ctx,
                std::slice::from_ref(&call),
                &manifest_declaring(true, true),
            )
            .await
            .unwrap();
        plane
            .register_dispatch_group(&ctx, &[registration(&call, "lineage:1", false)])
            .await
            .unwrap();
        let result = completed(
            plane
                .dispatch_keyed(
                    &ctx,
                    &call,
                    DispatchKey {
                        call_key: "lineage:1",
                        held_recorder: Some(rig.as_ref()),
                    },
                )
                .await,
        );
        assert_eq!(
            *rig.opened_declaring.lock().unwrap(),
            [installed],
            "installed={installed}: the route declaration follows runtime support"
        );
        assert_eq!(
            *rig.sent.lock().unwrap(),
            [(installed.then(|| "lineage:1".to_owned()), None)],
            "installed={installed}: eligible plain calls carry their durable key"
        );
        assert_eq!(
            rig.groups.lock().unwrap().len(),
            usize::from(installed),
            "installed={installed}: registration follows runtime support"
        );
        assert_eq!(
            result,
            map_call_tool_result(
                &call.tool_call_id,
                &json!({"content":[{"type":"text","text":"terminal"}]})
            )
            .0
            .result,
            "installed={installed}: ordinary terminal text keeps its legacy bytes"
        );
    }
}

#[tokio::test]
async fn no_key_is_sent_until_the_whole_dispatch_group_registration_syncs() {
    let rig = Rig::new(true, true, true, true);
    rig.block_registration.store(true, Ordering::SeqCst);
    let plane = Arc::new(rig.plane(true));
    let ctx = ctx();
    let calls = [call("first"), call("second")];
    plane
        .batch_started(&ctx, &calls, &manifest_declaring(true, true))
        .await
        .unwrap();
    let registrations = vec![
        registration(&calls[0], "lineage:1", false),
        registration(&calls[1], "lineage:2", true),
    ];
    let registering = {
        let plane = plane.clone();
        let ctx = ctx.clone();
        tokio::spawn(async move { plane.register_dispatch_group(&ctx, &registrations).await })
    };
    tokio::time::timeout(Duration::from_secs(2), rig.registering.notified())
        .await
        .unwrap();
    let early = plane
        .dispatch_keyed(
            &ctx,
            &calls[0],
            DispatchKey {
                call_key: "lineage:1",
                held_recorder: None,
            },
        )
        .await;
    assert!(matches!(early, DispatchResult::NotSent { .. }));
    assert!(rig.sent.lock().unwrap().is_empty());
    rig.release_registration.notify_one();
    registering.await.unwrap().unwrap();
    completed(
        plane
            .dispatch_keyed(
                &ctx,
                &calls[0],
                DispatchKey {
                    call_key: "lineage:1",
                    held_recorder: None,
                },
            )
            .await,
    );
    completed(
        plane
            .dispatch_approved(
                &ctx,
                &calls[1],
                "{ \"z\":2, \"a\":1 }",
                "lineage:2",
                &Default::default(),
            )
            .await,
    );
    let groups = rig.groups.lock().unwrap();
    assert_eq!(groups.len(), 1);
    assert_eq!(groups[0].len(), 2);
    assert_eq!(groups[0][0].lineage, "lineage");
    assert_eq!(rig.sent.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn approved_keys_and_exact_argument_bytes_do_not_depend_on_late_results() {
    for installed in [false, true] {
        let rig = Rig::new(false, true, false, false);
        let plane = rig.plane(installed);
        let ctx = ctx();
        let call = call("approved");
        plane
            .batch_started(&ctx, std::slice::from_ref(&call), &manifest())
            .await
            .unwrap();
        let bytes = "{ \"z\":2, \"a\":1 }";
        completed(
            plane
                .dispatch_approved(&ctx, &call, bytes, "deferred:17", &Default::default())
                .await,
        );
        assert_eq!(
            rig.sent.lock().unwrap().as_slice(),
            &[(Some("deferred:17".into()), Some(bytes.into()))]
        );
        assert!(rig.groups.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn held_reply_requires_every_prerequisite_and_never_exposes_interim_content() {
    for missing in [
        "none",
        "seams",
        "route",
        "opt_in",
        "identity",
        "late_results",
        "key",
        "recorder",
        "is_error",
        "invalid_reason",
        "invalid_detail",
        "null_held",
    ] {
        let rig = Rig::new(
            missing != "identity",
            missing != "route",
            missing != "opt_in",
            missing != "late_results",
        );
        rig.held();
        match missing {
            "is_error" => {
                rig.reply.lock().unwrap()["isError"] = json!(true);
                rig.reply.lock().unwrap()["errorCode"] = json!("failed");
            }
            "invalid_reason" => rig.reply.lock().unwrap()["held"]["reason"] = json!("bad reason"),
            "invalid_detail" => rig.reply.lock().unwrap()["held"]["detail"] = json!(null),
            "null_held" => rig.reply.lock().unwrap()["held"] = json!(null),
            _ => {}
        }
        let plane = rig.plane(missing != "seams");
        let ctx = ctx();
        let call = call("call");
        plane
            .batch_started(
                &ctx,
                std::slice::from_ref(&call),
                &manifest_declaring(missing != "opt_in", missing != "late_results"),
            )
            .await
            .unwrap();
        plane
            .register_dispatch_group(&ctx, &[registration(&call, "lineage:1", false)])
            .await
            .unwrap();
        let result = completed(if missing == "key" {
            plane.dispatch(&ctx, &call).await
        } else {
            plane
                .dispatch_keyed(
                    &ctx,
                    &call,
                    DispatchKey {
                        call_key: "lineage:1",
                        held_recorder: (missing != "recorder").then_some(rig.as_ref()),
                    },
                )
                .await
        });
        assert!(
            !serde_json::to_string(&result)
                .unwrap()
                .contains("SECRET INTERIM"),
            "{missing}"
        );
        assert_eq!(result.is_error, missing != "none", "{missing}");
        assert_eq!(
            rig.waits.load(Ordering::SeqCst),
            usize::from(missing == "none"),
            "{missing}"
        );
        if missing == "none" {
            assert_eq!(
                result.output,
                ToolOutput::Text {
                    text: "late terminal".into()
                }
            );
        }
    }
}

#[tokio::test]
async fn undeclared_held_reply_is_a_protocol_refusal_not_a_final_answer() {
    let rig = Rig::new(true, true, true, true);
    rig.held();
    let plane = rig.plane(false);
    let ctx = ctx();
    let call = call("call");
    plane
        .batch_started(
            &ctx,
            std::slice::from_ref(&call),
            &manifest_declaring(true, true),
        )
        .await
        .unwrap();
    let result = completed(plane.dispatch(&ctx, &call).await);
    assert_eq!(
        result.output,
        ToolOutput::error("malformed provider-held reply: prerequisites not met")
    );
    assert!(result.is_error);
    assert_eq!(rig.waits.load(Ordering::SeqCst), 0);
    assert!(!rig.held_synced.load(Ordering::SeqCst));
}

#[tokio::test]
async fn held_record_sync_failure_cannot_join_a_waiting_slot() {
    let rig = Rig::new(true, true, true, true);
    rig.held();
    rig.fail_sync.store(true, Ordering::SeqCst);
    let plane = rig.plane(true);
    let ctx = ctx();
    let call = call("call");
    plane
        .batch_started(
            &ctx,
            std::slice::from_ref(&call),
            &manifest_declaring(true, true),
        )
        .await
        .unwrap();
    plane
        .register_dispatch_group(&ctx, &[registration(&call, "lineage:1", false)])
        .await
        .unwrap();
    assert!(matches!(
        plane
            .dispatch_keyed(
                &ctx,
                &call,
                DispatchKey {
                    call_key: "lineage:1",
                    held_recorder: Some(rig.as_ref())
                }
            )
            .await,
        DispatchResult::SentButOutcomeUnknown { .. }
    ));
    assert_eq!(rig.waits.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn negotiated_final_content_uses_only_the_frozen_opt_in() {
    // A live catalog that no longer lists the opt-in cannot change how this batch reads a
    // reply: the session froze the tool's format when it was admitted. A missing errorCode
    // distinguishes strict negotiated validation from legacy decoding even though valid text
    // now has the same stored shape on both paths.
    let rig = Rig::new(true, true, true, true);
    *rig.reply.lock().unwrap() = json!({"content":[{"type":"text","text":"model text"}],"isError":true,"structuredContent":{"private":"program data"}});
    let plane = rig.plane(true);
    let ctx = ctx();
    let call = call("call");
    plane
        .batch_started(
            &ctx,
            std::slice::from_ref(&call),
            &manifest_declaring(true, true),
        )
        .await
        .unwrap();
    let result = completed(plane.dispatch(&ctx, &call).await);
    assert!(result.is_error);
    let ToolOutput::Error { message, .. } = result.output else {
        panic!("invalid negotiated errors must be typed tool errors")
    };
    assert!(message.contains("errorCode"), "{message}");
    plane.batch_finished(&ctx).await.unwrap();
    let ctx = BatchCtx {
        batch_id: BatchId("next".into()),
        ..ctx
    };
    plane
        .batch_started(
            &ctx,
            std::slice::from_ref(&call),
            &manifest_declaring(false, false),
        )
        .await
        .unwrap();
    let result = completed(plane.dispatch(&ctx, &call).await);
    assert_eq!(result.output, ToolOutput::error("model text"));
}

#[tokio::test]
async fn tool_result_json_dump_inline_intake_counts_both_formats_once() {
    use crate::tool_result_diagnostics::TOOL_RESULT_JSON_DUMPS;
    let text = format!(r#"{{"data":"{}"}}"#, "x".repeat(189));
    for (index, format) in [None, Some("tool-result/v1")].into_iter().enumerate() {
        let rig = Rig::new(true, true, true, false);
        *rig.reply.lock().unwrap() = json!({"content":[
            {"type":"text","text":&text[..100]}, {"type":"text","text":&text[100..]}
        ], "structuredContent":{"not_model_visible":"private"}});
        let plane = rig.plane(false);
        let mut ctx = ctx();
        ctx.bind.session = format!("json-dump-{index}");
        let call = call("json-dump-call");
        plane
            .batch_started(
                &ctx,
                std::slice::from_ref(&call),
                &manifest_format(format, false),
            )
            .await
            .unwrap();
        let key = DispatchKey {
            call_key: "lineage:7",
            held_recorder: None,
        };
        for _ in 0..2 {
            let result = completed(plane.dispatch_keyed(&ctx, &call, key).await);
            assert_eq!(
                result.output,
                ToolOutput::Text {
                    text: text.clone().into()
                }
            );
        }
        assert_eq!(rig.sent.lock().unwrap().len(), 1);
        let snapshot = TOOL_RESULT_JSON_DUMPS.snapshot(0, i64::MAX).unwrap();
        let tool = snapshot
            .tools
            .iter()
            .find(|t| t.module_id == "provider" && t.tool_name == "tool")
            .unwrap();
        assert_eq!(tool.count, index as u64 + 1);
        assert_eq!(tool.samples[index].session, ctx.bind.session);
        assert_eq!(tool.samples[index].call_key.as_deref(), Some("lineage:7"));
        assert_eq!(tool.samples[index].text_bytes, 200);
        plane.batch_finished(&ctx).await.unwrap();
    }
}

#[tokio::test]
async fn staged_plain_key_reaches_the_real_guarded_wire_envelope() {
    let (conn, route, mut server) = SubcConnection::in_process_for_test(7, 1);
    let call = call("call");
    let signals = broca_core::tool_plane::DispatchSignals::default();
    let dispatch = ToolPlaneConnection::tool_call_staged(
        &conn,
        &route,
        &call,
        crate::connection::ToolReplyDeadline {
            duration: Duration::from_secs(2),
            declared: false,
            yield_provider: None,
            yield_log: None,
        },
        Some("preset"),
        Some("lineage:1"),
        None,
        &signals,
    );
    tokio::pin!(dispatch);
    let request = tokio::select! {
        result = &mut dispatch => panic!("premature reply: {result:?}"),
        request = server.next_request() => request,
    };
    let raw: serde_json::Value = serde_json::from_slice(&request.body).unwrap();
    assert_eq!(raw["call_key"], "lineage:1");
    assert_eq!(raw["tool_call_id"], "call");
    assert_eq!(raw["preset"], "preset");
    assert!(server.reply(
        &request,
        serde_json::to_vec(&json!({"content":[{"type":"text","text":"terminal"}]})).unwrap()
    ));
    dispatch.await.unwrap();
}

#[tokio::test]
async fn approved_provider_held_reply_keeps_its_deferred_anchor() {
    let rig = Rig::new(true, true, true, true);
    rig.held();
    let plane = rig.plane(true);
    let ctx = ctx();
    let call = call("call");
    plane
        .batch_started(
            &ctx,
            std::slice::from_ref(&call),
            &manifest_declaring(true, true),
        )
        .await
        .unwrap();
    plane
        .register_dispatch_group(&ctx, &[registration(&call, "lineage:1", true)])
        .await
        .unwrap();
    let bytes = "{ \"z\":2, \"a\":1 }";
    let result = completed(
        plane
            .dispatch_approved_keyed(
                &ctx,
                &call,
                bytes,
                DispatchKey {
                    call_key: "lineage:1",
                    held_recorder: Some(rig.as_ref()),
                },
                &Default::default(),
            )
            .await,
    );
    assert_eq!(
        result.output,
        ToolOutput::Text {
            text: "late terminal".into()
        }
    );
    assert_eq!(
        rig.sent.lock().unwrap().as_slice(),
        &[(Some("lineage:1".into()), Some(bytes.into()))]
    );
    assert_eq!(rig.waits.load(Ordering::SeqCst), 1);
}

#[tokio::test]
#[cfg(feature = "test-attachments")]
async fn negotiated_media_dispatch_captures_with_nullable_error_code() {
    use base64::{engine::general_purpose::STANDARD, Engine};
    use broca_core::tool_media::MediaCapture;
    use broca_protocol::ToolOutputPart;
    use sha2::{Digest, Sha256};
    let data = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGP4z8AAAAMBAQDJ/pLvAAAAAElFTkSuQmCC";
    let rig = Rig::new(true, true, true, true);
    *rig.reply.lock().unwrap() = json!({"content":[
        {"type":"text","text":"before"},
        {"type":"image","mimeType":"image/png","data":data,"width":1,"height":1},
        {"type":"text","text":"after"}
    ],"errorCode":null});
    let plane = rig.plane(true);
    let mut ctx = ctx();
    let held = std::sync::Arc::new(broca_session_loop::PendingMedia::default());
    ctx.media_capture = Some(held.clone() as std::sync::Arc<dyn MediaCapture>);
    let call = call("captured");
    plane
        .batch_started(&ctx, std::slice::from_ref(&call), &manifest())
        .await
        .unwrap();
    let result = completed(plane.dispatch(&ctx, &call).await);
    assert_eq!(result.tool_call_id, call.tool_call_id);
    assert!(!result.is_error);
    let ToolOutput::Parts { parts } = &result.output else {
        panic!("negotiated image lost its parts")
    };
    assert_eq!(parts.len(), 3);
    assert_eq!(
        parts[0],
        ToolOutputPart::Text {
            text: "before".into()
        }
    );
    assert_eq!(
        parts[2],
        ToolOutputPart::Text {
            text: "after".into()
        }
    );
    let ToolOutputPart::Media { media } = &parts[1] else {
        panic!("negotiated image was not captured")
    };
    let bytes = STANDARD.decode(data).unwrap();
    assert_eq!(media.sha256, format!("{:x}", Sha256::digest(&bytes)));
    assert_eq!(
        held.captured_for(&ctx.batch_id, &call.tool_call_id),
        vec![media.clone()]
    );
    assert_eq!(completed(plane.dispatch(&ctx, &call).await), result);
    assert_eq!(rig.sent.lock().unwrap().len(), 1);
}

/// The batch's frozen plan with the catalog schema pins a later build freezes at admission,
/// and no other declaration.
fn manifest_pinning(
    schema_pins: Option<
        std::collections::BTreeMap<String, broca_records::record::DispatchSchemaPin>,
    >,
) -> ToolManifest {
    let plan = PlanManifest {
        route_providers: Vec::new(),
        rich_ui: None,
        declarations: Vec::new(),
        plan: OpaqueJson::from_json_text(
            json!({"tool_items":[{"provider":"provider"}]}).to_string(),
        )
        .unwrap(),
        plan_identity: String::new(),
        composition_digest: String::new(),
        fetches: vec![ProviderFetch {
            provider: "provider".into(),
            outcome: FetchOutcome::Answered {
                catalog_digest: "digest".into(),
                tools: Vec::new().into(),
                text: None,
                result_ops: None,
                reply: None,
                declarations_frozen: schema_pins.map(|schema_pins| {
                    Box::new(FrozenProviderDeclarations {
                        yield_tools: None,
                        schema_pins: Some(schema_pins),
                        ..Default::default()
                    })
                }),
                reference_slots: None,
            },
        }],
        tools: Vec::new().into(),
        system_text: String::new(),
        system_digest: String::new(),
        join_version: 1,
        role_versions: Default::default(),
    };
    ToolManifest::from_tools(vec![serde_json::from_value(json!({"name":"tool","description":"","input_schema":{},"module":"provider","execution_mode":"parallel"})).unwrap()])
        .with_plan_manifest(&plan)
        .unwrap()
}

/// A run whose plan froze catalog schema pins, resumed here, sends each call with the pin its
/// plan recorded for that tool, never one from a later catalog, and a call re-sent after a
/// refusal before delivery carries that same pin. The call's module is not the plane's default
/// one, so the re-send cannot borrow the default module's pin either. A plan without pins sends
/// none.
#[tokio::test]
async fn a_resumed_batch_dispatches_under_the_schema_pin_its_plan_recorded() {
    let pin = broca_records::record::DispatchSchemaPin {
        schema_digest: "634bdb1fe768fce0974f9c89e6f15f889470a8288277c6433e4711ab6a5b9335".into(),
        semantics: 7,
        major: None,
    };
    let call = call("call");
    for (pins, expected) in [
        (
            Some(std::collections::BTreeMap::from([(
                "tool".to_owned(),
                pin.clone(),
            )])),
            broca_core::projection::schema_pin_text("tool", &pin),
        ),
        (None, None),
    ] {
        let rig = Rig::new(true, true, false, false);
        rig.refuse_next_as_reloading.store(true, Ordering::SeqCst);
        let plane = SubcToolPlane::with_connection(rig.clone(), "aft");
        let ctx = ctx();
        plane
            .batch_started(&ctx, std::slice::from_ref(&call), &manifest_pinning(pins))
            .await
            .unwrap();
        completed(plane.dispatch(&ctx, &call).await);
        assert_eq!(
            *rig.sent_pins.lock().unwrap(),
            [expected.clone(), expected],
            "the refused attempt and its re-send"
        );
        // A pin belongs to the tool it was recorded for.
        assert_eq!(
            plane.dispatch_schema_pin(&ctx, &call.tool_call_id, "another_tool"),
            None
        );
    }
}

#[tokio::test]
async fn an_unplanned_dispatch_route_declares_the_manifest_tool_provider_role() {
    let rig = Rig::new(true, true, false, false);
    let plane = rig.plane(false);
    let ctx = ctx();
    let call = call("unplanned");
    let manifest = ToolManifest::from_tools(vec![serde_json::from_value(json!({
        "name":"tool", "description":"", "input_schema":{}, "module":"provider",
        "execution_mode":"parallel"
    }))
    .unwrap()]);
    plane
        .batch_started(&ctx, std::slice::from_ref(&call), &manifest)
        .await
        .unwrap();
    completed(plane.dispatch(&ctx, &call).await);
    assert_eq!(*rig.opened_role.lock().unwrap(), [true]);
    assert_eq!(*rig.opened_session_identity.lock().unwrap(), [false]);
}

#[tokio::test]
async fn dispatch_without_the_manifest_role_stays_roleless_and_reopens_after_role_discovery() {
    let rig = Rig::new(true, true, false, false);
    rig.provides_role.store(false, Ordering::SeqCst);
    let plane = rig.plane(false);
    let mut ctx = ctx();
    let manifest = manifest();
    for role in [false, true] {
        ctx.batch_id = BatchId(format!("role-{role}"));
        rig.provides_role.store(role, Ordering::SeqCst);
        plane.clear_catalog_memo();
        plane
            .batch_started(&ctx, &[call("call")], &manifest)
            .await
            .unwrap();
        plane.batch_finished(&ctx).await.unwrap();
    }
    assert_eq!(*rig.opened_role.lock().unwrap(), [false, true]);
}

/// Both planned and unplanned calls declare the role advertised by the daemon manifest.
/// Result formats remain frozen by the plan, independently of that declaration.
#[tokio::test]
async fn the_dispatch_route_declares_tool_provider_v1_with_or_without_a_plan() {
    let fetched_without_declarations = {
        let plan = PlanManifest {
            route_providers: Vec::new(),
            rich_ui: None,
            declarations: Vec::new(),
            plan: OpaqueJson::from_json_text(
                json!({"tool_items":[{"provider":"provider"}]}).to_string(),
            )
            .unwrap(),
            plan_identity: String::new(),
            composition_digest: String::new(),
            fetches: vec![ProviderFetch {
                provider: "provider".into(),
                outcome: FetchOutcome::Answered {
                    catalog_digest: "digest".into(),
                    tools: Vec::new().into(),
                    text: None,
                    result_ops: None,
                    reply: None,
                    declarations_frozen: None,
                    reference_slots: None,
                },
            }],
            tools: Vec::new().into(),
            system_text: String::new(),
            system_digest: String::new(),
            join_version: 1,
            role_versions: Default::default(),
        };
        ToolManifest::from_tools(vec![serde_json::from_value(json!({"name":"tool","description":"","input_schema":{},"module":"provider","execution_mode":"parallel"})).unwrap()])
            .with_plan_manifest(&plan)
            .unwrap()
    };
    let unplanned = ToolManifest::from_tools(vec![serde_json::from_value(json!({"name":"tool","description":"","input_schema":{},"module":"provider","execution_mode":"parallel"})).unwrap()]);

    let rig = Rig::new(true, true, false, false);
    let plane = rig.plane(false);
    let call = call("call");
    let mut ctx = ctx();
    for (batch, manifest) in [
        ("unplanned", &unplanned),
        ("fetched", &fetched_without_declarations),
    ] {
        ctx = BatchCtx {
            batch_id: BatchId(batch.into()),
            ..ctx
        };
        plane
            .batch_started(&ctx, std::slice::from_ref(&call), manifest)
            .await
            .unwrap();
        completed(plane.dispatch(&ctx, &call).await);
        plane.batch_finished(&ctx).await.unwrap();
    }
    assert_eq!(*rig.opened_role.lock().unwrap(), [true]);
    assert_eq!(*rig.opened_session_identity.lock().unwrap(), [false]);
}

/// A provider that is also the session's compaction provider (the plan's compaction item names
/// it) gets a tool route bound with the session's own identity, so it sees the session's tool
/// calls and its compaction as one session. The route still declares the role.
#[tokio::test]
async fn the_compaction_providers_tool_route_binds_the_sessions_identity() {
    let plan = PlanManifest {
        route_providers: Vec::new(),
        rich_ui: None,
        declarations: Vec::new(),
        plan: OpaqueJson::from_json_text(
            json!({
                "tool_items": [{"provider": "provider"}],
                "compaction_item": {"provider": "provider", "preset": "worker"},
            })
            .to_string(),
        )
        .unwrap(),
        plan_identity: String::new(),
        composition_digest: String::new(),
        fetches: vec![ProviderFetch {
            provider: "provider".into(),
            outcome: FetchOutcome::Answered {
                catalog_digest: "digest".into(),
                tools: Vec::new().into(),
                text: None,
                result_ops: None,
                reply: None,
                declarations_frozen: None,
                reference_slots: None,
            },
        }],
        tools: Vec::new().into(),
        system_text: String::new(),
        system_digest: String::new(),
        join_version: 1,
        role_versions: Default::default(),
    };
    let manifest = ToolManifest::from_tools(vec![serde_json::from_value(json!({"name":"tool","description":"","input_schema":{},"module":"provider","execution_mode":"parallel"})).unwrap()])
        .with_plan_manifest(&plan)
        .unwrap();
    let rig = Rig::new(true, true, false, false);
    let plane = rig.plane(false);
    let ctx = ctx();
    let call = call("call");
    plane
        .batch_started(&ctx, std::slice::from_ref(&call), &manifest)
        .await
        .unwrap();
    completed(plane.dispatch(&ctx, &call).await);
    assert_eq!(*rig.opened_role.lock().unwrap(), [true]);
    assert_eq!(*rig.opened_session_identity.lock().unwrap(), [true]);
}

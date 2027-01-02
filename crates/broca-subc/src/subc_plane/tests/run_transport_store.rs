use super::*;
use broca_core::{AllowAll, FileLeaseStore, OutputEvent};
use broca_module::actor::{SendKey, SendOutcome, SendPlan};
use broca_module::executor::{
    RunExecutor, RunKind, StoreRunEnd, StoreRunError, StoreRunJob, StoreRunMode,
};
use broca_module::{DefaultOpener, LineageRegistry};
use broca_protocol::content::{AssistantMessage, ContentBlock, FinishReason};
use broca_protocol::{MessageId, NormalizedEvent, ProviderControl, SubmissionRequest, Usage};
use broca_session_loop::writer::Writer;
use broca_session_store::record::RunStart;

mod folder_budget;

// These fixtures intentionally use AFT's real provider/preset cache key. Keep their separate
// daemon peers from invalidating one another when cargo test runs tests in one process.
static AFT_SESSION_TESTS: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

struct Holding;
struct LiveScope(u64);
#[async_trait]
impl ScopeDescriber for LiveScope {
    async fn describe(&self, owner: &Principal, scope_ref: &str) -> Result<DescribedScope, String> {
        Ok(DescribedScope {
            status: ScopeStatus::Live,
            scope_epoch: Some(self.0),
            owner_synced: true,
            owner_configured: true,
            stamp: Some(
                ScopeStamp::new(
                    owner.clone(),
                    scope_ref,
                    self.0,
                    subc_protocol::scope::ScopeKind::Head,
                )
                .with_owner_authorized(true),
            ),
        })
    }
}
#[async_trait]
impl LateResultsIntake for Holding {
    async fn register_group(&self, _: &[LateResultRegistration]) -> Result<(), String> {
        Ok(())
    }
    async fn prune(&self, _: &[(String, String)]) -> Result<(), String> {
        Ok(())
    }
}
#[async_trait]
impl ProviderHeldLifecycle for Holding {
    async fn wait(&self, _: &BatchCtx, _: &ToolCall, _: &ProviderHeldReply) -> DispatchResult {
        std::future::pending().await
    }
}

struct Executor {
    plane: SubcToolPlane,
    provider: broca_core::provider::StubProvider,
    starts: Mutex<Vec<RunStart>>,
    pause_once: AtomicBool,
    resumed_transport: Mutex<Vec<BTreeMap<String, FrozenProviderDeclarations>>>,
    resume_gate: Mutex<Option<(Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>)>>,
}

#[async_trait]
impl RunExecutor for Executor {
    async fn execute_on_store(
        &self,
        job: StoreRunJob,
        out: tokio::sync::mpsc::Sender<OutputEvent>,
    ) -> StoreRunEnd {
        let StoreRunJob {
            mut req,
            control,
            mut writer,
            mut parts,
            mode,
            ..
        } = job;
        let result = async {
            let now = || 1;
            let holding = Holding;
            let mut seams = broca_session_loop::run::Seams {
                ordered: None,
                steer_yields: None,
                provider: &self.provider,
                tools: &self.plane,
                bind: req.session.clone(),
                out: Some(&out),
                cancel: control.cancel.clone().unwrap_or_default(),
                stop: control.stop_requested.clone().unwrap_or_default(),
                held: Some(&holding),
                approval: &AllowAll,
                hook_plane: None,
                now_ms: &now,
                session_address: None,
                compaction_plane: None,
                compaction_session: None,
                compaction_changes: false,
                keep_warm: None,
                account_reports: None,
                max_same_account_wait: Default::default(),
                auth_selection: None,
                step_progress: control.step_progress.clone(),
                accepting_drain: control.accepting_drain.clone(),
                model_call_ready: None,
                shutdown_seal: None,
                pause_for_auth_at_start: self.pause_once.swap(false, Ordering::SeqCst).then(|| {
                    serde_json::from_value(json!({"class":"auth_required","message":"sign in"}))
                        .unwrap()
                }),
                account_continue: None,
            };
            let mut result = match mode {
                StoreRunMode::Fresh => {
                    let admission = broca_session_loop::admit::admission(
                        &mut req,
                        &control,
                        &self.provider,
                        writer.operations(),
                        Some(1),
                    )
                    .map_err(StoreRunError::Admission)?;
                    broca_session_loop::run(&mut writer, parts.as_mut(), admission, &seams).await
                }
                StoreRunMode::Seal(cause) => {
                    broca_session_loop::seal(&mut writer, parts.as_ref(), &seams, cause).await
                }
                _ => broca_session_loop::resume(&mut writer, parts.as_ref(), &seams).await,
            };
            let resume_gate = self.resume_gate.lock().unwrap().clone();
            if let Some((reached, release)) = &resume_gate {
                // Public sign-in continuation is not served on new storage yet. Exercise the
                // real durable loop's resume entry on the actor's writer instead.
                self.starts.lock().unwrap().push(
                    writer
                        .operations()
                        .run
                        .as_ref()
                        .unwrap()
                        .start
                        .as_ref()
                        .unwrap()
                        .clone(),
                );
                reached.notify_one();
                release.notified().await;
                seams.pause_for_auth_at_start = None;
                result = broca_session_loop::resume(&mut writer, parts.as_ref(), &seams).await;
            }
            let start = writer
                .operations()
                .run
                .as_ref()
                .unwrap()
                .start
                .as_ref()
                .unwrap();
            self.starts.lock().unwrap().push(start.clone());
            if mode != StoreRunMode::Fresh || resume_gate.is_some() {
                let admission =
                    broca_session_loop::run::admission_of_start(start, parts.as_ref()).unwrap();
                self.resumed_transport
                    .lock()
                    .unwrap()
                    .push(admission.transport);
            }
            result.map_err(StoreRunError::Loop)
        }
        .await;
        StoreRunEnd { parts, result }
    }
}

fn step(tool: bool) -> Vec<NormalizedEvent> {
    vec![
        NormalizedEvent::Control(ProviderControl::AssistantMessage {
            message: AssistantMessage {
                message_id: MessageId(if tool { "tool-step" } else { "done-step" }.into()),
                content: if tool {
                    vec![ContentBlock::ToolCall(ToolCall {
                        thought_signature: None,
                        provider_state: None,
                        tool_call_id: ToolCallId("bash-call".into()),
                        tool_name: "bash".into(),
                        input: json!({}).into(),
                    })]
                } else {
                    vec![ContentBlock::Text {
                        text: "done".into(),
                    }]
                },
            },
        }),
        NormalizedEvent::Control(ProviderControl::Finished {
            finish_reason: if tool {
                FinishReason::ToolCalls
            } else {
                FinishReason::Stop
            },
            usage: Usage::default(),
            retries_used: 0,
        }),
    ]
}

async fn send(
    registry: &LineageRegistry,
    bind: &BindIdentity,
    run: &str,
    plan: Option<broca_records::record::PlanManifest>,
) {
    send_from("prefrontal-core", registry, bind, run, plan).await;
}

/// Sends the session its owner's next message, `owner` being the module that owns it.
async fn send_from(
    owner: &str,
    registry: &LineageRegistry,
    bind: &BindIdentity,
    run: &str,
    plan: Option<broca_records::record::PlanManifest>,
) {
    let mut request: SubmissionRequest = serde_json::from_value(json!({
        "model":{"provider_module_id":"stub","model_id":"stub"},
        "input":[{"role":"user","content":[{"type":"text","text":"work"}]}]
    }))
    .unwrap();
    let owner = broca_protocol::BindPrincipal::Reserved {
        module_id: owner.into(),
    };
    request.principal = Some(owner.clone());
    request.scope = broca_protocol::SendScope::Stamped(broca_protocol::BindScope {
        scope: SessionScope {
            owner,
            agent_id_frozen: false,
            scope_ref: "head-transport".into(),
            scope_epoch: 1,
            flow_id: None,
            sender: None,
            agent_id: None,
            run_id: None,
        },
        owner_authorized: true,
        kind: broca_protocol::ScopeKind::Head,
        parent: None,
        parent_state: None,
    });
    let outcome = registry
        .route_submission(
            bind,
            broca_module::session_cmd::ActorSend {
                opening_agent_id: None,
                list_wait: Default::default(),
                session_class: None,
                retention: None,
                stop_sequences_named: false,
                conversation_key: None,
                title: None,
                run_id: Some(RunId(run.into())),
                request: Box::new(request),
                kind: RunKind::FreshOrResume,
                key: SendKey::Minted,
                skip_materialization: false,
                delivery: broca_protocol::Delivery::Queue,
                plan: plan
                    .map(|manifest| SendPlan {
                        identity: manifest.plan_identity.clone(),
                        manifest: Some(Arc::new(manifest)),
                        model_check: None,
                    })
                    .map(Box::new),
                order: None,
            },
        )
        .await
        .unwrap();
    assert!(matches!(outcome, SendOutcome::Active { .. }), "{outcome:?}");
}

struct Session {
    executor: Arc<Executor>,
    registry: LineageRegistry,
    bind: BindIdentity,
    wire: Arc<Wire>,
    provider: InProcessModuleEnd,
}

async fn session(tag: &str, steps: Vec<Vec<NormalizedEvent>>, tagged: bool) -> Session {
    session_with_catalog(
        tag,
        steps,
        crate::subc_plane::tests::run_transport_tests::catalog(tagged, true),
        true,
    )
    .await
}

async fn session_with_catalog(
    tag: &str,
    steps: Vec<Vec<NormalizedEvent>>,
    catalog: serde_json::Value,
    held_support: bool,
) -> Session {
    session_over(tag, steps, catalog, held_support, |runtime| runtime).await
}

async fn session_over(
    tag: &str,
    steps: Vec<Vec<NormalizedEvent>>,
    catalog: serde_json::Value,
    held_support: bool,
    configure: impl FnOnce(
        broca_module::store_open::StoreRuntime,
    ) -> broca_module::store_open::StoreRuntime,
) -> Session {
    let (wire, provider) = wire_with_consumer_module(held_support.then_some("broca"));
    *wire.catalog.lock().unwrap() = Some(catalog);
    let plane = SubcToolPlane::with_connection(wire.clone(), "aft");
    let plane = if held_support {
        let holding = Arc::new(Holding);
        plane.with_provider_held_support(holding.clone(), holding)
    } else {
        plane
    };
    plane.set_scope_describer(Arc::new(LiveScope(1)));
    let executor = Arc::new(Executor {
        plane,
        provider: broca_core::provider::StubProvider::new(steps),
        starts: Mutex::default(),
        pause_once: AtomicBool::new(false),
        resumed_transport: Mutex::default(),
        resume_gate: Mutex::default(),
    });
    let dir = broca_test_support::scratch_root()
        .join(format!("run-transport-{tag}-{}", std::process::id()));
    let runtime = broca_module::store_open::StoreRuntime::open(
        &dir,
        broca_session_store::keys::DeploymentKey::new(1, &[7; 32]),
        executor.clone(),
        Duration::from_secs(60),
    )
    .await
    .unwrap();
    let opener = DefaultOpener::new(
        Arc::new(FileLeaseStore::new(dir.join("leases"))),
        executor.clone(),
        std::sync::Arc::new(broca_module::store_open::StoreSlot::loaded(Arc::new(
            configure(runtime),
        ))),
    );
    let registry = LineageRegistry::new(Arc::new(opener));
    let bind = BindIdentity::new(dir.join("project"), "runner", "transport");
    executor.plane.invalidate_route(&bind);
    Session {
        executor,
        registry,
        bind,
        wire,
        provider,
    }
}

fn restored_ctx() -> BatchCtx {
    let mut ctx = ctx();
    ctx.scope = Some(SessionScope {
        owner: broca_protocol::BindPrincipal::Reserved {
            module_id: "prefrontal".into(),
        },
        agent_id_frozen: false,
        scope_ref: "restored-chat".into(),
        scope_epoch: 1,
        flow_id: None,
        sender: None,
        agent_id: None,
        run_id: None,
    });
    ctx
}

#[tokio::test]
async fn late_registration_keeps_the_tool_routes_epoch_after_a_restore() {
    let (wire, mut provider) = wire();
    let rig = Rig::new(true, true, true, true);
    let plane = SubcToolPlane::with_connection(wire, "provider")
        .with_provider_held_support(rig.clone(), rig.clone());
    plane.set_scope_describer(Arc::new(LiveScope(3)));
    let ctx = restored_ctx();
    let call = call("restored");
    plane
        .batch_started(
            &ctx,
            std::slice::from_ref(&call),
            &manifest_declaring(true, true),
        )
        .await
        .unwrap();
    let (_, stamp) = plane.batch_route(&ctx, "provider").unwrap();
    assert_eq!(stamp.scope_epoch, 3);
    plane
        .register_dispatch_group(&ctx, &[registration(&call, "lineage:1", false)])
        .await
        .unwrap();
    let mut dispatch = Box::pin(plane.dispatch_keyed(
        &ctx,
        &call,
        DispatchKey {
            call_key: "lineage:1",
            held_recorder: Some(rig.as_ref()),
        },
    ));
    assert!(futures::poll!(&mut dispatch).is_pending());
    let sent =
        broca_test_support::wait_for("restored tool request", provider.next_request(), || {
            "no dispatch".into()
        })
        .await;
    let request: serde_json::Value = serde_json::from_slice(&sent.body).unwrap();
    assert_eq!(request["call_key"], "lineage:1");
    assert_eq!(ctx.scope.as_ref().unwrap().scope_epoch, 1);
    let mut expected = ctx.scope.clone().unwrap();
    expected.scope_epoch = stamp.scope_epoch;
    assert_eq!(
        rig.groups.lock().unwrap()[0][0].scope.as_ref(),
        Some(&expected)
    );
    assert!(provider.reply(&sent, br#"{"content":[]}"#.to_vec()));
    completed(dispatch.await);
    assert!(provider.try_frame().is_none());
}

/// Both keys are durable before the first send. Reopening the route before the second
/// must not change the first call's expected answer or its withdrawal watch.
#[tokio::test]
async fn only_the_unsent_call_follows_a_new_tool_epoch() {
    use broca_module::late_results_store::LateResultsStore;
    let path = broca_test_support::scratch_root().join("reopened-tool-epoch/late-results.db");
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let store = Arc::new(LateResultsStore::open(&path).unwrap());
    let (wire, mut provider) = wire();
    let rig = Rig::new(true, true, true, true);
    let plane = SubcToolPlane::with_connection(wire, "provider")
        .with_provider_held_support(store.clone(), rig.clone());
    plane.set_scope_describer(Arc::new(LiveScope(3)));
    let ctx = restored_ctx();
    let calls = [call("first"), call("second")];
    plane
        .batch_started(&ctx, &calls, &manifest_declaring(true, true))
        .await
        .unwrap();
    plane
        .register_dispatch_group(
            &ctx,
            &[
                registration(&calls[0], "lineage:1", false),
                registration(&calls[1], "lineage:2", false),
            ],
        )
        .await
        .unwrap();
    let check = |db: &LateResultsStore, key: &str, epoch| {
        let row = db.registration("provider", key).unwrap().unwrap().call;
        let watch = db.withdrawal_call("provider", key).unwrap().unwrap();
        assert_eq!(row, watch);
        let mut expected = ctx.scope.clone().unwrap();
        expected.scope_epoch = epoch;
        assert_eq!(row.scope, Some(expected), "{key}");
    };
    check(&store, "lineage:2", 3);
    for (i, key, epoch) in [(0, "lineage:1", 3), (1, "lineage:2", 5)] {
        if i == 1 {
            let (handle, _) = plane.batch_route(&ctx, "provider").unwrap();
            plane.forget_route(&ctx, "provider", handle);
            plane.set_scope_describer(Arc::new(LiveScope(epoch)));
        }
        let mut dispatch = Box::pin(plane.dispatch_keyed(
            &ctx,
            &calls[i],
            DispatchKey {
                call_key: key,
                held_recorder: Some(rig.as_ref()),
            },
        ));
        let frame = tokio::select! {
            outcome = &mut dispatch => panic!("no dispatch: {outcome:?}"),
            frame = broca_test_support::wait_for("tool request", provider.next_request(), || "no dispatch".into()) => frame,
        };
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&frame.body).unwrap()["call_key"],
            key
        );
        check(&store, key, epoch);
        assert!(provider.reply(&frame, br#"{"content":[]}"#.to_vec()));
        completed(dispatch.await);
    }
    assert!(provider.try_frame().is_none());
    drop(plane);
    drop(store);
    let reopened = LateResultsStore::open(&path).unwrap();
    check(&reopened, "lineage:1", 3);
    check(&reopened, "lineage:2", 5);
}

async fn starts(executor: &Executor, count: usize) {
    broca_test_support::wait_until("store run reaches a pause or end", || {
        std::future::ready(if executor.starts.lock().unwrap().len() >= count {
            Ok(())
        } else {
            Err("run still active".into())
        })
    })
    .await;
}

/// A later message is accepted without waiting for a provider that stopped answering while its
/// program is the one read last, and one from the provider itself is accepted without waiting for
/// it even then. Any other sender waits for a provider started again, up to the limit.
#[tokio::test(start_paused = true)]
async fn a_later_message_waits_only_for_a_provider_started_again_and_never_for_its_own_sender() {
    let _serial = AFT_SESSION_TESTS.lock().await;
    for (owner, restarted_wait) in [
        ("prefrontal-core", Duration::from_secs(5)),
        ("aft", Duration::ZERO),
    ] {
        let Session {
            executor,
            registry,
            bind,
            wire,
            ..
        } = session(&format!("no-wait-{owner}"), vec![step(false); 3], false).await;
        *wire.spawn.lock().unwrap() = Some(1);
        let frozen = crate::subc_plane::tests::run_transport_tests::plan("aft", true);
        send_from(owner, &registry, &bind, "first", Some(frozen)).await;
        starts(&executor, 1).await;
        // A first message whose plan no admission just read has its own sender read beside it.
        broca_test_support::wait_until("the provider's first read", || {
            std::future::ready(match wire.catalog_reads.load(Ordering::SeqCst) {
                1 => Ok(()),
                reads => Err(format!("{reads} reads")),
            })
        })
        .await;
        wire.silent.store(true, Ordering::SeqCst);
        for (run, spawn, wait) in [
            ("same", 1, Duration::ZERO),
            ("restarted", 2, restarted_wait),
        ] {
            tokio::time::sleep(Duration::from_secs(60)).await;
            *wire.spawn.lock().unwrap() = Some(spawn);
            let asked = Instant::now();
            send_from(owner, &registry, &bind, run, None).await;
            let waited = asked.elapsed();
            assert!(
                waited >= wait && waited < wait + Duration::from_secs(1),
                "{owner}, {run}: accepted after {waited:?}"
            );
        }
        assert_eq!(wire.catalog_reads.load(Ordering::SeqCst), 3, "{owner}");
        starts(&executor, 3).await;
        assert!(registry.stop_and_seal().await);
    }
}

fn keyed_catalog(call_key: bool) -> serde_json::Value {
    let mut catalog = crate::subc_plane::tests::run_transport_tests::catalog(false, true);
    catalog["capabilities"] = if call_key {
        json!({"call_key":true})
    } else {
        json!({})
    };
    catalog
}

async fn dispatched_key(session: &mut Session) -> Option<String> {
    let request = broca_test_support::wait_for(
        "provider receives the tool call",
        session.provider.next_request(),
        || "the tool call has not reached the provider".into(),
    )
    .await;
    let body: serde_json::Value = serde_json::from_slice(&request.body).unwrap();
    assert_eq!(body["name"], "bash");
    assert!(body["schema_pin"].is_string());
    assert!(session
        .provider
        .reply(&request, br#"{"content":[]}"#.to_vec()));
    body.get("call_key")
        .map(|key| key.as_str().unwrap().to_owned())
}

async fn fresh_call_key(tag: &str, declared: bool) -> Option<String> {
    use crate::subc_plane::tests::run_transport_tests::plan_from_catalog;

    let catalog = keyed_catalog(declared);
    let plan = plan_from_catalog("aft", catalog.clone());
    let mut session =
        session_with_catalog(tag, vec![step(true), step(false)], catalog, false).await;
    send(&session.registry, &session.bind, "keyed-run", Some(plan)).await;
    let key = dispatched_key(&mut session).await;
    starts(&session.executor, 1).await;
    assert!(session.registry.stop_and_seal().await);
    key
}

#[tokio::test]
async fn call_key_only_provider_receives_a_distinct_key_in_each_session() {
    let _serial = AFT_SESSION_TESTS.lock().await;
    let first = fresh_call_key("keyed-first", true).await.expect(
        "a call_key-only provider receives a key without held support or consumer module id",
    );
    let second = fresh_call_key("keyed-second", true).await.unwrap();
    assert_ne!(first, second, "both runs used the same model tool call id");
}

#[tokio::test]
async fn provider_without_call_key_or_late_results_receives_no_key() {
    let _serial = AFT_SESSION_TESTS.lock().await;
    assert!(fresh_call_key("unkeyed", false).await.is_none());
}

#[tokio::test]
async fn resume_dispatch_keeps_the_frozen_call_key_decision() {
    use crate::subc_plane::tests::run_transport_tests::plan_from_catalog;

    let _serial = AFT_SESSION_TESTS.lock().await;
    for (tag, declared) in [("resume-keyed", true), ("resume-unkeyed", false)] {
        let mut session = session_with_catalog(
            tag,
            vec![step(true), step(false)],
            keyed_catalog(declared),
            false,
        )
        .await;
        let reached = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        *session.executor.resume_gate.lock().unwrap() = Some((reached.clone(), release.clone()));
        session.executor.pause_once.store(true, Ordering::SeqCst);
        // The catalog read at admission differs from the plan, so resume must use the
        // recorded run transport rather than the plan's baseline or the live catalog.
        let plan = plan_from_catalog("aft", keyed_catalog(!declared));
        send(&session.registry, &session.bind, "resume-run", Some(plan)).await;
        broca_test_support::wait_for("run pauses before dispatch", reached.notified(), || {
            "run has not reached the resume gate".into()
        })
        .await;
        *session.wire.catalog.lock().unwrap() = Some(keyed_catalog(!declared));
        session.executor.plane.invalidate_route(&session.bind);
        release.notify_one();
        let key = dispatched_key(&mut session).await;
        starts(&session.executor, 2).await;
        assert!(session.registry.stop_and_seal().await);
        assert_eq!(
            key.is_some(),
            declared,
            "use the key decision frozen at admission"
        );
        assert_eq!(session.wire.catalog_reads.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn fresh_store_run_learns_aft_yield_tags_and_restart_holds_without_cancel() {
    let _serial = AFT_SESSION_TESTS.lock().await;
    let logs = broca_test_support::LogCapture::observe(|_| true);
    let result = tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
        let Session {
            executor,
            registry,
            bind,
            wire,
            mut provider,
        } = session("store", vec![step(false), step(true)], false).await;
        let fixtures = crate::subc_plane::tests::run_transport_tests::catalog;
        let frozen = crate::subc_plane::tests::run_transport_tests::plan("aft", true);
        send(&registry, &bind, "first-run", Some(frozen)).await;
        starts(&executor, 1).await;
        assert!(executor.starts.lock().unwrap()[0]
            .run_choices
            .as_ref()
            .unwrap()
            .get("transport")
            .is_none());
        *wire.catalog.lock().unwrap() = Some(fixtures(true, true));
        // A learned-dead route invalidates the provider's cached facts, as a provider restart
        // does in production. The minute-bound cache is tested separately with a paused clock.
        executor.plane.invalidate_route(&bind);
        send(&registry, &bind, "second-run", None).await;
        let original = broca_test_support::wait_until("second run dispatches bash", || {
            std::future::ready(provider.try_frame().ok_or_else(|| {
                format!(
                    "no frame; starts={:?}; calls={:?}",
                    executor.starts.lock().unwrap(),
                    executor.provider.calls()
                )
            }))
        })
        .await;
        let original_body: serde_json::Value = serde_json::from_slice(&original.body).unwrap();
        assert_eq!(original_body["name"], "bash");
        assert_eq!(original_body["preset"], "worker");
        let observe = async {
            let frame = broca_test_support::wait_until("yield or cancel after runner stop", || {
                std::future::ready(
                    provider
                        .try_frame()
                        .ok_or_else(|| "no shutdown frame yet".into()),
                )
            })
            .await;
            assert_ne!(
                frame.header.ty,
                FrameType::Cancel,
                "inherited declarations send CANCEL instead of yielding the later-tagged bash"
            );
            let body: serde_json::Value = serde_json::from_slice(&frame.body).unwrap();
            assert_eq!(body["name"], "tool.yield");
            assert_eq!(body["arguments"]["call_key"], original_body["call_key"]);
            assert_eq!(
                (frame.header.channel, frame.header.epoch),
                (original.header.channel, original.header.epoch)
            );
            assert!(provider.reply(&frame, br#"{"answer":"accepted"}"#.to_vec()));
            assert!(provider.reply(
                &original,
                serde_json::to_vec(
                    &json!({"content":[],"held":{"reason":"running","yielded":true}})
                )
                .unwrap()
            ));
        };
        let (sealed, ()) = tokio::join!(registry.stop_and_seal(), observe);
        assert!(sealed);
        assert!(
            provider.try_frame().is_none(),
            "exactly one yield and no CANCEL"
        );
        let starts = executor.starts.lock().unwrap();
        let second = starts
            .iter()
            .find(|start| start.run_id == "second-run")
            .unwrap();
        assert_eq!(
            second.run_choices.as_ref().unwrap()["transport"]["aft"]["yield_tools"],
            json!(["bash", "bash_watch"])
        );
        assert_eq!(wire.catalog_reads.load(Ordering::SeqCst), 2);
        assert_eq!(
            starts[0].setup, second.setup,
            "transport does not change setup-part interning"
        );
    })
    .await;
    assert!(
        result.is_ok(),
        "store restart fixture timed out; logs={:?}",
        logs.events()
    );
}

#[tokio::test]
async fn accepting_drain_records_held_before_the_daemon_closes_the_connection() {
    use broca_session_store::{
        backend::{LocalBackend, SessionAddr},
        head::SessionTriple,
        record::Record,
        session::Session,
    };

    let _serial = AFT_SESSION_TESTS.lock().await;
    let self::Session {
        registry,
        bind,
        mut provider,
        ..
    } = session("accepting-drain", vec![step(true)], true).await;
    send(
        &registry,
        &bind,
        "held-run",
        Some(crate::subc_plane::tests::run_transport_tests::plan(
            "aft", true,
        )),
    )
    .await;
    let original =
        broca_test_support::wait_for("running tool request", provider.next_request(), || {
            "the original tool call has not reached the provider".into()
        })
        .await;
    let body: serde_json::Value = serde_json::from_slice(&original.body).unwrap();
    assert_eq!(body["name"], "bash");
    let call_key = body["call_key"].as_str().unwrap();
    assert_eq!(registry.slot_counts().runs_in_flight, 1);

    // The provider answers only if asked to yield while the daemon still admits requests.
    // With the clock paused, expiry wins only after the runner has no runnable work left.
    tokio::time::pause();
    registry.begin_accepting_drain(broca_core::clock::epoch_millis().unwrap() + 60_000);
    let yield_request = tokio::time::timeout(Duration::from_secs(1), provider.next_request()).await;
    tokio::time::resume();
    if let Ok(yielding) = yield_request {
        let body: serde_json::Value = serde_json::from_slice(&yielding.body).unwrap();
        assert_eq!(body["name"], "tool.yield");
        assert_eq!(
            body["arguments"],
            json!({"call_key":call_key,"reason":"runner_restart"})
        );
        assert_eq!(
            (yielding.header.channel, yielding.header.epoch),
            (original.header.channel, original.header.epoch)
        );
        assert!(provider.reply(&yielding, br#"{"answer":"accepted"}"#.to_vec()));
        assert_eq!(
            registry.slot_counts().runs_in_flight,
            1,
            "a yield ACK is not a tool result"
        );
        assert!(provider.reply(
            &original,
            serde_json::to_vec(&json!({
                "content":[{"type":"text","text":"running"}],
                "held":{"reason":"running","yielded":true}
            }))
            .unwrap()
        ));
        broca_test_support::wait_until("held run becomes drain-ready", || {
            std::future::ready(match registry.slot_counts().runs_in_flight {
                0 => Ok(()),
                active => Err(format!("{active} run(s) still in flight")),
            })
        })
        .await;
        assert!(!registry.stopping_signal().is_cancelled());
        assert!(
            provider.try_frame().is_none(),
            "no second yield or CANCEL before teardown"
        );
    }
    // The daemon tears down the route at readiness or expiry. On expiry, close the
    // tool transport before the late stop signal has a chance to send a yield.
    provider.disconnect();
    assert!(registry.stop_and_seal().await);

    let runtime = registry.store_runtime().unwrap();
    let address = broca_core::session_addr(&bind);
    let root = runtime.state_root();
    let class = broca_records::session_storage::session_storage_class(root, &address)
        .unwrap()
        .unwrap();
    let records = Session::view(
        LocalBackend::new(class.store_root(root)),
        SessionAddr(address),
        &SessionTriple {
            project_root: bind.project_root.display().to_string(),
            harness: bind.harness,
            session: bind.session,
        },
        runtime.deployment(),
    )
    .await
    .unwrap()
    .open_log_records()
    .await
    .unwrap();
    let outcomes: Vec<_> = records
        .iter()
        .filter_map(|(_, record)| match record {
            Record::ToolReply(_) | Record::ToolHeld(_) | Record::Pause(_) | Record::RunEnd(_) => {
                Some(record)
            }
            _ => None,
        })
        .collect();
    assert!(
        matches!(outcomes.as_slice(), [Record::ToolHeld(held), Record::Pause(pause)]
            if held.call_key == call_key && pause.run_id == "held-run" && pause.reason == broca_protocol::PauseReason::ToolHeld),
        "expected the original run to park with a held call before shutdown: {outcomes:?}"
    );
}

async fn paused_transport_resume(assert_recorded: bool) {
    let _serial = AFT_SESSION_TESTS.lock().await;
    tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
        let Session {
            executor,
            registry,
            bind,
            wire,
            mut provider,
        } = session(
            if assert_recorded {
                "resume-facts"
            } else {
                "resume-rollback"
            },
            vec![step(false)],
            true,
        )
        .await;
        let reached = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        *executor.resume_gate.lock().unwrap() = Some((reached.clone(), release.clone()));
        executor.pause_once.store(true, Ordering::SeqCst);
        send(
            &registry,
            &bind,
            "frozen-run",
            Some(crate::subc_plane::tests::run_transport_tests::plan(
                "aft", true,
            )),
        )
        .await;
        reached.notified().await;
        let start = executor.starts.lock().unwrap()[0].clone();
        assert_eq!(
            start.run_choices.as_ref().unwrap()["transport"]["aft"]["yield_tools"],
            json!(["bash", "bash_watch"])
        );
        // Even invalidation and a contradictory live catalog cannot change an existing run.
        *wire.catalog.lock().unwrap() = Some(
            crate::subc_plane::tests::run_transport_tests::catalog(false, true),
        );
        executor.plane.invalidate_route(&bind);
        release.notify_one();
        starts(&executor, 2).await;
        assert_eq!(
            wire.catalog_reads.load(Ordering::SeqCst),
            1,
            "a resume never re-reads transport"
        );
        assert_eq!(
            executor.starts.lock().unwrap()[1],
            start,
            "resume writes no replacement RunStart"
        );
        if assert_recorded {
            let resumed = executor.resumed_transport.lock().unwrap();
            assert_eq!(
                resumed[0]["aft"].yield_tools.as_ref().unwrap(),
                &BTreeSet::from(["bash".into(), "bash_watch".into()])
            );
        }
        assert_eq!(
            executor.provider.calls().len(),
            1,
            "resume reaches the model and completes"
        );
        assert!(registry.stop_and_seal().await);
        assert!(provider.try_frame().is_none());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn run_transport_resume_keeps_its_recorded_facts_after_catalog_changes() {
    paused_transport_resume(true).await;
}

#[tokio::test]
async fn run_transport_rollback_reader_can_ignore_the_member_and_resume() {
    // This compatibility case is also run with the transport reader disabled, matching a
    // rollback build: an unrecognized run_choices.transport member must neither refuse
    // continuation nor replace the existing run with a new one.
    paused_transport_resume(false).await;
}

#[tokio::test]
async fn run_transport_reread_leaves_rendered_request_bytes_identical() {
    let _serial = AFT_SESSION_TESTS.lock().await;
    use broca_provider::families::{openai_chat_frozen_config, OpenAiChat};
    use broca_provider::wire::WireFamily;
    let mut requests = Vec::new();
    for tagged in [false, true] {
        let tag = if tagged {
            "bytes-updated"
        } else {
            "bytes-frozen"
        };
        let Session {
            executor,
            registry,
            bind,
            ..
        } = session(tag, vec![step(false)], tagged).await;
        send(
            &registry,
            &bind,
            "request-run",
            Some(crate::subc_plane::tests::run_transport_tests::plan(
                "aft", true,
            )),
        )
        .await;
        starts(&executor, 1).await;
        assert_eq!(
            executor.starts.lock().unwrap()[0]
                .run_choices
                .as_ref()
                .unwrap()
                .get("transport")
                .is_some(),
            tagged
        );
        let calls = executor.provider.calls();
        assert_eq!(calls.len(), 1);
        requests.push(OpenAiChat.render(&openai_chat_frozen_config("test-model"), &calls[0]));
        assert!(registry.stop_and_seal().await);
    }
    assert_eq!(
        requests[0], requests[1],
        "re-read changes no rendered request bytes"
    );
}

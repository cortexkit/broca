// An `llm.complete/v1` call through the shipping session runtime: the real registry and
// executor, a provider stand-in over HTTP, and the flow scope Basal's route carries. The unit
// tests beside the tool use a stand-in runtime; this one proves the send it builds is admitted
// and run as written.

struct OneRoute(cortexkit_role_routing::select::SelectAnswer);

#[async_trait::async_trait]
impl broca_module_serve::llm_tools::complete::Select for OneRoute {
    async fn select(
        &self,
        _request: &cortexkit_role_routing::select::SelectRequest,
    ) -> Result<
        cortexkit_role_routing::select::SelectAnswer,
        broca_module_serve::account_routing::RoutingCallError,
    > {
        Ok(self.0.clone())
    }
}

struct AnyProvider;

#[async_trait::async_trait]
impl broca_module_serve::llm_tools::complete::Gate for AnyProvider {
    async fn admit(
        &self,
        _scope: &broca_protocol::SendScope,
        _provider: &str,
    ) -> Result<(), Vec<u8>> {
        Ok(())
    }
}

fn completion_on(
    root: &std::path::Path,
    registry: &Arc<broca_module::LineageRegistry>,
) -> Arc<broca_module_serve::llm_tools::complete::Complete> {
    completion_with_select(root, registry, None)
}

fn completion_with_select(
    root: &std::path::Path,
    registry: &Arc<broca_module::LineageRegistry>,
    select_override: Option<Arc<dyn broca_module_serve::llm_tools::complete::Select>>,
) -> Arc<broca_module_serve::llm_tools::complete::Complete> {
    use cortexkit_role_routing::price::{Price, RatesPerMtok};
    use cortexkit_role_routing::select::{RouteRef, RunnerRef, SelectAnswer};
    // A completion's session has a retention policy, which the daemon's registry serves with its
    // retention service; this rig's registry has none until it is given one.
    registry.set_retention_service(Arc::new(
        broca_module::retention::RetentionService::new(
            root,
            Arc::new(broca_core::FileLeaseStore::new(root.join("leases"))),
        )
        .unwrap(),
    ));
    let route = RouteRef::new("openai", "test-ultrafast");
    let select = Arc::new(OneRoute(
        SelectAnswer::new(
            "decision-1",
            route.clone(),
            RunnerRef::new("broca", route),
            100_000,
            4_000,
            u64::MAX,
            "test",
        )
        .with_price(Price::metered(RatesPerMtok::new(3u64.into(), 15u64.into()))),
    ));
    Arc::new(
        broca_module_serve::llm_tools::complete::Complete::new(
            Arc::new(
                broca_store::system_one::SystemOneStore::open(root.join("system-one.db")).unwrap(),
            ),
            "test-owner",
            select_override.unwrap_or(select),
            registry.clone(),
            "broca",
        )
        .with_poll(Duration::from_millis(10)),
    )
}

#[cfg(feature = "test-clock")]
#[path = "llm_complete_session_tests/list_blocks.rs"]
mod list_blocks;

fn completion_scope(basal: &broca_protocol::BindPrincipal) -> broca_protocol::SendScope {
    broca_protocol::SendScope::Stamped(broca_protocol::BindScope {
        scope: broca_protocol::SessionScope {
            owner: basal.clone(),
            agent_id_frozen: false,
            scope_ref: "flow-scope".into(),
            scope_epoch: 1,
            flow_id: Some("flow-1".into()),
            sender: None,
            agent_id: None,
            run_id: None,
        },
        owner_authorized: true,
        kind: broca_protocol::ScopeKind::Head,
        parent: None,
        parent_state: None,
    })
}

fn completion_arguments() -> Box<serde_json::value::RawValue> {
    serde_json::value::to_raw_value(&serde_json::json!({
        "demand": {"iq": 50}, "prompt": "Say done.", "max_output_tokens": 64,
        "max_cost_usd": 0.01,
    }))
    .unwrap()
}

#[tokio::test]
async fn llm_complete_runs_one_tool_free_run_through_the_session_runtime() {
    if !run_catalog_drift_child("llm_complete_runs_one_tool_free_run_through_the_session_runtime") {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    let root = fresh_vault_root("llm-complete");
    let http = tier_http_fixture(vec![None], false, None).await;
    let rig = TierServeRig::start(&root, &http.url).await;
    let complete = completion_on(&root, &rig.registry);
    let basal = broca_protocol::BindPrincipal::Reserved {
        module_id: "basal".into(),
    };
    let scope = completion_scope(&basal);
    let arguments = completion_arguments();
    let call = || {
        complete.answer(
            Some(&basal),
            &scope,
            &arguments,
            Some("k1"),
            &AnyProvider,
            None,
        )
    };
    let answer = call()
        .await
        .unwrap_or_else(|body| panic!("the call was refused: {}", String::from_utf8_lossy(&body)));
    let result: serde_json::Value = serde_json::from_str(answer.get()).unwrap();
    assert_eq!(result["text"], "done");
    assert_eq!(
        result["model"],
        serde_json::json!({"provider": "openai", "model": "test-ultrafast"})
    );
    assert_eq!(result["usage"]["input_tokens"], 2);
    assert_eq!(result["usage"]["output_tokens"], 1);
    // 2 tokens at $3 and 1 at $15 per million.
    assert_eq!(result["cost_usd"], serde_json::json!(0.000021));
    {
        let requests = http.requests.lock().unwrap();
        assert_eq!(requests.len(), 1, "one model call");
        let body: serde_json::Value = serde_json::from_slice(&requests[0].body).unwrap();
        assert!(body.get("tools").is_none(), "no tools: {body}");
        let cap = body
            .get("max_completion_tokens")
            .or_else(|| body.get("max_tokens"));
        assert_eq!(cap, Some(&serde_json::json!(64)), "{body}");
    }
    // A repeat of the key replays the answer and sends nothing.
    let again = call().await.unwrap();
    assert_eq!(again.get(), answer.get());
    assert_eq!(http.requests.lock().unwrap().len(), 1);
    // The completion holds the registry, and with it the retention service's open files: let
    // them go before the rig closes, or Windows refuses to remove the folder they are in.
    drop(complete);
    rig.close().await;
    broca_test_support::remove_rig_dir(root);
}

#[tokio::test]
async fn llm_complete_reports_spend_unknown_when_a_partial_stream_retries_into_a_400() {
    if !run_catalog_drift_child(
        "llm_complete_reports_spend_unknown_when_a_partial_stream_retries_into_a_400",
    ) {
        return;
    }
    let refusal = completion_after_partial_stream(true).await;
    assert_eq!(refusal["code"], "invalid_item", "{refusal}");
    assert_eq!(refusal["detail"]["cost_unknown"], true, "{refusal}");
    assert!(refusal["detail"].get("no_spend").is_none(), "{refusal}");
}

#[tokio::test]
async fn llm_complete_never_prices_a_partial_streams_estimates_as_measured() {
    if !run_catalog_drift_child("llm_complete_never_prices_a_partial_streams_estimates_as_measured")
    {
        return;
    }
    let refusal = completion_after_partial_stream(false).await;
    assert_eq!(refusal["code"], "cost_unmeasured", "{refusal}");
    assert!(refusal["detail"].get("cost_usd").is_none(), "{refusal}");
}

async fn completion_after_partial_stream(retry_refused: bool) -> serde_json::Value {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let _catalog = install_queued_ultrafast_catalog();
    let root = fresh_vault_root("llm-complete-retry");
    let requests = AtomicUsize::new(0);
    let http = resume_http_fixture_with_response(move |_| {
        if requests.fetch_add(1, Ordering::Relaxed) == 0 {
            // End the event stream after a text delta, without finish, usage or [DONE].
            Some((
                200,
                concat!(
                    "data: {\"id\":\"cut\",\"choices\":[{\"index\":0,\"delta\":",
                    "{\"role\":\"assistant\",\"content\":\"partial text\"},\"finish_reason\":null}]}\n\n",
                )
                .to_owned(),
            ))
        } else if retry_refused {
            Some((
                400,
                r#"{"error":{"message":"invalid fixture request"}}"#.to_owned(),
            ))
        } else {
            None
        }
    })
    .await;
    let rig = TierServeRig::start(&root, &http.url).await;
    let complete = completion_on(&root, &rig.registry);
    let basal = broca_protocol::BindPrincipal::Reserved {
        module_id: "basal".into(),
    };
    let scope = completion_scope(&basal);
    let arguments = completion_arguments();
    let call = || {
        complete.answer(
            Some(&basal),
            &scope,
            &arguments,
            Some("retry"),
            &AnyProvider,
            None,
        )
    };
    let answer = call().await;
    assert_eq!(
        http.requests.lock().unwrap().len(),
        2,
        "one partial stream and one retry",
    );
    let body = answer.expect_err("an attempt's estimated cost is not a measured result");
    assert_eq!(
        call().await.unwrap_err(),
        body,
        "same key replays the refusal"
    );
    assert_eq!(
        http.requests.lock().unwrap().len(),
        2,
        "replay sends nothing"
    );
    drop(complete);
    rig.close().await;
    broca_test_support::remove_rig_dir(root);
    serde_json::from_slice(&body).unwrap()
}

/// While broca finishes its work before a restart, a completion runs and is answered, as a model
/// call without a session is. The restarted broca answers a repeat of the key from its record.
#[tokio::test]
async fn llm_complete_runs_while_broca_finishes_its_work_before_a_restart() {
    if !run_catalog_drift_child("llm_complete_runs_while_broca_finishes_its_work_before_a_restart")
    {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    let root = fresh_vault_root("llm-complete-restart");
    let http = resume_http_fixture().await;
    let rig = TierServeRig::start(&root, &http.url).await;
    let complete = completion_on(&root, &rig.registry);
    let basal = broca_protocol::BindPrincipal::Reserved {
        module_id: "basal".into(),
    };
    let scope = completion_scope(&basal);
    let arguments = completion_arguments();
    let call = |complete: &Arc<broca_module_serve::llm_tools::complete::Complete>| {
        let complete = complete.clone();
        let (basal, scope, arguments) = (&basal, &scope, &arguments);
        async move {
            complete
                .answer(
                    Some(basal),
                    scope,
                    arguments,
                    Some("restart"),
                    &AnyProvider,
                    None,
                )
                .await
                .unwrap_or_else(|body| {
                    panic!("the call was refused: {}", String::from_utf8_lossy(&body))
                })
        }
    };
    rig.registry
        .begin_accepting_drain(broca_core::clock::epoch_millis().unwrap() + 60_000);
    let answer = call(&complete).await;
    let result: serde_json::Value = serde_json::from_str(answer.get()).unwrap();
    assert_eq!(result["text"], "done", "{result}");
    assert_eq!(http.requests.lock().unwrap().len(), 1);
    drop(complete);
    rig.close().await;

    let reopened = TierServeRig::start(&root, &http.url).await;
    let complete = completion_on(&root, &reopened.registry);
    assert_eq!(call(&complete).await.get(), answer.get());
    assert_eq!(http.requests.lock().unwrap().len(), 1, "the call ran twice");
    drop(complete);
    reopened.close().await;
    broca_test_support::remove_rig_dir(root);
}

/// A completion that started before the restart and doesn't end in time is cut like any other run.
/// Its caller is told to repeat the key, the run isn't cancelled, and the restarted broca finishes
/// it and answers the repeat.
#[tokio::test]
async fn llm_complete_cut_by_a_restart_is_answered_after_it() {
    if !run_catalog_drift_child("llm_complete_cut_by_a_restart_is_answered_after_it") {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    let root = fresh_vault_root("llm-complete-cut");
    let release = Arc::new(tokio::sync::Notify::new());
    let http = tier_http_fixture(vec![None, None], false, Some(release.clone())).await;
    let sent = || http.requests.lock().unwrap().len();
    let basal = broca_protocol::BindPrincipal::Reserved {
        module_id: "basal".into(),
    };
    let call = |complete: &Arc<broca_module_serve::llm_tools::complete::Complete>| {
        let (complete, basal) = (complete.clone(), basal.clone());
        async move {
            let (scope, arguments) = (completion_scope(&basal), completion_arguments());
            complete
                .answer(
                    Some(&basal),
                    &scope,
                    &arguments,
                    Some("cut"),
                    &AnyProvider,
                    None,
                )
                .await
        }
    };

    let first = TierServeRig::start(&root, &http.url).await;
    let complete = completion_on(&root, &first.registry);
    first
        .registry
        .begin_accepting_drain(broca_core::clock::epoch_millis().unwrap() + 60_000);
    let cut = tokio::spawn(call(&complete));
    drop(complete);
    broca_test_support::wait_until("the completion's model call", || {
        std::future::ready(
            (sent() == 1)
                .then_some(())
                .ok_or_else(|| "not sent".to_owned()),
        )
    })
    .await;
    first.close().await;
    let refused = cut.await.unwrap().expect_err("the run was cut");
    let refused: serde_json::Value = serde_json::from_slice(&refused).unwrap();
    assert_eq!(refused["detail"]["class"], "transient", "{refused}");
    assert_eq!(refused["detail"]["cost_unknown"], true, "{refused}");
    release.notify_one();

    let second = TierServeRig::start(&root, &http.url).await;
    second.registry.enable_restart_resumes();
    let complete = completion_on(&root, &second.registry);
    let answer = call(&complete).await.unwrap_or_else(|body| {
        panic!("the repeat was refused: {}", String::from_utf8_lossy(&body))
    });
    let answer: serde_json::Value = serde_json::from_str(answer.get()).unwrap();
    assert_eq!(answer["text"], "done", "{answer}");
    assert_eq!(sent(), 2, "the cut request and its one resend");
    drop(complete);
    second.close().await;
    broca_test_support::remove_rig_dir(root);
}

/// A restarted broca whose deployment key hasn't loaded yet: until the vault answers, a session
/// kept encrypted is refused `key_unavailable`, and no encrypted session can be created.
struct AwaitingKey {
    registry: Arc<broca_module::LineageRegistry>,
    slot: Arc<broca_module::store_open::StoreSlot>,
    setup: broca_module::store_open::StoreRuntimeSetup,
    subc: tokio::task::JoinHandle<()>,
}

impl AwaitingKey {
    async fn start(root: &std::path::Path, url: &str) -> Self {
        let (mut live, subc) = stand_in_executor(root).await;
        live.provider_base_url = Some(url.to_owned());
        let executor: Arc<dyn RunExecutor> = Arc::new(live);
        let setup = broca_module::store_open::StoreRuntimeSetup {
            outgoing_receipts: None,
            state_root: root.to_path_buf(),
            run_index: None,
            executor: executor.clone(),
            idle_ttl: Duration::from_secs(600),
            import_roots: None,
            omp_agent_folders: Default::default(),
            billing: None,
            run_events: None,
            send_states: None,
            part_folders: Vec::new(),
        };
        let slot = Arc::new(broca_module::store_open::StoreSlot::awaiting_key(root, 1));
        slot.open_without_key(&setup).await.unwrap();
        let registry = Arc::new(broca_module::LineageRegistry::new(Arc::new(
            broca_module::DefaultOpener::new(
                Arc::new(broca_core::FileLeaseStore::new(root.join("leases"))),
                executor,
                slot.clone(),
            ),
        )));
        // The daemon connection registers before the vault hands out the key.
        registry.enable_restart_resumes();
        Self {
            registry,
            slot,
            setup,
            subc,
        }
    }

    /// The key arrives, and the sessions refused while it was missing are opened, as the key
    /// loader does it.
    async fn load_key(&self) {
        // The key `TierServeRig` creates its sessions under.
        let key = broca_session_store::keys::DeploymentKey::new(1, &[7; 32]);
        self.slot.load(&self.setup, key).await.unwrap();
        let (_, failed) = self
            .registry
            .reopen_key_deferred_sessions(self.slot.take_refused(), 1)
            .await;
        assert!(failed.is_empty(), "{failed:?}");
    }

    async fn close(self) {
        assert!(self.registry.stop_and_seal().await);
        self.subc.abort();
        let _ = self.subc.await;
    }
}

/// broca stops while a completion's model call is out, and the caller repeats its `call_key`
/// before the restarted broca has its deployment key. The refusal it gets says nothing about the
/// run the key already started: that run goes on once the key loads, and it is billed. So the
/// refusal must not become the key's answer, and a later repeat must get the run's.
#[tokio::test]
async fn llm_complete_repeated_before_the_key_loads_still_gets_its_runs_answer() {
    if !run_catalog_drift_child(
        "llm_complete_repeated_before_the_key_loads_still_gets_its_runs_answer",
    ) {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    let root = fresh_vault_root("llm-complete-key");
    let release = Arc::new(tokio::sync::Notify::new());
    let http = tier_http_fixture(vec![None, None], false, Some(release.clone())).await;
    let sent = || http.requests.lock().unwrap().len();
    let basal = broca_protocol::BindPrincipal::Reserved {
        module_id: "basal".into(),
    };
    let call = |complete: &Arc<broca_module_serve::llm_tools::complete::Complete>| {
        let (complete, basal) = (complete.clone(), basal.clone());
        async move {
            let (scope, arguments) = (completion_scope(&basal), completion_arguments());
            complete
                .answer(
                    Some(&basal),
                    &scope,
                    &arguments,
                    Some("k1"),
                    &AnyProvider,
                    None,
                )
                .await
        }
    };

    let first = TierServeRig::start(&root, &http.url).await;
    let complete = completion_on(&root, &first.registry);
    let cut = tokio::spawn(call(&complete));
    broca_test_support::wait_until("the completion's model call", || {
        std::future::ready(
            (sent() == 1)
                .then_some(())
                .ok_or_else(|| "not sent".to_owned()),
        )
    })
    .await;
    // The process stops: the call's caller is cut off, and the run pauses for the restart.
    cut.abort();
    let _ = cut.await;
    drop(complete);
    first.close().await;
    release.notify_one();

    let second = AwaitingKey::start(&root, &http.url).await;
    let complete = completion_on(&root, &second.registry);
    let early = call(&complete).await.expect_err("the key hasn't loaded");
    second.load_key().await;
    broca_test_support::wait_until("the resumed run's model call", || {
        std::future::ready(
            (sent() == 2)
                .then_some(())
                .ok_or_else(|| "not sent".to_owned()),
        )
    })
    .await;

    let answer = call(&complete).await.unwrap_or_else(|body| {
        panic!(
            "the run answered and was billed, but its key answers {}",
            String::from_utf8_lossy(&body)
        )
    });
    let answer: serde_json::Value = serde_json::from_str(answer.get()).unwrap();
    assert_eq!(answer["text"], "done");
    let early: serde_json::Value = serde_json::from_slice(&early).unwrap();
    assert!(
        early["detail"].get("no_spend").is_none(),
        "a run the key already started may have been billed: {early}"
    );
    assert_eq!(sent(), 2, "the cut request and its one resend");
    drop(complete);
    second.close().await;
    broca_test_support::remove_rig_dir(root);
}

/// A person approved a held completion, and broca restarted before it ran. The start dispatches
/// every approved call at once, before the vault has handed out the deployment key, so its first
/// attempt can't open a session. The approval stands: the call runs once the key is there.
#[tokio::test]
async fn llm_complete_approved_before_a_restart_runs_once_the_key_loads() {
    use broca_module_serve::llm_tools::{complete::held_batch_id, held::HeldCalls, LlmTools};
    use broca_module_serve::system_one::{SystemOne, LLM_CLASSIFY_STORE_ROLE};
    use broca_store::grants::{
        Card, CardAnswer, CardState, Decision, GrantsStore, HeldState, HoldRequest, ScopeIdentity,
    };
    if !run_catalog_drift_child("llm_complete_approved_before_a_restart_runs_once_the_key_loads") {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    let root = fresh_vault_root("llm-complete-approved");
    let http = tier_http_fixture(vec![None], false, None).await;
    let clock = Arc::new(std::sync::atomic::AtomicI64::new(
        i64::try_from(broca_core::clock::epoch_millis().unwrap()).unwrap(),
    ));
    let now = || clock.load(std::sync::atomic::Ordering::SeqCst);

    // What the stopped broca left: the held call, approved and not yet run.
    let grants = Arc::new(GrantsStore::open(root.join("grants.db")).unwrap());
    let scope = ScopeIdentity {
        owner: "reserved:owner".into(),
        scope_ref: "run-scope".into(),
        scope_epoch: 1,
    };
    let batch_id = held_batch_id("approved-key");
    let card = Card {
        project_id: None,
        dedup_key: "card-key".into(),
        scope: scope.clone(),
        agent_id: "agent".into(),
        provider: "openai".into(),
        content: "{}".into(),
        card_id: None,
        state: CardState::Filing,
    };
    grants
        .hold_with_card(
            HoldRequest {
                batch_id: batch_id.clone(),
                project_id: None,
                scope: scope.clone(),
                batch_scope: broca_store::system_one::BatchScope::Run {
                    agent_id: "agent".into(),
                    run_id: "run".into(),
                },
                principal: "reserved:owner".into(),
                call_key: "k1".into(),
                agent_id: "agent".into(),
                provider: "openai".into(),
                model: "openai/test-ultrafast".into(),
                request: completion_arguments().get().to_owned(),
                args_digest: "digest".into(),
                frozen_row: serde_json::json!({
                    "model": {"provider": "openai", "model": "test-ultrafast"},
                    "decision_id": "decision-1", "basis": "metered",
                    "input_rate": 3_000_000_000_u64, "output_rate": 15_000_000_000_u64,
                })
                .to_string(),
                trust_id: None,
                dedup_key: "card-key".into(),
                admitted_at_ms: now(),
            },
            Some(&card),
        )
        .unwrap();
    grants
        .apply_answer(
            &scope,
            CardAnswer {
                dedup_key: "card-key".into(),
                card_id: "card-1".into(),
                decision: Decision::Allow24h,
                run_live: true,
                answered_at_ms: None,
            },
            now(),
        )
        .unwrap();
    assert!(grants.authorize(&batch_id, "card-1", 0, now()).unwrap());

    let restarted = AwaitingKey::start(&root, &http.url).await;
    struct NoRows;
    impl broca_module_serve::system_one::BatchCatalog for NoRows {
        fn row(&self, _: &str) -> Option<broca_catalog::ModelBatchRow> {
            None
        }
    }
    let tool_clock = clock.clone();
    let system = SystemOne::new(
        Arc::new(broca_store::SystemOneStore::open_in_memory().unwrap()),
        "classify-owner",
        Arc::new(NoRows),
        Vec::new(),
        Default::default(),
        Arc::default(),
    )
    .with_store_role(LLM_CLASSIFY_STORE_ROLE)
    .with_clock(Arc::new(move || {
        tool_clock.load(std::sync::atomic::Ordering::SeqCst)
    }));
    let held = Arc::new(HeldCalls::new(grants.clone(), "restarted".into()));
    let tools = Arc::new(
        LlmTools::new(
            Arc::new(system),
            Default::default(),
            Arc::new(broca_module_serve::llm_tools::NoPrivateContent),
        )
        .with_held(held.clone())
        .with_complete(completion_on(&root, &restarted.registry)),
    );
    let row = || grants.lookup(&batch_id, now()).unwrap().unwrap();
    tools.recover_authorized().unwrap();
    // The attempt claims the call's completion record and lets go of it when it ends.
    let records =
        broca_store::system_one::SystemOneStore::open(root.join("system-one.db")).unwrap();
    broca_test_support::wait_until("the first attempt to end", || async {
        records
            .lookup(
                broca_module_serve::llm_tools::complete::STORE_ROLE,
                "approved-key",
            )
            .unwrap()
            .is_some_and(|record| !record.running)
            .then_some(())
            .ok_or_else(|| "the attempt is still running".to_owned())
    })
    .await;
    restarted.load_key().await;
    broca_test_support::wait_until("the approved call to settle", || async {
        // The held-call timer, with its next retry due.
        clock.fetch_add(
            broca_module_serve::llm_tools::held::RETRY_FIRST_MS,
            std::sync::atomic::Ordering::SeqCst,
        );
        held.expire_due(now()).unwrap();
        (row().state == HeldState::Final)
            .then_some(())
            .ok_or_else(|| "still approved".to_owned())
    })
    .await;
    let settled = row().final_result.unwrap();
    assert!(
        !settled.is_error,
        "the approved call never ran: {}",
        settled.body
    );
    let answer: serde_json::Value = serde_json::from_str(&settled.body).unwrap();
    assert_eq!(answer["text"], "done");
    assert_eq!(http.requests.lock().unwrap().len(), 1);
    // Windows removes no folder with an open database in it, and this is the last holder of one.
    drop((tools, held, records, grants));
    restarted.close().await;
    broca_test_support::remove_rig_dir(root);
}

/// A completion's run asks routing for its account with the select's decision, so the account it
/// is admitted on is the one its price was frozen for. A subscription route is tied to its
/// account by the decision alone; a pooled-key route also names the pool and credential routing
/// chose, among the API keys this broca holds. Even when the call arrives on a run-scoped
/// llm-tools route, the completion's own session asks under that scope.
#[tokio::test]
async fn llm_complete_asks_routing_for_the_account_its_decision_priced() {
    if !run_catalog_drift_child("llm_complete_asks_routing_for_the_account_its_decision_priced") {
        return;
    }
    use cortexkit_role_routing::price::{Price, RatesPerMtok};
    use cortexkit_role_routing::select::{RouteRef, RunnerAuth, RunnerRef, SelectAnswer};
    use scoped_account_routing::{routing_socket, scope_stamp, DaemonScopes, OWNER, ROUTER};
    let _catalog = install_queued_ultrafast_catalog();
    let root = fresh_vault_root("llm-complete-account");
    let daemon = CapturingVaultDaemon::start(&root).await;
    let http = resume_http_fixture().await;
    let expected = scope_stamp(
        "model-tool-run",
        subc_protocol::scope::ScopeKind::Ephemeral,
        serde_json::json!({"agent_id":"model-tool-agent","run_id":"model-tool-run"}),
    )
    .with_parent(Some(subc_protocol::scope::ScopeParent::new(
        subc_protocol::Principal::Reserved {
            module_id: OWNER.into(),
        },
        "parent",
        7,
    )))
    .with_parent_state(Some(subc_protocol::scope::ParentState::Linked));
    let scopes = DaemonScopes(vec![expected.clone()]);
    let (conn, requests, _, router) = routing_socket(&root, scopes.clone()).await;
    let mut live = auth_hint_executor(
        &root,
        &daemon,
        Arc::new(AuthHintRouting::default()),
        &http.url,
    )
    .await;
    live.plane = Arc::new(SubcToolPlane::new(conn.clone(), "unused"));
    live.plane.set_scope_describer(Arc::new(scopes));
    live.routing = Some(Arc::new(
        broca_module_serve::account_routing::RoutingClient::new(
            Arc::new(
                broca_module_serve::account_routing::SubcRoutingTransport::new(
                    conn,
                    Some(ROUTER.into()),
                    BindIdentity::new(&root, "broca", "accounts"),
                ),
            ),
            Default::default(),
        ),
    ));
    let key = |id: &str, account: &str| {
        serde_json::json!({"id": id, "type": "apikey", "categories": ["llm"], "serves": ["openai"],
            "state": "active", "record_version": 1, "operations": ["read"],
            "provider_ids": ["openai"], "auth_method": "apikey", "account_id": account})
    };
    let listing = serde_json::from_value(serde_json::json!({"credentials": [
        key("apikey:openai:a", "key-account-a"),
        key("apikey:openai:b", "key-account-b"),
    ], "grants": 1, "grant_tuples": [], "view": "llm-complete"}))
    .unwrap();
    live.vault.as_ref().unwrap().listing.store(listing);
    let rig = TierServeRig::start_with_executor(&root, live).await;
    rig.registry.set_retention_service(Arc::new(
        broca_module::retention::RetentionService::new(
            &root,
            Arc::new(broca_core::FileLeaseStore::new(root.join("leases"))),
        )
        .unwrap(),
    ));
    let route = RouteRef::new("openai", "test-ultrafast");
    let answer = |decision: &str, auth: Option<RunnerAuth>| {
        let runner = RunnerRef::new("broca", route.clone());
        SelectAnswer::new(
            decision,
            route.clone(),
            match auth {
                Some(auth) => runner.with_auth(auth),
                None => runner,
            },
            100_000,
            4_000,
            u64::MAX,
            "test",
        )
        .with_price(Price::metered(RatesPerMtok::new(3u64.into(), 15u64.into())))
    };
    let basal = broca_protocol::BindPrincipal::Reserved {
        module_id: "basal".into(),
    };
    let scope = broca_protocol::SendScope::Stamped(broca_protocol::BindScope {
        scope: broca_protocol::SessionScope {
            owner: broca_protocol::BindPrincipal::Reserved {
                module_id: OWNER.into(),
            },
            agent_id_frozen: false,
            scope_ref: "model-tool-run".into(),
            scope_epoch: 7,
            flow_id: None,
            sender: Some(basal.clone()),
            agent_id: Some("model-tool-agent".into()),
            run_id: Some("model-tool-run".into()),
        },
        owner_authorized: true,
        kind: broca_protocol::ScopeKind::Ephemeral,
        parent: Some(Box::new(broca_protocol::ScopeParent {
            owner: broca_protocol::BindPrincipal::Reserved {
                module_id: OWNER.into(),
            },
            scope_ref: "parent".into(),
            scope_epoch: 7,
        })),
        parent_state: Some(broca_protocol::ParentState::Linked),
    });
    let arguments = serde_json::value::to_raw_value(&serde_json::json!({
        "demand": {"iq": 50}, "prompt": "Say done.", "max_output_tokens": 64,
        "max_cost_usd": 0.01,
    }))
    .unwrap();
    for (call_key, select) in [
        ("k-subscription", answer("decision-subscription", None)),
        (
            "k-pooled",
            answer(
                "decision-pooled",
                Some(RunnerAuth {
                    pool: Some("keys".into()),
                    credential_id: Some("apikey:openai:b".into()),
                }),
            ),
        ),
    ] {
        let complete = Arc::new(
            broca_module_serve::llm_tools::complete::Complete::new(
                Arc::new(broca_store::system_one::SystemOneStore::open_in_memory().unwrap()),
                "test-owner",
                Arc::new(OneRoute(select)),
                rig.registry.clone(),
                "broca",
            )
            .with_poll(Duration::from_millis(10)),
        );
        // The stand-in routing refuses every account, so nothing reaches the provider.
        let refused = complete
            .answer(
                Some(&basal),
                &scope,
                &arguments,
                Some(call_key),
                &AnyProvider,
                None,
            )
            .await;
        let refusal = refused.expect_err(call_key);
        assert!(
            requests.lock().unwrap().iter().any(|request| {
                request.params["decision_id"].as_str().is_some_and(|id| {
                    id == if call_key == "k-subscription" {
                        "decision-subscription"
                    } else {
                        "decision-pooled"
                    }
                })
            }),
            "{call_key} was refused before reaching account routing: {}",
            String::from_utf8_lossy(&refusal)
        );
    }
    {
        let requests = requests.lock().unwrap();
        assert_eq!(
            requests.len(),
            2,
            "one account admission for each tool call"
        );
        assert!(
            requests
                .iter()
                .all(|request| request.stamp.as_ref() == Some(&expected)),
            "llm_complete account admissions did not carry the caller's run stamp: {requests:?}"
        );
        let asked = |decision: &str| {
            requests
                .iter()
                .map(|request| &request.params)
                .find(|params| params["decision_id"] == decision)
                .unwrap_or_else(|| panic!("no account_for named {decision}: {requests:?}"))
                .clone()
        };
        let subscription = asked("decision-subscription");
        assert!(subscription.get("pool").is_none(), "{subscription}");
        assert!(
            subscription.get("requested_account").is_none(),
            "{subscription}"
        );
        let pooled = asked("decision-pooled");
        assert_eq!(pooled["pool"], "keys");
        assert_eq!(
            pooled["requested_account"]["credential_id"],
            "apikey:openai:b"
        );
        let mut offered: Vec<_> = pooled["candidates"]["accounts"]
            .as_array()
            .unwrap()
            .iter()
            .map(|account| account["credential_id"].as_str().unwrap().to_owned())
            .collect();
        offered.sort();
        assert_eq!(offered, ["apikey:openai:a", "apikey:openai:b"]);
    }
    assert!(http.requests.lock().unwrap().is_empty());
    rig.close().await;
    router.abort();
    let _ = router.await;
    drop(daemon);
    broca_test_support::remove_rig_dir(root);
}

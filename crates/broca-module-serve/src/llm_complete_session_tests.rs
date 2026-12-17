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
    ) -> Result<cortexkit_role_routing::select::SelectAnswer, broca_module_serve::account_routing::RoutingCallError>
    {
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
    rig: &TierServeRig,
) -> Arc<broca_module_serve::llm_tools::complete::Complete> {
    use cortexkit_role_routing::price::{Price, RatesPerMtok};
    use cortexkit_role_routing::select::{RouteRef, RunnerRef, SelectAnswer};
    // A completion's session has a retention policy, which the daemon's registry serves with its
    // retention service; this rig's registry has none until it is given one.
    rig.registry.set_retention_service(Arc::new(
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
            select,
            rig.registry.clone(),
            "broca",
        )
        .with_poll(Duration::from_millis(10)),
    )
}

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
    let complete = completion_on(&root, &rig);
    let basal = broca_protocol::BindPrincipal::Reserved {
        module_id: "basal".into(),
    };
    let scope = completion_scope(&basal);
    let arguments = completion_arguments();
    let call = || complete.answer(Some(&basal), &scope, &arguments, Some("k1"), &AnyProvider, None);
    let answer = call().await.unwrap_or_else(|body| {
        panic!("the call was refused: {}", String::from_utf8_lossy(&body))
    });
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
    std::fs::remove_dir_all(root).unwrap();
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
    let complete = completion_on(&root, &rig);
    let basal = broca_protocol::BindPrincipal::Reserved {
        module_id: "basal".into(),
    };
    let scope = completion_scope(&basal);
    let arguments = completion_arguments();
    let call = || {
        complete.answer(Some(&basal), &scope, &arguments, Some("retry"), &AnyProvider, None)
    };
    let answer = call().await;
    assert_eq!(
        http.requests.lock().unwrap().len(),
        2,
        "one partial stream and one retry",
    );
    let body = answer.expect_err("an attempt's estimated cost is not a measured result");
    assert_eq!(call().await.unwrap_err(), body, "same key replays the refusal");
    assert_eq!(http.requests.lock().unwrap().len(), 2, "replay sends nothing");
    drop(complete);
    rig.close().await;
    std::fs::remove_dir_all(root).unwrap();
    serde_json::from_slice(&body).unwrap()
}

#[tokio::test]
async fn llm_complete_reports_no_spend_only_after_withdrawing_a_restart_queued_send() {
    use broca_session_store::record::Record;
    if !run_catalog_drift_child(
        "llm_complete_reports_no_spend_only_after_withdrawing_a_restart_queued_send",
    ) {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    let root = fresh_vault_root("llm-complete-restart");
    let http = resume_http_fixture().await;
    let rig = TierServeRig::start(&root, &http.url).await;
    let complete = completion_on(&root, &rig);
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
                .answer(Some(basal), scope, arguments, Some("restart"), &AnyProvider, None)
                .await
        }
    };
    rig.registry
        .begin_accepting_drain(broca_core::clock::epoch_millis().unwrap() + 60_000);
    let answer = call(&complete).await.unwrap_err();
    let refusal: serde_json::Value = serde_json::from_slice(&answer).unwrap();
    assert_eq!(refusal["detail"]["no_spend"], true, "{refusal}");
    assert_eq!(refusal["detail"]["class"], "transient", "{refusal}");
    assert!(http.requests.lock().unwrap().is_empty());
    let session = rig
        .registry
        .open_sessions()
        .into_iter()
        .find(|key| key.session.starts_with("llm-complete:"))
        .unwrap();
    drop(complete);
    rig.close().await;

    let reopened = TierServeRig::start(&root, &http.url).await;
    let complete = completion_on(&root, &reopened);
    // Open the actor in the replacement runtime so it can recover any remaining queued send.
    reopened.registry.route_warm(&session, None).await.unwrap();
    broca_test_support::wait_until("the queued completion is withdrawn or has run", || async {
        let view = reopened.runtime.current_view(&session).await.unwrap().unwrap();
        if view
            .open_log_records()
            .await
            .unwrap()
            .iter()
            .any(|(_, record)| matches!(record, Record::Retraction(_) | Record::RunEnd(_)))
        {
            Ok(())
        } else {
            Err("the completion's submission is still unsettled".into())
        }
    })
    .await;
    assert_eq!(
        call(&complete).await.unwrap_err(),
        answer,
        "the key replays the stored refusal",
    );
    assert_eq!(
        http.requests.lock().unwrap().len(),
        0,
        "a no_spend completion ran after restart",
    );
    drop(complete);
    reopened.close().await;
    std::fs::remove_dir_all(root).unwrap();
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
        subc_protocol::Principal::Reserved { module_id: OWNER.into() }, "parent", 7,
    )))
    .with_parent_state(Some(subc_protocol::scope::ParentState::Linked));
    let scopes = DaemonScopes(vec![expected.clone()]);
    let (conn, requests, _, router) = routing_socket(&root, scopes.clone()).await;
    let mut live = auth_hint_executor(&root, &daemon, Arc::new(AuthHintRouting::default()), &http.url).await;
    live.plane = Arc::new(SubcToolPlane::new(conn.clone(), "unused"));
    live.plane.set_scope_describer(Arc::new(scopes));
    live.routing = Some(Arc::new(broca_module_serve::account_routing::RoutingClient::new(
        Arc::new(broca_module_serve::account_routing::SubcRoutingTransport::new(
            conn, Some(ROUTER.into()), BindIdentity::new(&root, "broca", "accounts"),
        )), Default::default(),
    )));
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
            owner: broca_protocol::BindPrincipal::Reserved { module_id: OWNER.into() },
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
            owner: broca_protocol::BindPrincipal::Reserved { module_id: OWNER.into() },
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
        let refused = complete.answer(Some(&basal), &scope, &arguments, Some(call_key), &AnyProvider, None)
            .await;
        let refusal = refused.expect_err(call_key);
        assert!(requests.lock().unwrap().iter().any(|request| {
            request.params["decision_id"].as_str().is_some_and(|id| {
                id == if call_key == "k-subscription" { "decision-subscription" } else { "decision-pooled" }
            })
        }), "{call_key} was refused before reaching account routing: {}", String::from_utf8_lossy(&refusal));
    }
    {
        let requests = requests.lock().unwrap();
        assert_eq!(requests.len(), 2, "one account admission for each tool call");
        assert!(requests.iter().all(|request| request.stamp.as_ref() == Some(&expected)),
            "llm_complete account admissions did not carry the caller's run stamp: {requests:?}");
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
        assert!(subscription.get("requested_account").is_none(), "{subscription}");
        let pooled = asked("decision-pooled");
        assert_eq!(pooled["pool"], "keys");
        assert_eq!(pooled["requested_account"]["credential_id"], "apikey:openai:b");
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
    std::fs::remove_dir_all(root).unwrap();
}

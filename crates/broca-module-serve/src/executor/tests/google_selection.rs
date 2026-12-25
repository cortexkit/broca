use super::*;
use broca_module_serve::account_routing::RoutingClient;
use serde_json::{json, Value};

const API: &str = "gemini-fixture";
const SUBSCRIPTION: &str = "antigravity-gemini-fixture";

fn catalog() -> TestCatalog {
    let mut response = json!({
        "source":"test", "resolved_at_ms":0, "catalog_version":1,
        "models": {
            "google/gemini-fixture": {
                "existence":"present", "limit.context":32000, "limit.output":4096,
                "capability.attachment":false, "capability.tool_call":true,
                "capability.reasoning":true,
                "rate.input":{"currency":"USD","state":"priced","exponent":9,"units":1000000000},
                "rate.output":{"currency":"USD","state":"priced","exponent":9,"units":2000000000},
                "capability.reasoning_options":[{"type":"effort","values":["low","high"]}],
                "wire.family":"google.generate_content",
                "wire.npm":{"from":"model","value":"@ai-sdk/google"},
                "wire.api":{"from":"model","value":"https://gemini.example/v1beta"}
            }
        }
    });
    let mut subscription = response["models"]["google/gemini-fixture"].clone();
    for key in ["wire.api", "wire.npm"] {
        subscription.as_object_mut().unwrap().remove(key);
    }
    subscription["wire.family"] = json!("google.code_assist");
    subscription["route.reasoning_default"] = json!("high");
    subscription["route.reasoning_wire_ids"] = json!({"high":"fixture-high", "low":"fixture-low"});
    response["models"]["google/antigravity-gemini-fixture"] = subscription;
    let cache = Arc::new(broca_catalog::CatalogCache::empty());
    cache
        .install_for_test(
            serde_json::from_value(response).unwrap(),
            broca_catalog::CatalogSource::Fusiform,
        )
        .unwrap();
    install_catalog(cache)
}

fn model(id: &str) -> Value {
    json!({"provider":"google", "model":id, "variant":"high"})
}

fn set_logins(live: &LiveLoopExecutor, methods: &[&str]) {
    let credentials: Vec<_> = methods
        .iter()
        .map(|method| {
            let mut row = json!({
                "id":format!("{method}:google"), "type":method, "auth_method":method,
                "categories":["llm-provider"], "serves":["google"], "provider_ids":["google"],
                "state":"active", "record_version":1, "operations":["read"]
            });
            if *method == "antigravity" {
                row["account_id"] = json!("fixture-subscription");
            }
            row
        })
        .collect();
    live.vault.as_ref().unwrap().listing.store(
        serde_json::from_value(json!({
            "credentials":credentials, "grants":1, "grant_tuples":[], "view":"google-fixture"
        }))
        .unwrap(),
    );
}

#[tokio::test]
async fn saved_gemini_model_uses_the_api_key_on_first_and_later_turns() {
    if !run_catalog_drift_child(
        "google_selection::saved_gemini_model_uses_the_api_key_on_first_and_later_turns",
    ) {
        return;
    }
    let _catalog = catalog();
    let root = fresh_vault_root("gemini-head");
    let budget = budget_request_samples::AdmissionBudget::start(&root, 3).await;
    let daemon = CapturingVaultDaemon::start(&root).await;
    let http = resume_http_fixture_with_body(Some(concat!(
        "data: {\"candidates\":[{\"index\":0,\"content\":{\"role\":\"model\",\"parts\":[{\"text\":\"done\"}]},\"finishReason\":\"STOP\"}],",
        "\"usageMetadata\":{\"promptTokenCount\":3,\"candidatesTokenCount\":1,\"totalTokenCount\":4}}\n\n"
    ))).await;
    let routing = Arc::new(AnswersAdmission {
        tierless: false,
        reply: Ok(
            json!({"result":{"account":{"account_id":"apikey:google","credential_id":"apikey:google","method":"apikey"}}}),
        ),
        asked: Default::default(),
        params: Default::default(),
    });
    let live = executor_with_vault_addressing(
        &root,
        &daemon,
        Duration::from_secs(2),
        budget.listing.clone(),
        supervised_broca_identity(),
    )
    .await
    .with_spend_budget(budget.client.clone())
    .with_routing(Arc::new(RoutingClient::new(
        routing.clone(),
        Default::default(),
    )))
    .with_provider_overrides(
        broca_module_serve::provider_overrides::ProviderOverrides::parse(
            &json!({"providers":{"google":{"base_url":http.url}}}).to_string(),
        )
        .unwrap(),
    );
    set_logins(&live, &["antigravity", "apikey"]);
    let mut rig = TierServeRig::start_with_executor(&root, live).await;
    rig.registry
        .set_plan_admitter(Arc::new(HeadSelectionAdmitter));
    let mut runs = Vec::new();
    for mut params in [
        json!({"send_id":"first", "prompt":"hello", "plan":selection_plan(Some(model(API)))}),
        json!({"send_id":"second", "prompt":"again"}),
        json!({"send_id":"explicit", "model":model(API), "auth":{"method":"apikey"}, "prompt":"once more"}),
    ] {
        params["generation"] = json!({"max_output_tokens":100});
        let sent = rig.call("session.send", params).await;
        let run = tier_run(&sent);
        selection_completed(&mut rig, &run).await;
        runs.push(run);
        if runs.len() == 1 {
            // Changing the saved reasoning level in the app refreshes the plan without a turn.
            // The next send names neither a model nor a sign-in.
            let mut updated = model(API);
            updated["variant"] = json!("low");
            let refresh = rig.call("session.refresh", json!({
                "generation":1, "policy":"on_prefix_rebuild", "plan":selection_plan(Some(updated.clone()))
            })).await;
            assert_eq!(refresh.header.ty, subc_protocol::FrameType::Response);
            let head = tier_reply(&rig.call("session.head", json!({})).await);
            assert_eq!(head["result"]["model"], updated);
        }
    }
    assert_eq!(runs.len(), 3);
    {
        let requests = routing.params.lock().unwrap();
        assert_eq!(requests.len(), runs.len());
        for request in &*requests {
            assert_eq!(request["model"], API);
            assert_eq!(
                request["candidates"]["accounts"],
                json!([{"account_id":"apikey:google", "credential_id":"apikey:google"}])
            );
        }
        let calls = http.requests.lock().unwrap();
        assert_eq!(calls.len(), runs.len());
        let verdicts = budget.verdicts();
        assert_eq!(verdicts.len(), runs.len() * 2);
        for (index, call) in calls.iter().enumerate() {
            let step = &verdicts[index * 2 + 1];
            assert_eq!(step.request_id, format!("{}:step-1", runs[index]));
            assert_eq!(step.credential_id.as_deref(), Some("apikey:google"));
            assert_eq!(
                step.est_cost_nanos,
                (call.body.len() as u64 / 4 + 2 * 100) * 1000
            );
            assert!(call
                .headers
                .starts_with("POST /v1/models/gemini-fixture:streamGenerateContent"));
            assert!(call
                .headers
                .to_ascii_lowercase()
                .contains("x-goog-api-key:"));
        }
    }
    budget.finish().await;
    rig.close().await;
    daemon.assert_healthy();
    drop(daemon);
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn google_plan_needs_the_selected_models_own_login() {
    if !run_catalog_drift_child("google_selection::google_plan_needs_the_selected_models_own_login")
    {
        return;
    }
    let _catalog = catalog();
    let root = fresh_vault_root("gemini-logins");
    let daemon = CapturingVaultDaemon::start(&root).await;
    let live = executor_with_capturing_vault(&root, &daemon).await;
    for (available, missing) in [("apikey", SUBSCRIPTION), ("antigravity", API)] {
        set_logins(&live, &[available]);
        let supported = if missing == API { SUBSCRIPTION } else { API };
        let plan = selection_plan(Some(model(supported)));
        assert_eq!(
            live.check_plan_selection(&plan)
                .await
                .unwrap()
                .unwrap()
                .model,
            supported
        );
        let mut wrong = model(missing);
        wrong.as_object_mut().unwrap().remove("variant");
        assert_eq!(
            live.check_plan_selection(&selection_plan(Some(wrong)))
                .await,
            Err(cortexkit_role_llm_runner::head_selection::PlanModelProblem::UnsupportedModel)
        );
    }
    assert!(daemon.requests().is_empty());
    drop(live);
    drop(daemon);
    std::fs::remove_dir_all(root).unwrap();
}

/// The wire a selection names is checked against Model Runner's declared service tiers, which
/// list Gemini's API and not Code Assist. Naming Code Assist as the Gemini API would offer it
/// Gemini's Fast tier.
#[tokio::test]
async fn code_assist_selections_name_their_own_wire() {
    if !run_catalog_drift_child("google_selection::code_assist_selections_name_their_own_wire") {
        return;
    }
    let _catalog = catalog();
    let root = fresh_vault_root("gemini-wires");
    let daemon = CapturingVaultDaemon::start(&root).await;
    let live = executor_with_capturing_vault(&root, &daemon).await;
    set_logins(&live, &["antigravity", "apikey"]);
    for (model, wire) in [
        (API, "google.generate_content"),
        (SUBSCRIPTION, "google.code_assist"),
    ] {
        let selection = cortexkit_role_llm_runner::head_selection::PlanModel::new("google", model);
        assert_eq!(live.model_selection_wire(&selection).as_deref(), Some(wire));
    }
    assert!(daemon.requests().is_empty());
    drop(live);
    drop(daemon);
    std::fs::remove_dir_all(root).unwrap();
}

/// A subscription refusal must not offer a paid credential, even when both
/// credentials are readable. Likewise an explicit method is never rewritten.
#[tokio::test]
async fn subscription_refusals_and_incompatible_pins_do_not_call_the_api() {
    if !run_catalog_drift_child(
        "google_selection::subscription_refusals_and_incompatible_pins_do_not_call_the_api",
    ) {
        return;
    }
    let _catalog = catalog();
    let root = fresh_vault_root("gemini-refusal");
    let daemon = CapturingVaultDaemon::start(&root).await;
    let http = resume_http_fixture().await;
    let routing = Arc::new(AuthHintRouting::default());
    let live = executor_with_capturing_vault(&root, &daemon)
        .await
        .with_routing(Arc::new(RoutingClient::new(
            routing.clone(),
            Default::default(),
        )))
        .with_provider_overrides(
            broca_module_serve::provider_overrides::ProviderOverrides::parse(
                &json!({"providers":{"google":{"base_url":http.url}}}).to_string(),
            )
            .unwrap(),
        );
    set_logins(&live, &["apikey", "antigravity"]);
    let mut rig = TierServeRig::start_with_executor(&root, live).await;
    for (name, method) in [(API, "antigravity"), (SUBSCRIPTION, "apikey")] {
        let reply = rig.call("session.send",json!({"send_id":method, "prompt":"hello", "model":model(name), "auth":{"method":method}})).await;
        assert_eq!(reply.header.ty, subc_protocol::FrameType::Error);
        assert!(tier_reply(&reply)["message"]
            .as_str()
            .unwrap()
            .contains("selected sign-in"));
    }
    assert!(routing.requests.lock().unwrap().is_empty());
    for (send_id, chosen, expected) in [
        ("sub", SUBSCRIPTION, "antigravity:google"),
        ("paid", API, "apikey:google"),
    ] {
        let reply = rig
            .call(
                "session.send",
                json!({"send_id":send_id, "prompt":"hello", "model":model(chosen)}),
            )
            .await;
        assert_eq!(reply.header.ty, subc_protocol::FrameType::Error);
        let mut requests = routing.requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        let params = &requests.pop().unwrap()["params"];
        assert_eq!(params["model"], chosen);
        let accounts = params["candidates"]["accounts"].as_array().unwrap();
        assert_eq!(accounts.len(), 1);
        assert_eq!(accounts[0]["credential_id"], expected);
    }
    assert!(http.requests.lock().unwrap().is_empty());
    assert!(daemon.requests().is_empty());
    rig.close().await;
    drop(daemon);
    std::fs::remove_dir_all(root).unwrap();
}

/// The sign-in method comes from the list the admission pinned, not from one that a refresh
/// loaded after it.
#[tokio::test]
async fn the_sign_in_method_comes_from_the_admissions_list() {
    if !run_catalog_drift_child(
        "google_selection::the_sign_in_method_comes_from_the_admissions_list",
    ) {
        return;
    }
    let _catalog = catalog();
    let root = fresh_vault_root("gemini-pinned-list");
    let daemon = CapturingVaultDaemon::start(&root).await;
    let live = executor_with_capturing_vault(&root, &daemon).await;
    let pinned = AdmissionList::default();
    pinned.read().unwrap();
    // A later list doesn't have these models.
    let _later = install_deepseek_test_catalog();
    for (model, method) in [
        (API, AuthMethod::ApiKey),
        (SUBSCRIPTION, AuthMethod::Antigravity),
    ] {
        let method_from = |list| live.model_auth_method("google", model, None, list);
        assert_eq!(method_from(&pinned), Ok(Some(method)));
        assert_eq!(method_from(&AdmissionList::default()), Ok(None));
    }
    drop(live);
    drop(daemon);
    std::fs::remove_dir_all(root).unwrap();
}

/// A run that starts while nobody is signed in knows no Google Cloud project, and a Code Assist
/// request can't be written without one. The run goes on with the project of the sign-in that
/// comes later.
#[tokio::test]
async fn a_run_paused_for_sign_in_sends_the_new_sign_ins_project() {
    use broca_module::executor::StoreRunMode;
    if !run_catalog_drift_child(
        "google_selection::a_run_paused_for_sign_in_sends_the_new_sign_ins_project",
    ) {
        return;
    }
    let _catalog = catalog();
    let root = fresh_vault_root("gemini-late-project");
    let daemon = CapturingVaultDaemon::start(&root).await;
    let vault_answers = |reply: Value| {
        daemon
            .record
            .lock()
            .unwrap()
            .credential_replies
            .insert("antigravity:google".into(), [reply].into());
    };
    vault_answers(json!({"result":{"error":{"class":"permanent", "code":"needs_reauth"}}}));
    let http = resume_http_fixture_with_body(Some(concat!(
        "data: {\"response\":{\"candidates\":[{\"index\":0,\"content\":{\"role\":\"model\",\"parts\":[{\"text\":\"done\"}]},\"finishReason\":\"STOP\"}],",
        "\"usageMetadata\":{\"promptTokenCount\":3,\"candidatesTokenCount\":1,\"totalTokenCount\":4}}}\n\n"
    )))
    .await;
    let live = executor_with_capturing_vault(&root, &daemon)
        .await
        .with_provider_overrides(
            broca_module_serve::provider_overrides::ProviderOverrides::parse(
                &json!({"providers":{"google":{"base_url":http.url}}}).to_string(),
            )
            .unwrap(),
        );
    set_logins(&live, &["antigravity"]);
    let mut session = store_session().await;
    let parts = broca_session_loop::parts::SharedParts::new(Box::new(
        broca_session_loop::parts::MemoryParts::default(),
    ));
    let mut req = drift_request(&root);
    req.model = broca_protocol::request::ModelHandle::new("google", SUBSCRIPTION);
    req.variant = Some("high".into());
    req.input = vec![broca_protocol::Message::new(
        broca_protocol::Role::User,
        vec![broca_protocol::ContentBlock::Text {
            text: "hello".into(),
        }],
    )];
    let paused = serve_store_run(
        &live,
        &mut session,
        &parts,
        req.clone(),
        StoreRunMode::Fresh,
    )
    .await
    .result
    .unwrap();
    assert_eq!(
        paused.paused,
        Some(broca_protocol::PauseReason::AuthRequired)
    );
    assert!(http.requests.lock().unwrap().is_empty());

    vault_answers(json!({"result":{
        "payload":stand_in_token(1).into_bytes(), "record_version":1, "expires_at_ms":null,
        "account_id":"fixture-subscription", "project_id":"late-project",
        "hosts":["127.0.0.1", "localhost"]
    }}));
    req.input.clear();
    let finished = serve_store_run(&live, &mut session, &parts, req, StoreRunMode::Resume)
        .await
        .result
        .unwrap();
    assert_eq!(finished.reason, RunFinishReason::Completed);
    assert!(finished.paused.is_none());
    {
        let requests = http.requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        let body: Value = serde_json::from_slice(&requests[0].body).unwrap();
        assert_eq!(body["project"], "late-project");
    }
    daemon.assert_healthy();
    drop(live);
    drop(daemon);
    std::fs::remove_dir_all(root).unwrap();
}

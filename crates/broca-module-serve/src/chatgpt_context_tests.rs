use super::*;
use broca_module::executor::StoreRunMode;
use broca_module_serve::account_routing::RoutingClient;
use broca_session_store::record::Record;
use serde_json::{json, Value};

#[tokio::test]
async fn routed_chatgpt_freezes_and_requests_the_routed_limits() {
    if !run_catalog_drift_child(
        "chatgpt_context::routed_chatgpt_freezes_and_requests_the_routed_limits",
    ) {
        return;
    }
    let root = fresh_vault_root("routed-chatgpt-limits");
    let fixture: Value = serde_json::from_str(include_str!(
        "../../broca-catalog/tests/fixtures/fusiform-chatgpt-context.json"
    ))
    .unwrap();
    let mut lkg = fixture["ordinary"].clone();
    lkg["auth_method_context_limits"] = json!({"chatgpt": {"openai": {"gpt-6.2-sol": 500_000}}});
    let path = root.join("fusiform-lkg.json");
    std::fs::write(&path, serde_json::to_vec(&lkg).unwrap()).unwrap();
    let _catalog = install_catalog(Arc::new(broca_catalog::CatalogCache::open(&path)));
    let server = resume_http_fixture_with_body(Some(concat!(
        "data: {\"type\":\"response.output_text.delta\",\"output_index\":0,\"content_index\":0,\"delta\":\"done\"}\n\n",
        "event: response.completed\n",
        "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_test\",\"status\":\"completed\",\"usage\":{\"input_tokens\":2,\"output_tokens\":1}}}\n\n",
    )))
    .await;
    let vault = CapturingVaultDaemon::start_expiring(
        &root,
        ExpiryScript {
            chatgpt_jwt: true,
            account_id: Some("fixture-chatgpt"),
            ..Default::default()
        },
    )
    .await;
    let mut executor = executor_with_capturing_vault(&root, &vault)
        .await
        .with_provider_overrides(
            broca_module_serve::provider_overrides::ProviderOverrides::parse(
                &json!({"providers": {"openai": {"base_url": server.url}}}).to_string(),
            )
            .unwrap(),
        );
    executor.vault.as_ref().unwrap().listing.store(serde_json::from_value(json!({
        "credentials": [{
            "id": "chatgpt:openai", "type": "chatgpt", "categories": ["openai"], "serves": ["openai"],
            "state": "active", "record_version": 1, "operations": ["read"], "account_id": "fixture-chatgpt",
            "auth_method": "chatgpt", "provider_ids": ["openai"]
        }],
        "grants": 1, "grant_tuples": [], "view": "routed-limits"
    })).unwrap());

    for (routed, caller, expected) in [
        (
            Some((600_000, Some(160_000))),
            (None, None),
            (600_000, 160_000),
        ),
        (
            Some((600_000, Some(160_000))),
            (Some(800_000), Some(200_000)),
            (600_000, 160_000),
        ),
        (
            Some((600_000, Some(160_000))),
            (Some(300_000), Some(80_000)),
            (300_000, 80_000),
        ),
        (Some((600_000, None)), (None, None), (600_000, 32_000)),
        (
            Some((600_000, Some(u64::from(u32::MAX) + 1))),
            (None, None),
            (600_000, 32_000),
        ),
        (None, (None, None), (500_000, 32_000)),
    ] {
        let mut reply = json!({"result": {
            "account": {"account_id": "fixture-chatgpt", "credential_id": "chatgpt:openai", "method": "chatgpt"}
        }});
        if let Some((window, output)) = routed {
            reply["result"]["limits"] = json!({
                "context_tokens": window,
                "source": {"context_tokens": {"from": "catalog"}}
            });
            if let Some(output) = output {
                reply["result"]["limits"]["output_tokens"] = json!(output);
                reply["result"]["limits"]["source"]["output_tokens"] = json!({"from": "catalog"});
            }
        }
        let routing = Arc::new(AnswersAdmission {
            tierless: false,
            reply: Ok(reply),
            asked: Default::default(),
            params: Default::default(),
        });
        executor.routing = Some(Arc::new(RoutingClient::new(
            routing.clone(),
            Default::default(),
        )));
        let mut session = store_session().await;
        let parts = broca_session_loop::parts::SharedParts::new(Box::new(
            broca_session_loop::parts::MemoryParts::default(),
        ));
        let mut req = drift_request(&root);
        req.model = broca_protocol::request::ModelHandle::new("openai", "gpt-6.2-sol");
        (req.context_limit, req.generation.max_output_tokens) = caller;
        let auth = broca_protocol::AuthRequest {
            method: "chatgpt".into(),
            account: None,
            pool: None,
            credential_id: None,
        };
        let end = serve_store_run_with_control(
            &executor,
            &mut session,
            &parts,
            req,
            StoreRunMode::Fresh,
            Default::default(),
            Some(auth),
        )
        .await;
        assert_eq!(end.result.unwrap().reason, RunFinishReason::Completed);
        assert_eq!(routing.asked.load(std::sync::atomic::Ordering::SeqCst), 1);
        let records = session.open_log_records().await.unwrap();
        let start = records
            .iter()
            .find_map(|(_, record)| match record {
                Record::RunStart(start) => Some(start),
                _ => None,
            })
            .expect("admission recorded a RunStart");
        let body: Value =
            serde_json::from_slice(&server.requests.lock().unwrap().pop().unwrap().body).unwrap();
        assert_eq!(start.context_limit, Some(expected.0));
        let config = broca_session_loop::run::run_config_of_start(start, &parts).unwrap();
        assert_eq!(config.frozen_render_config["max_output_tokens"], expected.1);
        assert_eq!(body["max_output_tokens"], expected.1);
        assert_eq!(config.generation.max_output_tokens, caller.1);
        let admission = broca_session_loop::run::admission_of_start(start, &parts).unwrap();
        let frozen = broca_session_loop::compaction::frozen(&admission);
        use broca_core::compaction_v2::{conditions, host};
        let conditions =
            host::conditions_of(&frozen, &[], false, None, None, &|_| None, None).unwrap();
        let setup = conditions::setup_request("test", &conditions, 1, false, 8);
        assert_eq!((setup.context_window, setup.output_reserve), expected);
    }
    vault.assert_healthy();
    drop(executor);
    drop(vault);
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn chatgpt_context_is_frozen_per_run_not_per_model() {
    if !run_catalog_drift_child("chatgpt_context::chatgpt_context_is_frozen_per_run_not_per_model")
    {
        return;
    }
    let root = fresh_vault_root("chatgpt-context");
    let fixture: Value = serde_json::from_str(include_str!(
        "../../broca-catalog/tests/fixtures/fusiform-chatgpt-context.json"
    ))
    .unwrap();
    let mut lkg = fixture["ordinary"].clone();
    lkg["auth_method_context_limits"] = json!({"chatgpt": {"openai": {
        "gpt-6.2-sol": fixture["chatgpt"]["models"]["openai/gpt-6.2-sol"]["limit.context"],
        "gpt-6.3-astra": fixture["chatgpt"]["models"]["openai/gpt-6.3-astra"]["limit.context"],
    }}});
    let path = root.join("fusiform-lkg.json");
    std::fs::write(&path, serde_json::to_vec(&lkg).unwrap()).unwrap();
    let _catalog = install_catalog(Arc::new(broca_catalog::CatalogCache::open(&path)));

    let server = resume_http_fixture_with_body(Some(concat!(
        "data: {\"type\":\"response.output_text.delta\",\"output_index\":0,",
        "\"content_index\":0,\"delta\":\"done\"}\n\n",
        "event: response.completed\n",
        "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_test\",",
        "\"status\":\"completed\",\"usage\":{\"input_tokens\":2,\"output_tokens\":1}}}\n\n",
    )))
    .await;
    let vault = CapturingVaultDaemon::start_scripted(
        &root,
        RouteOpenScript::Accept,
        false,
        ReportScript::NeedsReauth,
        ExpiryScript {
            chatgpt_jwt: true,
            account_id: Some("fixture-chatgpt"),
            ..Default::default()
        },
    )
    .await;
    let executor = executor_with_capturing_vault(&root, &vault)
        .await
        .with_provider_overrides(
            broca_module_serve::provider_overrides::ProviderOverrides::parse(
                &json!({"providers": {"openai": {"base_url": server.url}}}).to_string(),
            )
            .unwrap(),
        );

    let mut limits = Vec::new();
    for (model, method, override_limit) in [
        ("gpt-6.2-sol", "apikey", None),
        ("gpt-6.3-astra", "chatgpt", None),
        ("gpt-6.3-astra", "chatgpt", Some(80_000)),
        ("gpt-6.2-sol", "chatgpt", None),
    ] {
        let mut session = store_session().await;
        let parts = broca_session_loop::parts::SharedParts::new(Box::new(
            broca_session_loop::parts::MemoryParts::default(),
        ));
        let mut req = drift_request(&root);
        req.model = broca_protocol::request::ModelHandle::new("openai", model);
        req.context_limit = override_limit;
        req.input = vec![broca_protocol::Message::new(
            broca_protocol::Role::User,
            vec![broca_protocol::ContentBlock::Text {
                text: "hello".into(),
            }],
        )];
        let auth = broca_protocol::AuthRequest {
            method: method.into(),
            account: None,
            pool: None,
            credential_id: None,
        };
        let resume_after_sign_in = model == "gpt-6.2-sol" && method == "chatgpt";
        vault.record.lock().unwrap().reported = resume_after_sign_in;
        let end = serve_store_run_with_control(
            &executor,
            &mut session,
            &parts,
            req.clone(),
            StoreRunMode::Fresh,
            Default::default(),
            Some(auth),
        )
        .await;
        let finished = end.result.unwrap();
        if resume_after_sign_in {
            assert_eq!(finished.paused, Some(PauseReason::AuthRequired));
        } else {
            assert_eq!(finished.reason, RunFinishReason::Completed);
        }
        let frozen_limit = session
            .open_log_records()
            .await
            .unwrap()
            .into_iter()
            .find_map(|(_, record)| match record {
                Record::RunStart(start) => Some(start),
                _ => None,
            })
            .expect("a fresh run writes RunStart")
            .context_limit;
        limits.push(frozen_limit);

        if resume_after_sign_in {
            lkg["catalog_version"] = json!(8);
            lkg["auth_method_context_limits"]["chatgpt"]["openai"][model] = json!(550_000);
            std::fs::write(&path, serde_json::to_vec(&lkg).unwrap()).unwrap();
            let _updated = install_catalog(Arc::new(broca_catalog::CatalogCache::open(&path)));
            let current = broca_catalog::live::episode_context_limit(
                "openai/gpt-6.2-sol",
                None,
                Some(broca_catalog::live::WireFamilyId::OpenAiResponsesChatgpt),
                None,
            )
            .unwrap();
            assert_eq!(current, Some(550_000), "a new run sees the new catalog");
            assert_eq!(
                context_limit_for_episode(false, None, current, frozen_limit),
                frozen_limit
            );

            vault.record.lock().unwrap().reported = false;
            let end =
                serve_store_run(&executor, &mut session, &parts, req, StoreRunMode::Resume).await;
            assert_eq!(end.result.unwrap().reason, RunFinishReason::Completed);
            let starts: Vec<_> = session
                .open_log_records()
                .await
                .unwrap()
                .into_iter()
                .filter_map(|(_, record)| match record {
                    Record::RunStart(start) => Some(start.context_limit),
                    _ => None,
                })
                .collect();
            assert_eq!(starts, [frozen_limit], "resume keeps the original RunStart");
        }
    }
    assert_eq!(
        limits,
        [Some(1_050_000), Some(872_000), Some(80_000), Some(500_000)]
    );
    vault.assert_healthy();
    drop(executor);
    drop(vault);
    std::fs::remove_dir_all(root).unwrap();
}

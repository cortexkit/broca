use super::*;
use broca_module::executor::StoreRunMode;
use broca_session_store::record::Record;
use serde_json::{json, Value};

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

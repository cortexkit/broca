#[tokio::test]
async fn workers_ai_chat_uses_the_current_vault_account_only_at_the_http_edge() {
    use broca_module::executor::StoreRunMode;
    use broca_provider::workers_ai::{ACCOUNT_ID_PLACEHOLDER, PROVIDER_ID};
    use broca_session_store::record::Record;

    if !run_catalog_drift_child_with(
        "workers_ai_chat_uses_the_current_vault_account_only_at_the_http_edge",
        |cmd| {
            let dir = fresh_vault_root("workers-ai-chat-dumps");
            cmd.env("BROCA_DUMP_REQUEST_DIR", dir);
        },
    ) {
        return;
    }
    let dumps = std::path::PathBuf::from(std::env::var_os("BROCA_DUMP_REQUEST_DIR").unwrap());
    let _catalog = install_test_catalog();
    let root = fresh_vault_root("workers-ai-chat");
    let daemon = CapturingVaultDaemon::start(&root).await;
    let server = resume_http_fixture_with_response(|headers| {
        let target = headers
            .lines()
            .next()
            .unwrap()
            .split_whitespace()
            .nth(1)
            .unwrap();
        target.contains("/accounts/rejected-account/").then(|| {
            (
                400,
                serde_json::json!({"error": {"message": format!("endpoint refused: {target}")}})
                    .to_string(),
            )
        })
    })
    .await;
    let template = format!(
        "{}/client/v4/accounts/{ACCOUNT_ID_PLACEHOLDER}/ai/v1",
        server.url.trim_end_matches("/v1"),
    );
    let credential = format!("apikey:{PROVIDER_ID}");
    let executor = executor_with_vault_addressing(
        &root,
        &daemon,
        Duration::from_secs(2),
        listed_credentials([(&credential, &credential)]),
        supervised_broca_identity(),
    )
    .await
    .with_provider_overrides(
        broca_module_serve::provider_overrides::ProviderOverrides::parse(
            &serde_json::json!({"providers": {PROVIDER_ID: {"base_url": template}}}).to_string(),
        )
        .unwrap(),
    );
    let serve_credential = |token: &str, version: u64, account: Option<&str>| {
        daemon.record.lock().unwrap().credential_replies.insert(
            credential.clone(),
            [serde_json::json!({"result": {
                "payload": token.as_bytes(), "account_id": account,
                "record_version": version, "hosts": ["127.0.0.1"],
            }})]
            .into(),
        );
    };
    let mut session = store_session().await;
    let parts = broca_session_loop::parts::SharedParts::new(Box::new(
        broca_session_loop::parts::MemoryParts::default(),
    ));
    let mut req = drift_request(&root);
    req.run_id = broca_protocol::RunId("workers-ai-fresh".into());
    req.model = broca_protocol::request::ModelHandle::new(
        PROVIDER_ID,
        "@cf/aisingapore/gemma-sea-lion-v4-27b-it",
    );
    req.input = vec![broca_protocol::Message::new(
        broca_protocol::Role::User,
        vec![broca_protocol::ContentBlock::Text {
            text: "hello".into(),
        }],
    )];

    for (version, account) in [(1, None), (2, Some("malformed/account"))] {
        serve_credential("unsent-token", version, account);
        let end = serve_store_run(
            &executor,
            &mut session,
            &parts,
            req.clone(),
            StoreRunMode::Fresh,
        )
        .await;
        assert_workers_ai_unresolved(end.result.expect_err("admission must refuse"));
        assert!(
            server.requests.lock().unwrap().is_empty(),
            "invalid account must not send"
        );
        assert!(!session
            .open_log_records()
            .await
            .unwrap()
            .into_iter()
            .any(|(_, record)| matches!(record, Record::RunStart(_))));
    }
    serve_credential("fresh-token", 3, Some("fresh-account"));
    let end = serve_store_run(
        &executor,
        &mut session,
        &parts,
        req.clone(),
        StoreRunMode::Fresh,
    )
    .await;
    assert_eq!(
        end.result
            .unwrap_or_else(|e| panic!("Workers AI admission failed: {e:?}"))
            .reason,
        RunFinishReason::Completed
    );
    let (writer, _link) = broca_session_loop::shared::ActorWriter::new(&session, None);
    let config = store_history(&writer, &parts)
        .await
        .unwrap()
        .prior_run
        .unwrap()
        .config;
    assert_eq!(config.frozen_render_config["base_url"], template);
    assert_eq!(
        config.auth_selection.unwrap().account_ref.as_deref(),
        Some("fresh-account")
    );
    let sent = server
        .requests
        .lock()
        .unwrap()
        .pop()
        .expect("one fresh model request");
    assert_workers_ai_send(&sent, "fresh-account", "fresh-token");
    let dump = broca_test_support::wait_until("Workers AI request dump", || async {
        std::fs::read_dir(&dumps)
            .map_err(|error| error.to_string())?
            .filter_map(Result::ok)
            .find(|entry| {
                entry
                    .file_name()
                    .to_string_lossy()
                    .contains("workers-ai-fresh")
            })
            .and_then(|entry| std::fs::read(entry.path()).ok())
            .filter(|body| !body.is_empty())
            .ok_or_else(|| "the fresh request body is not written yet".into())
    })
    .await;
    assert_eq!(
        dump, sent.body,
        "request dumps contain the exact body, not the HTTP target"
    );
    assert!(!String::from_utf8_lossy(&dump).contains("fresh-account"));

    // Seed an unfinished episode without frozen account attribution. A real attributed run
    // would refuse a changed account, even though its frozen endpoint is still the template.
    let mut start = session
        .open_log_records()
        .await
        .unwrap()
        .into_iter()
        .find_map(|(_, record)| {
            if let Record::RunStart(start) = record {
                Some(start)
            } else {
                None
            }
        })
        .unwrap();
    req.run_id = broca_protocol::RunId("workers-ai-resume".into());
    req.input.clear();
    start.run_id.clone_from(&req.run_id.0);
    start.send_id = None;
    start.submission_id = None;
    start
        .auth_selection
        .as_mut()
        .unwrap()
        .as_object_mut()
        .unwrap()
        .remove("account_ref");
    session
        .append(&[Record::RunStart(start)], true)
        .await
        .unwrap();

    serve_credential("unsent-token", 4, None);
    let end = serve_store_run(
        &executor,
        &mut session,
        &parts,
        req.clone(),
        StoreRunMode::Resume,
    )
    .await;
    assert_workers_ai_unresolved(end.result.expect_err("resume must refuse"));
    assert!(
        server.requests.lock().unwrap().is_empty(),
        "missing account must not send"
    );

    serve_credential("resumed-token", 5, Some("resumed-account"));
    let end = serve_store_run(
        &executor,
        &mut session,
        &parts,
        req.clone(),
        StoreRunMode::Resume,
    )
    .await;
    assert_eq!(
        end.result
            .unwrap_or_else(|e| panic!("Workers AI resume failed: {e:?}"))
            .reason,
        RunFinishReason::Completed
    );
    let sent = server
        .requests
        .lock()
        .unwrap()
        .pop()
        .expect("one resumed model request");
    assert_workers_ai_send(&sent, "resumed-account", "resumed-token");
    let (writer, _link) = broca_session_loop::shared::ActorWriter::new(&session, None);
    let config = store_history(&writer, &parts)
        .await
        .unwrap()
        .prior_run
        .unwrap()
        .config;
    assert_eq!(config.frozen_render_config["base_url"], template);

    serve_credential("rejected-token", 6, Some("rejected-account"));
    req.run_id = broca_protocol::RunId("workers-ai-provider-error".into());
    req.input = vec![broca_protocol::Message::new(
        broca_protocol::Role::User,
        vec![broca_protocol::ContentBlock::Text {
            text: "try again".into(),
        }],
    )];
    let end = serve_store_run(&executor, &mut session, &parts, req, StoreRunMode::Fresh).await;
    assert_eq!(end.result.unwrap().reason, RunFinishReason::Error);
    let error = session
        .open_log_records()
        .await
        .unwrap()
        .into_iter()
        .find_map(|(_, record)| match record {
            Record::RunEnd(end) if end.run_id == "workers-ai-provider-error" => end.error,
            _ => None,
        })
        .unwrap();
    let error = serde_json::to_value(error).unwrap();
    let message = error["message"].as_str().unwrap();
    assert!(
        message.contains("/accounts/${CLOUDFLARE_ACCOUNT_ID}/ai/v1/chat/completions"),
        "{message}"
    );
    assert!(!message.contains("rejected-account"), "{message}");

    daemon.assert_healthy();
    drop(executor);
    drop(daemon);
    let _ = std::fs::remove_dir_all(&root);
    let _ = std::fs::remove_dir_all(&dumps);
}

fn assert_workers_ai_unresolved(error: broca_module::executor::StoreRunError) {
    use broca_module::executor::StoreRunError;
    let StoreRunError::Admission(error) = error else {
        panic!("expected admission error: {error:?}")
    };
    assert_eq!(
        error.admission_error_class(),
        broca_protocol::ErrorClass::Permanent
    );
    let RunError::ProviderUrlUnresolved(error) = error else {
        panic!("expected provider_url_unresolved: {error:?}")
    };
    assert_eq!(error.provider, broca_provider::workers_ai::PROVIDER_ID);
    assert_eq!(
        error.placeholder,
        broca_provider::workers_ai::ACCOUNT_ID_PLACEHOLDER
    );
}

fn assert_workers_ai_send(sent: &CapturedResumeRequest, account: &str, token: &str) {
    assert_eq!(
        sent.headers.lines().next().unwrap(),
        format!("POST /client/v4/accounts/{account}/ai/v1/chat/completions HTTP/1.1")
    );
    assert!(sent
        .headers
        .lines()
        .any(|line| line == format!("authorization: Bearer {token}")));
}

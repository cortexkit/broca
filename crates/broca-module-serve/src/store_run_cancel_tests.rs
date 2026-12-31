/// Cancelling a parked sign-in pause releases its routing admission without renewing credentials.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_parked_store_cancel_reports_the_routed_end_without_credentials_or_provider() {
    use broca_core::provider::StubProvider;
    use broca_module_serve::account_routing::RoutingClient;
    use broca_session_loop::writer::Writer as _;
    use broca_session_store::record::{CancelPoint, CancelRequest, Record};
    use tokio_util::sync::CancellationToken;

    let server = resume_http_fixture().await;
    let root = fresh_vault_root("store-parked-cancel");
    let _catalog = install_deepseek_test_catalog();
    let daemon = CapturingVaultDaemon::start_refusing_scoped_reads(&root).await;
    let routing = Arc::new(TerminalRouting {
        reports: Default::default(),
        supported: true,
    });
    let executor = executor_with_capturing_vault(&root, &daemon)
        .await
        .with_provider_overrides(runtime_overrides(&server.url))
        .with_routing(Arc::new(RoutingClient::new(
            routing.clone(),
            Default::default(),
        )));
    assert!(executor
        .decide_auth("deepseek", None, true, Some(AuthMethod::ApiKey), None)
        .await
        .is_err());
    assert_eq!(
        daemon.scoped_reads().len(),
        1,
        "the fixture credential really is unavailable"
    );
    daemon.requests.lock().unwrap().clear();

    let mut session = store_session().await;
    let parts = broca_session_loop::parts::SharedParts::new(Box::new(
        broca_session_loop::parts::MemoryParts::default(),
    ));
    let mut req = drift_request(&root);
    req.model = broca_protocol::request::ModelHandle {
        provider_module_id: "deepseek".into(),
        model_id: "alias-model".into(),
    };
    req.context_limit = Some(8192);
    req.input = vec![broca_protocol::Message::new(
        broca_protocol::Role::User,
        vec![broca_protocol::ContentBlock::Text {
            text: "hello".into(),
        }],
    )];
    // Seed the existing run with the real store loop, but no live credential or model call.
    let provider = StubProvider::new(vec![vec![broca_protocol::NormalizedEvent::Control(
        broca_protocol::ProviderControl::Error {
            error: serde_json::from_value(serde_json::json!({
                "class": "auth", "message": "sign in again", "status": 401,
            }))
            .unwrap(),
            retries_used: 0,
        },
    )]]);
    let control = broca_core::run::RunControl {
        admitted_context_limit: req.context_limit,
        auth_selection: Some(
            serde_json::from_value(serde_json::json!({
                "auth_method": "apikey",
                "credential_id": "apikey:deepseek:main",
                "account_decision": {"path": "routed", "admission_id": "parked-admission"},
            }))
            .unwrap(),
        ),
        ..Default::default()
    };
    let admission = broca_session_loop::admit::admission(
        &mut req,
        &control,
        &provider,
        session.operations(),
        Some(1),
    )
    .unwrap();
    let (out, _events) = mpsc::channel(256);
    let now = || 1;
    let seams = store_seams(
        &provider,
        executor.plane.as_ref(),
        &req,
        &out,
        &control,
        None,
        None,
        &now,
        None,
        None,
        executor.max_same_account_wait,
    );
    let mut seed_parts = parts.clone();
    let paused = broca_session_loop::run(&mut session, &mut seed_parts, admission, &seams)
        .await
        .unwrap();
    assert_eq!(
        paused.paused,
        Some(broca_protocol::PauseReason::AuthRequired)
    );
    session
        .append(
            &[Record::CancelRequest(CancelRequest {
                run_id: req.run_id.0.clone(),
                at: CancelPoint::Now,
                reason: None,
            })],
            true,
        )
        .await
        .unwrap();
    let cancel = CancellationToken::new();
    cancel.cancel();
    // A second resume sees the durable end and must not report it again.
    for _ in 0..2 {
        let end = serve_store_run_with_control(
            &executor,
            &mut session,
            &parts,
            req.clone(),
            broca_module::executor::StoreRunMode::Resume,
            broca_core::run::RunControl {
                cancel: Some(cancel.clone()),
                ..Default::default()
            },
            None,
        )
        .await;
        let finished = end.result.expect("cancellation does not require admission");
        assert_eq!(finished.reason, RunFinishReason::Cancelled);
        assert!(finished.paused.is_none());
    }
    let records = session.open_log_records().await.unwrap();
    assert_eq!(
        records
            .iter()
            .filter(|(_, record)| matches!(record, Record::RunStart(_)))
            .count(),
        1
    );
    let ends: Vec<_> = records
        .iter()
        .filter_map(|(_, record)| match record {
            Record::RunEnd(end) => Some(end.reason),
            _ => None,
        })
        .collect();
    assert_eq!(ends, [RunFinishReason::Cancelled]);
    assert!(
        daemon.requests().is_empty(),
        "cancel must not ask the vault"
    );
    assert!(
        server.requests.lock().unwrap().is_empty(),
        "cancel must not call the provider"
    );
    daemon.assert_healthy();
    drop(executor);
    broca_test_support::wait_until("cancel end report drained", || async {
        if Arc::strong_count(&routing) == 1 {
            Ok(())
        } else {
            Err("report task still owns routing".into())
        }
    })
    .await;
    let reports = routing.reports.lock().unwrap();
    assert_eq!(
        reports.len(),
        1,
        "expected one routing release: {reports:?}"
    );
    assert_eq!(reports[0]["kind"], "run_finished");
    assert_eq!(reports[0]["admission_id"], "parked-admission");
    assert_eq!(reports[0]["run_id"], req.run_id.0);
    assert_eq!(reports[0]["terminal_reason"], "cancelled");
    drop(daemon);
    let _ = std::fs::remove_dir_all(root);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_store_run_starts_paused_for_sign_in_and_resumes_after_vault_repair() {
    use broca_session_loop::writer::Writer as _;
    use broca_session_store::record::Record;
    let server = resume_http_fixture().await;
    let root = fresh_vault_root("store-sign-in");
    let _catalog = install_deepseek_test_catalog();
    let daemon =
        CapturingVaultDaemon::start_handling_reports(&root, ReportScript::NeedsReauth).await;
    daemon.record.lock().unwrap().reported = true;
    let executor = executor_with_capturing_vault(&root, &daemon)
        .await
        .with_provider_overrides(runtime_overrides(&server.url));
    let mut session = store_session().await;
    let parts = broca_session_loop::parts::SharedParts::new(Box::new(
        broca_session_loop::parts::MemoryParts::default(),
    ));
    let mut req = drift_request(&root);
    req.model = broca_protocol::request::ModelHandle {
        provider_module_id: "deepseek".into(),
        model_id: "alias-model".into(),
    };
    req.context_limit = Some(8192);
    req.input = vec![broca_protocol::Message::new(
        broca_protocol::Role::User,
        vec![broca_protocol::ContentBlock::Text {
            text: "hello".into(),
        }],
    )];
    let paused = serve_store_run(
        &executor,
        &mut session,
        &parts,
        req.clone(),
        broca_module::executor::StoreRunMode::Fresh,
    )
    .await
    .result
    .unwrap();
    assert_eq!(
        paused.paused,
        Some(broca_protocol::PauseReason::AuthRequired)
    );
    assert!(
        server.requests.lock().unwrap().is_empty(),
        "no provider call before sign-in"
    );
    let records = session.open_log_records().await.unwrap();
    let start = records
        .iter()
        .position(|(_, record)| matches!(record, Record::RunStart(_)))
        .unwrap();
    let pause = records
        .iter()
        .position(|(_, record)| matches!(record, Record::Pause(_)))
        .unwrap();
    assert!(start < pause);
    assert!(!records
        .iter()
        .any(|(_, record)| matches!(record, Record::StepStart(_) | Record::RunEnd(_))));
    let selection = broca_session_loop::run::admission_of_start(
        session
            .operations()
            .run
            .as_ref()
            .unwrap()
            .start
            .as_ref()
            .unwrap(),
        &parts,
    )
    .unwrap()
    .auth_selection
    .unwrap();
    daemon.record.lock().unwrap().reported = false;
    let finished = serve_store_run(
        &executor,
        &mut session,
        &parts,
        req,
        broca_module::executor::StoreRunMode::Resume,
    )
    .await
    .result
    .unwrap();
    assert!(finished.paused.is_none());
    assert_eq!(finished.reason, RunFinishReason::Completed);
    let records = session.open_log_records().await.unwrap();
    assert_eq!(
        records
            .iter()
            .filter(|(_, record)| matches!(record, Record::RunStart(_)))
            .count(),
        1
    );
    assert!(!records
        .iter()
        .any(|(_, record)| matches!(record, Record::AuthRefrozen(_))));
    assert_eq!(
        broca_session_loop::run::admission_of_start(
            session
                .operations()
                .run
                .as_ref()
                .unwrap()
                .start
                .as_ref()
                .unwrap(),
            &parts
        )
        .unwrap()
        .auth_selection,
        Some(selection)
    );
    assert_eq!(server.requests.lock().unwrap().len(), 1);
    daemon.assert_healthy();
    drop(executor);
    drop(daemon);
    let _ = std::fs::remove_dir_all(root);
}

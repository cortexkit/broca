use super::*;
use broca_module::executor::StoreRunError;
use broca_session_store::record::{QueueEnd, QueuedSend, Retraction};

const SOURCE: &str = "claude-opus-5-5";
const FALLBACK: &str = "claude-opus-4-8";
const REFUSAL: &str = concat!(
    "data: {\"type\":\"message_start\",\"message\":{\"id\":\"refused\",\"role\":\"assistant\",\"content\":[],\"usage\":{\"input_tokens\":5}}}\n\n",
    "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"refusal\",\"stop_details\":{\"type\":\"refusal\",\"category\":\"bio\"}},\"usage\":{\"output_tokens\":1}}\n\n",
    "data: {\"type\":\"message_stop\"}\n\n",
);

#[tokio::test]
async fn selected_turn_policy_refusal_never_sends_to_the_client_fallback() {
    let _catalog = install_fallback_catalog();
    let root = fresh_vault_root("selected-turn-policy-refusal");
    let vault = CapturingVaultDaemon::start(&root).await;
    for selected in [false, true] {
        // The first HTTP request is refused in both runs. If a second request comes through,
        // answer normally so the executor can settle and we can count all attempted models.
        let refuse_first = AtomicBool::new(true);
        let server = resume_http_fixture_with_response(move |_| {
            refuse_first
                .swap(false, Ordering::SeqCst)
                .then(|| (200, REFUSAL.into()))
        })
        .await;
        let executor = executor_with_capturing_vault(&root, &vault)
            .await
            .with_provider_overrides(runtime_overrides(&server.url))
            .with_claude_code_install_id(Some("install".into()))
            .with_anthropic_fallbacks(AnthropicFallbackConfig {
                mode: RefusalFallbackMode::Client,
            });
        let parts = broca_session_loop::parts::SharedParts::new(Box::new(
            broca_session_loop::parts::MemoryParts::default(),
        ));
        let mut session = store_session().await;
        let mut req = submit_request(&root);
        req.structured_output = None;
        req.send_id = Some("retry".into());
        let submission = format!("sub-{}", req.run_id.0);
        req.submission_id = Some(broca_protocol::SubmissionId(submission.clone()));
        let pending = QueuedSend {
            replaces_send_id: selected.then(|| "old-send".into()),
            refuse_spend_limit: None,
            wait_for_account: None,
            media: Vec::new(),
            named_speaker: None,
            kept_notice: None,
            message_marks: None,
            submission_id: submission.clone(),
            send_id: req.send_id.clone(),
            input: req.input.clone(),
            setup: Vec::new(),
            written_at_ms: None,
            ts_ms: None,
            request: Some(json!({"model": req.model, "service_tier_level": null}).into()),
            receipt: None,
            delivery: Some(if selected { "selected_turn" } else { "queue" }.into()),
        };
        let original = QueuedSend {
            submission_id: "sub-original".into(),
            send_id: Some("old-send".into()),
            replaces_send_id: None,
            delivery: Some("queue".into()),
            ..pending.clone()
        };
        // Start at the executor boundary, after admission proved the predecessor undelivered
        // and durably queued the replacement. The executor reads the real pending marker.
        session
            .append(
                &[
                    Record::QueuedSend(original),
                    Record::Retraction(Retraction {
                        submission_id: "sub-original".into(),
                        failure: None,
                        ended: Some(QueueEnd {
                            reason: json!({"kind":"start_refused"}),
                            at_ms: 1,
                        }),
                    }),
                    Record::QueuedSend(pending),
                ],
                true,
            )
            .await
            .unwrap();
        assert_eq!(
            session.operations.is_pending_selected_turn(&submission),
            selected
        );
        let end = serve_store_run(&executor, &mut session, &parts, req, StoreRunMode::Fresh).await;
        assert!(
            end.result.is_ok(),
            "run never settled: {:?}",
            end.result.err()
        );
        let records = session.open_log_records().await.unwrap();
        assert!(records
            .iter()
            .any(|(_, record)| matches!(record, Record::RunEnd(_))));
        let requests = server.requests.lock().unwrap();
        let models: Vec<_> = requests
            .iter()
            .map(|request| {
                let body: serde_json::Value = serde_json::from_slice(&request.body).unwrap();
                body["model"]
                    .as_str()
                    .expect("model sent to stand-in")
                    .to_owned()
            })
            .collect();
        let expected = if selected {
            &[SOURCE][..]
        } else {
            &[SOURCE, FALLBACK][..]
        };
        assert_eq!(models, expected, "selected_turn={selected}");
    }
    vault.assert_healthy();
    drop(vault);
    std::fs::remove_dir_all(&root).unwrap();
}

#[tokio::test]
async fn decision_accounts_only_claude_refusal_fallback_uses_the_admitted_sign_in() {
    let _catalog = install_fallback_catalog();
    let root = fresh_vault_root("decided-claude-fallback");
    let vault = CapturingVaultDaemon::start_expiring(
        &root,
        ExpiryScript {
            account_id: Some("claude-account"),
            ..Default::default()
        },
    )
    .await;
    for matches_decision in [false, true] {
        let refuse_first = AtomicBool::new(true);
        let server = resume_http_fixture_with_response(move |_| {
            refuse_first
                .swap(false, Ordering::SeqCst)
                .then(|| (200, REFUSAL.into()))
        })
        .await;
        let mut req = submit_request(&root);
        req.structured_output = None;
        req.route_decision_id = Some("caller-decision".into());
        let router = Arc::new(AnswersAdmission {
            reply: Ok(json!({"result": {
                "admission": {"id": req.run_id.0, "state": "admitted"},
                "account": {"provider": "anthropic", "account_id": "claude-account", "credential_id": "oauth:anthropic", "method": "oauth"},
                "reason": {"decision_id": if matches_decision { "caller-decision" } else { "foreign-decision" }},
                "pin": {"admission_valid_until_ms": u64::MAX, "lease_valid_until_ms": 1},
            }})),
            asked: Default::default(),
            tierless: false,
            params: Default::default(),
        });
        let executor = executor_with_capturing_vault(&root, &vault)
            .await
            .with_routing(Arc::new(
                broca_module_serve::account_routing::RoutingClient::new(router, Default::default()),
            ))
            .with_provider_overrides(runtime_overrides(&server.url))
            .with_claude_code_install_id(Some("install".into()))
            .with_anthropic_fallbacks(AnthropicFallbackConfig {
                mode: RefusalFallbackMode::Client,
            });
        executor.vault.as_ref().unwrap().listing.store(serde_json::from_value(json!({
            "credentials": [{"id":"oauth:anthropic", "type":"oauth", "auth_method":"oauth", "provider_ids":["anthropic"],
                "account_id":"claude-account", "categories":["anthropic"], "serves":["anthropic"],
                "state":"active", "record_version":1, "operations":["read"]}],
            "grants":1, "grant_tuples":[], "view":"claude-fallback",
        })).unwrap());
        let mut session = store_session().await;
        let parts = broca_session_loop::parts::SharedParts::new(Box::new(
            broca_session_loop::parts::MemoryParts::default(),
        ));
        let end = serve_store_run_with_control(
            &executor,
            &mut session,
            &parts,
            req,
            StoreRunMode::Fresh,
            Default::default(),
            Some(broca_protocol::AuthRequest {
                method: "oauth".into(),
                account: None,
                pool: None,
                credential_id: None,
            }),
        )
        .await;
        let requests = server.requests.lock().unwrap();
        if matches_decision {
            assert_eq!(end.result.unwrap().reason, RunFinishReason::Completed);
            assert_eq!(requests.len(), 2);
            for (request, model) in requests.iter().zip([SOURCE, FALLBACK]) {
                let body: serde_json::Value = serde_json::from_slice(&request.body).unwrap();
                assert_eq!(body["model"], model);
                assert!(request.headers.contains(&stand_in_token(1)));
            }
        } else {
            assert!(matches!(
                end.result,
                Err(StoreRunError::Admission(RunError::RoutingUnavailable(_)))
            ));
            assert!(requests.is_empty());
        }
    }
    vault.assert_healthy();
}

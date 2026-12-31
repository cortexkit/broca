use super::*;
use broca_core::refusal_fallback::RefusalFallbackMode;
use broca_module::executor::StoreRunMode;
use broca_module_serve::config::AnthropicFallbackConfig;
use broca_session_store::record::Record;
use serde_json::json;
use std::sync::atomic::{AtomicBool, Ordering};

mod selected_refusal;

const SUBMIT_REPLY: &str = concat!(
    "data: {\"type\":\"message_start\",\"message\":{\"id\":\"resume\",\"role\":\"assistant\",\"content\":[],\"usage\":{\"input_tokens\":1}}}\n\n",
    "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"tool_use\",\"id\":\"toolu_resume\",\"name\":\"submit_result\",\"input\":{}}}\n\n",
    "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"{\\\"answer\\\": \\\"done\\\"}\"}}\n\n",
    "data: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
    "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"tool_use\"},\"usage\":{\"output_tokens\":1}}\n\n",
    "data: {\"type\":\"message_stop\"}\n\n",
);

fn install_fallback_catalog() -> TestCatalog {
    let row = json!({
        "server_side_fallback": true,
        "tool_call": true,
        "structured_output": true,
        "reasoning": true,
        "reasoning_options": [{"type": "effort", "values": ["high"]}],
        "limit": {"context": 200_000, "output": 4096}
    });
    let catalog = broca_catalog::Catalog::from_json_str(
        &json!({"anthropic": {
            "npm": "@ai-sdk/anthropic",
            "api": "https://api.anthropic.com/v1",
            "models": {
                "claude-opus-5-5": row,
                "claude-opus-4-8": row,
                "claude-opus-5": row,
            }
        }})
        .to_string(),
        "{}",
    )
    .unwrap();
    let cache = Arc::new(broca_catalog::CatalogCache::empty());
    cache.install_parsed_for_test(&catalog, 0, broca_catalog::CatalogSource::Fusiform);
    install_catalog(cache)
}

impl CapturedResumeRequest {
    fn anthropic_beta(&self) -> Option<&str> {
        self.headers.lines().find_map(|line| {
            let (key, value) = line.split_once(':')?;
            key.eq_ignore_ascii_case("anthropic-beta")
                .then(|| value.trim())
        })
    }

    fn fallback_beta(&self) -> bool {
        self.anthropic_beta().is_some_and(|value| {
            value
                .split(',')
                .any(|beta| beta.trim() == "server-side-fallback-2026-07-01")
        })
    }

    fn assert_fallback_mode(&self, mode: RefusalFallbackMode) {
        let body: serde_json::Value = serde_json::from_slice(&self.body).unwrap();
        assert_eq!(self.fallback_beta(), mode != RefusalFallbackMode::Off);
        assert_eq!(
            body.get("fallbacks").and_then(serde_json::Value::as_str),
            (mode == RefusalFallbackMode::Server).then_some("default")
        );
    }
}

fn submit_request(root: &std::path::Path) -> broca_core::RunRequest {
    let mut req = drift_request(root);
    req.model = broca_protocol::ModelHandle::new("anthropic", "claude-opus-5-5");
    req.input = vec![broca_protocol::Message::new(
        broca_protocol::Role::User,
        vec![broca_protocol::ContentBlock::Text {
            text: "hello".into(),
        }],
    )];
    req.structured_output = Some(
        serde_json::from_value(json!({
            "mode": "submit_tool",
            "schema": {
                "type": "object", "properties": {"answer": {"type": "string"}},
                "required": ["answer"], "additionalProperties": false
            }
        }))
        .unwrap(),
    );
    req
}

fn resume_request(mut req: broca_core::RunRequest) -> broca_core::RunRequest {
    // The restart actor lets the provider recover these render choices from the recorded config.
    req.input.clear();
    req.structured_output = None;
    req.variant = None;
    req
}

#[tokio::test]
async fn restart_resume_keeps_the_pause_while_waiting_for_a_scoped_vault_read() {
    let _catalog = install_fallback_catalog();
    let root = fresh_vault_root("scoped-read-restart");
    let vault = CapturingVaultDaemon::start(&root).await;
    let server = resume_http_fixture_with_body(Some(SUBMIT_REPLY)).await;
    let req = submit_request(&root);
    let parts = broca_session_loop::parts::SharedParts::new(Box::new(
        broca_session_loop::parts::MemoryParts::default(),
    ));
    let mut original = store_session().await;
    let initial = executor_with_capturing_vault(&root, &vault)
        .await
        .with_provider_overrides(runtime_overrides(&server.url));
    let end = serve_store_run(
        &initial,
        &mut original,
        &parts,
        req.clone(),
        StoreRunMode::Fresh,
    )
    .await;
    assert_eq!(end.result.unwrap().reason, RunFinishReason::Completed);
    server.requests.lock().unwrap().clear();

    let mut prefix = Vec::new();
    for (_, record) in original.open_log_records().await.unwrap() {
        let started = matches!(record, Record::StepStart(_));
        prefix.push(record);
        if started {
            break;
        }
    }
    assert!(matches!(prefix.last(), Some(Record::StepStart(_))));
    let mut session = store_session().await;
    session.append(&prefix, true).await.unwrap();
    let req = resume_request(req);
    let end = serve_store_run(
        &initial,
        &mut session,
        &parts,
        req.clone(),
        StoreRunMode::Seal(broca_core::seal::SealCause::Shutdown),
    )
    .await;
    assert_eq!(end.result.unwrap().paused, Some(PauseReason::Restart));
    drop(initial);

    let resumed = tokio_util::sync::CancellationToken::new();
    let observed = resumed.clone();
    session.add_append_observer(Box::new(move |appended| {
        use broca_session_store::session::Appended;
        if let Appended::Records { records, .. } = appended {
            if records
                .iter()
                .any(|record| matches!(record, Record::Resumed(_)))
            {
                observed.cancel();
            }
        }
    }));

    let restarted = executor_with_capturing_vault(&root, &vault).await;
    let (arrived, release) = vault.hold_next_scoped_read();
    let run = serve_store_run(&restarted, &mut session, &parts, req, StoreRunMode::Resume);
    tokio::pin!(run);
    tokio::select! {
        result = arrived => result.expect("the vault saw the scoped read"),
        () = resumed.cancelled() => panic!("the restart pause cleared without a vault reply"),
        _ = &mut run => panic!("the run ended without a vault reply"),
    }
    assert!(futures::poll!(&mut run).is_pending());
    assert!(
        !resumed.is_cancelled(),
        "the restart pause is still recorded"
    );
    assert!(server.requests.lock().unwrap().is_empty());
    release.send(()).expect("the vault is waiting to reply");

    let end = run.await;
    assert_eq!(end.result.unwrap().reason, RunFinishReason::Completed);
    assert!(
        resumed.is_cancelled(),
        "the run recorded its resume after the reply"
    );
    assert_eq!(server.requests.lock().unwrap().len(), 1);
    vault.assert_healthy();
    drop(vault);
    std::fs::remove_dir_all(&root).unwrap();
}

#[tokio::test]
async fn restart_keeps_the_admitted_anthropic_fallback_mode() {
    use RefusalFallbackMode::{Client, Off, Server};
    let _catalog = install_fallback_catalog();
    let root = fresh_vault_root("fallback-mode-resume");
    let vault = CapturingVaultDaemon::start(&root).await;
    let server = resume_http_fixture_with_body(Some(SUBMIT_REPLY)).await;

    for (mode, next_mode) in [(Off, Client), (Client, Off), (Server, Off), (Off, Server)] {
        let req = submit_request(&root);
        let parts = broca_session_loop::parts::SharedParts::new(Box::new(
            broca_session_loop::parts::MemoryParts::default(),
        ));
        let mut session = store_session().await;
        let initial = executor_with_capturing_vault(&root, &vault)
            .await
            .with_provider_overrides(runtime_overrides(&server.url))
            .with_claude_code_install_id(Some("install".into()))
            .with_anthropic_fallbacks(AnthropicFallbackConfig { mode });
        let end = serve_store_run(
            &initial,
            &mut session,
            &parts,
            req.clone(),
            StoreRunMode::Fresh,
        )
        .await;
        assert_eq!(end.result.unwrap().reason, RunFinishReason::Completed);
        let first = server
            .requests
            .lock()
            .unwrap()
            .pop()
            .expect("initial request");
        first.assert_fallback_mode(mode);
        drop(initial);

        // Replay the durable prefix at the cut inside the first model call, before any answer.
        let mut prefix = Vec::new();
        for (_, record) in session.open_log_records().await.unwrap() {
            let started = matches!(record, Record::StepStart(_));
            prefix.push(record);
            if started {
                break;
            }
        }
        assert!(matches!(prefix.last(), Some(Record::StepStart(_))));
        let mut session = store_session().await;
        session.append(&prefix, true).await.unwrap();
        let restarted = executor_with_capturing_vault(&root, &vault)
            .await
            .with_provider_overrides(runtime_overrides(&server.url))
            .with_claude_code_install_id(Some("install".into()))
            .with_anthropic_fallbacks(AnthropicFallbackConfig { mode: next_mode });
        let end = serve_store_run(
            &restarted,
            &mut session,
            &parts,
            resume_request(req.clone()),
            StoreRunMode::Resume,
        )
        .await;
        assert_eq!(
            end.result.unwrap().reason,
            RunFinishReason::Completed,
            "{mode:?} → {next_mode:?}: {:?}",
            session.open_log_records().await.unwrap()
        );
        let resumed = server
            .requests
            .lock()
            .unwrap()
            .pop()
            .expect("resumed request");
        assert_eq!(resumed.body, first.body, "{mode:?} → {next_mode:?}");
        assert_eq!(
            resumed.anthropic_beta(),
            first.anthropic_beta(),
            "{mode:?} → {next_mode:?}"
        );

        let mut fresh = store_session().await;
        let end = serve_store_run(&restarted, &mut fresh, &parts, req, StoreRunMode::Fresh).await;
        assert_eq!(end.result.unwrap().reason, RunFinishReason::Completed);
        server
            .requests
            .lock()
            .unwrap()
            .pop()
            .expect("new run request")
            .assert_fallback_mode(next_mode);
    }
    vault.assert_healthy();
    drop(vault);
    std::fs::remove_dir_all(&root).unwrap();
}

#[tokio::test]
async fn restart_keeps_an_api_key_thinking_variant_after_a_grammar_refusal() {
    let _catalog = install_fallback_catalog();
    let root = fresh_vault_root("grammar-restart");
    let vault = CapturingVaultDaemon::start(&root).await;
    let grammar_refusal = Arc::new(AtomicBool::new(false));
    let server = resume_http_fixture_with_response({
        let grammar_refusal = Arc::clone(&grammar_refusal);
        move |_| {
            if grammar_refusal.swap(false, Ordering::SeqCst) {
                Some((400, json!({
                    "type": "error",
                    "error": {"type": "invalid_request_error", "message": "Compiled grammar is too large"}
                }).to_string()))
            } else {
                Some((200, SUBMIT_REPLY.into()))
            }
        }
    })
    .await;
    let executor = |mode| {
        let (root, vault, url) = (&root, &vault, &server.url);
        async move {
            executor_with_vault_addressing(
                root,
                vault,
                Duration::from_secs(2),
                listed_credentials([("apikey:anthropic", "apikey:anthropic")]),
                supervised_broca_identity(),
            )
            .await
            .with_provider_overrides(runtime_overrides(url))
            .with_anthropic_fallbacks(AnthropicFallbackConfig { mode })
        }
    };

    for variant in [None, Some("high")] {
        let mut req = submit_request(&root);
        req.variant = variant.map(str::to_owned);
        if variant.is_some() {
            // A different schema prevents the first run's refusal memo from downgrading this one
            // at admission; both runs must receive the compiler refusal during their step.
            req.structured_output.as_mut().unwrap().schema["properties"]["variant"] =
                json!({"type": "string"});
        }
        let parts = broca_session_loop::parts::SharedParts::new(Box::new(
            broca_session_loop::parts::MemoryParts::default(),
        ));
        let initial = executor(RefusalFallbackMode::Off).await;
        let mut session = store_session().await;
        grammar_refusal.store(true, Ordering::SeqCst);
        let end = serve_store_run_with_control(
            &initial,
            &mut session,
            &parts,
            req.clone(),
            StoreRunMode::Fresh,
            Default::default(),
            Some(broca_protocol::AuthRequest {
                method: "apikey".into(),
                account: None,
                pool: None,
                credential_id: None,
            }),
        )
        .await;
        assert_eq!(end.result.unwrap().reason, RunFinishReason::Completed);
        let mut captured = std::mem::take(&mut *server.requests.lock().unwrap()).into_iter();
        let strict = captured
            .next()
            .expect("the first request with the strict schema");
        let downgraded = captured.next().expect("the retry without a strict schema");
        assert!(captured.next().is_none());
        let strict_body: serde_json::Value = serde_json::from_slice(&strict.body).unwrap();
        let downgraded_body: serde_json::Value = serde_json::from_slice(&downgraded.body).unwrap();
        assert_eq!(strict_body["tools"][0]["strict"], true);
        assert!(downgraded_body["tools"][0].get("strict").is_none());
        assert_eq!(
            downgraded_body["thinking"]
                .get("type")
                .and_then(serde_json::Value::as_str),
            variant.map(|_| "adaptive")
        );

        // Cut the step after the grammar downgrade was durable, but before its answer was.
        let mut prefix = Vec::new();
        for (_, record) in session.open_log_records().await.unwrap() {
            let downgraded = matches!(record, Record::StructuredDowngraded(_));
            prefix.push(record);
            if downgraded {
                break;
            }
        }
        assert!(matches!(
            prefix.last(),
            Some(Record::StructuredDowngraded(_))
        ));
        let mut session = store_session().await;
        session.append(&prefix, true).await.unwrap();
        let pause = serve_store_run(
            &initial,
            &mut session,
            &parts,
            resume_request(req.clone()),
            StoreRunMode::Seal(broca_core::seal::SealCause::Shutdown),
        )
        .await;
        assert_eq!(pause.result.unwrap().paused, Some(PauseReason::Restart));
        drop(initial);
        let restarted = executor(RefusalFallbackMode::Client).await;
        let end = serve_store_run(
            &restarted,
            &mut session,
            &parts,
            resume_request(req),
            StoreRunMode::Resume,
        )
        .await;
        let finished = end.result.unwrap();
        let error_code = session
            .open_log_records()
            .await
            .unwrap()
            .into_iter()
            .find_map(|(_, record)| {
                let Record::RunEnd(end) = record else {
                    return None;
                };
                end.error
                    .and_then(|error| error.parse().get("provider_code").cloned())
            });
        assert_eq!(
            finished.reason,
            RunFinishReason::Completed,
            "{variant:?}: {error_code:?}"
        );
        let resumed = server
            .requests
            .lock()
            .unwrap()
            .pop()
            .expect("resumed request");
        assert_eq!(resumed.body, downgraded.body, "{variant:?}");
        assert_eq!(
            resumed.anthropic_beta(),
            downgraded.anthropic_beta(),
            "{variant:?}"
        );
        resumed.assert_fallback_mode(RefusalFallbackMode::Off);
    }
    vault.assert_healthy();
    drop(vault);
    std::fs::remove_dir_all(&root).unwrap();
}

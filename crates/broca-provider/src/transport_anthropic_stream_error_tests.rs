use super::*;
use cortexkit_anthropic_policy::ANTHROPIC_CREDIT_BALANCE_MESSAGE;

async fn assert_anthropic_stream_error(message: &str, expected_code: &str) {
    let error = serde_json::json!({
        "type": "error",
        "error": {"type": "invalid_request_error", "message": message},
    });
    let body = format!(
        "{}event: error\ndata: {error}\n\n",
        r#"event: message_start
data: {"type":"message_start","message":{"id":"msg_1","usage":{"input_tokens":5,"output_tokens":0}}}

event: content_block_start
data: {"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}

event: content_block_delta
data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"partial answer"}}

"#,
    );
    let server = ScriptedServer::start(vec![ScriptResponse::Http {
        status: 200,
        headers: vec![("content-type", "text/event-stream")],
        body: Box::leak(body.into_boxed_str()).as_bytes(),
    }])
    .await;
    let mut frozen = frozen_config_for_family(WireFamilyId::AnthropicMessages, "model");
    frozen.base_url = Some(server.url.clone());
    let provider = LiveProvider::new(AnthropicMessages, frozen, AuthHandle::None);
    let mut rx = provider.start_step(
        StepId(1),
        Arc::new(CallOptions::new(Vec::new())),
        CancellationToken::new(),
        None,
    );
    let mut events = Vec::new();
    while let Some(event) = rx.recv().await {
        events.push(event);
    }

    assert!(events
        .iter()
        .take_while(|event| !matches!(event, NormalizedEvent::Control(ProviderControl::Error { .. })))
        .any(|event| matches!(event,
            NormalizedEvent::Display(DisplayEvent::TextDelta { delta, .. }) if delta == "partial answer"
        )));
    let error = terminal_error(&events);
    assert_eq!(error.class, ErrorClass::Permanent);
    assert_eq!(error.provider_code.as_deref(), Some(expected_code));
    assert_eq!(error.message, message);
    assert_eq!(error.status, None);
    assert_eq!(server.request_bodies().len(), 1);
}

#[tokio::test]
async fn anthropic_stream_credit_balance_refusal_is_billing_exhausted() {
    assert_anthropic_stream_error(ANTHROPIC_CREDIT_BALANCE_MESSAGE, BILLING_EXHAUSTED).await;
}

#[tokio::test]
async fn anthropic_stream_credit_balance_near_match_stays_invalid_request_error() {
    assert_anthropic_stream_error(
        &format!("{ANTHROPIC_CREDIT_BALANCE_MESSAGE} "),
        "invalid_request_error",
    )
    .await;
}

/// An Anthropic `error` event inside a 200 SSE stream must leave one WARN with the same
/// typed fields the websocket failure line carries, and never the provider's message text.
#[tokio::test]
async fn anthropic_stream_error_logs_sse_warning_without_message_text() {
    const MESSAGE_MARKER: &str = "PRIVATE-SSE-MESSAGE-UNIQUE-9f3a";
    const CODE: &str = "invalid_request_error";
    let error = serde_json::json!({
        "type": "error",
        "error": {"type": CODE, "message": MESSAGE_MARKER},
    });
    let body = format!(
        "{}event: error\ndata: {error}\n\n",
        r#"event: message_start
data: {"type":"message_start","message":{"id":"msg_1","usage":{"input_tokens":5,"output_tokens":0}}}

event: content_block_start
data: {"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}

event: content_block_delta
data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"partial answer"}}

"#,
    );
    let server = ScriptedServer::start(vec![ScriptResponse::Http {
        status: 200,
        headers: vec![("content-type", "text/event-stream")],
        body: Box::leak(body.into_boxed_str()).as_bytes(),
    }])
    .await;
    let mut frozen = frozen_config_for_family(WireFamilyId::AnthropicMessages, "model");
    frozen.base_url = Some(server.url.clone());
    let request: PreparedHttpRequest = AnthropicMessages
        .endpoint(&frozen, &AuthHandle::None, Vec::new())
        .into();
    let normalizer = AnthropicMessages.normalizer(&frozen, StepId(1));
    let (tx, _rx) = mpsc::channel(32);
    let mut trace = AttemptTrace::default();
    let clock = Clock::default();
    crate::tls::install_crypto_provider();
    let failure = drive_attempt(
        &reqwest::Client::new().into(),
        &request,
        &clock,
        normalizer,
        &tx,
        Duration::from_secs(2),
        &mut trace,
    )
    .await
    .expect_err("the in-stream error event must fail the attempt");
    assert_eq!(failure.outcome, AttemptOutcome::ProviderError);
    assert_eq!(failure.error.provider_code.as_deref(), Some(CODE));
    assert!(
        failure.error.message.contains(MESSAGE_MARKER),
        "the failure keeps the provider text; the log must not"
    );
    let response_bytes = trace.response_len;
    assert!(response_bytes > 0, "the trace records the streamed bytes");
    let (_, logs) = broca_test_support::capture_logs(async {
        super::super::warn_attempt_retry(
            &failure,
            &trace,
            "not_retryable",
            "test_standalone",
        );
    })
    .await;
    let warning = logs
        .iter()
        .find(|log| log.message() == "model sse attempt failed")
        .expect("one WARN for the failed SSE attempt");
    assert_eq!(warning.target, "provider");
    assert_eq!(warning.fields["outcome"], "ProviderError");
    assert_eq!(warning.fields["class"], "Permanent");
    assert_eq!(warning.fields["provider_code"], CODE);
    assert_eq!(warning.fields["transport"], "sse");
    assert!(
        warning.fields["elapsed_ms"].parse::<u64>().is_ok()
            || warning.fields["elapsed_ms"] == "unknown",
        "elapsed time is measured or explicitly unknown: {warning:?}"
    );
    assert_eq!(
        warning.fields["response_bytes"].parse::<usize>().unwrap(),
        response_bytes as usize,
    );
    let rendered = format!("{logs:?}");
    assert!(
        !rendered.contains(MESSAGE_MARKER),
        "the provider message text must never enter the log: {rendered:?}"
    );
}

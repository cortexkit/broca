use super::*;
use broca_protocol::LogicalServiceTier::{self, Spot, Ultrafast};

const TIER_UNAVAILABLE: &str = crate::service_tier::SERVICE_TIER_UNAVAILABLE;

#[tokio::test]
async fn tier_observation_is_isolated_across_http_retries() {
    let server = ScriptedServer::start(vec![
        ScriptResponse::Http {
            status: 503,
            headers: vec![],
            body: br#"{"error":{"message":"retry"},"service_tier":"Failed-Tier","speed":"Failed-Speed"}"#,
        },
        ScriptResponse::Http {
            status: 503,
            headers: vec![],
            body: br#"{"error":{"message":"retry"}}"#,
        },
        ScriptResponse::Http {
            status: 200,
            headers: vec![("content-type", "text/event-stream")],
            body: concat!(
                r#"data: {"id":"synthetic","service_tier":"Final-Tier","#,
                r#""choices":[{"index":0,"delta":{"content":"ok"},"finish_reason":"stop"}]}"#,
                "\n\ndata: [DONE]\n\n",
            )
            .as_bytes(),
        },
    ])
    .await;
    let mut frozen = openai_chat_frozen_config("test-model");
    frozen.base_url = Some(server.url.clone());
    frozen.service_tier = Some("priority".into());
    let mut provider = LiveProvider::new(OpenAiChat, frozen, AuthHandle::None);
    use_virtual_retry_waits(&mut provider);

    let events = collect_step_events(&provider, CancellationToken::new(), None).await;
    let attempts = attempt_records(&events);
    assert_eq!(attempts.len(), 3, "{events:?}");
    assert_eq!(attempts[0].outcome, AttemptOutcome::HttpError);
    let failed = attempts[0].tier_observation.as_deref().unwrap();
    assert_eq!(failed.service_tier_used.as_deref(), Some("Failed-Tier"));
    assert_eq!(failed.speed_used.as_deref(), Some("Failed-Speed"));
    assert_eq!(attempts[1].outcome, AttemptOutcome::HttpError);
    assert_eq!(attempts[1].tier_observation, None);
    assert_eq!(attempts[2].outcome, AttemptOutcome::Complete);
    let completed = attempts[2].tier_observation.as_deref().unwrap();
    assert_eq!(completed.service_tier_used.as_deref(), Some("Final-Tier"));
    assert_eq!(completed.speed_used, None);
    for body in server.request_bodies() {
        let sent: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(sent["service_tier"], "priority");
    }
}

async fn refused(
    level: LogicalServiceTier,
    body: &'static [u8],
    logical: bool,
) -> (ProviderError, Vec<u8>) {
    let server = ScriptedServer::start(vec![ScriptResponse::Http {
        status: 403,
        headers: vec![],
        body,
    }])
    .await;
    let mut frozen = openai_chat_frozen_config("base-model");
    frozen.base_url = Some(server.url.clone());
    frozen.service_tier_requested = logical.then_some(level);
    frozen.service_tier_applied = logical.then_some(level);
    if level == Spot {
        frozen.wire_mode = Some("spot".into());
        frozen.wire_model_id = "router/spot-model".into();
    } else {
        frozen.service_tier = Some("ultrafast".into());
    }
    assert!(frozen.service_tier_request.is_none());
    let provider = LiveProvider::new(OpenAiChat, frozen, AuthHandle::None);
    let events = collect_step_events(&provider, CancellationToken::new(), None).await;
    let mut bodies = server.request_bodies();
    assert_eq!(bodies.len(), 1);
    (terminal_error(&events).clone(), bodies.pop().unwrap())
}

#[tokio::test]
async fn frozen_tier_refusal_needs_no_legacy_marker() {
    for (level, body) in [
        (Spot, br#"{"error":{"message":"No access to model 'router/spot-model'","param":"model","code":"model_not_found"}}"#.as_slice()),
        (Ultrafast, br#"{"error":{"message":"Ultrafast is not available for this account","param":"service_tier"}}"#.as_slice()),
    ] {
        let (error, body_sent) = refused(level, body, true).await;
        assert_eq!(error.provider_code.as_deref(), Some(TIER_UNAVAILABLE));
        assert_eq!(error.class, ErrorClass::Permanent);
        assert!(error.message.contains(level.as_str()));
        let (legacy, legacy_body) = refused(level, body, false).await;
        assert_ne!(legacy.provider_code.as_deref(), Some(TIER_UNAVAILABLE));
        assert_eq!(body_sent, legacy_body);
        let sent: Value = serde_json::from_slice(&body_sent).unwrap();
        if level == Spot {
            assert_eq!(sent["model"], "router/spot-model");
            assert!(sent.get("service_tier").is_none());
        } else {
            assert_eq!(sent["service_tier"], "ultrafast");
        }
        for logical in [false, true] {
            let (auth, _) = refused(level, br#"{"error":{"message":"Incorrect API key","code":"invalid_api_key"}}"#, logical).await;
            assert_eq!(auth.provider_code.as_deref(), Some("invalid_api_key"));
            assert_eq!(auth.class, ErrorClass::Auth);
        }
    }
    let (different_model, _) = refused(Spot, br#"{"error":{"message":"No access to model 'router/spot-model-extra'","param":"model","code":"model_not_found"}}"#, true).await;
    assert_eq!(
        different_model.provider_code.as_deref(),
        Some("model_not_found")
    );
}

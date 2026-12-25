//! Routing a step to the episode's client-side refusal-fallback model: what the provider renders
//! and sends on each route, what it records, and what it leaves alone.

use super::*;
use crate::families::{anthropic_frozen_config, AnthropicMessages};
use crate::wire::{ClaudeCodePersona, RefusalFallbackConfig};
use broca_core::refusal_fallback::StepRoute;
use broca_protocol::request::ModelHandle;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const SOURCE: &str = "claude-opus-5-5";
const FALLBACK: &str = "claude-opus-4-8";

#[tokio::test]
async fn source_warm_disables_server_fallback_without_changing_cached_prefix() {
    use broca_protocol::{ContentBlock, Message, Role};
    for enabled in [false, true] {
        let mut frozen = anthropic_frozen_config(SOURCE);
        frozen.variant = Some(crate::variant::FrozenVariant {
            name: "none".into(),
            request: crate::variant::VariantRequest::Anthropic {
                thinking: None,
                effort: None,
            },
        });
        frozen.server_side_fallback = enabled;
        frozen.renderer_version = crate::families::anthropic_renderer_version(enabled);
        let opts = CallOptions::new(vec![Message::new(
            Role::User,
            vec![ContentBlock::Text {
                text: "keep this prefix".into(),
            }],
        )]);
        let base = AnthropicMessages.render(&frozen, &opts);
        // A credential whose record lists Anthropic's host, as a real vault login does.
        let provider = LiveProvider::new(
            AnthropicMessages,
            frozen.clone(),
            AuthHandle::Bearer("token".into()),
        )
        .with_credential_hosts(crate::credential_hosts::CredentialHosts::from_record(Some(
            &["api.anthropic.com".to_owned()],
        )));
        let (warm, _) = provider.prepare_warm_request(&base, None).unwrap();
        let base_fields: std::collections::BTreeMap<String, Box<serde_json::value::RawValue>> =
            serde_json::from_slice(&base).unwrap();
        let warm_fields: std::collections::BTreeMap<String, Box<serde_json::value::RawValue>> =
            serde_json::from_slice(&warm.body).unwrap();
        assert_eq!(base_fields.contains_key("fallbacks"), enabled);
        assert!(!warm_fields.contains_key("fallbacks"));
        assert!(!warm
            .headers
            .iter()
            .any(|(name, value)| name.eq_ignore_ascii_case("anthropic-beta")
                && value.contains("server-side-fallback")));
        for key in ["messages", "system", "tools"] {
            assert_eq!(
                base_fields.get(key).map(|v| v.get().as_bytes()),
                warm_fields.get(key).map(|v| v.get().as_bytes()),
                "{key}, enabled={enabled}"
            );
        }
        if !enabled {
            let mut expected: serde_json::Value = serde_json::from_slice(&base).unwrap();
            expected["max_tokens"] = serde_json::json!(0);
            expected.as_object_mut().unwrap().remove("stream");
            assert_eq!(warm.body, broca_protocol::canonical_json_bytes(&expected));
            assert_eq!(
                warm.headers,
                AnthropicMessages
                    .endpoint(&frozen, &AuthHandle::Bearer("token".into()), Vec::new())
                    .headers
            );
        }
    }
}

fn persona() -> ClaudeCodePersona {
    ClaudeCodePersona {
        version: ClaudeCodePersona::CURRENT_VERSION.to_string(),
        device_id: "d".repeat(64),
        account_uuid: Some("account".into()),
        session_id: "00000000-0000-4000-8000-000000000001".into(),
        prompt_id: Some("00000000-0000-4000-8000-000000000002".into()),
        cc_version_suffix: None,
        prompt_ordinal: Some(1),
    }
}

fn anthropic_oauth(
    model: &str,
    max_output_tokens: u32,
    base_url: Option<&str>,
) -> FrozenRenderConfig {
    let mut frozen = anthropic_frozen_config(model);
    frozen.max_output_tokens = max_output_tokens;
    frozen.claude_code_persona = Some(persona());
    frozen.base_url = base_url.map(str::to_owned);
    frozen
}

/// A source config for `SOURCE` that froze `FALLBACK` as its refusal fallback.
fn source_with_fallback(base_url: Option<&str>) -> (FrozenRenderConfig, FrozenRenderConfig) {
    let fallback = anthropic_oauth(FALLBACK, 1_000, base_url);
    let mut source = anthropic_oauth(SOURCE, 2_000, base_url);
    source.refusal_fallback = Some(Box::new(RefusalFallbackConfig {
        model: ModelHandle::new("anthropic", FALLBACK),
        context_limit: Some(200_000),
        frozen: fallback.clone(),
    }));
    (source, fallback)
}

fn options() -> CallOptions {
    CallOptions::new(vec![broca_protocol::Message::new(
        broca_protocol::Role::User,
        vec![broca_protocol::ContentBlock::Text {
            text: "hello".into(),
        }],
    )])
}

fn body(bytes: &[u8]) -> Value {
    serde_json::from_slice(bytes).expect("rendered body is JSON")
}

#[tokio::test]
async fn drafting_names_the_selected_fallback_even_without_a_target_in_the_options() {
    let (source, _) = source_with_fallback(None);
    let provider = LiveProvider::new(AnthropicMessages, source, AuthHandle::None);
    let opts = Arc::new(options());
    assert!(opts.target_model.is_none());
    provider.set_step_route(StepRoute::Fallback);
    let draft = provider.draft_request_shape(&opts).await.unwrap();
    assert_eq!(
        draft.routed_model,
        Some(ModelHandle::new("anthropic", FALLBACK))
    );
}

#[test]
fn the_fallback_route_renders_the_fallback_models_request_and_nothing_else_moves() {
    let (source, fallback) = source_with_fallback(None);
    let provider = LiveProvider::new(AnthropicMessages, source.clone(), AuthHandle::None);
    let opts = options();
    let blob = provider.render_config_blob();
    let version = provider.renderer_version();
    let source_bytes = provider.render_request(&opts);
    assert_eq!(body(&source_bytes)["model"], SOURCE);
    assert_eq!(
        provider.refusal_fallback_model(),
        Some(ModelHandle::new("anthropic", FALLBACK))
    );
    assert_eq!(provider.refusal_fallback_context_limit(), Some(200_000));

    provider.set_step_route(StepRoute::Fallback);
    let fallback_bytes = provider.render_request(&opts);
    assert_eq!(fallback_bytes, AnthropicMessages.render(&fallback, &opts));
    let rendered = body(&fallback_bytes);
    assert_eq!(rendered["model"], FALLBACK);
    assert_eq!(
        rendered["max_tokens"], 1_000,
        "the fallback's own output cap"
    );
    // The recorded config, its version and the resume checks describe the source episode on
    // either route.
    assert_eq!(provider.render_config_blob(), blob);
    assert_eq!(provider.renderer_version(), version);
    assert!(provider.reproduces_renderer_version(version));
    assert_eq!(
        blob["refusal_fallback"]["frozen"]["wire_model_id"],
        FALLBACK
    );

    provider.set_step_route(StepRoute::Source);
    assert_eq!(provider.render_request(&opts), source_bytes);
}

#[test]
fn output_limits_follow_the_model_selected_for_the_step() {
    let (source, fallback) = source_with_fallback(None);
    let provider = LiveProvider::new(AnthropicMessages, source.clone(), AuthHandle::None);
    assert_eq!(provider.output_limits().unwrap().max, 2_000);
    provider.set_step_route(StepRoute::Fallback);
    assert_eq!(provider.output_limits(), fallback.output_limits());
    assert_eq!(provider.output_limits().unwrap().max, 1_000);
    assert_eq!(provider.output_limits().unwrap().floor, 1_000);
    provider.set_step_route(StepRoute::Source);
    assert_eq!(provider.output_limits(), source.output_limits());
}

#[test]
fn a_provider_without_a_fallback_ignores_the_route() {
    let source = anthropic_oauth(SOURCE, 2_000, None);
    let provider = LiveProvider::new(AnthropicMessages, source.clone(), AuthHandle::None);
    let opts = options();
    let blob = provider.render_config_blob();
    let bytes = provider.render_request(&opts);
    assert_eq!(provider.refusal_fallback_model(), None);
    assert!(blob.get("refusal_fallback").is_none());
    provider.set_step_route(StepRoute::Fallback);
    assert_eq!(provider.render_request(&opts), bytes);
    assert_eq!(provider.render_config_blob(), blob);
}

const ANSWER: &[u8] = b"event: message_start\n\
data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_1\",\"type\":\"message\",\"role\":\"assistant\",\"content\":[],\"usage\":{\"input_tokens\":10,\"output_tokens\":1}}}\n\n\
event: content_block_start\n\
data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n\
event: content_block_delta\n\
data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"ok\"}}\n\n\
event: content_block_stop\n\
data: {\"type\":\"content_block_stop\",\"index\":0}\n\n\
event: message_delta\n\
data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":2}}\n\n\
event: message_stop\n\
data: {\"type\":\"message_stop\"}\n\n";

/// Serve one request with [`ANSWER`], returning its header block and body.
async fn serve_one(listener: tokio::net::TcpListener) -> (String, Vec<u8>) {
    let (mut socket, _) = listener.accept().await.unwrap();
    let mut request = Vec::new();
    let mut chunk = [0u8; 4096];
    let header_end = loop {
        let read = socket.read(&mut chunk).await.unwrap();
        assert_ne!(read, 0, "client disconnected before the request headers");
        request.extend_from_slice(&chunk[..read]);
        if let Some(index) = request.windows(4).position(|window| window == b"\r\n\r\n") {
            break index + 4;
        }
    };
    let head = String::from_utf8_lossy(&request[..header_end]).into_owned();
    let length = head
        .lines()
        .find_map(|line| {
            let (name, value) = line.split_once(':')?;
            name.eq_ignore_ascii_case("content-length")
                .then(|| value.trim().parse::<usize>().unwrap())
        })
        .unwrap_or(0);
    while request.len() < header_end + length {
        let read = socket.read(&mut chunk).await.unwrap();
        assert_ne!(read, 0, "client disconnected before the request body");
        request.extend_from_slice(&chunk[..read]);
    }
    let response = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        ANSWER.len()
    );
    socket.write_all(response.as_bytes()).await.unwrap();
    socket.write_all(ANSWER).await.unwrap();
    socket.flush().await.unwrap();
    (head, request[header_end..header_end + length].to_vec())
}

fn header(head: &str, name: &str) -> Option<String> {
    head.lines().find_map(|line| {
        let (key, value) = line.split_once(':')?;
        key.trim()
            .eq_ignore_ascii_case(name)
            .then(|| value.trim().to_string())
    })
}

#[tokio::test]
async fn a_fallback_step_sends_the_fallback_request_and_continues_the_attempt_ordinals() {
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
        .await
        .unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(serve_one(listener));
    let (source, fallback) = source_with_fallback(Some(&base_url));
    let auth = AuthHandle::Bearer("token".into());
    let provider = LiveProvider::new(AnthropicMessages, source.clone(), auth.clone());
    provider.set_step_route(StepRoute::Fallback);
    let opts = Arc::new(options());
    let expected_body = provider.render_request(&opts);
    let progress = Arc::new(std::sync::Mutex::new(Some(
        broca_protocol::provider::InFlightStep {
            retry_awaits: None,
            report_awaits: false,
            step_id: StepId(4),
            started_at_ms: 0,
            attempt: 0,
            attempt_started_at_ms: 0,
            liveness: Default::default(),
            last_content_at_ms: None,
            max_content_gap_ms: None,
            max_content_gap_ended_at_ms: None,
            request: Default::default(),
        },
    )));

    let mut rx = provider
        .step_with_runtime(
            StepId(4),
            Arc::clone(&opts),
            broca_core::provider::StepRuntime {
                cancel: CancellationToken::new(),
                deadline: None,
                seal: None,
                progress: Some(Arc::clone(&progress)),
                // Three attempts of this step were recorded before the re-send.
                first_attempt: 3,
                before_attempt: None,
                attempt_hook: None,
            },
        )
        .await;
    let mut attempts = Vec::new();
    let mut finished = false;
    while let Some(event) = tokio::time::timeout(std::time::Duration::from_secs(10), rx.recv())
        .await
        .expect("the step ends")
    {
        match event {
            NormalizedEvent::Control(ProviderControl::AttemptFinished { attempt }) => {
                attempts.push(attempt)
            }
            NormalizedEvent::Control(ProviderControl::Finished { .. }) => finished = true,
            NormalizedEvent::Control(ProviderControl::Error { error, .. }) => {
                panic!("the fallback step failed: {error:?}")
            }
            _ => {}
        }
    }
    assert!(finished);
    let (head, sent) = server.await.unwrap();
    assert_eq!(
        sent, expected_body,
        "the bytes sent are the fallback render"
    );
    assert_eq!(body(&sent)["model"], FALLBACK);
    // The betas are the ones the fallback model's own request carries, not the source's.
    let fallback_betas = header(&head, "anthropic-beta").expect("an OAuth request names its betas");
    let expected_headers = AnthropicMessages.endpoint(&fallback, &auth, expected_body.clone());
    let expected_betas = expected_headers
        .headers
        .iter()
        .find(|(name, _)| name.eq_ignore_ascii_case("anthropic-beta"))
        .map(|(_, value)| value.clone())
        .expect("the fallback endpoint names its betas");
    assert_eq!(fallback_betas, expected_betas);
    let source_request =
        AnthropicMessages.endpoint(&source, &auth, AnthropicMessages.render(&source, &opts));
    let source_betas = source_request
        .headers
        .iter()
        .find(|(name, _)| name.eq_ignore_ascii_case("anthropic-beta"))
        .map(|(_, value)| value.clone())
        .unwrap();
    assert_ne!(
        fallback_betas, source_betas,
        "the two models' beta sets differ, so this checks which one was sent"
    );
    // One attempt, numbered after the three the step already recorded.
    assert_eq!(attempts.len(), 1);
    assert_eq!(attempts[0].attempt, 3);
    assert_eq!(attempts[0].outcome, AttemptOutcome::Complete);
    assert_eq!(
        progress.lock().unwrap().as_ref().unwrap().attempt,
        3,
        "live status uses the same step-scoped ordinal as durable attempt evidence"
    );
}

/// `options()` carrying a step whose output cap the run recorded lowered to `cap`.
fn options_with_recorded_cap(cap: u32) -> CallOptions {
    let mut opts = options();
    opts.step_context = Some(broca_protocol::request::StepContext {
        run_id: "run".into(),
        step_index: 1,
        session_address: None,
        credential_id: None,
        account_ref: None,
        max_output_tokens: Some(cap),
    });
    opts
}

#[test]
fn a_fallback_step_renders_the_fallback_model_with_its_recorded_output_cap() {
    let (source, fallback) = source_with_fallback(None);
    let provider = LiveProvider::new(AnthropicMessages, source.clone(), AuthHandle::None);
    // Below both models' frozen caps (source 2000, fallback 1000).
    let opts = options_with_recorded_cap(600);

    // The source route renders exactly what a provider without a fallback renders: the source
    // config with the recorded cap applied.
    let source_bytes = provider.render_request(&opts);
    let without_fallback = LiveProvider::new(
        AnthropicMessages,
        anthropic_oauth(SOURCE, 2_000, None),
        AuthHandle::None,
    );
    assert_eq!(source_bytes, without_fallback.render_request(&opts));
    assert_eq!(
        source_bytes,
        AnthropicMessages.render(&source.for_step(&opts), &opts)
    );
    assert_eq!(body(&source_bytes)["max_tokens"], 600);

    provider.set_step_route(StepRoute::Fallback);
    let fallback_bytes = provider.render_request(&opts);
    assert_eq!(
        fallback_bytes,
        AnthropicMessages.render(&fallback.for_step(&opts), &opts)
    );
    let rendered = body(&fallback_bytes);
    assert_eq!(rendered["model"], FALLBACK);
    assert_eq!(rendered["max_tokens"], 600, "the step's recorded cap");

    // A recorded cap above the fallback's own frozen cap leaves the fallback's cap in place.
    let above = options_with_recorded_cap(1_500);
    assert_eq!(body(&provider.render_request(&above))["max_tokens"], 1_000);

    provider.set_step_route(StepRoute::Source);
    assert_eq!(provider.render_request(&opts), source_bytes);
}

#[tokio::test]
async fn a_fallback_step_sends_the_fallback_model_with_its_recorded_output_cap() {
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
        .await
        .unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(serve_one(listener));
    let (source, _) = source_with_fallback(Some(&base_url));
    let provider = LiveProvider::new(
        AnthropicMessages,
        source,
        AuthHandle::Bearer("token".into()),
    );
    provider.set_step_route(StepRoute::Fallback);
    let opts = Arc::new(options_with_recorded_cap(600));
    let expected_body = provider.render_request(&opts);

    let mut rx = provider
        .step_with_runtime(
            StepId(2),
            Arc::clone(&opts),
            broca_core::provider::StepRuntime {
                cancel: CancellationToken::new(),
                deadline: None,
                seal: None,
                progress: None,
                first_attempt: 0,
                before_attempt: None,
                attempt_hook: None,
            },
        )
        .await;
    let mut finished = false;
    while let Some(event) = tokio::time::timeout(std::time::Duration::from_secs(10), rx.recv())
        .await
        .expect("the step ends")
    {
        match event {
            NormalizedEvent::Control(ProviderControl::Finished { .. }) => finished = true,
            NormalizedEvent::Control(ProviderControl::Error { error, .. }) => {
                panic!("the fallback step failed: {error:?}")
            }
            _ => {}
        }
    }
    assert!(finished);
    let (_, sent) = server.await.unwrap();
    assert_eq!(
        sent, expected_body,
        "the bytes sent are the fallback render"
    );
    let sent = body(&sent);
    assert_eq!(sent["model"], FALLBACK);
    assert_eq!(sent["max_tokens"], 600, "the step's recorded cap");
}

/// The refusal-fallback mode and target plan are omitted when unset, so every config recorded
/// before them keeps its bytes; set, they round-trip under the member names that the session
/// store's feature-floor coverage test (`codec/floor_tests.rs`) lists for `record-fields/v3`.
#[test]
fn the_mode_and_plan_are_omitted_when_unset_and_named_as_the_floor_table_lists_them() {
    use crate::wire::{RefusalFallbackPlan, RefusalFallbackRoute};
    use broca_core::refusal_fallback::RefusalFallbackMode;
    let frozen = anthropic_frozen_config(SOURCE);
    let unset = serde_json::to_value(&frozen).unwrap();
    for member in [
        FrozenRenderConfig::REFUSAL_FALLBACK_MODE_MEMBER,
        FrozenRenderConfig::REFUSAL_FALLBACK_PLAN_MEMBER,
    ] {
        assert!(unset.get(member).is_none(), "{member}");
    }
    assert_eq!(
        (
            FrozenRenderConfig::REFUSAL_FALLBACK_MODE_MEMBER,
            FrozenRenderConfig::REFUSAL_FALLBACK_PLAN_MEMBER
        ),
        ("refusal_fallback_mode", "refusal_fallback_plan")
    );
    let mut set = frozen.clone();
    set.refusal_fallback_mode = Some(RefusalFallbackMode::Client);
    set.refusal_fallback_plan = Some(Box::new(RefusalFallbackPlan {
        routes: vec![RefusalFallbackRoute {
            category: "cyber".into(),
            targets: vec![FALLBACK.into()],
        }],
        targets: vec![RefusalFallbackConfig {
            model: ModelHandle::new("anthropic", FALLBACK),
            context_limit: Some(200_000),
            frozen: anthropic_frozen_config(FALLBACK),
        }],
    }));
    let json = serde_json::to_value(&set).unwrap();
    assert_eq!(json["refusal_fallback_mode"], "client");
    let decoded: FrozenRenderConfig = serde_json::from_value(json).unwrap();
    assert_eq!(decoded, set);
    let plan = decoded.refusal_fallback_plan.unwrap();
    assert_eq!(plan.targets_for(Some("cyber")), [FALLBACK.to_string()]);
    assert!(plan.targets_for(Some("bio")).is_empty());
    assert!(plan.targets_for(None).is_empty());
    assert_eq!(plan.target(FALLBACK).unwrap().context_limit, Some(200_000));
    // Rendering ignores both members until a build writes them: the request is unchanged.
    let opts = CallOptions::new(vec![broca_protocol::Message::new(
        broca_protocol::Role::User,
        vec![broca_protocol::ContentBlock::Text {
            text: "hello".into(),
        }],
    )]);
    assert_eq!(
        AnthropicMessages.render(&set, &opts),
        AnthropicMessages.render(&frozen, &opts)
    );
}

const REFUSED: &[u8] = b"event: message_start\n\
data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_r\",\"type\":\"message\",\"role\":\"assistant\",\"content\":[],\"usage\":{\"input_tokens\":10,\"output_tokens\":1}}}\n\n\
event: message_delta\n\
data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"refusal\",\"stop_details\":{\"type\":\"refusal\",\"category\":\"cyber\",\"fallback_credit_token\":\"fct_test_credit_0123\"}},\"usage\":{\"output_tokens\":1}}\n\n\
event: message_stop\n\
data: {\"type\":\"message_stop\"}\n\n";
const CREDIT: &str = "fct_test_credit_0123";

/// Serve one request per answer in `answers`, in order, returning each header block and body.
async fn serve_answers(
    listener: tokio::net::TcpListener,
    answers: Vec<&'static [u8]>,
) -> Vec<(String, Vec<u8>)> {
    let mut seen = Vec::new();
    for answer in answers {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut request = Vec::new();
        let mut chunk = [0u8; 4096];
        let header_end = loop {
            let read = socket.read(&mut chunk).await.unwrap();
            assert_ne!(read, 0, "client disconnected before the request headers");
            request.extend_from_slice(&chunk[..read]);
            if let Some(index) = request.windows(4).position(|window| window == b"\r\n\r\n") {
                break index + 4;
            }
        };
        let head = String::from_utf8_lossy(&request[..header_end]).into_owned();
        let length: usize = header(&head, "content-length").map_or(0, |v| v.parse().unwrap());
        while request.len() < header_end + length {
            let read = socket.read(&mut chunk).await.unwrap();
            assert_ne!(read, 0, "client disconnected before the request body");
            request.extend_from_slice(&chunk[..read]);
        }
        let response = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            answer.len()
        );
        socket.write_all(response.as_bytes()).await.unwrap();
        socket.write_all(answer).await.unwrap();
        socket.flush().await.unwrap();
        seen.push((head, request[header_end..header_end + length].to_vec()));
    }
    seen
}

/// A client-mode source episode whose plan routes `cyber` to `FALLBACK`.
fn client_mode_source(base_url: &str) -> FrozenRenderConfig {
    use crate::wire::{RefusalFallbackPlan, RefusalFallbackRoute};
    let mut source = anthropic_oauth(SOURCE, 2_000, Some(base_url));
    source.refusal_fallback_mode = Some(broca_core::refusal_fallback::RefusalFallbackMode::Client);
    source.refusal_fallback_plan = Some(Box::new(RefusalFallbackPlan {
        routes: vec![RefusalFallbackRoute {
            category: "cyber".into(),
            targets: vec![FALLBACK.into()],
        }],
        targets: vec![RefusalFallbackConfig {
            model: ModelHandle::new("anthropic", FALLBACK),
            context_limit: Some(200_000),
            frozen: anthropic_oauth(FALLBACK, 4_000, Some(base_url)),
        }],
    }));
    source
}

fn runtime() -> broca_core::provider::StepRuntime {
    broca_core::provider::StepRuntime {
        cancel: CancellationToken::new(),
        deadline: None,
        seal: None,
        progress: None,
        first_attempt: 1,
        before_attempt: None,
        attempt_hook: None,
    }
}

/// Drain a step's events, returning the refusal it reported and the attempts it recorded.
async fn drain(
    mut rx: tokio::sync::mpsc::Receiver<NormalizedEvent>,
) -> (
    Option<broca_protocol::provider::RefusalStop>,
    Vec<broca_protocol::ModelAttempt>,
) {
    let (mut refusal, mut attempts) = (None, Vec::new());
    while let Some(event) = tokio::time::timeout(std::time::Duration::from_secs(10), rx.recv())
        .await
        .expect("the step ends")
    {
        match event {
            NormalizedEvent::Control(ProviderControl::RefusalDetails { refusal: found }) => {
                refusal = Some(found)
            }
            NormalizedEvent::Control(ProviderControl::AttemptFinished { attempt }) => {
                attempts.push(attempt)
            }
            NormalizedEvent::Control(ProviderControl::Error { error, .. }) => {
                panic!("the step failed: {error:?}")
            }
            _ => {}
        }
    }
    (refusal, attempts)
}

/// The body without the members a credited retry may change, and with the billing signature
/// blanked, which the retry makes again over its own bytes.
fn unchanged_part(sent: &[u8]) -> Value {
    let mut value = body(sent);
    let object = value.as_object_mut().unwrap();
    for key in ["model", "max_tokens", "fallback_credit_token", "fallbacks"] {
        object.remove(key);
    }
    let billing = value["system"][0]["text"].as_str().unwrap().to_owned();
    let at = billing.find("cch=").expect("a signed billing block") + 4;
    let mut blanked = billing.clone();
    blanked.replace_range(at..at + 5, "00000");
    value["system"][0]["text"] = Value::String(blanked);
    value
}

/// `dump_request_dir` reads `BROCA_DUMP_REQUEST_DIR` once per process, so a test that checks
/// the dumps of its own requests can't set the variable in a process other tests share. The
/// test runs again in a child process that has the variable set: in the child this returns the
/// empty dump folder, and in the parent it returns `None` once the child has passed.
fn dump_dir_in_child(test: &str, folder: &str) -> Option<std::path::PathBuf> {
    const CHILD: &str = "BROCA_TEST_FALLBACK_DUMP_CHILD";
    if std::env::var_os(CHILD).is_some() {
        let dir = std::path::PathBuf::from(
            std::env::var_os("BROCA_DUMP_REQUEST_DIR").expect("the parent sets the dump folder"),
        );
        let _ = std::fs::remove_dir_all(&dir);
        return Some(dir);
    }
    let dir = broca_test_support::scratch_root().join(folder);
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", test, "--nocapture"])
        .env(CHILD, "1")
        .env("BROCA_DUMP_REQUEST_DIR", &dir)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "dump child failed:\n{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed"));
    None
}

/// A credited retry is the refused request itself, re-addressed: only the model, the output
/// cap and the credit change (and the signature over them). The credit is in the body sent and
/// in nothing else: the request dump holds a mask in its place.
#[tokio::test]
async fn a_credited_retry_resends_the_refused_request_with_only_the_allowed_changes() {
    let Some(dumps) = dump_dir_in_child(
        "transport::refusal_fallback_tests::a_credited_retry_resends_the_refused_request_with_only_the_allowed_changes",
        "credit-dumps",
    ) else {
        return;
    };
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
        .await
        .unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(serve_answers(listener, vec![REFUSED, ANSWER]));
    let source = client_mode_source(&base_url);
    let provider = LiveProvider::new(
        AnthropicMessages,
        source.clone(),
        AuthHandle::Bearer("token".into()),
    );
    let opts = Arc::new(options());
    let step = provider
        .step_with_runtime(StepId(4), Arc::clone(&opts), runtime())
        .await;
    let (refusal, _) = drain(step).await;
    let refusal = refusal.expect("the refusal's details");
    assert_eq!(refusal.category.as_deref(), Some("cyber"));
    let retry = provider
        .credited_retry(
            StepId(4),
            Arc::clone(&opts),
            broca_core::provider::CreditedRetry {
                model: FALLBACK.into(),
                input_tokens: 10,
                credit: Some(refusal.credit.expect("the credit")),
                prefill: None,
                folded: false,
            },
            runtime(),
        )
        .await
        .expect("the refused request is kept");
    let (_, attempts) = drain(retry).await;
    assert_eq!(attempts.len(), 1);
    let sent = server.await.unwrap();
    let (refused, retried) = (&sent[0].1, &sent[1].1);
    let retried_body = body(retried);
    assert_eq!(retried_body["model"], FALLBACK);
    assert_eq!(
        retried_body["max_tokens"], 2_000,
        "the refused request's own cap, under the target's ceiling"
    );
    assert_eq!(retried_body["fallback_credit_token"], CREDIT);
    assert_eq!(unchanged_part(retried), unchanged_part(refused));
    assert_eq!(
        crate::claude_code_persona::sign_body(std::str::from_utf8(retried).unwrap()).as_bytes(),
        retried.as_slice(),
        "the retry is signed over its own bytes"
    );
    // The retry is addressed with the target's own headers.
    assert!(header(&sent[1].0, "anthropic-beta").is_some());
    broca_test_support::wait_until("the retry's request dump", || {
        let dir = dumps.clone();
        async move {
            let texts: Vec<String> = std::fs::read_dir(&dir)
                .map_err(|error| error.to_string())?
                .filter_map(|entry| std::fs::read_to_string(entry.ok()?.path()).ok())
                .collect();
            if !texts
                .iter()
                .any(|text| text.contains(super::credited_retry::MASKED_CREDIT))
            {
                return Err(format!("{} dumps, none masked", texts.len()));
            }
            Ok(texts)
        }
    })
    .await
    .iter()
    .for_each(|text| assert!(!text.contains(CREDIT), "a dump holds the credit"));
    let _ = std::fs::remove_dir_all(&dumps);
}

/// Only a client-mode episode keeps its requests, and a retry needs the step's own: anything
/// else has nothing exact to retry.
#[tokio::test]
async fn a_credited_retry_needs_the_steps_kept_request() {
    let credit = || broca_protocol::provider::FallbackCredit::new(CREDIT.into());
    let retry = || broca_core::provider::CreditedRetry {
        model: FALLBACK.into(),
        input_tokens: 10,
        credit: Some(credit()),
        prefill: None,
        folded: false,
    };
    let source = client_mode_source("http://127.0.0.1:9");
    let provider = LiveProvider::new(AnthropicMessages, source.clone(), AuthHandle::None);
    let opts = Arc::new(options());
    assert!(provider
        .credited_retry(StepId(4), Arc::clone(&opts), retry(), runtime())
        .await
        .is_none());
    assert!(provider.keeps_refused_requests().is_some());
    let mut plain = source;
    plain.refusal_fallback_mode = None;
    let provider = LiveProvider::new(AnthropicMessages, plain, AuthHandle::None);
    assert!(provider.keeps_refused_requests().is_none());
}

fn beta_list(frozen: &FrozenRenderConfig, body: Vec<u8>) -> String {
    AnthropicMessages
        .endpoint(frozen, &AuthHandle::Bearer("token".into()), body)
        .headers
        .into_iter()
        .find(|(name, _)| name.eq_ignore_ascii_case("anthropic-beta"))
        .map(|(_, value)| value)
        .expect("an OAuth request names its betas")
}

/// A client-mode episode's requests advertise the fallback beta without the `fallbacks` member
/// that would ask Anthropic to hand a refusal on; the same episode without its plan names
/// neither. A credited retry's body names the beta by its credit.
#[test]
fn a_client_mode_request_advertises_the_fallback_beta_without_asking_for_server_fallback() {
    let client = client_mode_source("http://127.0.0.1:9");
    let mut plain = client.clone();
    plain.refusal_fallback_mode = None;
    plain.refusal_fallback_plan = None;
    let opts = options();
    let client_body = AnthropicMessages.render(&client, &opts);
    let plain_body = AnthropicMessages.render(&plain, &opts);
    assert_eq!(client_body, plain_body, "the mode never reaches the body");
    assert!(body(&client_body).get("fallbacks").is_none());
    let beta = "server-side-fallback-2026-07-01";
    assert!(beta_list(&client, client_body)
        .contains("effort-2025-11-24,server-side-fallback-2026-07-01,"));
    // An episode admitted under 2.1.302 keeps sending it last.
    let mut older = client.clone();
    older.claude_code_persona.as_mut().unwrap().version = "2.1.302".into();
    let older_body = AnthropicMessages.render(&older, &opts);
    assert!(beta_list(&older, older_body).ends_with(",server-side-fallback-2026-07-01"));
    assert!(!beta_list(&plain, plain_body.clone())
        .split(',')
        .any(|b| b == beta));
    let retry = crate::families::anthropic_messages::credited_retry_body(
        &plain,
        &plain_body,
        crate::families::anthropic_messages::RetryTarget {
            model: FALLBACK,
            max_output_tokens: 4_000,
            context_limit: None,
            input_tokens: 10,
        },
        Some(CREDIT),
        None,
        false,
    )
    .unwrap();
    assert!(beta_list(&plain, retry).split(',').any(|b| b == beta));
}

fn retry_target(
    context_limit: Option<u64>,
    input_tokens: u64,
) -> crate::families::anthropic_messages::RetryTarget<'static> {
    crate::families::anthropic_messages::RetryTarget {
        model: FALLBACK,
        max_output_tokens: 1_500,
        context_limit,
        input_tokens,
    }
}

/// The source's rendered request without its thinking, whose budget the fit checks look at on
/// their own.
fn unthinking_base(source: &FrozenRenderConfig) -> Vec<u8> {
    let mut base = body(&AnthropicMessages.render(source, &options()));
    base.as_object_mut().unwrap().remove("thinking");
    serde_json::to_vec(&base).unwrap()
}

/// A retry is sent only where it fits: the refused input plus the clamped output cap within the
/// target's window, and a thinking budget below that cap. Without a credit the body is still the
/// refused one, but names no credit.
#[test]
fn a_retry_body_fits_the_target_and_names_a_credit_only_when_there_is_one() {
    use crate::families::anthropic_messages::credited_retry_body;
    let source = anthropic_oauth(SOURCE, 2_000, None);
    let base = unthinking_base(&source);
    assert!(credited_retry_body(
        &source,
        &base,
        retry_target(Some(1_510), 10),
        None,
        None,
        false
    )
    .is_ok());
    assert!(
        credited_retry_body(
            &source,
            &base,
            retry_target(Some(1_509), 10),
            None,
            None,
            false
        )
        .is_err(),
        "ten tokens of input and 1,500 of output don't fit 1,509"
    );
    let uncredited =
        credited_retry_body(&source, &base, retry_target(None, 10), None, None, false).unwrap();
    let uncredited = body(&uncredited);
    assert!(uncredited.get("fallback_credit_token").is_none());
    assert_eq!(uncredited["model"], FALLBACK);
    let mut budgeted = body(&base);
    budgeted["thinking"] = serde_json::json!({"type": "enabled", "budget_tokens": 1_500});
    let budgeted = serde_json::to_vec(&budgeted).unwrap();
    assert!(
        credited_retry_body(
            &source,
            &budgeted,
            retry_target(None, 10),
            None,
            None,
            false
        )
        .is_err(),
        "a budget as large as the cap leaves no room to answer"
    );
}

/// A continuation appends the refused answer's streamed blocks as the last, assistant, message.
#[test]
fn a_continuation_appends_the_streamed_blocks_as_the_last_message() {
    use crate::families::anthropic_messages::{credited_retry_body, prefill_blocks};
    let source = anthropic_oauth(SOURCE, 2_000, None);
    let base = unthinking_base(&source);
    let streamed = prefill_blocks(&[
        broca_protocol::ContentBlock::Reasoning {
            text: "thinking".into(),
            signature: Some("sig".into()),
        },
        broca_protocol::ContentBlock::Text {
            text: "Here is".into(),
        },
        broca_protocol::ContentBlock::Reasoning {
            text: "unsigned".into(),
            signature: None,
        },
    ]);
    let retry = credited_retry_body(
        &source,
        &base,
        retry_target(None, 10),
        Some(CREDIT),
        Some(&streamed),
        false,
    )
    .unwrap();
    let messages = body(&retry)["messages"].as_array().unwrap().clone();
    let original = body(&base)["messages"].as_array().unwrap().clone();
    assert_eq!(messages.len(), original.len() + 1);
    assert_eq!(messages[..original.len()], original[..]);
    assert_eq!(
        messages.last().unwrap(),
        &serde_json::json!({"role": "assistant", "content": [
            {"type": "thinking", "thinking": "thinking", "signature": "sig"},
            {"type": "text", "text": "Here is"},
        ]})
    );
}

/// Per-message effort goes only to a target that takes it. Folded, the markers leave the
/// messages and the effort in force at the newest user turn becomes the top level; a body
/// without markers has nothing to fold.
#[test]
fn per_message_effort_is_kept_for_a_target_that_takes_it_or_folded() {
    use crate::families::anthropic_messages::credited_retry_body;
    let source = anthropic_oauth(SOURCE, 2_000, None);
    let base = unthinking_base(&source);
    assert!(
        credited_retry_body(&source, &base, retry_target(None, 10), None, None, true).is_err(),
        "no markers to fold"
    );
    let mut marked = body(&base);
    marked["output_config"] = serde_json::json!({"effort": "high"});
    marked["thinking"] = serde_json::json!({"type": "adaptive"});
    let messages = marked["messages"].as_array_mut().unwrap();
    messages.push(serde_json::json!({
        "role": "system", "content": [], "output_config": {"effort": "low"}
    }));
    messages.push(serde_json::json!({
        "role": "user", "content": [{"type": "text", "text": "next"}]
    }));
    let marked = serde_json::to_vec(&marked).unwrap();
    // Opus 4.8 takes no per-turn control, so its unchanged retry is refused.
    assert!(credited_retry_body(
        &source,
        &marked,
        retry_target(None, 10),
        Some(CREDIT),
        None,
        false
    )
    .is_err());
    let folded = body(
        &credited_retry_body(
            &source,
            &marked,
            retry_target(None, 10),
            Some(CREDIT),
            None,
            true,
        )
        .unwrap(),
    );
    assert!(
        folded.get("fallback_credit_token").is_none(),
        "a folded body is not the refused one"
    );
    assert_eq!(folded["output_config"]["effort"], "low");
    assert!(folded["messages"]
        .as_array()
        .unwrap()
        .iter()
        .all(|message| message.get("output_config").is_none()));
    assert_eq!(
        folded["messages"].as_array().unwrap().len(),
        body(&base)["messages"].as_array().unwrap().len() + 1,
        "the emptied system marker is dropped, the user turn kept"
    );
}

/// A fallback-routed step goes to the plan target the run chose, rendered with that target's own
/// config, and back to the episode's model on the source route.
#[test]
fn a_chosen_plan_target_renders_the_fallback_route() {
    let source = client_mode_source("http://127.0.0.1:9");
    let provider = LiveProvider::new(AnthropicMessages, source.clone(), AuthHandle::None);
    let opts = options();
    let plan = provider.refusal_fallback_plan().expect("a client plan");
    assert_eq!(plan.targets_for(Some("cyber")), [FALLBACK.to_owned()]);
    let source_bytes = provider.render_request(&opts);
    provider.set_fallback_target(Some(FALLBACK));
    provider.set_step_route(StepRoute::Fallback);
    let target = &source.refusal_fallback_plan.as_ref().unwrap().targets[0].frozen;
    assert_eq!(
        provider.render_request(&opts),
        AnthropicMessages.render(target, &opts)
    );
    provider.set_step_route(StepRoute::Source);
    assert_eq!(provider.render_request(&opts), source_bytes);
    let mut plain = source;
    plain.refusal_fallback_mode = None;
    let provider = LiveProvider::new(AnthropicMessages, plain, AuthHandle::None);
    assert!(provider.refusal_fallback_plan().is_none());
}

/// Drains a sealed step on `provider`, sent to the local server.
async fn sealed_step(
    provider: &LiveProvider<AnthropicMessages>,
    step: u64,
    seal: &broca_core::ShutdownSeal,
) {
    let mut rx = provider
        .step_with_shutdown_seal(
            StepId(step),
            Arc::new(options()),
            CancellationToken::new(),
            None,
            seal.clone(),
        )
        .await;
    while tokio::time::timeout(std::time::Duration::from_secs(10), rx.recv())
        .await
        .expect("the step ends")
        .is_some()
    {}
}

/// Keep-warm warms the episode's own model's last accepted request only: a client-mode round
/// step reaches the server but neither replaces the request a warm re-sends nor restarts the
/// cache clock, which keep the source step's, and a source send counts only once its answer is
/// accepted.
#[tokio::test]
async fn a_client_round_step_leaves_the_warm_prefix_and_cache_clock_on_the_source() {
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
        .await
        .unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(serve_answers(listener, vec![ANSWER, ANSWER, REFUSED]));
    let provider = LiveProvider::new(
        AnthropicMessages,
        client_mode_source(&base_url),
        AuthHandle::Bearer("token".into()),
    );
    let clock = broca_core::cache_warm::CacheClock::default();
    let seal = broca_core::ShutdownSeal::with_cache_clock(clock.clone());
    sealed_step(&provider, 1, &seal).await;
    // A client-mode source send is staged: it becomes what a warm re-sends only once the run
    // loop accepts its answer.
    assert!(
        seal.last_sent().is_none(),
        "staged until its answer is accepted"
    );
    seal.accept_staged(StepId(1));
    let source = seal.last_sent().expect("the source step is noted");
    let source_clock = clock.read();
    assert_eq!(source.route, StepRoute::Source);
    provider.set_fallback_target(Some(FALLBACK));
    provider.set_step_route(StepRoute::Fallback);
    sealed_step(&provider, 2, &seal).await;
    let kept = seal.last_sent().unwrap();
    assert_eq!(kept.step_id, StepId(1));
    assert_eq!(kept.sha256, source.sha256);
    assert_eq!(clock.read(), source_clock);
    // A source step whose answer is refused is dropped, as the run loop drops it: the warm
    // prefix stays the last accepted one.
    provider.set_step_route(StepRoute::Source);
    sealed_step(&provider, 3, &seal).await;
    seal.drop_staged();
    seal.accept_staged(StepId(3));
    assert_eq!(seal.last_sent().unwrap().step_id, StepId(1));
    let sent = server.await.unwrap();
    assert_eq!(
        body(&sent[1].1)["model"],
        FALLBACK,
        "the round step was sent"
    );
}

/// An episode without a client plan (here, with the single fallback an older episode froze)
/// never tells keep-warm which step is under way, on its own model or on the fallback: its warms
/// keep the step of the request they repeat and the ordinary `keep_warm` label.
#[tokio::test]
async fn an_episode_without_a_client_plan_names_no_current_step() {
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
        .await
        .unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(serve_answers(listener, vec![ANSWER, ANSWER]));
    let (source, _) = source_with_fallback(Some(&base_url));
    let provider = LiveProvider::new(
        AnthropicMessages,
        source,
        AuthHandle::Bearer("token".into()),
    );
    let seal = broca_core::ShutdownSeal::default();
    sealed_step(&provider, 1, &seal).await;
    provider.set_step_route(StepRoute::Fallback);
    sealed_step(&provider, 2, &seal).await;
    server.await.unwrap();
    assert_eq!(seal.current_step(), None);
    assert_eq!(seal.last_sent().unwrap().step_id, StepId(2));
}

/// A refusal whose credit holds a quote and a backslash, as an opaque token may.
const ODD_CREDIT: &str = "fct_\"odd\\credit";
const REFUSED_ODD: &[u8] = b"event: message_start\n\
data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_r\",\"type\":\"message\",\"role\":\"assistant\",\"content\":[],\"usage\":{\"input_tokens\":10,\"output_tokens\":1}}}\n\n\
event: message_delta\n\
data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"refusal\",\"stop_details\":{\"type\":\"refusal\",\"category\":\"cyber\",\"fallback_credit_token\":\"fct_\\\"odd\\\\credit\"}},\"usage\":{\"output_tokens\":1}}\n\n\
event: message_stop\n\
data: {\"type\":\"message_stop\"}\n\n";

/// Every form a credit can take in text: as sent, and JSON-escaped (as an echoed body holds it).
fn credit_forms(credit: &str) -> [String; 2] {
    let escaped = serde_json::to_string(credit).unwrap();
    [credit.to_owned(), escaped[1..escaped.len() - 1].to_owned()]
}

/// Refuses step 4 on `server` and asks for its credited retry on `FALLBACK`, returning the
/// retry's events once its stream ends.
async fn refuse_then_retry(
    server: &super::tests::ScriptedServer,
) -> (
    broca_protocol::provider::FallbackCredit,
    Vec<NormalizedEvent>,
) {
    // A refresher that always has a fresh token, so a 401 could be answered by a resend.
    let provider = LiveProvider::new(
        AnthropicMessages,
        client_mode_source(&server.url),
        AuthHandle::Bearer("token".into()),
    )
    .with_credential_refresher(Arc::new(super::tests::FixedRefresher {
        account_ref: None,
        calls: std::sync::atomic::AtomicUsize::new(0),
    }));
    let opts = Arc::new(options());
    let (refusal, _) = drain(
        provider
            .step_with_runtime(StepId(4), Arc::clone(&opts), runtime())
            .await,
    )
    .await;
    let credit = refusal.expect("the refusal").credit.expect("its credit");
    let mut retry = provider
        .credited_retry(
            StepId(4),
            opts,
            broca_core::provider::CreditedRetry {
                model: FALLBACK.into(),
                input_tokens: 10,
                credit: Some(credit.clone()),
                prefill: None,
                folded: false,
            },
            runtime(),
        )
        .await
        .expect("the refused request is kept");
    let mut events = Vec::new();
    while let Some(event) = tokio::time::timeout(std::time::Duration::from_secs(30), retry.recv())
        .await
        .expect("the retry ends")
    {
        events.push(event);
    }
    (credit, events)
}

/// A credit holding a quote and a backslash, and a rejection that echoes it, never reach a
/// request dump or the retry's error: the dump is the body built with the mask, and the error
/// is cleaned of every form of the credit.
#[tokio::test]
async fn an_escaped_credit_reaches_no_dump_and_no_error() {
    use super::tests::ScriptResponse;
    let Some(dumps) = dump_dir_in_child(
        "transport::refusal_fallback_tests::an_escaped_credit_reaches_no_dump_and_no_error",
        "odd-credit-dumps",
    ) else {
        return;
    };
    let echo: &'static [u8] = Box::leak(
        format!(
            "{{\"type\":\"error\",\"error\":{{\"type\":\"invalid_request_error\",\"message\":\"fallback_credit_token: expired: {}\"}}}}",
            credit_forms(ODD_CREDIT)[1]
        )
        .into_bytes()
        .into_boxed_slice(),
    );
    let server = super::tests::ScriptedServer::start(vec![
        ScriptResponse::Http {
            status: 200,
            headers: vec![("content-type", "text/event-stream")],
            body: REFUSED_ODD,
        },
        ScriptResponse::Http {
            status: 400,
            headers: vec![("content-type", "application/json")],
            body: echo,
        },
    ])
    .await;
    let (credit, events) = refuse_then_retry(&server).await;
    assert_eq!(credit.expose(), ODD_CREDIT);
    let sent = server.request_bodies();
    assert_eq!(body(&sent[1])["fallback_credit_token"], ODD_CREDIT);
    let error = events
        .iter()
        .find_map(|event| match event {
            NormalizedEvent::Control(ProviderControl::Error { error, .. }) => Some(error),
            _ => None,
        })
        .expect("the rejection ends the retry");
    // The message quoted the credit, so it is replaced as a whole.
    assert!(
        error
            .message
            .contains("repeated the request and was withheld"),
        "{}",
        error.message
    );
    let seen = format!("{events:?}");
    for form in credit_forms(ODD_CREDIT) {
        assert!(
            !seen.contains(&form),
            "an event holds the credit as {form:?}"
        );
    }
    let texts = broca_test_support::wait_until("the retry's request dump", || {
        let dir = dumps.clone();
        async move {
            let texts: Vec<String> = std::fs::read_dir(&dir)
                .map_err(|error| error.to_string())?
                .filter_map(|entry| std::fs::read_to_string(entry.ok()?.path()).ok())
                .collect();
            if !texts
                .iter()
                .any(|text| text.contains(super::credited_retry::MASKED_CREDIT))
            {
                return Err(format!("{} dumps, none masked", texts.len()));
            }
            Ok(texts)
        }
    })
    .await;
    for text in &texts {
        for form in credit_forms(ODD_CREDIT) {
            assert!(!text.contains(&form), "a dump holds the credit as {form:?}");
        }
    }
    let _ = std::fs::remove_dir_all(&dumps);
}

/// A rejection that echoes the retry's request, credit and all, leaves no part of the credit in
/// the error: not a prefix the diagnostic cap would cut it to, and not a copy under two layers
/// of escaping in a message that quotes the request body.
#[tokio::test]
async fn an_echoed_request_leaves_no_part_of_the_credit_in_the_error() {
    use super::tests::ScriptResponse;
    let escaped = credit_forms(ODD_CREDIT)[1].clone();
    let twice = serde_json::to_string(&escaped).unwrap();
    let twice = twice[1..twice.len() - 1].to_owned();
    // The echoed body comes first and is padded so the diagnostic cap falls inside the credit.
    let head = "{\"request\":{\"pad\":\"";
    let tail = "\",\"fallback_credit_token\":\"";
    let pad = "x".repeat(super::MAX_ERROR_BODY_BYTES - 10 - head.len() - tail.len());
    let echo: &'static [u8] = Box::leak(
        format!(
            "{head}{pad}{tail}{escaped}\"}},\"type\":\"error\",\"error\":{{\"type\":\"invalid_request_error\",\"message\":\"bad body: {{\\\"fallback_credit_token\\\":\\\"{twice}\\\"}}\"}}}}"
        )
        .into_bytes()
        .into_boxed_slice(),
    );
    assert!(
        serde_json::from_slice::<Value>(echo).is_ok(),
        "the echo is JSON"
    );
    let server = super::tests::ScriptedServer::start(vec![
        ScriptResponse::Http {
            status: 200,
            headers: vec![("content-type", "text/event-stream")],
            body: REFUSED_ODD,
        },
        ScriptResponse::Http {
            status: 400,
            headers: vec![("content-type", "application/json")],
            body: echo,
        },
    ])
    .await;
    let (_, events) = refuse_then_retry(&server).await;
    let error = events
        .iter()
        .find_map(|event| match event {
            NormalizedEvent::Control(ProviderControl::Error { error, .. }) => Some(error),
            _ => None,
        })
        .expect("the rejection ends the retry");
    assert_eq!(error.status, Some(400));
    let unslashed = |text: &str| text.replace('\\', "");
    let seen = unslashed(&format!("{events:?}"));
    let prefix = unslashed(&ODD_CREDIT[..9]);
    assert!(
        !seen.contains(&prefix),
        "an event holds the credit's start: {seen}"
    );
}

/// Anthropic's wrong-model rejection of a credit reaches the loop whole however much else the
/// response holds: the loop matches the rejection's own message, which a diagnostic cut to the
/// error cap would leave unreadable.
#[tokio::test]
async fn a_long_wrong_model_rejection_keeps_its_message_readable() {
    use super::tests::ScriptResponse;
    let sentence = "fallback_credit_token: is not valid for model claude-opus-4-8.";
    let rejection: &'static [u8] = Box::leak(
        serde_json::json!({
            "type": "error",
            "detail": "x".repeat(4 * super::MAX_ERROR_BODY_BYTES),
            "error": {"type": "invalid_request_error", "message": sentence},
        })
        .to_string()
        .into_bytes()
        .into_boxed_slice(),
    );
    let server = super::tests::ScriptedServer::start(vec![
        ScriptResponse::Http {
            status: 200,
            headers: vec![("content-type", "text/event-stream")],
            body: REFUSED_ODD,
        },
        ScriptResponse::Http {
            status: 400,
            headers: vec![("content-type", "application/json")],
            body: rejection,
        },
    ])
    .await;
    let (_, events) = refuse_then_retry(&server).await;
    let error = events
        .iter()
        .find_map(|event| match event {
            NormalizedEvent::Control(ProviderControl::Error { error, .. }) => Some(error),
            _ => None,
        })
        .expect("the rejection ends the retry");
    let body = error
        .message
        .strip_prefix("400: ")
        .expect("the status, then the body");
    let parsed: Value = serde_json::from_str(body).expect("the whole body, not a cut one");
    assert_eq!(parsed["error"]["message"], sentence);
}

/// A refusal whose credit is long enough to be quoted in part.
const LONG_CREDIT: &str = "fct_0123456789abcdefghijklmnopqrstuvwxyz";
const REFUSED_LONG: &[u8] = b"event: message_start\n\
data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_r\",\"type\":\"message\",\"role\":\"assistant\",\"content\":[],\"usage\":{\"input_tokens\":10,\"output_tokens\":1}}}\n\n\
event: message_delta\n\
data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"refusal\",\"stop_details\":{\"type\":\"refusal\",\"category\":\"cyber\",\"fallback_credit_token\":\"fct_0123456789abcdefghijklmnopqrstuvwxyz\"}},\"usage\":{\"output_tokens\":1}}\n\n\
event: message_stop\n\
data: {\"type\":\"message_stop\"}\n\n";

/// A short rejection message that quotes part of the credit, written with JSON's \\u escapes,
/// keeps none of it: the message is checked after decoding, and any 16 characters of the credit
/// in a row withhold it.
#[tokio::test]
async fn a_rejection_quoting_part_of_the_credit_keeps_none_of_it() {
    use super::tests::ScriptResponse;
    let run = &LONG_CREDIT[4..24];
    let escaped: String = run
        .chars()
        .map(|c| format!("\\u{:04x}", c as u32))
        .collect();
    let rejection: &'static [u8] = Box::leak(
        format!(
            "{{\"type\":\"error\",\"error\":{{\"type\":\"invalid_request_error\",\"message\":\"token {escaped} expired\"}}}}"
        )
        .into_bytes()
        .into_boxed_slice(),
    );
    let server = super::tests::ScriptedServer::start(vec![
        ScriptResponse::Http {
            status: 200,
            headers: vec![("content-type", "text/event-stream")],
            body: REFUSED_LONG,
        },
        ScriptResponse::Http {
            status: 400,
            headers: vec![("content-type", "application/json")],
            body: rejection,
        },
    ])
    .await;
    let (credit, events) = refuse_then_retry(&server).await;
    assert_eq!(credit.expose(), LONG_CREDIT);
    let error = events
        .iter()
        .find_map(|event| match event {
            NormalizedEvent::Control(ProviderControl::Error { error, .. }) => Some(error),
            _ => None,
        })
        .expect("the rejection ends the retry");
    assert!(
        error
            .message
            .contains("repeated the request and was withheld"),
        "{}",
        error.message
    );
    let seen = format!("{events:?}");
    assert!(
        !seen.contains(run),
        "an event holds part of the credit: {seen}"
    );
}

/// A retry whose request may have reached Anthropic is never sent again, whatever its answer:
/// a rejected token (with a fresh one at hand), a rate limit, an overload, a server error or a
/// stream cut short each end the retry after one request.
#[tokio::test]
async fn a_credited_retry_is_sent_at_most_once() {
    use super::tests::ScriptResponse;
    let failures = [
        ScriptResponse::Http {
            status: 401,
            headers: vec![("content-type", "application/json")],
            body: br#"{"type":"error","error":{"type":"authentication_error","message":"invalid token"}}"#,
        },
        ScriptResponse::Http {
            status: 429,
            headers: vec![("retry-after", "0"), ("content-type", "application/json")],
            body: br#"{"type":"error","error":{"type":"rate_limit_error","message":"slow down"}}"#,
        },
        ScriptResponse::Http {
            status: 529,
            headers: vec![("content-type", "application/json")],
            body: br#"{"type":"error","error":{"type":"overloaded_error","message":"overloaded"}}"#,
        },
        ScriptResponse::Http {
            status: 500,
            headers: vec![("content-type", "application/json")],
            body: br#"{"type":"error","error":{"type":"api_error","message":"internal"}}"#,
        },
        ScriptResponse::MidChunkDisconnect,
    ];
    for (index, failure) in failures.into_iter().enumerate() {
        let server = super::tests::ScriptedServer::start(vec![
            ScriptResponse::Http {
                status: 200,
                headers: vec![("content-type", "text/event-stream")],
                body: REFUSED,
            },
            failure,
            ScriptResponse::Http {
                status: 200,
                headers: vec![("content-type", "text/event-stream")],
                body: ANSWER,
            },
        ])
        .await;
        let (_, events) = refuse_then_retry(&server).await;
        assert!(
            events.iter().any(|event| matches!(
                event,
                NormalizedEvent::Control(ProviderControl::Error { .. })
            )),
            "case {index}: the failure ends the retry"
        );
        assert_eq!(
            server.request_bodies().len(),
            2,
            "case {index}: the refused request and its one retry"
        );
    }
}

/// Content Anthropic puts inline in a refused message's `message_start` is shown but repeated by
/// no block event, so the refusal says so: the answer counts as streamed but can't be continued
/// exactly. Without inline content it doesn't.
#[test]
fn inline_message_start_content_marks_the_refusal_unheld() {
    let inline = String::from_utf8(REFUSED.to_vec()).unwrap().replace(
        "\"content\":[]",
        "\"content\":[{\"type\":\"text\",\"text\":\"inline answer prefix\"}]",
    );
    for (sse, unheld) in [
        (inline, true),
        (String::from_utf8(REFUSED.to_vec()).unwrap(), false),
    ] {
        let events = crate::conformance::normalize_recorded(
            &AnthropicMessages,
            &anthropic_frozen_config(SOURCE),
            StepId(1),
            sse.as_bytes(),
            7,
        )
        .expect("the refusal normalizes");
        let refusal = events
            .iter()
            .find_map(|event| match event {
                NormalizedEvent::Control(ProviderControl::RefusalDetails { refusal }) => {
                    Some(refusal)
                }
                _ => None,
            })
            .expect("the refusal's details");
        assert_eq!(refusal.unheld_content, unheld);
    }
}

/// The lifetime a request's cache markers name: the longest of them, five minutes for a marker
/// without a `ttl`, and none when the request placed no marker.
#[test]
fn a_requests_cache_lifetime_is_its_longest_marker() {
    use super::credited_retry::longest_cache_ttl_ms;
    let marker = |ttl: Option<&str>| match ttl {
        Some(ttl) => serde_json::json!({"type": "ephemeral", "ttl": ttl}),
        None => serde_json::json!({"type": "ephemeral"}),
    };
    let body = |markers: Vec<Value>| {
        serde_json::json!({"system": [{"type": "text", "text": "s", "cache_control": markers.first()}],
            "messages": markers.iter().skip(1).map(|m| serde_json::json!({"role": "user",
                "content": [{"type": "text", "text": "u", "cache_control": m}]})).collect::<Vec<_>>()})
    };
    assert_eq!(
        longest_cache_ttl_ms(&serde_json::json!({"messages": []})),
        None
    );
    assert_eq!(
        longest_cache_ttl_ms(&body(vec![marker(None), marker(Some("5m"))])),
        Some(300_000)
    );
    assert_eq!(
        longest_cache_ttl_ms(&body(vec![marker(Some("1h")), marker(None)])),
        Some(3_600_000)
    );
    // A marker inside a tool result's content counts; data shaped like one in a tool call's
    // input doesn't.
    let tool_turn = serde_json::json!({"messages": [
        {"role": "assistant", "content": [{"type": "tool_use", "id": "t", "name": "n",
            "input": {"cache_control": {"type": "ephemeral", "ttl": "1h"}}}]},
        {"role": "user", "content": [{"type": "tool_result", "tool_use_id": "t",
            "content": [{"type": "text", "text": "r", "cache_control": marker(None)}]}]},
    ]});
    assert_eq!(longest_cache_ttl_ms(&tool_turn), Some(300_000));
}

/// The marker the first request back after a round declares at the kept prefix reaches the
/// wire on a request whose marker order places declared markers: there it marks a message the
/// request otherwise leaves unmarked. Without a marker order the renderer plans its markers as
/// before declarations existed, so a declaration changes no byte; the loop declares none there.
#[test]
fn a_declared_return_marker_reaches_the_wire_only_with_a_marker_order() {
    let prompt: Vec<_> = (0..8)
        .map(|n| {
            let role = if n % 2 == 0 {
                broca_protocol::Role::User
            } else {
                broca_protocol::Role::Assistant
            };
            broca_protocol::Message::new(
                role,
                vec![broca_protocol::ContentBlock::Text {
                    text: format!("message {n}").into(),
                }],
            )
        })
        .collect();
    let render = |order: Option<u32>, declared: Option<usize>| {
        let mut opts = CallOptions::new(prompt.clone());
        opts.marker_order_version = order;
        if let Some(message_index) = declared {
            opts.declared_markers
                .push(broca_protocol::request::DeclaredMessageMarker {
                    message_index,
                    rank: 0,
                });
        }
        let mut frozen = anthropic_frozen_config(SOURCE);
        frozen.cache = Some(crate::wire::CachePolicy {
            version: 1,
            class: crate::wire::CacheClass::Markers {
                syntax: crate::wire::MarkerSyntax::AnthropicCacheControl,
                ttl: crate::wire::CacheTtl::OneHour,
                max_breakpoints: 4,
                lookback_blocks: 20,
                tail: None,
                omit_ttl: false,
            },
        });
        body(&AnthropicMessages.render(&frozen, &opts))
    };
    let marked = |body: &Value, index: usize| {
        body["messages"][index]["content"]
            .as_array()
            .unwrap()
            .iter()
            .any(|block| block.get("cache_control").is_some())
    };
    let plain = render(Some(2), None);
    let kept = (0..prompt.len() - 1)
        .find(|&index| !marked(&plain, index))
        .expect("a message the request leaves unmarked");
    assert!(marked(&render(Some(2), Some(kept)), kept));
    assert_eq!(render(None, Some(kept)), render(None, None));
    assert!(crate::cache_markers::places_declared_markers(Some(1)));
    assert!(!crate::cache_markers::places_declared_markers(None));
}

use super::classify_http_error_in_family;
use crate::spec::WireFamilyId;
use broca_protocol::{
    error::MediaFailure,
    media_limits::{MediaLimit, MediaOver},
    ErrorClass, NormalizedEvent, ProviderControl, ProviderError, StepId,
};

const ANTHROPIC_COUNT: &str =
    include_str!("../../tests/fixtures/media-refusals/anthropic-count.json");
const ANTHROPIC_BYTES: &str =
    include_str!("../../tests/fixtures/media-refusals/anthropic-bytes.json");
const OPENAI_CHAT_COUNT: &str =
    include_str!("../../tests/fixtures/media-refusals/openai-chat-count.json");
const OPENAI_RESPONSES_COUNT: &[u8] =
    include_bytes!("../../tests/fixtures/media-refusals/openai-responses-count.sse");

fn http(family: WireFamilyId, status: u16, body: &str) -> ProviderError {
    let ordinary = classify_http_error_in_family(status, body, None, None, Some(family), None);
    crate::media_refusal::classify(family, status, body, ordinary)
}

fn over(error: ProviderError, upstream_code: &str) -> Vec<MediaOver> {
    assert_eq!(error.class, ErrorClass::Permanent);
    match error.media_failure.as_deref() {
        Some(MediaFailure::Refused(refused)) => {
            assert_eq!(refused.provider_detail_code.as_deref(), Some(upstream_code));
            refused.limits.clone()
        }
        failure => panic!("expected a classified upstream media refusal, got {failure:?}"),
    }
}

#[test]
fn media_refusal_classifies_captured_anthropic_count() {
    let error = http(WireFamilyId::AnthropicMessages, 400, ANTHROPIC_COUNT);
    assert_eq!(
        over(error, "invalid_request_error"),
        vec![MediaOver::new(MediaLimit::Count, Some(600), Some(601))]
    );
}

#[test]
fn media_refusal_classifies_captured_anthropic_request_bytes_without_inventing_numbers() {
    let error = http(WireFamilyId::AnthropicMessages, 413, ANTHROPIC_BYTES);
    assert_eq!(
        over(error, "request_too_large"),
        vec![MediaOver::new(MediaLimit::RequestBytes, None, None)]
    );
}

#[test]
fn media_refusal_classifies_captured_openai_chat_count() {
    let error = http(WireFamilyId::OpenAiChat, 400, OPENAI_CHAT_COUNT);
    assert_eq!(
        over(error, "max_images_per_request"),
        vec![MediaOver::new(MediaLimit::Count, Some(1500), Some(1501))]
    );
}

fn stream(family: WireFamilyId, negotiated: bool) -> Vec<ProviderError> {
    let frozen = crate::families::frozen_config_for_family(family, "gpt-6-luna");
    let wire = crate::registry::wire_family(family).unwrap();
    // Transport stops at the first terminal event. Give each captured alternative its own
    // stream and restore the final SSE delimiter trimmed when the error excerpt was saved.
    std::str::from_utf8(OPENAI_RESPONSES_COUNT)
        .unwrap()
        .trim_end()
        .split("\n\n")
        .flat_map(|frame| {
            let mut normalizer = wire.normalizer(&frozen, StepId(1));
            if negotiated {
                normalizer.enable_media_refusals();
            }
            normalizer.push(format!("{frame}\n\n").as_bytes()).unwrap()
        })
        .filter_map(|event| match event {
            NormalizedEvent::Control(ProviderControl::Error { error, .. }) => Some(error),
            _ => None,
        })
        .collect()
}

#[test]
fn media_refusal_classifies_both_captured_openai_responses_events_but_not_codex() {
    let errors = stream(WireFamilyId::OpenAiResponses, true);
    assert_eq!(errors.len(), 2);
    for error in errors {
        assert_eq!(
            over(error, "max_images_per_request"),
            vec![MediaOver::new(MediaLimit::Count, Some(1500), Some(1501))]
        );
    }
    let codex = stream(WireFamilyId::OpenAiResponsesChatgpt, true);
    assert_eq!(codex.len(), 2);
    assert!(codex.iter().all(|error| error.media_failure.is_none()));
}

#[test]
fn ordinary_media_refusals_keep_legacy_http_and_stream_errors() {
    for (family, status, body) in [
        (WireFamilyId::AnthropicMessages, 413, ANTHROPIC_BYTES),
        (WireFamilyId::AnthropicMessages, 400, ANTHROPIC_COUNT),
        (WireFamilyId::OpenAiChat, 400, OPENAI_CHAT_COUNT),
    ] {
        let ordinary = classify_http_error_in_family(status, body, None, None, Some(family), None);
        assert!(ordinary.media_failure.is_none());
        let classified = http(family, status, body);
        assert!(classified.media_failure.is_some());
        assert_eq!(
            serde_json::to_vec(&ordinary).unwrap(),
            serde_json::to_vec(&classified).unwrap()
        );
    }
    let ordinary = stream(WireFamilyId::OpenAiResponses, false);
    assert_eq!(ordinary.len(), 2);
    assert!(ordinary.iter().all(|error| error.media_failure.is_none()));
}

#[test]
fn media_refusal_does_not_infer_media_from_status_or_context_length() {
    for (family, status, body) in [
        (
            WireFamilyId::AnthropicMessages,
            413,
            r#"{"error":{"type":"invalid_request_error","message":"body limit"}}"#,
        ),
        (
            WireFamilyId::AnthropicMessages,
            400,
            r#"{"error":{"type":"invalid_request_error","message":"prompt is too long: 4000 tokens > 2000 maximum"}}"#,
        ),
        (WireFamilyId::OpenAiChat, 413, OPENAI_CHAT_COUNT),
        (WireFamilyId::OpenAiResponses, 400, OPENAI_CHAT_COUNT),
        (
            WireFamilyId::Gemini,
            500,
            r#"{"error":{"code":500,"status":"INTERNAL","message":"Internal error encountered."}}"#,
        ),
    ] {
        assert!(
            http(family, status, body).media_failure.is_none(),
            "{family:?} HTTP {status}"
        );
    }
    let malformed =
        r#"{"error":{"code":"max_images_per_request","message":"the request had 999 media"}}"#;
    assert_eq!(
        over(
            http(WireFamilyId::OpenAiChat, 400, malformed),
            "max_images_per_request"
        ),
        vec![MediaOver::new(MediaLimit::Count, None, None)]
    );
}

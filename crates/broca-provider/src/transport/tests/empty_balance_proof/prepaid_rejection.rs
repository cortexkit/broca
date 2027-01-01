use super::{
    attempt_failure, request, Anthropic, AttemptOutcome, AttemptTrace, Clock, DeepSeek, ErrorReply,
    ModelAttempt, ModelHandle, OpenAi, PreparedHttpRequest, ProviderError, RequestDigest, StepId,
    Usage, WireFamily, WireFamilyId, ANTHROPIC, ANTHROPIC_CREDIT_BALANCE_BODY, DEEPSEEK,
    DEEPSEEK_BARE, OPENAI, PREPAID,
};
use crate::families::{frozen_config_for_family, AnthropicMessages, OpenAiChat, OpenAiResponses};
use broca_protocol::provider::{
    AccountLimitDisposition, AttemptAccountLimit, AttemptModelRetired, ContentProgress,
    EventTypeTally, StoppedAttemptUsage, WebSocketRequestDigest,
};

const SENT_AT_MS: u64 = 10;
const RECEIVED_AT_MS: u64 = 20;

fn sent_refusal(
    request: &PreparedHttpRequest,
    status: u16,
    body: &str,
    exact: bool,
) -> (ProviderError, ModelAttempt) {
    let family = request.family.unwrap();
    let config = frozen_config_for_family(family, "synthetic-model");
    let mut normalizer = match family {
        WireFamilyId::AnthropicMessages => AnthropicMessages.normalizer(&config, StepId(1)),
        WireFamilyId::OpenAiChat => OpenAiChat.normalizer(&config, StepId(1)),
        WireFamilyId::OpenAiResponses => OpenAiResponses.normalizer(&config, StepId(1)),
        _ => unreachable!("no prepaid fixture for {family:?}"),
    };
    let evidence: crate::normalize::SharedResponseEvidence = Default::default();
    normalizer.set_response_evidence(evidence.clone());
    let mut trace = AttemptTrace {
        transport: Some("https".into()),
        stopped_model: Some("synthetic-model".into()),
        response_evidence: Some(evidence),
        sent_at_ms: Some(SENT_AT_MS),
        http_status: Some(status),
        ..Default::default()
    };
    trace.observe(body.as_bytes());
    let failure = attempt_failure(
        request,
        status,
        &reqwest::header::HeaderMap::new(),
        ErrorReply {
            text: body.into(),
            exact,
        },
        &Clock::default(),
        &mut trace,
        Some(normalizer.as_mut()),
    );
    // The attempt loop, not the HTTP classifier, stamps when it received the failure.
    trace.account_observation.failure_received_at_ms = Some(RECEIVED_AT_MS);
    let attempt = trace.into_attempt(0, &RequestDigest::of(&request.body), failure.outcome);
    (failure.error, attempt)
}

fn openai_refusal(body: &str, exact: bool) -> (ProviderError, ModelAttempt) {
    sent_refusal(
        &request(OPENAI, WireFamilyId::OpenAiResponses, b"{}".to_vec()),
        429,
        body,
        exact,
    )
}

fn rejects_change(name: &str, change: impl FnOnce(&mut ModelAttempt)) {
    let (_, mut attempt) = openai_refusal(PREPAID, true);
    assert!(attempt.prepaid_rejection().is_some(), "control: {name}");
    change(&mut attempt);
    assert_eq!(attempt.prepaid_rejection(), None, "{name}");
}

#[test]
fn only_the_exact_live_status_pair_survives_with_receipt_evidence() {
    for (url, family, status, body, proof) in [
        (
            ANTHROPIC,
            WireFamilyId::AnthropicMessages,
            400,
            ANTHROPIC_CREDIT_BALANCE_BODY,
            Anthropic,
        ),
        (OPENAI, WireFamilyId::OpenAiResponses, 429, PREPAID, OpenAi),
        (
            DEEPSEEK,
            WireFamilyId::OpenAiChat,
            402,
            DEEPSEEK_BARE,
            DeepSeek,
        ),
    ] {
        let (_, attempt) = sent_refusal(&request(url, family, b"{}".to_vec()), status, body, true);
        let rejection = attempt.prepaid_rejection().expect("live prepaid rejection");
        assert_eq!(rejection.proof(), proof);
        assert_eq!(rejection.status(), status);
        assert_eq!(rejection.observed_at_ms(), RECEIVED_AT_MS);

        let mut changed = attempt.clone();
        for other in [None, Some(400), Some(402), Some(429), Some(500)] {
            if other != Some(status) {
                changed.http_status = other;
                assert_eq!(changed.prepaid_rejection(), None, "{proof:?} {other:?}");
            }
        }

        let serialized = serde_json::to_vec(&attempt).unwrap();
        let reloaded: ModelAttempt = serde_json::from_slice(&serialized).unwrap();
        assert_eq!(reloaded.prepaid_rejection(), None);
        assert_eq!(reloaded.account_observation.as_ref(), &Default::default());
        assert_eq!(serde_json::to_vec(&reloaded).unwrap(), serialized);
        let mut unobserved = attempt;
        *unobserved.account_observation = Default::default();
        assert_eq!(serde_json::to_vec(&unobserved).unwrap(), serialized);
    }
}

#[test]
fn requires_an_http_error_with_send_and_failure_receipt_stamps() {
    rejects_change("unsent", |a| a.sent_at_ms = None);
    rejects_change("no observed failure receipt", |a| {
        a.account_observation.failure_received_at_ms = None;
    });
    rejects_change("unknown transport", |a| a.transport = None);
    rejects_change("plain HTTP", |a| a.transport = Some("http".into()));
    rejects_change("in-band provider error", |a| {
        a.outcome = AttemptOutcome::ProviderError
    });

    let (_, mut attempt) = openai_refusal(PREPAID, true);
    attempt.sent_at_ms = Some(RECEIVED_AT_MS + 1);
    attempt.ts_ms = RECEIVED_AT_MS - 1;
    assert_eq!(
        attempt.prepaid_rejection().unwrap().observed_at_ms(),
        RECEIVED_AT_MS,
        "clock ordering does not replace or invalidate a receipt"
    );
}

#[test]
fn rejects_socket_evidence_even_with_an_https_label() {
    rejects_change("socket transport", |a| {
        a.transport = Some("websocket".into())
    });
    rejects_change("socket request", |a| {
        a.websocket_request = Some(Box::new(WebSocketRequestDigest {
            len: 2,
            sha256: RequestDigest::of(b"{}").sha256,
            codex: None,
        }));
    });
    rejects_change("socket close", |a| a.websocket_close_code = Some(1000));
}

#[test]
fn rejects_stream_evidence_even_without_payload_bytes() {
    macro_rules! rejects_progress {
        ($($field:ident = $observed:expr),+ $(,)?) => {
            $(rejects_change(stringify!($field), |a| {
                *a.content_progress = ContentProgress {
                    $field: Some($observed),
                    ..Default::default()
                };
            });)+
        };
    }
    rejects_progress!(
        first_content_at_ms = RECEIVED_AT_MS,
        last_content_at_ms = RECEIVED_AT_MS,
        max_content_gap_ms = 0,
        max_content_gap_ended_at_ms = RECEIVED_AT_MS,
        content_bytes = 0,
        non_content_bytes = 0,
        non_content_bytes_after_last_content = 0,
        events_after_last_content = 0,
        event_types = vec![EventTypeTally {
            event_type: "response.function_call_arguments.delta".into(),
            count: 1,
            bytes: None,
            unknown: None,
        }],
    );
}

#[test]
fn rejects_stopped_usage_and_response_only_work_evidence() {
    for (name, began, input_tokens) in [
        ("stream began without usage", true, None),
        ("usage reported zero", false, Some(0)),
    ] {
        rejects_change(name, |a| {
            a.stopped_usage = Some(Box::new(StoppedAttemptUsage {
                began,
                usage: Usage {
                    input_tokens,
                    ..Default::default()
                },
                estimated: Vec::new(),
            }));
        });
    }
    rejects_change("provider input transformation report", |a| {
        a.input_transformations = Some(Vec::new());
    });

    let tier_body = format!(r#"{{"service_tier":"standard",{}"#, &PREPAID[1..]);
    let (_, attempt) = openai_refusal(&tier_body, true);
    assert_eq!(super::proof(&attempt), Some(OpenAi));
    assert!(attempt.tier_observation.is_some());
    assert_eq!(attempt.prepaid_rejection(), None);
}

#[test]
fn rejects_conflicting_typed_account_observations() {
    rejects_change("account quota refusal", |a| {
        a.account_observation.limit = Some(AttemptAccountLimit {
            disposition: AccountLimitDisposition::ACCOUNT,
            observed_at_ms: RECEIVED_AT_MS,
            resets_at_ms: Some(RECEIVED_AT_MS + 60_000),
            resets_at_source: None,
            limit_window: None,
        });
    });
    rejects_change("model retirement", |a| {
        a.account_observation.model_retired = Some(AttemptModelRetired {
            target: ModelHandle::new("opencode-go", "synthetic-model"),
            observed_at_ms: RECEIVED_AT_MS,
            status: 410,
            provider_code: "ModelDeprecated",
            replacement: None,
        });
    });
}

#[test]
fn rejects_truncated_ambiguous_and_contradictory_http_refusals() {
    let (_, inexact) = openai_refusal(PREPAID, false);
    assert_eq!(super::proof(&inexact), None);
    assert_eq!(inexact.prepaid_rejection(), None);
    rejects_change("error body cap", |a| a.response_body_cap = Some(4096));

    let (error, ambiguous) = openai_refusal(r#"{"error":{"code":"insufficient_quota"}}"#, true);
    assert!(error.is_billing_exhausted());
    assert_eq!(ambiguous.prepaid_rejection(), None);

    let (_, truncated) = openai_refusal(&PREPAID[..PREPAID.len() - 1], true);
    assert_eq!(truncated.prepaid_rejection(), None);
    for work in [r#""usage":{"prompt_tokens":0}"#, r#""tool_calls":[]"#] {
        let body = format!("{{{work},{}", &PREPAID[1..]);
        let (_, contradictory) = openai_refusal(&body, true);
        assert_eq!(contradictory.prepaid_rejection(), None, "{work}");
    }
}

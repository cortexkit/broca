mod prepaid_rejection {
    include!("empty_balance_proof/prepaid_rejection.rs");
}

use super::*;
use crate::transport::{failure::ErrorReply, http_error_body::attempt_failure};
use broca_protocol::provider::EmptyBalanceProof::{self, Anthropic, DeepSeek, OpenAi};
use WireFamilyId::{AnthropicMessages, OpenAiChat, OpenAiResponses, OpenAiResponsesChatgpt};

const ANTHROPIC: &str = "https://api.anthropic.com/v1/messages";
const OPENAI: &str = "https://api.openai.com/v1/responses";
const DEEPSEEK: &str = "https://api.deepseek.com/v1/chat/completions";
const PREPAID: &str = r#"{"error":{"code":"credit_balance_exhausted","type":"insufficient_quota","message":"Top up prepaid credits."}}"#;
const DEEPSEEK_BARE: &str =
    r#"{"type":"unknown_error","code":"invalid_request_error","message":"Insufficient Balance"}"#;

fn request(url: &str, family: WireFamilyId, body: Vec<u8>) -> PreparedHttpRequest {
    let mut request = PreparedHttpRequest::from(HttpRequest {
        method: HttpMethod::Post,
        url: url.into(),
        headers: Vec::new(),
        body,
    });
    request.family = Some(family);
    request
}

fn classify(
    request: &PreparedHttpRequest,
    status: u16,
    body: &str,
) -> (ProviderError, ModelAttempt) {
    let mut trace = AttemptTrace {
        http_status: Some(status),
        ..Default::default()
    };
    let failure = attempt_failure(
        request,
        status,
        &reqwest::header::HeaderMap::new(),
        ErrorReply::from_bytes(body.as_bytes().to_vec()),
        &Clock::default(),
        &mut trace,
        None,
    );
    let attempt = trace.into_attempt(0, &RequestDigest::of(&request.body), failure.outcome);
    (failure.error, attempt)
}

fn proof(attempt: &ModelAttempt) -> Option<EmptyBalanceProof> {
    attempt.account_observation.empty_balance_proof
}

#[test]
fn accepted_http_responses_mark_the_attempt_but_not_its_bytes() {
    let no_type = r#"{"error":{"code":"credit_balance_exhausted"}}"#;
    let null_type = r#"{"error":{"code":"credit_balance_exhausted","type":null}}"#;
    let deepseek_envelope = format!(r#"{{"type":"error","error":{DEEPSEEK_BARE}}}"#);
    let deepseek_no_code = r#"{"type":"unknown_error","message":"Insufficient Balance"}"#;
    let mut cases = vec![
        (
            ANTHROPIC,
            AnthropicMessages,
            400,
            ANTHROPIC_CREDIT_BALANCE_BODY,
            Anthropic,
        ),
        (DEEPSEEK, OpenAiChat, 402, DEEPSEEK_BARE, DeepSeek),
        (DEEPSEEK, OpenAiChat, 402, &deepseek_envelope, DeepSeek),
        (DEEPSEEK, OpenAiChat, 402, deepseek_no_code, DeepSeek),
    ];
    for family in [OpenAiChat, OpenAiResponses] {
        for body in [PREPAID, no_type, null_type] {
            cases.push((OPENAI, family, 429, body, OpenAi));
        }
    }
    for (url, family, status, body, expected) in cases {
        let (error, mut attempt) = classify(&request(url, family, Vec::new()), status, body);
        assert_eq!(error.provider_code.as_deref(), Some(BILLING_EXHAUSTED));
        assert_eq!(attempt.outcome, AttemptOutcome::HttpError);
        assert_eq!(attempt.http_status, Some(status));
        assert_eq!(proof(&attempt), Some(expected), "{family:?} {body}");
        let marked = serde_json::to_vec(&attempt).unwrap();
        attempt.account_observation.empty_balance_proof = None;
        assert_eq!(marked, serde_json::to_vec(&attempt).unwrap());
        let decoded: ModelAttempt = serde_json::from_slice(&marked).unwrap();
        assert_eq!(proof(&decoded), None);
    }
}

#[test]
fn proof_requires_the_exact_provider_family_status_and_credit_fields() {
    for status in [400, 401, 402, 403] {
        let (error, attempt) = classify(&request(OPENAI, OpenAiChat, Vec::new()), status, PREPAID);
        assert!(
            error.is_billing_exhausted(),
            "legacy classification at {status}"
        );
        assert_eq!(proof(&attempt), None, "{status}");
    }
    for (url, family) in [
        (OPENAI, AnthropicMessages),
        (OPENAI, OpenAiResponsesChatgpt),
        ("http://api.openai.com/v1/responses", OpenAiResponses),
        ("https://edge.api.openai.com/v1/responses", OpenAiResponses),
        (
            "https://api.openai.com.example/v1/responses",
            OpenAiResponses,
        ),
        ("https://gateway.example/api.openai.com", OpenAiResponses),
    ] {
        let (_, attempt) = classify(&request(url, family, Vec::new()), 429, PREPAID);
        assert_eq!(proof(&attempt), None, "{url} {family:?}");
    }
    let openai = request(OPENAI, OpenAiChat, Vec::new());
    for body in [
        r#"{"error":{"code":"insufficient_quota"}}"#,
        r#"{"error":{"type":"insufficient_quota"}}"#,
        r#"{"error":{"code":"credit_balance_exhausted","type":"different"}}"#,
        r#"{"error":{"code":"Credit_balance_exhausted","type":"insufficient_quota"}}"#,
        r#"{"error":{"code":"credit_balance_exhausted","type":false}}"#,
        r#"{"code":"credit_balance_exhausted","type":"insufficient_quota"}"#,
        &PREPAID[..PREPAID.len() - 1],
    ] {
        let (_, attempt) = classify(&openai, 429, body);
        assert_eq!(proof(&attempt), None, "{body}");
    }
    for body in [
        ANTHROPIC_CREDIT_BALANCE_BODY.replace("invalid_request_error", "Invalid_request_error"),
        ANTHROPIC_CREDIT_BALANCE_BODY.replace(
            " Please go to Plans & Billing to upgrade or purchase credits.",
            "",
        ),
        ANTHROPIC_CREDIT_BALANCE_BODY.replace("\"message\":", "\"code\":null,\"message\":"),
    ] {
        let (_, attempt) = classify(
            &request(ANTHROPIC, AnthropicMessages, Vec::new()),
            400,
            &body,
        );
        assert_eq!(proof(&attempt), None, "{body}");
    }
    for body in [
        DEEPSEEK_BARE.replace("Insufficient Balance", "insufficient balance"),
        DEEPSEEK_BARE.replace("unknown_error", "invalid_request_error"),
        DEEPSEEK_BARE.replace("\"invalid_request_error\"", "null"),
    ] {
        let (_, attempt) = classify(&request(DEEPSEEK, OpenAiChat, Vec::new()), 402, &body);
        assert_eq!(proof(&attempt), None, "{body}");
    }
    let (_, attempt) = classify(
        &request(DEEPSEEK, OpenAiResponses, Vec::new()),
        402,
        DEEPSEEK_BARE,
    );
    assert_eq!(proof(&attempt), None);
}

#[test]
fn contradictions_and_repeated_fields_do_not_prove_billing_exhaustion() {
    let request = request(OPENAI, OpenAiChat, Vec::new());
    let root_field = |field: &str| format!("{{{field},{}", &PREPAID[1..]);
    let nested_field = |field: &str| format!("{{\"error\":{{{field},{}", &PREPAID[10..]);
    let repeated_code = nested_field(r#""code":"insufficient_quota""#);
    let repeated_usage = root_field(r#""usage":{"completion_tokens":9},"usage":null"#);
    for body in [&repeated_code, &repeated_usage] {
        let (error, attempt) = classify(&request, 429, body);
        assert_eq!(proof(&attempt), None, "{body}");
        assert_eq!(error.provider_code.as_deref(), Some(BILLING_EXHAUSTED));
        assert_eq!(error.message, format!("429: {body}"));
    }
    for field in [
        r#""code":null"#,
        r#""message":null"#,
        r#""type":null"#,
        r#""type":"Error""#,
    ] {
        let (_, attempt) = classify(&request, 429, &root_field(field));
        assert_eq!(proof(&attempt), None, "{field}");
    }
    for field in [
        "param",
        "usage",
        "choices",
        "output",
        "content",
        "tool_calls",
    ] {
        for compose in [&root_field as &dyn Fn(&str) -> String, &nested_field] {
            let (_, attempt) = classify(&request, 429, &compose(&format!(r#""{field}":[]"#)));
            assert_eq!(proof(&attempt), None, "non-null {field}");
            let (_, attempt) = classify(
                &request,
                429,
                &compose(&format!(r#""{field}":null,"{field}":null"#)),
            );
            assert_eq!(proof(&attempt), None, "repeated {field}");
            let (_, attempt) = classify(&request, 429, &compose(&format!(r#""{field}":null"#)));
            assert_eq!(proof(&attempt), Some(OpenAi), "null {field}");
        }
    }
    for body in [
        root_field(r#""error":{}"#),
        root_field(r#""type":"error","type":"error""#),
        nested_field(r#""type":"insufficient_quota""#),
        nested_field(r#""message":"other""#),
        nested_field(r#""\u0063ode":"credit_balance_exhausted""#),
    ] {
        let (_, attempt) = classify(&request, 429, &body);
        assert_eq!(proof(&attempt), None, "{body}");
    }
    let body = root_field(r#""request_id":"first","request_id":"second","type":"error""#);
    let (_, attempt) = classify(&request, 429, &body);
    assert_eq!(proof(&attempt), Some(OpenAi));
}

#[test]
fn subscription_and_credited_retry_do_not_mark_the_attempt() {
    let mut request = request(ANTHROPIC, AnthropicMessages, Vec::new());
    request.subscription_auth = true;
    let (error, attempt) = classify(&request, 400, ANTHROPIC_CREDIT_BALANCE_BODY);
    assert!(error.is_billing_exhausted());
    assert_eq!(proof(&attempt), None);
    request.subscription_auth = false;
    request.send_once = true;
    request.credit = Some(broca_protocol::provider::FallbackCredit::new(
        "synthetic-credit".into(),
    ));
    let body = ANTHROPIC_CREDIT_BALANCE_BODY.replace(
        "\"error\":",
        "\"request_id\":\"synthetic-credit\",\"error\":",
    );
    let (error, attempt) = classify(&request, 400, &body);
    assert!(error.is_billing_exhausted());
    assert!(!error.message.contains("synthetic-credit"));
    assert_eq!(proof(&attempt), None);
}

struct Reply {
    status: u16,
    body: Vec<u8>,
    complete: bool,
}

fn rejection(body: impl Into<Vec<u8>>) -> Reply {
    Reply {
        status: 400,
        body: body.into(),
        complete: true,
    }
}

async fn tls_attempt(
    gzip: bool,
    replies: Vec<Reply>,
) -> (
    Result<Vec<NormalizedEvent>, crate::transport::AttemptFailure>,
    AttemptTrace,
    Vec<String>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let acceptor = tokio_rustls::TlsAcceptor::from(super::proxy::tls_config());
    let heads = Arc::new(Mutex::new(Vec::new()));
    let captured = Arc::clone(&heads);
    let server = tokio::spawn(async move {
        for reply in replies {
            let (socket, _) = listener.accept().await.unwrap();
            let mut stream = acceptor.accept(socket).await.unwrap();
            let (head, _) = read_http_request(&mut stream).await;
            captured.lock().unwrap().push(head);
            let headers = [
                ("request-id", "req_synthetic"),
                ("content-type", "text/event-stream"),
            ];
            if reply.complete {
                write_http_response(&mut stream, reply.status, &headers, &reply.body).await;
            } else {
                write_truncated_http_response(&mut stream, reply.status, &headers, &reply.body)
                    .await;
            }
            let _ = stream.shutdown().await;
        }
    });
    // Resolve only the synthetic HTTPS host to loopback. The fixture certificate names
    // provider.example, so only this test client skips certificate validation.
    let client = ProviderHttpClient::build(
        move || {
            reqwest::Client::builder()
                .no_proxy()
                .resolve("api.anthropic.com", address)
                .danger_accept_invalid_certs(true)
        },
        crate::transport::request_gzip::RequestGzipPolicy::isolated(gzip),
    );
    let url = format!("https://api.anthropic.com:{}/v1/messages", address.port());
    let request = request(&url, AnthropicMessages, vec![b'a'; 5000]);
    let config = frozen_config_for_family(AnthropicMessages, "model");
    let normalizer = crate::families::AnthropicMessages.normalizer(&config, StepId(1));
    let (tx, _rx) = mpsc::channel(32);
    let mut trace = AttemptTrace::default();
    let result = drive_attempt(
        &client,
        &request,
        &Clock::default(),
        normalizer,
        &tx,
        Duration::from_secs(2),
        &mut trace,
    )
    .await;
    server.abort();
    let heads = heads.lock().unwrap().clone();
    (result, trace, heads)
}

#[tokio::test]
async fn exact_reply_checks_original_bytes_at_both_http_reads() {
    let prefix = b"{\"request_id\":\"";
    let suffix = format!("\",{}", &ANTHROPIC_CREDIT_BALANCE_BODY[1..]);
    let raw_id = |id: &[u8]| [&prefix[..], id, suffix.as_bytes()].concat();
    for gzip in [false, true] {
        let mut messages = Vec::new();
        for (id, expected) in [("�".as_bytes(), Some(Anthropic)), (&[0xff][..], None)] {
            let (result, trace, heads) = tls_attempt(gzip, vec![rejection(raw_id(id))]).await;
            let error = result.unwrap_err();
            assert!(error.retry_forbidden);
            assert!(error.error.is_billing_exhausted());
            messages.push(error.error.message);
            assert_eq!(trace.account_observation.empty_balance_proof, expected);
            assert_eq!(heads.len(), 1);
            assert_eq!(heads[0].contains("content-encoding: gzip"), gzip);
        }
        assert_eq!(messages[0], messages[1], "lossy display is unchanged");

        let mut padded = ANTHROPIC_CREDIT_BALANCE_BODY.as_bytes().to_vec();
        padded.resize(MAX_HTTP_ERROR_BODY_READ_BYTES, b' ');
        for (reply, expected, capped) in [
            (rejection(padded.clone()), Some(Anthropic), false),
            (rejection([padded, vec![b' ']].concat()), None, true),
            (
                Reply {
                    complete: false,
                    ..rejection(ANTHROPIC_CREDIT_BALANCE_BODY)
                },
                None,
                false,
            ),
        ] {
            let (result, trace, heads) = tls_attempt(gzip, vec![reply]).await;
            let error = result.unwrap_err();
            assert_eq!(error.error.status, Some(400));
            assert_eq!(error.error.is_billing_exhausted(), expected.is_some());
            assert_eq!(trace.account_observation.empty_balance_proof, expected);
            assert_eq!(
                trace.response_cap,
                capped.then_some(MAX_HTTP_ERROR_BODY_READ_BYTES as u64)
            );
            assert_eq!(heads.len(), 1);
            assert_eq!(heads[0].contains("content-encoding: gzip"), gzip);
        }
    }
}

#[tokio::test]
async fn only_the_uncompressed_resend_can_mark_its_attempt() {
    let invalid_json = r#"{"type":"error","error":{"type":"invalid_request_error","message":"The request body is not valid JSON"}}"#;
    for (second, expected) in [
        (ANTHROPIC_CREDIT_BALANCE_BODY, Some(Anthropic)),
        ("{}", None),
    ] {
        let (result, trace, heads) =
            tls_attempt(true, vec![rejection(invalid_json), rejection(second)]).await;
        assert_eq!(
            result.unwrap_err().error.is_billing_exhausted(),
            expected.is_some()
        );
        assert_eq!(trace.account_observation.empty_balance_proof, expected);
        assert_eq!(trace.response_len, second.len() as u64);
        assert_eq!(heads.len(), 2);
        assert!(heads[0].contains("content-encoding: gzip"));
        assert!(!heads[1].contains("content-encoding:"));
    }
}

#[tokio::test]
async fn anthropic_sse_error_or_success_never_marks_the_attempt() {
    let in_band = format!("event: error\ndata: {ANTHROPIC_CREDIT_BALANCE_BODY}\n\n");
    let success = concat!(
        "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_synthetic\",\"type\":\"message\",\"role\":\"assistant\",\"model\":\"model\",\"content\":[],\"usage\":{\"input_tokens\":10,\"output_tokens\":1}}}\n\n",
        "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"Hi\"}}\n\n",
        "data: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
        "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":1}}\n\n",
        "data: {\"type\":\"message_stop\"}\n\n",
    );
    for (body, should_succeed) in [(&in_band[..], false), (success, true)] {
        let (result, trace, heads) = tls_attempt(
            false,
            vec![Reply {
                status: 200,
                ..rejection(body)
            }],
        )
        .await;
        assert_eq!(trace.http_status, Some(200));
        assert_eq!(trace.account_observation.empty_balance_proof, None);
        assert_eq!(heads.len(), 1);
        if should_succeed {
            assert!(result.unwrap().iter().any(|event| matches!(event,
                NormalizedEvent::Control(ProviderControl::Finished { usage, .. })
                    if usage.output_tokens == Some(1)
            )));
        } else {
            assert!(result.unwrap_err().error.is_billing_exhausted());
        }
    }
}

#[tokio::test]
async fn websocket_credit_error_never_marks_the_attempt() {
    let frame = br#"{"type":"error","status":429,"error":{"type":"insufficient_quota","code":"credit_balance_exhausted"}}"#;
    let (tx, _rx) = mpsc::channel(32);
    let mut trace = AttemptTrace {
        transport: Some("websocket".into()),
        ..Default::default()
    };
    let failure = crate::transport::drive_body_stream_traced(
        futures::stream::iter([Ok::<_, std::io::Error>(frame)]),
        Box::new(SuccessAttemptNormalizer),
        &tx,
        4096,
        &mut trace,
    )
    .await
    .unwrap_err();
    assert_eq!(failure.error.status, Some(429));
    assert!(failure.error.is_billing_exhausted());
    let attempt = trace.into_attempt(0, &RequestDigest::of(b"{}"), failure.outcome);
    assert_eq!(attempt.transport.as_deref(), Some("websocket"));
    assert_eq!(proof(&attempt), None);
}

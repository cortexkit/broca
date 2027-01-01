use base64::Engine as _;
use broca_protocol::error::ProviderError;
use serde_json::Value;

use crate::chatgpt_error::{strong_session_error, STRONG_SESSION_REQUIRED};
use crate::service_tier::{ServiceTierRequest, TierRefusalTarget};
use crate::spec::WireFamilyId;
use crate::wire::ResponseHeaders;

use super::{
    classify_attempt_account_limit, classify_chatgpt_upstream_key_rejection, codex_retry,
    credited_retry, empty_balance, failure::redact_account_path, failure::ErrorReply,
    log_opencode_go_refusal, opencode_gateway, parse_retry_after_header, redact_endpoint_error,
    response_headers, AccountLimitContext, AttemptFailure, AttemptTrace, Clock, Duration,
    PreparedHttpRequest, StreamNormalizer, UNIX_EPOCH,
};

fn prepaid_proof(
    request: &PreparedHttpRequest,
    status: u16,
    reply: &ErrorReply,
    url: Option<&reqwest::Url>,
) -> Option<broca_protocol::provider::EmptyBalanceProof> {
    // A reply to a credited fallback can echo the provider's secret token. That path keeps
    // only its sanitized diagnostic and must not act on the original body.
    if request.send_once {
        return None;
    }
    empty_balance::prove(
        url?,
        request.family,
        status,
        reply,
        request.subscription_auth,
    )
}

/// A payment refusal on these hosts ends this send, even when it doesn't prove an empty key.
pub(super) fn terminal_payment_status(status: u16, url: Option<&reqwest::Url>) -> bool {
    status == 402
        && url.is_some_and(|url| {
            matches!(
                url.host_str(),
                Some("api.deepseek.com" | "api.inceptionlabs.ai")
            ) || opencode_gateway::is_opencode_gateway_url(url)
        })
}

/// Build the failure and its account observation from the same HTTP reply.
pub(super) fn attempt_failure(
    request: &PreparedHttpRequest,
    code: u16,
    response_head: &reqwest::header::HeaderMap,
    reply: ErrorReply,
    clock: &Clock,
    trace: &mut AttemptTrace,
    normalizer: Option<&mut dyn StreamNormalizer>,
) -> AttemptFailure {
    let account_path = request
        .url
        .contains(crate::workers_ai::ACCOUNT_ID_PLACEHOLDER);
    let retry_after_secs = if codex_retry::applies(request.family) {
        codex_retry::retry_after_secs(response_head)
    } else {
        parse_retry_after_header(response_head)
    };
    let headers = response_headers(response_head);
    let retry_forbidden = response_head
        .get("x-should-retry")
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.eq_ignore_ascii_case("false"));
    let url = reqwest::Url::parse(&request.url).ok();
    let proof = prepaid_proof(request, code, &reply, url.as_ref());
    trace.account_observation.empty_balance_proof = proof;
    let text = credited_retry::reduce_rejection(request, reply.text);
    let account_id = trace.served_account_ref.as_deref().filter(|_| account_path);
    let text = redact_account_path(&text, account_id);
    if let Some(normalizer) = normalizer.filter(|_| trace.response_evidence.is_some()) {
        if let Ok(response) = serde_json::from_str::<Value>(&text) {
            normalizer.observe_error_response(&response);
        }
    }
    log_opencode_go_refusal(&request.headers, code, &headers, &text);
    let error = classify_http_error_for_target(
        code,
        &text,
        retry_after_secs,
        request.service_tier.as_ref(),
        request.family,
        Some(&headers),
    );
    let error = match request.family.filter(|_| request.negotiated_media) {
        Some(family) => crate::media_refusal::classify(family, code, &text, error),
        None => error,
    };
    let observed_at_ms = clock.now_ms();
    trace.account_observation.model_retired = opencode_gateway::model_retired(
        request.retirement_target.as_ref(),
        request.wire_model_id.as_deref(),
        code,
        &text,
        observed_at_ms,
    );
    let (error, observed_window) = match request.family {
        Some(family) => {
            let error = classify_chatgpt_upstream_key_rejection(family, code, &text, error);
            classify_attempt_account_limit(
                AccountLimitContext {
                    family,
                    subscription_auth: request.subscription_auth,
                },
                code,
                &headers,
                &text,
                UNIX_EPOCH + Duration::from_millis(observed_at_ms),
                error,
            )
        }
        None => (error, None),
    };
    let mut error = empty_balance::classify(proof, error);
    redact_endpoint_error(&mut error, account_id);
    if code == 429
        && matches!(
            request.family,
            Some(WireFamilyId::Gemini | WireFamilyId::GoogleCodeAssist)
        )
        && error.is_account_limit_exhausted()
    {
        tracing::warn!(
            target: "provider",
            session_address = request.session_address.as_deref().unwrap_or("unknown"),
            run_id = request.run_id.as_deref().unwrap_or("unknown"),
            credential_id = request.credential_id.as_deref().unwrap_or("unknown"),
            account_ref = request.account_ref.as_deref().unwrap_or("unknown"),
            wire_model_id = request.wire_model_id.as_deref().unwrap_or("unknown"),
            request_body_len = request.body.len(),
            provider_details = ?error.provider_details,
            "Google provider quota refusal"
        );
    }
    // Neither resending inside this step nor waiting on the transport can clear an account wall.
    let retry_forbidden = retry_forbidden
        || proof.is_some()
        || error.is_account_limit_exhausted()
        || error.is_billing_exhausted()
        || error.is_credit_insufficient()
        || terminal_payment_status(code, url.as_ref());
    if error.is_account_limit_exhausted() {
        trace.account_observation.limit = Some(broca_protocol::AttemptAccountLimit {
            disposition: broca_protocol::provider::AccountLimitDisposition::ACCOUNT,
            observed_at_ms,
            resets_at_ms: error.resets_at_ms,
            resets_at_source: error.resets_at_source.clone(),
            limit_window: observed_window,
        });
    }
    AttemptFailure::http(error, retry_forbidden)
}

pub(super) fn classify_http_error_in_family(
    status: u16,
    body: &str,
    retry_after_secs: Option<f64>,
    service_tier: Option<(WireFamilyId, &ServiceTierRequest)>,
    family: Option<WireFamilyId>,
    headers: Option<&ResponseHeaders>,
) -> ProviderError {
    let family = family.or(service_tier.map(|(family, _)| family));
    let target = service_tier.and_then(|(family, tier)| TierRefusalTarget::legacy(family, tier));
    classify_http_error_for_target(
        status,
        body,
        retry_after_secs,
        target.as_ref(),
        family,
        headers,
    )
}

pub(super) fn classify_http_error_for_target(
    status: u16,
    body: &str,
    retry_after_secs: Option<f64>,
    tier: Option<&TierRefusalTarget>,
    family: Option<WireFamilyId>,
    headers: Option<&ResponseHeaders>,
) -> ProviderError {
    // This 403 is about the session's sign-in strength, not entitlement to a tier.
    if matches!(family, None | Some(WireFamilyId::OpenAiResponsesChatgpt)) {
        if let Some(error) = chatgpt_strong_session_refusal(
            status,
            body,
            headers.and_then(|headers| headers.get("x-error-json")),
            false,
        ) {
            return error;
        }
    }
    let header_code = headers.and_then(|headers| headers.get("x-amzn-errortype"));
    let error = if family.is_none() && header_code.is_none() {
        super::http_error(status, body, retry_after_secs)
    } else {
        super::http_error_in_family(status, body, retry_after_secs, family, header_code)
    };
    // A suspended login is not a tier eligibility issue. Changing tiers cannot restore access.
    if error.provider_code.as_deref() == Some(crate::GOOGLE_TOS_VIOLATION) {
        return error;
    }
    match tier {
        Some(tier) => tier.classify(status, body, error),
        None => error,
    }
}

/// Codex checks the structured body before the authorization service's encoded error header.
/// A 403 without this exact code says nothing about whether signing in again will help.
pub(super) fn chatgpt_strong_session_refusal(
    status: u16,
    body: &str,
    encoded_error: Option<&str>,
    private_diagnostics: bool,
) -> Option<ProviderError> {
    if status != 403 {
        return None;
    }
    let body = serde_json::from_str::<Value>(body).ok();
    let body_code = body.as_ref().and_then(|body| {
        ["/detail/code", "/error/code"]
            .into_iter()
            .find_map(|path| body.pointer(path)?.as_str())
    });
    let strong_session = match body_code {
        Some(code) => code == STRONG_SESSION_REQUIRED,
        None => {
            let decoded = base64::engine::general_purpose::STANDARD
                .decode(encoded_error?)
                .ok()?;
            let error: Value = serde_json::from_slice(&decoded).ok()?;
            error.pointer("/error/code").and_then(Value::as_str) == Some(STRONG_SESSION_REQUIRED)
        }
    };
    if !strong_session {
        return None;
    }
    let message = if private_diagnostics {
        None
    } else {
        body.as_ref()
            .and_then(|body| {
                ["/error/message", "/detail/message"]
                    .into_iter()
                    .find_map(|path| body.pointer(path)?.as_str())
            })
            .map(truncate_error_body)
    };
    Some(strong_session_error(Some(status), message))
}

/// Anthropic refuses OAuth by organization policy; a fresh token will not restore access.
pub const OAUTH_NOT_ALLOWED_FOR_ORGANIZATION: &str = "oauth_not_allowed_for_organization";

pub(super) fn normalize_oauth_policy_code(
    status: u16,
    family: Option<WireFamilyId>,
    body: Option<&Value>,
    provider_code: Option<String>,
) -> Option<String> {
    let error = body.and_then(|body| body.get("error"));
    let error_type = error
        .and_then(|error| error.get("type"))
        .and_then(Value::as_str);
    if status == 403
        && family == Some(WireFamilyId::AnthropicMessages)
        && error_type == Some("permission_error")
        && error
            .and_then(|error| error.pointer("/details/error_code"))
            .and_then(Value::as_str)
            == Some(OAUTH_NOT_ALLOWED_FOR_ORGANIZATION)
    {
        return Some(OAUTH_NOT_ALLOWED_FOR_ORGANIZATION.to_owned());
    }
    // A generic code field or header must not bypass the structured credential check.
    if provider_code.as_deref() == Some(OAUTH_NOT_ALLOWED_FOR_ORGANIZATION) {
        return error_type
            .filter(|kind| *kind != OAUTH_NOT_ALLOWED_FOR_ORGANIZATION)
            .map(str::to_owned);
    }
    provider_code
}

/// Anthropic's refusal of a revoked OAuth sign-in: the 403 that is about the token, not about what
/// its account may do. Published in https://github.com/anthropics/claude-code/issues/4007 and
/// issues 9635 and 13350 there. Status, type and the whole sentence must match; every other
/// `permission_error` keeps meaning that a valid sign-in isn't allowed to do this.
pub(super) fn anthropic_sign_in_revoked(
    status: u16,
    family: Option<WireFamilyId>,
    error: Option<&Value>,
) -> bool {
    let field = |name: &str| error.and_then(|error| error.get(name)?.as_str());
    status == 403
        && family == Some(WireFamilyId::AnthropicMessages)
        && field("type") == Some("permission_error")
        && field("code").is_none()
        && field("message") == Some("OAuth token has been revoked. Please obtain a new token.")
}

/// The code of a refused key whose `code` says less than its `type`. DeepSeek answers one with a 401
/// of type `authentication_error` and the code it puts on every refusal, `invalid_request_error`
/// (https://github.com/droidrun/mobilerun/issues/28), which alone would read as a fault in the
/// request. Status and type both say it is the key, so the type is the code. With any other
/// status, type or code the provider's code stands.
pub(super) fn rejected_key_code(
    status: u16,
    error: Option<&Value>,
    provider_code: Option<String>,
) -> Option<String> {
    let error_type = error.and_then(|error| error.get("type")?.as_str());
    if status == 401
        && error_type == Some("authentication_error")
        && provider_code.as_deref() == Some("invalid_request_error")
    {
        return error_type.map(str::to_owned);
    }
    provider_code
}

pub(super) fn extract_provider_code(text: &str) -> Option<String> {
    let body = parse_http_error_body(text)?;
    let error = body.get("error").filter(|v| v.is_object()).unwrap_or(&body);
    error
        .get("code")
        .and_then(Value::as_str)
        .or_else(|| error.get("type").and_then(Value::as_str))
        .or_else(|| error.get("status").and_then(Value::as_str))
        .or_else(|| body.get("__type").and_then(Value::as_str))
        .map(|code| code.rsplit('#').next().unwrap_or(code))
        .map(str::to_owned)
}

pub(super) fn parse_http_error_body(text: &str) -> Option<Value> {
    let mut body: Value = serde_json::from_str(text).ok()?;
    // Google's streaming endpoint can answer with a one-element array of RPC errors.
    if let Value::Array(errors) = &mut body {
        if errors.len() == 1 {
            return errors.pop();
        }
    }
    Some(body)
}

/// The message of a non-2xx answer: its status and body text, with a re-authentication hint
/// when the credential was refused.
pub(super) fn http_error_message(code: u16, text: &str, class: super::ErrorClass) -> String {
    if class == super::ErrorClass::Auth {
        format!("{code}: auth rejected — re-authenticate to get a fresh token. body: {text}")
    } else {
        format!("{code}: {text}")
    }
}

/// `text` cut to the diagnostic cap on a character boundary.
pub(super) fn truncate_error_body(text: &str) -> &str {
    if text.len() <= super::MAX_ERROR_BODY_BYTES {
        return text;
    }

    let mut end = super::MAX_ERROR_BODY_BYTES;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    &text[..end]
}

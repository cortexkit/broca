//! What the transport recognises in the refusals of OpenCode's hosted gateways (Zen and Go):
//! their usage-limit and payment refusals, the safe log record of a Go refusal, and Go's
//! statement that the attempted model is retired.

use broca_protocol::{
    error::{ErrorClass, ProviderError, BILLING_EXHAUSTED},
    AttemptModelRetired, ModelHandle,
};
use serde_json::Value;

const OPENCODE_GO_LIMIT_WINDOWS: [&str; 3] = ["5 hour", "weekly", "monthly"];

/// OpenCode Go's documented-in-source 429 uses a typed body code, a named allowance window and
/// a relative `Retry-After`. A bare rate-limit refusal does not have this complete signature.
pub(super) fn opencode_go_usage_limit_window(body: &str) -> Option<String> {
    let body: Value = serde_json::from_str(body).ok()?;
    if body.get("type").and_then(Value::as_str) != Some("error")
        || body.pointer("/error/type").and_then(Value::as_str) != Some("GoUsageLimitError")
        || body
            .pointer("/metadata/workspace")
            .and_then(Value::as_str)
            .is_none_or(str::is_empty)
    {
        return None;
    }
    let limit_window = body
        .pointer("/metadata/limitName")
        .and_then(Value::as_str)?;
    OPENCODE_GO_LIMIT_WINDOWS
        .contains(&limit_window)
        .then(|| limit_window.to_owned())
}

const OPENCODE_GO_ERROR_CODES: [&str; 12] = [
    "AuthError",
    "GoUsageLimitError",
    "FreeUsageLimitError",
    "BlackUsageLimitError",
    "RateLimitError",
    "ModelError",
    "RegionError",
    "DataPolicyError",
    "CreditsError",
    "MonthlyLimitError",
    "UserLimitError",
    "MissingSessionID",
];

fn opencode_go_body_error_code(body: &str) -> Option<&'static str> {
    let body: Value = serde_json::from_str(body).ok()?;
    let error = body.get("error")?.as_object()?;
    let code = error
        .get("code")
        .and_then(Value::as_str)
        .or_else(|| error.get("type").and_then(Value::as_str))?;
    OPENCODE_GO_ERROR_CODES
        .iter()
        .copied()
        .find(|candidate| *candidate == code)
}

fn is_opencode_go_request(headers: &[(String, String)]) -> bool {
    headers
        .iter()
        .any(|(name, value)| name.eq_ignore_ascii_case("x-opencode-client") && value == "pi")
        && headers
            .iter()
            .any(|(name, _)| name.eq_ignore_ascii_case("x-opencode-session"))
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct OpenCodeGoRefusalLogFields {
    pub(super) status: u16,
    pub(super) body_error_code: Option<&'static str>,
    pub(super) safe_headers: Vec<(String, String)>,
}

pub(super) fn opencode_go_refusal_log_fields(
    request_headers: &[(String, String)],
    status: u16,
    response_headers: &crate::wire::ResponseHeaders,
    body: &str,
) -> Option<OpenCodeGoRefusalLogFields> {
    if !is_opencode_go_request(request_headers) {
        return None;
    }
    const SAFE_HEADERS: [&str; 6] = [
        "retry-after",
        "content-type",
        "x-request-id",
        "request-id",
        "server",
        "cf-ray",
    ];
    let safe_headers = SAFE_HEADERS
        .iter()
        .filter_map(|name| {
            response_headers
                .get(name)
                .map(|value| ((*name).to_owned(), value.to_owned()))
        })
        .collect();
    Some(OpenCodeGoRefusalLogFields {
        status,
        body_error_code: opencode_go_body_error_code(body),
        safe_headers,
    })
}

pub(super) fn log_opencode_go_refusal(
    request_headers: &[(String, String)],
    status: u16,
    response_headers: &crate::wire::ResponseHeaders,
    body: &str,
) {
    let Some(fields) =
        opencode_go_refusal_log_fields(request_headers, status, response_headers, body)
    else {
        return;
    };
    tracing::warn!(
        target: "provider",
        http_status = fields.status,
        body_error_code = fields.body_error_code.unwrap_or("unrecognized"),
        response_headers = ?fields.safe_headers,
        "OpenCode Go request refused"
    );
}

/// OpenCode's hosted gateways (Zen at `https://opencode.ai/zen/...` and Go at
/// `https://opencode.ai/inference/go/...`) refuse a request from an account with no funds left
/// with HTTP 402 Payment Required, for example
/// `{"error":{"type":"server_error","message":"Upstream request failed: Insufficient account funds"}}`.
/// The body's `error.type` is a generic `server_error` that also labels one-off upstream
/// failures, so on its own it would let routing retry the same empty account. The status is the
/// structured signal, so the decision keys on status 402 and the OpenCode endpoint, never on the
/// message wording. Other hosts' 402s keep their own classification (OpenRouter's, for one, is a
/// request its credit cannot pay for, not an empty balance).
///
/// Like the other `billing_exhausted` refusals it is permanent with no reset: the balance stays
/// empty until someone tops it up, so re-sending within the run cannot succeed.
pub(super) fn opencode_payment_required(
    request_url: &str,
    status: u16,
    error: ProviderError,
) -> ProviderError {
    if status != 402 || !is_opencode_gateway_url(request_url) {
        return error;
    }
    ProviderError {
        refusal: None,
        class: ErrorClass::Permanent,
        provider_code: Some(BILLING_EXHAUSTED.to_string()),
        resets_at_ms: None,
        resets_at_source: None,
        limit_window: None,
        account_ref: None,
        credential_id: None,
        affordable_max_tokens: None,
        account_continue: None,
        ..error
    }
}

/// Whether a request URL points at OpenCode's Zen or Go gateway.
fn is_opencode_gateway_url(request_url: &str) -> bool {
    let Ok(url) = reqwest::Url::parse(request_url) else {
        return false;
    };
    url.host_str() == Some("opencode.ai")
        && (url.path().starts_with("/zen/") || url.path().starts_with("/inference/go/"))
}

/// The `error.type` OpenCode Go answers a request for a retired model with.
const MODEL_DEPRECATED: &str = "ModelDeprecated";
/// The longest model id taken as a replacement suggestion.
const MAX_MODEL_ID_LEN: usize = 128;

/// The model a step's request goes to, kept for [`model_retired`] only when its provider is one
/// whose retirement statement is recognised, so requests to every other provider carry nothing
/// extra.
pub(super) fn retirement_target(target: Option<&ModelHandle>) -> Option<ModelHandle> {
    target
        .filter(|target| crate::recognises_model_retirement(&target.provider_module_id))
        .cloned()
}

/// OpenCode Go refuses a request for a model it has retired with HTTP 410 and a typed body, seen
/// as `{"error":{"type":"ModelDeprecated","message":"Model muse-spark-1.3-contributor has been
/// deprecated. Use muse-ember-1.1 instead."}}`. Only that status with that exact `error.type`,
/// on a request to an OpenCode Go model, is taken as the model being retired: a bare 404 or 410,
/// another code, or another provider's refusal never is. A body whose other fields disagree
/// with the code (a top-level `type` other than `error`, or an `error.code` other than
/// `ModelDeprecated`) is not taken either.
///
/// The message is read only to tell whether it names a model: when it does in the provider's
/// wording and that model is not the attempted wire model, the refusal is about another model
/// and nothing is reported. The suggestion is kept only from the whole known sentence and only
/// when it is a well-formed model id; any other message is ignored, never stored.
pub(super) fn model_retired(
    target: Option<&ModelHandle>,
    wire_model_id: Option<&str>,
    status: u16,
    body: &str,
    observed_at_ms: u64,
) -> Option<AttemptModelRetired> {
    let target =
        target.filter(|target| crate::recognises_model_retirement(&target.provider_module_id))?;
    if status != 410 {
        return None;
    }
    let body: Value = serde_json::from_str(body).ok()?;
    let body = body.as_object()?;
    let error = body.get("error")?.as_object()?;
    if error.get("type").and_then(Value::as_str) != Some(MODEL_DEPRECATED)
        || body
            .get("type")
            .is_some_and(|kind| kind.as_str() != Some("error"))
        || error
            .get("code")
            .is_some_and(|code| code.as_str() != Some(MODEL_DEPRECATED))
    {
        return None;
    }
    let replacement = match error.get("message").and_then(Value::as_str) {
        Some(message) => match named_models(message) {
            Some((named, suggested)) => {
                if Some(named) != wire_model_id {
                    return None;
                }
                suggested
                    .filter(|suggested| *suggested != named)
                    .map(str::to_owned)
            }
            None => None,
        },
        None => None,
    };
    Some(AttemptModelRetired {
        target: target.clone(),
        status,
        provider_code: MODEL_DEPRECATED,
        observed_at_ms,
        replacement,
    })
}

/// The model a retirement message names in OpenCode Go's wording, `Model <named> has been
/// deprecated.`, and the suggestion when the whole message is exactly `Model <named> has been
/// deprecated. Use <suggested> instead.` with a well-formed suggestion. `None` when the message
/// does not begin in that wording.
fn named_models(message: &str) -> Option<(&str, Option<&str>)> {
    let (named, rest) = message
        .strip_prefix("Model ")?
        .split_once(" has been deprecated.")?;
    let suggested = rest
        .strip_prefix(" Use ")
        .and_then(|rest| rest.strip_suffix(" instead."))
        .filter(|suggested| is_model_id(suggested));
    Some((named, suggested))
}

/// A model id as OpenCode Go spells them: ASCII letters, digits, `.`, `-` and `_`, starting
/// with a letter or digit, at most [`MAX_MODEL_ID_LEN`] bytes.
fn is_model_id(id: &str) -> bool {
    id.len() <= MAX_MODEL_ID_LEN
        && id
            .bytes()
            .next()
            .is_some_and(|first| first.is_ascii_alphanumeric())
        && id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-' | b'_'))
}

#[cfg(test)]
#[path = "opencode_gateway_tests.rs"]
mod tests;

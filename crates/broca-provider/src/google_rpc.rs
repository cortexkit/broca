use std::time::SystemTime;

use broca_protocol::error::{
    ErrorClass, GoogleRpcErrorDetails, GoogleRpcErrorInfo, GoogleRpcQuotaFailure,
    GoogleRpcQuotaViolation, GoogleRpcRetryInfo, ProviderError, ACCOUNT_LIMIT_EXHAUSTED,
};
use serde_json::Value;

#[cfg(feature = "live")]
use crate::spec::WireFamilyId;
use crate::system_time_millis;

pub(crate) const GOOGLE_RPC_ERROR_INFO_TYPE: &str = "type.googleapis.com/google.rpc.ErrorInfo";

/// A Google login suspended by policy must not be retried or asked to sign in again.
pub const GOOGLE_TOS_VIOLATION: &str = "TOS_VIOLATION";

fn google_rpc_error_info<'a>(error: Option<&'a Value>, reason: &str) -> Option<&'a Value> {
    error?.get("details")?.as_array()?.iter().find(|detail| {
        detail.get("@type").and_then(Value::as_str) == Some(GOOGLE_RPC_ERROR_INFO_TYPE)
            && detail.get("reason").and_then(Value::as_str) == Some(reason)
    })
}

pub(crate) fn google_tos_policy_code<'a>(
    error: Option<&Value>,
    fallback: Option<&'a str>,
) -> Option<&'a str> {
    if google_rpc_error_info(error, GOOGLE_TOS_VIOLATION).is_some() {
        Some(GOOGLE_TOS_VIOLATION)
    } else {
        // Only a typed ErrorInfo reason can turn an error into a suspension.
        fallback.filter(|code| *code != GOOGLE_TOS_VIOLATION)
    }
}

#[cfg(feature = "live")]
pub(crate) fn normalize_http_tos_policy_code(
    family: Option<WireFamilyId>,
    error: Option<&Value>,
    provider_code: Option<String>,
) -> Option<String> {
    if matches!(
        family,
        Some(WireFamilyId::Gemini | WireFamilyId::GoogleCodeAssist)
    ) {
        google_tos_policy_code(error, provider_code.as_deref()).map(str::to_owned)
    } else {
        provider_code.filter(|code| code != GOOGLE_TOS_VIOLATION)
    }
}

/// Google's account quota wall: a 429 whose body's `error.details[]` holds a
/// `google.rpc.ErrorInfo` with `reason: "QUOTA_EXHAUSTED"`.
///
/// Shaped like production traffic: an Antigravity (Code Assist) run gets this 429
/// with `status: "RESOURCE_EXHAUSTED"`, an ErrorInfo of reason `QUOTA_EXHAUSTED` from domain
/// `cloudcode-pa.googleapis.com`, and metadata `quotaResetDelay: "15m0.250000000s"` plus a
/// `quotaResetTimeStamp`. Retrying it six times over a minute changed nothing, because the
/// quota refills only after the stated reset.
///
/// `status: "RESOURCE_EXHAUSTED"` alone is NOT the discriminator: Google uses it for its
/// per-minute rate limits too, and those clear within seconds and must keep retrying. Neither is
/// the English message ("Individual quota reached..."), which is prose and may change. The
/// ErrorInfo reason is the machine-readable field Google defines for this distinction.
///
/// `resets_at_ms` comes from `quotaResetTimeStamp` (RFC 3339, source `body`), else from now plus
/// `quotaResetDelay` (a Go duration such as `15m0.250000000s`, source `retry_after`, the same
/// label the ChatGPT path gives its relative `resets_in_seconds`), else it is left empty. A
/// malformed value is skipped rather than failing the classification: the wall is still a wall
/// even when its reset time cannot be read. `limit_window` is left empty because Google does not
/// name the window that ran out.
///
/// A Gemini or Code Assist stream can end with the same error envelope as an HTTP 429.
/// Classify the parsed body the same way whether it arrives in-band or as an HTTP error.
pub(crate) fn google_quota_exhausted_in(
    body: &Value,
    now: SystemTime,
    error: ProviderError,
) -> ProviderError {
    let provider_details = google_rpc_error_details(body).map(Box::new);
    let Some(info) = google_rpc_error_info(body.get("error"), GOOGLE_QUOTA_EXHAUSTED_REASON) else {
        return ProviderError {
            provider_details,
            ..error
        };
    };
    let metadata = info.get("metadata");
    let field = |name: &str| {
        metadata
            .and_then(|metadata| metadata.get(name))
            .and_then(Value::as_str)
    };
    let resets_at_ms = field("quotaResetTimeStamp")
        .and_then(|stamp| chrono::DateTime::parse_from_rfc3339(stamp.trim()).ok())
        .and_then(|stamp| u64::try_from(stamp.timestamp_millis()).ok())
        .map(|time| (time, "body"))
        .or_else(|| {
            field("quotaResetDelay")
                .and_then(parse_go_duration_millis)
                .map(|delay| (system_time_millis(now).saturating_add(delay), "retry_after"))
        });
    ProviderError {
        refusal: None,
        class: ErrorClass::Transient,
        provider_code: Some(ACCOUNT_LIMIT_EXHAUSTED.to_string()),
        resets_at_ms: resets_at_ms.map(|(time, _)| time),
        resets_at_source: resets_at_ms.map(|(_, source)| source.to_owned()),
        limit_window: None,
        account_ref: None,
        credential_id: None,
        affordable_max_tokens: None,
        account_continue: None,
        provider_details,
        ..error
    }
}

#[cfg(feature = "live")]
pub(crate) fn google_quota_exhausted(
    body: &str,
    now: SystemTime,
    error: ProviderError,
) -> ProviderError {
    match serde_json::from_str::<Value>(body) {
        Ok(body) => google_quota_exhausted_in(&body, now, error),
        Err(_) => ProviderError {
            provider_details: None,
            ..error
        },
    }
}

pub(crate) const GOOGLE_RPC_METADATA_MAX_KEYS: usize = 16;
pub(crate) const GOOGLE_RPC_DIMENSIONS_MAX_KEYS: usize = 8;
pub(crate) const GOOGLE_RPC_VIOLATIONS_MAX: usize = 8;

/// Copy only bounded typed quota fields; provider messages can contain request content.
fn google_rpc_error_details(body: &Value) -> Option<GoogleRpcErrorDetails> {
    let details = body
        .get("error")
        .and_then(|error| error.get("details"))
        .and_then(Value::as_array)?;
    let mut error_info = None;
    let mut violations = Vec::new();
    let mut retry_info = None;

    for detail in details {
        match detail.get("@type").and_then(Value::as_str) {
            Some(GOOGLE_RPC_ERROR_INFO_TYPE) if error_info.is_none() => {
                error_info = Some(GoogleRpcErrorInfo {
                    reason: bounded_google_string(detail.get("reason"), 128),
                    domain: bounded_google_string(detail.get("domain"), 128),
                    metadata: bounded_google_string_map(
                        detail.get("metadata"),
                        GOOGLE_RPC_METADATA_MAX_KEYS,
                    ),
                });
            }
            Some(GOOGLE_RPC_QUOTA_FAILURE_TYPE) if violations.len() < GOOGLE_RPC_VIOLATIONS_MAX => {
                let Some(items) = detail.get("violations").and_then(Value::as_array) else {
                    continue;
                };
                for item in items
                    .iter()
                    .take(GOOGLE_RPC_VIOLATIONS_MAX - violations.len())
                {
                    if let Some(violation) = google_rpc_quota_violation(item) {
                        violations.push(violation);
                    }
                }
            }
            Some(GOOGLE_RPC_RETRY_INFO_TYPE) if retry_info.is_none() => {
                if let Some(retry_delay) = bounded_google_string(detail.get("retryDelay"), 128) {
                    retry_info = Some(GoogleRpcRetryInfo {
                        retry_delay: Some(retry_delay),
                    });
                }
            }
            _ => {}
        }
    }

    let quota_failure = (!violations.is_empty()).then_some(GoogleRpcQuotaFailure { violations });
    if error_info.is_none() && quota_failure.is_none() && retry_info.is_none() {
        return None;
    }
    Some(GoogleRpcErrorDetails {
        error_info,
        quota_failure,
        retry_info,
    })
}

fn google_rpc_quota_violation(value: &Value) -> Option<GoogleRpcQuotaViolation> {
    let violation = GoogleRpcQuotaViolation {
        subject: bounded_google_string(value.get("subject"), 256),
        description: bounded_google_string(value.get("description"), 256),
        quota_metric: bounded_google_string(value.get("quotaMetric"), 128),
        quota_id: bounded_google_string(value.get("quotaId"), 128),
        quota_dimensions: bounded_google_string_map(
            value.get("quotaDimensions"),
            GOOGLE_RPC_DIMENSIONS_MAX_KEYS,
        ),
        quota_value: bounded_google_number_or_string(value.get("quotaValue"), 128),
        future_quota_value: bounded_google_number_or_string(value.get("futureQuotaValue"), 128),
    };
    (violation.subject.is_some()
        || violation.description.is_some()
        || violation.quota_metric.is_some()
        || violation.quota_id.is_some()
        || !violation.quota_dimensions.is_empty()
        || violation.quota_value.is_some()
        || violation.future_quota_value.is_some())
    .then_some(violation)
}

fn bounded_google_string(value: Option<&Value>, max_chars: usize) -> Option<String> {
    value
        .and_then(Value::as_str)
        .map(|value| value.chars().take(max_chars).collect())
}

fn bounded_google_number_or_string(value: Option<&Value>, max_chars: usize) -> Option<String> {
    let value = value?;
    let value = value.as_str().map(str::to_owned).or_else(|| {
        value
            .as_i64()
            .map(|number| number.to_string())
            .or_else(|| value.as_u64().map(|number| number.to_string()))
    })?;
    Some(value.chars().take(max_chars).collect())
}

fn bounded_google_string_map(
    value: Option<&Value>,
    max_keys: usize,
) -> std::collections::BTreeMap<String, String> {
    value
        .and_then(Value::as_object)
        .into_iter()
        .flat_map(|object| object.iter())
        .filter_map(|(key, value)| {
            let value = bounded_google_string(Some(value), 128)?;
            let key = key.chars().take(128).collect();
            Some((key, value))
        })
        .take(max_keys)
        .collect()
}

/// Parse a non-negative Go `time.Duration` string (`15m0.250000000s`, `1h30m`, `500ms`, `0`)
/// into whole milliseconds, rounding a fractional millisecond UP so a reset computed from it is
/// never earlier than the one Google stated. Returns `None` for anything Go would reject, and for
/// a negative duration, which cannot describe a future reset.
pub(crate) fn parse_go_duration_millis(text: &str) -> Option<u64> {
    let text = text.trim();
    let text = text.strip_prefix('+').unwrap_or(text);
    if text == "0" {
        return Some(0);
    }
    if text.is_empty() {
        return None;
    }
    let mut rest = text;
    let mut total_nanos: u128 = 0;
    while !rest.is_empty() {
        let number_len = rest
            .find(|c: char| !(c.is_ascii_digit() || c == '.'))
            .unwrap_or(rest.len());
        let (number, after_number) = rest.split_at(number_len);
        let (whole, fraction) = number.split_once('.').unwrap_or((number, ""));
        if (whole.is_empty() && fraction.is_empty()) || fraction.contains('.') {
            return None;
        }
        let unit_len = after_number
            .find(|c: char| c.is_ascii_digit() || c == '.')
            .unwrap_or(after_number.len());
        let (unit, after_unit) = after_number.split_at(unit_len);
        let unit_nanos: u128 = match unit {
            "ns" => 1,
            "us" | "\u{b5}s" | "\u{3bc}s" => 1_000,
            "ms" => 1_000_000,
            "s" => 1_000_000_000,
            "m" => 60_000_000_000,
            "h" => 3_600_000_000_000,
            _ => return None,
        };
        let whole: u128 = if whole.is_empty() {
            0
        } else {
            whole.parse().ok()?
        };
        // Only the first nine fraction digits can matter at nanosecond resolution; the rest
        // are dropped instead of overflowing the integer arithmetic.
        let fraction = &fraction[..fraction.len().min(9)];
        let fraction_nanos = if fraction.is_empty() {
            0
        } else {
            let scale = 10u128.pow(fraction.len() as u32);
            fraction.parse::<u128>().ok()? * unit_nanos / scale
        };
        total_nanos = total_nanos
            .checked_add(whole.checked_mul(unit_nanos)?)?
            .checked_add(fraction_nanos)?;
        rest = after_unit;
    }
    u64::try_from(total_nanos.div_ceil(1_000_000)).ok()
}

pub(crate) const GOOGLE_RPC_QUOTA_FAILURE_TYPE: &str =
    "type.googleapis.com/google.rpc.QuotaFailure";
pub(crate) const GOOGLE_RPC_RETRY_INFO_TYPE: &str = "type.googleapis.com/google.rpc.RetryInfo";
const GOOGLE_QUOTA_EXHAUSTED_REASON: &str = "QUOTA_EXHAUSTED";

use crate::spec::WireFamilyId;
use broca_protocol::error::ACCOUNT_LIMIT_EXHAUSTED;
use broca_protocol::{ErrorClass, ProviderError};
use serde_json::Value;

// Kimi's quota sentences identify a usage limit without an error type, code or link. A billing
// cycle has no stated duration, so only the weekly and five-hour messages name a window.
const USAGE_WALLS: [(&str, Option<&str>); 3] = [
    ("You've reached your weekly (7-day) usage limit. Your quota will reset when the current 7-day window ends.", Some("seven_day")),
    ("You've reached your 5-hour usage limit. Your quota will reset when the current 5-hour window ends.", Some("five_hour")),
    ("You've reached your usage limit for this billing cycle. Your quota will be refreshed in the next cycle.", None),
];

pub(super) fn usage_wall(
    family: WireFamilyId,
    status: u16,
    body: &str,
    error: &ProviderError,
) -> Option<ProviderError> {
    if !matches!(status, 403 | 429)
        || !matches!(
            family,
            WireFamilyId::OpenAiChat | WireFamilyId::AnthropicMessages
        )
    {
        return None;
    }
    let body: Value = serde_json::from_str(body).ok()?;
    let detail = body.get("error")?;
    let message = detail.get("message")?.as_str()?;
    let (_, window) = USAGE_WALLS
        .into_iter()
        .find(|(prefix, _)| message.starts_with(prefix))?;
    let error_type = detail
        .get("type")
        .and_then(Value::as_str)
        .filter(|value| crate::safe_provider_subcode(value));
    tracing::info!(target: "provider", status, error_type = ?error_type, "Kimi usage limit matched");
    Some(ProviderError {
        refusal: None,
        class: ErrorClass::Transient,
        provider_code: Some(ACCOUNT_LIMIT_EXHAUSTED.to_owned()),
        // A short Retry-After on a Kimi usage-limit response does not give the quota reset.
        retry_after_secs: None,
        resets_at_ms: None,
        resets_at_source: None,
        limit_window: window.map(Into::into),
        account_ref: None,
        credential_id: None,
        affordable_max_tokens: None,
        account_continue: None,
        ..error.clone()
    })
}

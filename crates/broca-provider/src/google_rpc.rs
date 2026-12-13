use serde_json::Value;

use crate::spec::WireFamilyId;

pub(crate) const GOOGLE_RPC_ERROR_INFO_TYPE: &str = "type.googleapis.com/google.rpc.ErrorInfo";

/// A Google login suspended by policy must not be retried or asked to sign in again.
pub const GOOGLE_TOS_VIOLATION: &str = "TOS_VIOLATION";

pub(crate) fn google_rpc_error_info<'a>(
    error: Option<&'a Value>,
    reason: &str,
) -> Option<&'a Value> {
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

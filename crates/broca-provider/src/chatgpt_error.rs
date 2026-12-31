use broca_protocol::error::{ErrorClass, ProviderError};

pub(crate) const STRONG_SESSION_REQUIRED: &str = "daybreak_red_strong_session_required";
pub(crate) const STRONG_SESSION_GUIDANCE: &str =
    "Sign in again with a passkey or SSO, then reconnect the app and retry.";

pub(crate) fn strong_session_error(status: Option<u16>, message: Option<&str>) -> ProviderError {
    ProviderError {
        class: ErrorClass::Auth,
        message: message
            .filter(|message| !message.trim().is_empty())
            .unwrap_or(STRONG_SESSION_GUIDANCE)
            .to_owned(),
        status,
        retry_after_secs: None,
        provider_code: Some(STRONG_SESSION_REQUIRED.to_owned()),
        cause: None,
        provider_subcode: None,
        refusal: None,
        resets_at_ms: None,
        resets_at_source: None,
        limit_window: None,
        account_ref: None,
        credential_id: None,
        affordable_max_tokens: None,
        provider_details: None,
        account_continue: None,
        media_failure: None,
        pool_reset: None,
    }
}

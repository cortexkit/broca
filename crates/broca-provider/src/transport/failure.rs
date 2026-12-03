use broca_protocol::{ErrorClass, ProviderError};

pub(super) fn check_endpoint_url(url: &str) -> Result<(), Box<ProviderError>> {
    if let Some(placeholder) = crate::wire::unresolved_url_placeholder(url) {
        let message =
            format!("provider endpoint has an unresolved URL placeholder '{placeholder}'");
        return Err(Box::new(ProviderError {
            class: ErrorClass::Permanent,
            provider_code: Some(broca_core::run::ProviderUrlUnresolved::CODE.into()),
            ..transport_error(&message)
        }));
    }
    Ok(())
}

pub(super) fn transport_error(message: &str) -> ProviderError {
    ProviderError {
        provider_details: None,
        cause: None,
        provider_subcode: None,
        refusal: None,
        class: ErrorClass::ProviderUnavailable,
        message: message.to_owned(),
        status: None,
        retry_after_secs: None,
        provider_code: None,
        resets_at_ms: None,
        resets_at_source: None,
        limit_window: None,
        account_ref: None,
        credential_id: None,
        affordable_max_tokens: None,
        account_continue: None,
        media_failure: None,
    }
}

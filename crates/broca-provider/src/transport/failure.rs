use std::borrow::Cow;

use broca_protocol::{ErrorClass, ProviderError};

use super::{
    before_expiry, certificate, collect_error_body_traced, network_retry, AttemptFailure,
    AttemptOutcome, AttemptTrace, ContentGaps, PreparedHttpRequest, StepDeadlines,
    MAX_HTTP_ERROR_BODY_READ_BYTES,
};
use crate::workers_ai;

pub(super) fn check_endpoint_url(url: &str) -> Result<(), Box<ProviderError>> {
    refuse_placeholder(crate::wire::unresolved_url_placeholder(url))
}

pub(super) fn check_chat_endpoint_url(url: &str) -> Result<(), Box<ProviderError>> {
    // The request and its diagnostics keep the template; the HTTP send checks the actual
    // credential and fills the account path, including after an in-run credential refresh.
    refuse_placeholder(workers_ai::unresolved_url_placeholder(url))
}

pub(super) fn attempt_url<'a>(
    url: &'a str,
    account_id: Option<&str>,
) -> Result<Cow<'a, str>, Box<ProviderError>> {
    let Some(marker) = crate::wire::unresolved_url_placeholder(url) else {
        return Ok(Cow::Borrowed(url));
    };
    let Some(id) = account_id.filter(|id| workers_ai::is_account_id(id)) else {
        return Err(unresolved_error(marker));
    };
    check_chat_endpoint_url(url)?;
    Ok(Cow::Owned(
        url.replace(workers_ai::ACCOUNT_ID_PLACEHOLDER, id),
    ))
}

fn refuse_placeholder(placeholder: Option<&str>) -> Result<(), Box<ProviderError>> {
    placeholder.map_or(Ok(()), |marker| Err(unresolved_error(marker)))
}

fn unresolved_error(marker: &str) -> Box<ProviderError> {
    let message = format!("provider endpoint has an unresolved URL placeholder '{marker}'");
    Box::new(ProviderError {
        class: ErrorClass::Permanent,
        provider_code: Some(broca_core::run::ProviderUrlUnresolved::CODE.into()),
        ..transport_error(&message)
    })
}

// Providers or intermediaries can echo the request target, even on a 2xx error event.
// Redact the URL's account segment, not the account identity used for attribution.
pub(super) fn redact_account_path<'a>(text: &'a str, account_id: Option<&str>) -> Cow<'a, str> {
    if let Some(id) = account_id {
        let account_path = format!("/accounts/{id}");
        if text.contains(&account_path) {
            return Cow::Owned(text.replace(&account_path, "/accounts/${CLOUDFLARE_ACCOUNT_ID}"));
        }
    }
    Cow::Borrowed(text)
}

pub(super) fn redact_endpoint_error(error: &mut ProviderError, account_id: Option<&str>) {
    for text in std::iter::once(&mut error.message).chain(error.provider_code.iter_mut()) {
        if let Cow::Owned(redacted) = redact_account_path(text, account_id) {
            *text = redacted;
        }
    }
}

/// The failure of a request that got no response headers. One whose connection never opened was
/// not sent: `trace` forgets the send it was stamped with.
pub(super) fn of_send(
    error: reqwest::Error,
    request: &PreparedHttpRequest,
    account_path: bool,
    trace: &mut AttemptTrace,
) -> AttemptFailure {
    if !error.is_connect() {
        let error = without_endpoint(error, account_path);
        return AttemptFailure::transport(
            transport_error(&error.to_string()),
            AttemptOutcome::NoStatus,
        );
    }
    if trace.attempt_hook.is_some() {
        trace.sent_at_ms = None;
        trace.sent_at = None;
        trace.content_gaps = ContentGaps::default();
    }
    // The proxy first: the certificate that an encrypted proxy is refused for isn't the provider's.
    let error = proxy_error(&error)
        .or_else(|| certificate::refused(&error, network_retry::provider_name(request)))
        .unwrap_or_else(|| transport_error(&without_endpoint(error, account_path).to_string()));
    AttemptFailure::transport(error, AttemptOutcome::ConnectFailed)
}

/// The error of a connection that failed because of this computer's proxy, transient while the step
/// may still wait for it.
fn proxy_error(error: &reqwest::Error) -> Option<ProviderError> {
    let failure = crate::proxy::failure(error)?;
    let mut error = transport_error(&failure.message);
    error.provider_code = Some(failure.code.into());
    Some(error)
}

pub(super) fn without_endpoint(error: reqwest::Error, account_path: bool) -> reqwest::Error {
    if account_path {
        error.without_url()
    } else {
        error
    }
}

/// Read a non-2xx body for its diagnostic text into `trace`, leaving the response's headers
/// readable. The request URI carried by reqwest's read errors is not public diagnostics on
/// a credential-bound endpoint.
pub(super) async fn read_error_text(
    resp: &mut reqwest::Response,
    trace: &mut AttemptTrace,
    deadlines: &mut StepDeadlines,
    account_path: bool,
) -> ErrorReply {
    let chunks = futures::stream::unfold(resp, |resp| async move {
        resp.chunk().await.transpose().map(|chunk| {
            let chunk = chunk.map_err(|error| without_endpoint(error, account_path));
            (chunk, resp)
        })
    });
    match before_expiry!(
        deadlines,
        collect_error_body_traced(chunks, MAX_HTTP_ERROR_BODY_READ_BYTES, trace)
    ) {
        Some(Ok(reply)) => reply,
        None => ErrorReply::inexact(
            "<error body unreadable: provider stream idle: reading error body>".into(),
        ),
        Some(Err(failure)) => {
            // HTTP headers remain authoritative when the diagnostic body is broken.
            // Preserve their classification and retry metadata instead of treating the
            // body-read problem as a network failure.
            ErrorReply::inexact(format!(
                "<error body unreadable: {}>",
                failure.error.message
            ))
        }
    }
}

pub(super) struct ErrorReply {
    pub(super) text: String,
    pub(super) exact: bool,
}

impl ErrorReply {
    pub(super) fn from_bytes(bytes: Vec<u8>) -> Self {
        match String::from_utf8(bytes) {
            Ok(text) => Self { text, exact: true },
            Err(error) => Self::inexact(String::from_utf8_lossy(error.as_bytes()).into_owned()),
        }
    }

    fn inexact(text: String) -> Self {
        Self { text, exact: false }
    }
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
        pool_reset: None,
    }
}

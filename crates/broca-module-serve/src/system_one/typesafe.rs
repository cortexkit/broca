//! TypeSafe's classification endpoint (Jev), `POST {base}/systemone` with a bearer token.
//!
//! TypeSafe documents no error body, so a refusal is read by its HTTP status alone, plus the
//! `Retry-After` it may name; the mapping to item codes is the classifier role's (by status).
//! The token comes from the credential vault each call, and is never logged or returned.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use broca_core::provider::BeforeAttempt;
use broca_provider::{build_provider_http_client, ProviderHttpClient};

use super::send_once::{Answer, Sender, TIMED_OUT};
use super::{ClassifierProvider, ProviderReply};

// The credential types lived here before a second provider shared them.
pub use super::credential::{CredentialSource, NoCredential, ProviderSecret, VaultCredential};

/// TypeSafe's API base; the endpoint is this plus `/systemone`. A `providers.typesafe.base_url`
/// in broca's config replaces it, as it does for a chat provider.
pub const DEFAULT_BASE_URL: &str = "https://api.typesafe.ai/v1";

/// The credential TypeSafe calls present.
pub const CREDENTIAL_ID: &str = "apikey:typesafe";

/// The TypeSafe client.
#[derive(Clone)]
pub struct TypeSafe {
    http: ProviderHttpClient,
    endpoint: url::Url,
    credential: Arc<dyn CredentialSource>,
    attempt_timeout: Duration,
}

impl TypeSafe {
    /// A client for `base_url` (`None` for [`DEFAULT_BASE_URL`]).
    pub fn new(
        base_url: Option<&str>,
        credential: Arc<dyn CredentialSource>,
        attempt_timeout: Duration,
    ) -> Result<Self, String> {
        let base = base_url.unwrap_or(DEFAULT_BASE_URL).trim_end_matches('/');
        let endpoint = url::Url::parse(&format!("{base}/systemone"))
            .map_err(|e| format!("TypeSafe base URL {base:?}: {e}"))?;
        if endpoint.host_str().is_none() {
            return Err(format!("TypeSafe base URL {base:?} names no host"));
        }
        Ok(Self {
            http: build_provider_http_client(),
            endpoint,
            credential,
            attempt_timeout,
        })
    }

    pub fn endpoint(&self) -> &url::Url {
        &self.endpoint
    }
}

/// `Retry-After` in whole seconds, as milliseconds. An HTTP-date form is not read: the
/// provider documents none, and an unread wait leaves the error to the caller.
pub(crate) fn retry_after_ms(headers: &reqwest::header::HeaderMap) -> Option<u64> {
    let seconds: u64 = headers
        .get(reqwest::header::RETRY_AFTER)?
        .to_str()
        .ok()?
        .trim()
        .parse()
        .ok()?;
    seconds.checked_mul(1000)
}

#[async_trait]
impl ClassifierProvider for TypeSafe {
    fn with_credential(
        &self,
        credential: Arc<dyn CredentialSource>,
    ) -> Option<Arc<dyn ClassifierProvider>> {
        Some(Arc::new(Self {
            credential,
            ..self.clone()
        }))
    }
    fn with_send_check(
        &self,
        check: Arc<dyn BeforeAttempt>,
    ) -> Option<Arc<dyn ClassifierProvider>> {
        Some(Arc::new(Self {
            http: self.http.clone().with_send_check(check),
            ..self.clone()
        }))
    }
    fn egress_host(&self) -> String {
        self.endpoint.host_str().unwrap_or_default().to_owned()
    }

    fn credential_id(&self) -> Option<String> {
        self.credential.credential_id()
    }

    fn credential(&self) -> Option<Arc<dyn CredentialSource>> {
        Some(self.credential.clone())
    }

    async fn call(&self, body: String) -> ProviderReply {
        let secret = match self.credential.secret().await {
            Ok(secret) => secret,
            Err(error) => return error.into(),
        };
        let sender = Sender {
            http: &self.http,
            limit: self.attempt_timeout,
            retry_after: retry_after_ms,
            timed_out: TIMED_OUT,
        };
        let mut request = sender
            .post(self.endpoint.clone())
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .body(body);
        if let Some(secret) = &secret {
            if let Some(refused) = secret.refuse_endpoint(self.endpoint.as_str()) {
                return ProviderReply::Credential(refused);
            }
            request = request.bearer_auth(&secret.token);
        }
        match sender.send_once(request.build()).await {
            Err(failure) => *failure,
            Ok(Answer {
                status: 200, body, ..
            }) => ProviderReply::AttributedAnswer {
                body,
                auth_selection: secret.as_ref().and_then(|s| s.auth_selection.clone()),
                account_ref: secret.and_then(|s| s.account_id),
            },
            Ok(Answer {
                status,
                retry_after_ms,
                ..
            }) => ProviderReply::Status {
                status,
                retry_after_ms,
            },
        }
    }
}

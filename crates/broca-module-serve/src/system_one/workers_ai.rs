//! Cloudflare Workers AI transport for the System One models.
//!
//! One item is one `POST {base}/accounts/{account_id}/ai/run/@cf/cloudflare/{model}` with
//! `authorization: Bearer <token>`, `base` being `https://api.cloudflare.com/client/v4`.
//! For Clef the body is the classifier role's provider request, `{model, state, questions, images?}`,
//! with `model` `"clef"` or `"clef-flash"`. Sources, read 2026-10-22:
//!
//! - the model pages, <https://developers.cloudflare.com/workers-ai/models/clef/> and
//!   <https://developers.cloudflare.com/workers-ai/models/clef-flash/>, with their input and
//!   output schemas (`schema-input.json`, `schema-output.json` beside each page): the request
//!   fields above, and the result `{model, answers, usage: {input_tokens, output_tokens}}`;
//! - the REST guide, <https://developers.cloudflare.com/workers-ai/get-started/rest-api/>:
//!   the bearer token, and the API's reply envelope `{result, success, errors, messages}`;
//! - the error reference, <https://developers.cloudflare.com/workers-ai/platform/errors/>:
//!   each error is an HTTP status with an internal code in `errors[].code` (3036 daily
//!   allocation used, 3040 out of capacity, 5007 no such model, 5035 paid plan, ...).
//!
//! A 200 whose envelope says `success: true` is answered with the `result` member's exact text,
//! so the engine reads the provider's answers and usage as Cloudflare spelled them. Any other
//! reply is a [`ProviderReply::WorkersAiError`] carrying the status and the first error code;
//! the engine maps it through the classifier role's Workers AI table.
//!
//! The token and the account id come from the vault credential
//! `apikey:cloudflare-workers-ai` on every call. The account id is part of the URL, so no
//! transport error text, URL or request detail leaves this module: an error is reduced to its
//! kind.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use broca_core::provider::BeforeAttempt;
use broca_provider::{build_provider_http_client, ProviderHttpClient};
use cortexkit_model_batch::status::workers_ai_codes;
use serde::Deserialize;
use serde_json::value::RawValue;

use super::credential::CredentialSource;
use super::send_once::{Sender, TIMED_OUT};
use super::{
    refusal_fields, ClassifierProvider, CredentialRefusalProof, ProviderReply, ReportedErrorUsage,
};

/// The Cloudflare API base; a `providers.cloudflare-workers-ai.base_url` in broca's config
/// replaces it, as it does for a chat provider.
pub const DEFAULT_BASE_URL: &str = "https://api.cloudflare.com/client/v4";

use broca_provider::workers_ai::is_account_id;
/// The catalog provider id, which is also the key of its base-URL override.
pub use broca_provider::workers_ai::PROVIDER_ID;

/// The credential Workers AI calls present. The vault returns the account id with the token.
pub const CREDENTIAL_ID: &str = "apikey:cloudflare-workers-ai";

/// Clef's model path, as it follows `/ai/run/` in the URL.
pub const CLEF_MODEL_PATH: &str = "@cf/cloudflare/clef";
/// Clef-flash's model path.
pub const CLEF_FLASH_MODEL_PATH: &str = "@cf/cloudflare/clef-flash";

/// The account path segment used when there is no credential at all. That happens only on
/// broca's mock provider path, where no vault is opened and every request goes to a stand-in;
/// Cloudflare itself would refuse such a request for its missing token anyway.
pub const NO_CREDENTIAL_ACCOUNT: &str = "no-credential";

/// The Workers AI client for one model.
#[derive(Clone)]
pub struct WorkersAi {
    http: ProviderHttpClient,
    base: url::Url,
    model_path: &'static str,
    credential: Arc<dyn CredentialSource>,
    attempt_timeout: Duration,
}

impl WorkersAi {
    /// A client for the model at `model_path` ([`CLEF_MODEL_PATH`] or
    /// [`CLEF_FLASH_MODEL_PATH`], or Clairic's path), under `base_url` (`None` for
    /// [`DEFAULT_BASE_URL`]).
    pub fn new(
        base_url: Option<&str>,
        model_path: &'static str,
        credential: Arc<dyn CredentialSource>,
        attempt_timeout: Duration,
    ) -> Result<Self, String> {
        let base_text = base_url.unwrap_or(DEFAULT_BASE_URL).trim_end_matches('/');
        let base = url::Url::parse(base_text)
            .map_err(|e| format!("Workers AI base URL {base_text:?}: {e}"))?;
        if base.host_str().is_none() || base.cannot_be_a_base() {
            return Err(format!("Workers AI base URL {base_text:?} names no host"));
        }
        Ok(Self {
            http: build_provider_http_client(),
            base,
            model_path,
            credential,
            attempt_timeout,
        })
    }

    /// The endpoint for `account_id`. It holds the account id, so it is never logged.
    pub fn endpoint_for(&self, account_id: &str) -> Result<url::Url, String> {
        if !is_account_id(account_id) {
            // The value itself is not shown: it is a credential field.
            return Err(
                "the Cloudflare account id the credential carries is not a plain id".to_owned(),
            );
        }
        let mut url = self.base.clone();
        url.path_segments_mut()
            .map_err(|()| "the Workers AI base URL cannot take a path".to_owned())?
            .pop_if_empty()
            .extend(["accounts", account_id, "ai", "run"])
            .extend(self.model_path.split('/'));
        Ok(url)
    }
}

/// The parts of the Cloudflare API envelope this client reads. `result` is kept as its exact
/// text, so the answers' number spellings reach the caller unchanged.
#[derive(Deserialize)]
struct Envelope<'a> {
    #[serde(borrow, default)]
    result: Option<&'a RawValue>,
    #[serde(default)]
    success: Option<bool>,
    #[serde(default)]
    errors: Vec<EnvelopeError>,
}

#[derive(Deserialize)]
struct EnvelopeError {
    /// Cloudflare's internal error code. Read leniently: a code that is not a whole number
    /// is treated as absent, and the status decides.
    #[serde(default)]
    code: Option<serde_json::Value>,
}

/// The first error code in a reply body, when the body is the API envelope and names one.
fn first_error_code(body: &[u8]) -> Option<u64> {
    let envelope: Envelope<'_> = serde_json::from_slice(body).ok()?;
    envelope
        .errors
        .into_iter()
        .find_map(|error| error.code.as_ref().and_then(serde_json::Value::as_u64))
}

fn entitlement_proof(url: &url::Url, status: u16, body: &[u8]) -> Option<CredentialRefusalProof> {
    if (200..300).contains(&status)
        || url.scheme() != "https"
        || url.host_str() != Some("api.cloudflare.com")
    {
        return None;
    }
    let envelope = refusal_fields(
        std::str::from_utf8(body).ok()?,
        &["errors", "success", "result", "usage", "answers", "output"],
    )?;
    if envelope
        .get("success")
        .is_some_and(|success| success.get() == "true")
        || ["result", "usage", "answers", "output"]
            .into_iter()
            .any(|key| envelope.get(key).is_some_and(|value| value.get() != "null"))
    {
        return None;
    }
    let errors: Vec<&RawValue> = serde_json::from_str(envelope.get("errors")?.get()).ok()?;
    let code = |error: &RawValue| {
        let fields = refusal_fields(error.get(), &["code"])?;
        serde_json::from_str::<u64>(fields.get("code")?.get()).ok()
    };
    let (first, rest) = errors.split_first()?;
    let expected = code(first)?;
    (matches!(
        expected,
        workers_ai_codes::NEEDS_PAID_PLAN
            | workers_ai_codes::MODEL_AGREEMENT
            | workers_ai_codes::ACCOUNT_BLOCKED
    ) && rest.iter().all(|error| code(error) == Some(expected)))
    .then_some(CredentialRefusalProof::WorkersAiEntitlement)
}

/// One attempt's reply, read: the `result` text of a successful 200, or the error.
pub(crate) fn reply_from(
    url: &url::Url,
    status: u16,
    retry_after_ms: Option<u64>,
    body: &[u8],
) -> ProviderReply {
    if status == 200 {
        if let Ok(envelope) = serde_json::from_slice::<Envelope<'_>>(body) {
            let result = envelope
                .result
                .filter(|result| result.get().trim_start().starts_with('{'));
            if let (Some(true), Some(result)) = (envelope.success, result) {
                return ProviderReply::Answered(result.get().as_bytes().to_vec());
            }
        }
        // A 200 that is not a successful envelope carries no answer. The status alone maps
        // to nothing, so the engine records it as a provider error naming any code it gave.
        return ProviderReply::WorkersAiError {
            status,
            code: first_error_code(body),
            retry_after_ms: None,
            reported: None,
            credential_refusal_proof: None,
        };
    }
    ProviderReply::WorkersAiError {
        status,
        code: first_error_code(body),
        retry_after_ms,
        reported: None,
        credential_refusal_proof: entitlement_proof(url, status, body),
    }
}

/// The `result` of a reply body, also of one whose envelope can't be used.
fn metered_result(body: &[u8]) -> Option<&[u8]> {
    #[derive(Deserialize)]
    struct Metered<'a> {
        #[serde(borrow)]
        result: Option<&'a RawValue>,
    }
    let envelope: Metered<'_> = serde_json::from_slice(body).ok()?;
    envelope.result.map(|result| result.get().as_bytes())
}

#[async_trait]
impl ClassifierProvider for WorkersAi {
    fn with_credential(
        &self,
        credential: Arc<dyn CredentialSource>,
    ) -> Option<Arc<dyn ClassifierProvider>> {
        Some(Arc::new(self.with_source(credential)))
    }
    fn with_send_check(
        &self,
        check: Arc<dyn BeforeAttempt>,
    ) -> Option<Arc<dyn ClassifierProvider>> {
        Some(Arc::new(self.checked_by(check)))
    }
    fn egress_host(&self) -> String {
        self.base.host_str().unwrap_or_default().to_owned()
    }

    fn credential_id(&self) -> Option<String> {
        self.credential.credential_id()
    }

    fn credential(&self) -> Option<Arc<dyn CredentialSource>> {
        Some(self.credential.clone())
    }

    async fn call(&self, body: String) -> ProviderReply {
        self.send_with_url(body, |url, response| {
            match reply_from(url, response.status, response.retry_after_ms, response.body) {
                ProviderReply::Answered(body) => ProviderReply::AttributedAnswer {
                    body,
                    auth_selection: response.auth_selection,
                    account_ref: response.account_ref,
                },
                ProviderReply::WorkersAiError {
                    status: 200,
                    code,
                    retry_after_ms,
                    ..
                } => ProviderReply::WorkersAiError {
                    status: 200,
                    code,
                    retry_after_ms,
                    reported: metered_result(response.body).and_then(|result| {
                        ReportedErrorUsage::read(
                            result,
                            response.auth_selection,
                            response.account_ref,
                        )
                    }),
                    credential_refusal_proof: None,
                },
                reply => reply,
            }
        })
        .await
        .unwrap_or_else(|failure| *failure)
    }
}

pub(super) struct HttpResponse<'a> {
    pub status: u16,
    pub retry_after_ms: Option<u64>,
    pub body: &'a [u8],
    pub auth_selection: Option<String>,
    pub account_ref: Option<String>,
}

impl WorkersAi {
    /// The same client for the same model, sending with `credential` instead.
    pub(super) fn with_source(&self, credential: Arc<dyn CredentialSource>) -> Self {
        Self {
            credential,
            ..self.clone()
        }
    }

    /// The same client, asking `check` right before each request.
    pub(super) fn checked_by(&self, check: Arc<dyn BeforeAttempt>) -> Self {
        Self {
            http: self.http.clone().with_send_check(check),
            ..self.clone()
        }
    }

    /// Each role reads its own wire reply. The HTTP request and its credential checks are shared.
    pub(super) async fn send<T>(
        &self,
        body: String,
        read: impl FnOnce(HttpResponse<'_>) -> T,
    ) -> Result<T, Box<ProviderReply>> {
        self.send_with_url(body, |_, response| read(response)).await
    }

    async fn send_with_url<T>(
        &self,
        body: String,
        read: impl FnOnce(&url::Url, HttpResponse<'_>) -> T,
    ) -> Result<T, Box<ProviderReply>> {
        let secret = match self.credential.secret().await {
            Ok(secret) => secret,
            Err(error) => return Err(Box::new(error.into())),
        };
        let auth_selection = secret.as_ref().and_then(|s| s.auth_selection.clone());
        let account_ref = secret.as_ref().and_then(|s| s.account_id.clone());
        let (token, account_id, hosts) = match secret {
            Some(secret) => match secret.account_id {
                Some(account_id) => (Some(secret.token), account_id, Some(secret.hosts)),
                None => {
                    return Err(Box::new(ProviderReply::Credential(format!(
                        "the credential {} carries no Cloudflare account id",
                        self.credential
                            .credential_id()
                            .unwrap_or_else(|| CREDENTIAL_ID.to_owned())
                    ))))
                }
            },
            None => (None, NO_CREDENTIAL_ACCOUNT.to_owned(), None),
        };
        let endpoint = match self.endpoint_for(&account_id) {
            Ok(endpoint) => endpoint,
            Err(message) => return Err(Box::new(ProviderReply::Credential(message))),
        };
        if let Some(Err(refused)) = hosts.map(|hosts| hosts.check_url(endpoint.as_str())) {
            return Err(Box::new(ProviderReply::Credential(refused.message)));
        }
        let sender = Sender {
            http: &self.http,
            limit: self.attempt_timeout,
            retry_after: super::typesafe::retry_after_ms,
            timed_out: TIMED_OUT,
        };
        let mut request = sender
            .post(endpoint.clone())
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .body(body);
        if let Some(token) = token {
            request = request.bearer_auth(token);
        }
        let answer = sender.send_once(request.build()).await?;
        Ok(read(
            &endpoint,
            HttpResponse {
                status: answer.status,
                retry_after_ms: answer.retry_after_ms,
                body: &answer.body,
                auth_selection,
                account_ref,
            },
        ))
    }
}

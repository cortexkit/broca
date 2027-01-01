//! Connects an armed session's payer lane to the provider's final send check.

use std::sync::Arc;

use async_trait::async_trait;
use broca_protocol::{ErrorClass, ProviderError};
use broca_provider::{HandoffCheck, HandoffClaim};
use cortexkit_role_llm_runner::errors::provider_codes::SCOPE_ENDED;
use tokio::time::Instant;

use crate::shared::{PayerClaim, PayerHandle, PayerRefusal};
use crate::spend_limit::{PayerObservationSource, CHECK_BOUND};

#[cfg(test)]
mod tests;

/// A session-scoped check for physical model sends. Install it with
/// [`broca_provider::ProviderHttpClient::with_handoff_check`] to keep the catalog check in place.
pub struct PayerHandoff<O> {
    handle: PayerHandle,
    source: Arc<O>,
}

impl<O: PayerObservationSource + Send + Sync + 'static> PayerHandoff<O> {
    pub fn new(handle: PayerHandle, source: Arc<O>) -> Self {
        Self { handle, source }
    }
}

#[async_trait]
impl<O: PayerObservationSource + Send + Sync + 'static> HandoffCheck for PayerHandoff<O> {
    async fn prepare(&self) -> Result<Box<dyn HandoffClaim>, ProviderError> {
        let deadline = Instant::now() + CHECK_BOUND;
        let claim = self
            .handle
            .prepare(self.source.as_ref(), deadline)
            .await
            .map_err(provider_error)?;
        Ok(Box::new(claim))
    }
}

impl HandoffClaim for PayerClaim {
    fn claim(self: Box<Self>) -> Result<(), ProviderError> {
        (*self).claim().map_err(provider_error)
    }

    #[cfg(all(debug_assertions, feature = "test-hooks"))]
    fn claim_observed_http(
        mut self: Box<Self>,
        attempt: u32,
    ) -> Result<Option<String>, ProviderError> {
        let evidence = self.evidence.take();
        (*self).claim().map_err(provider_error)?;
        Ok(evidence.map(|evidence| evidence.record(attempt)))
    }
}

const LOCAL_FAILURE: &str = "The payer check did not authorize this model send.";

pub(crate) fn is_local_refusal(error: &ProviderError) -> bool {
    error.provider_code.is_none()
        && error.class == ErrorClass::Transient
        && error.message == LOCAL_FAILURE
}

fn provider_error(refusal: PayerRefusal) -> ProviderError {
    let (class, code, message) = match refusal {
        PayerRefusal::OwnerChanged => (
            ErrorClass::Permanent,
            Some("billing_owner_changed"),
            "The billing owner changed, so this model send was withheld.",
        ),
        PayerRefusal::ParentPending => (
            ErrorClass::Transient,
            Some("scope_parent_pending"),
            "The parent scope is pending, so this model send was withheld.",
        ),
        PayerRefusal::ScopeEnded => (
            ErrorClass::Permanent,
            Some(SCOPE_ENDED),
            "The session scope ended, so this model send was withheld.",
        ),
        PayerRefusal::ParentEnded => (
            ErrorClass::Permanent,
            Some(SCOPE_ENDED),
            "The parent scope ended, so this model send was withheld.",
        ),
        PayerRefusal::LocalFailure => (ErrorClass::Transient, None, LOCAL_FAILURE),
        PayerRefusal::NoUsableAnswer => (
            ErrorClass::Transient,
            Some("scope_parent_pending"),
            "The payer could not be confirmed, so this model send was withheld.",
        ),
    };
    ProviderError {
        class,
        message: message.into(),
        provider_code: code.map(str::to_owned),
        status: None,
        retry_after_secs: None,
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
        pool_reset: None,
        media_failure: None,
    }
}

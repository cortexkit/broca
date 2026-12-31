use broca_protocol::error::{ErrorClass, ProviderError, BILLING_EXHAUSTED};

use super::{Attempt, PrepaidRefusal};
use crate::codec::{DecodeError, DecodeErrorKind};

fn invalid(at: &'static str, why: &'static str) -> DecodeError {
    DecodeError::new(at, DecodeErrorKind::BadValue(why))
}

impl PrepaidRefusal {
    pub(crate) fn validated_http_status(&self) -> Result<u32, DecodeError> {
        if self.credential_id.is_empty() {
            return Err(invalid(
                "PrepaidRefusal.credential_id",
                "empty credential id",
            ));
        }
        if self.routed_account.is_empty() {
            return Err(invalid(
                "PrepaidRefusal.routed_account",
                "empty routed account",
            ));
        }
        let at = "PrepaidRefusal.error";
        let json = self.error.parse();
        // Serde's error may include text from the private provider error.
        let error: ProviderError = serde_json::from_value(json.clone())
            .map_err(|_| invalid(at, "expected a provider error"))?;
        if serde_json::to_value(&error).ok().as_ref() != Some(&json) {
            return Err(invalid(at, "provider error would lose evidence"));
        }
        if error.class != ErrorClass::Permanent {
            return Err(invalid(at, "expected a permanent provider error"));
        }
        let status = error
            .status
            .filter(|status| (400..=499).contains(status))
            .ok_or_else(|| invalid(at, "expected a 4xx HTTP status"))?;
        if error.provider_code.as_deref() != Some(BILLING_EXHAUSTED) {
            return Err(invalid(at, "expected the billing_exhausted code"));
        }
        if error
            .credential_id
            .as_ref()
            .is_some_and(|id| id != &self.credential_id)
        {
            return Err(invalid(at, "credential id differs from the grant"));
        }
        if error
            .account_ref
            .as_ref()
            .is_some_and(|id| id != &self.routed_account)
        {
            return Err(invalid(at, "account reference differs from the grant"));
        }
        if error.affordable_max_tokens.is_some()
            || error.limit_window.is_some()
            || error.resets_at_ms.is_some()
            || error.resets_at_source.is_some()
            || error.pool_reset.is_some()
            || error.account_continue.is_some()
        {
            return Err(invalid(
                at,
                "provider error has quota, affordability or routing evidence",
            ));
        }
        Ok(u32::from(status))
    }
}

impl Attempt {
    pub(crate) fn validate_prepaid_refusal(&self) -> Result<(), DecodeError> {
        let Some(refusal) = &self.prepaid_refusal else {
            return Ok(());
        };
        let status = refusal.validated_http_status()?;
        let at = "Attempt.prepaid_refusal";
        if self.outcome != "http_error" || self.http_status != Some(status) {
            return Err(invalid(
                at,
                "attempt must be an HTTP error with the refusal's status",
            ));
        }
        if self
            .served_account_ref
            .as_ref()
            .is_some_and(|account| account != &refusal.routed_account)
        {
            return Err(invalid(at, "served account differs from the grant"));
        }
        if !self.is_cut()
            || self.reached_cache == Some(true)
            || self.requested_cache_ttl_ms.is_some()
        {
            return Err(invalid(at, "attempt was a warm or carries cache evidence"));
        }
        if self.first_content_at_ms.is_some()
            || self.last_content_at_ms.is_some()
            || self.stopped_usage.is_some()
            || !self.estimated.is_empty()
            || self.stopped_after_start.is_some()
        {
            return Err(invalid(
                at,
                "attempt carries content or stopped-request evidence",
            ));
        }
        if self.transport.as_deref() == Some("websocket") {
            return Err(invalid(at, "attempt used WebSocket transport"));
        }
        Ok(())
    }
}

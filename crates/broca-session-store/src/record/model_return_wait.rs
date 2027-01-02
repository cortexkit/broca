use super::Pause;
use broca_protocol::{ErrorClass, PauseReason, ProviderError};

/// A wait for routing to admit the old model again. The pause has no provider
/// attempt to witness it; its routing admission must match the saved question.
pub struct ModelReturnWait<'a> {
    pub admission_id: &'a str,
    pub wake_ms: u64,
    pub fallback_ms: Option<u64>,
}

impl<'a> ModelReturnWait<'a> {
    pub fn from_pause(pause: &'a Pause, error: &'a serde_json::Value) -> Option<Self> {
        if !matches!(
            pause.reason,
            PauseReason::AccountLimit | PauseReason::AuthRequired
        ) || pause.account_limit.is_some()
            || pause.routing_admission.is_some()
            || pause.spend_limit.is_some()
        {
            return None;
        }
        let typed: ProviderError = serde_json::from_value(error.clone()).ok()?;
        if typed.class != ErrorClass::Transient
            || typed.provider_code.as_deref() != Some("model_return_wait")
        {
            return None;
        }
        let wake_ms = typed
            .resets_at_ms
            .filter(|wake| *wake > pause.ts_ms.unwrap_or(0))?;
        Some(Self {
            admission_id: error
                .get("admission_id")?
                .as_str()
                .filter(|id| !id.is_empty())?,
            wake_ms,
            fallback_ms: error.get("fallback_ms").and_then(serde_json::Value::as_u64),
        })
    }
}

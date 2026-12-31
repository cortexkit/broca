use broca_protocol::LogicalServiceTier;
use serde_json::Value;

use super::QueuedSend;
use crate::codec::{DecodeError, DecodeErrorKind};

/// The request slot for a queued send's frozen service tier, including an explicit null.
pub const SERVICE_TIER_LEVEL: &str = "service_tier_level";
/// A separate tier for starting from idle when the send can also join a running turn.
pub const IDLE_SERVICE_TIER_LEVEL: &str = "idle_service_tier_level";

impl QueuedSend {
    /// A validated queued send that must start its own turn on the stored selection.
    pub fn is_selected_turn(&self) -> bool {
        self.delivery.as_deref() == Some("selected_turn") && self.replaces_send_id.is_some()
    }

    pub(crate) fn has_selected_turn_evidence(&self) -> bool {
        self.delivery.as_deref() == Some("selected_turn") || self.replaces_send_id.is_some()
    }

    pub(crate) fn validate(&self) -> Result<(), DecodeError> {
        self.validate_account_opt_in()?;
        super::validate_spend_mode(self.refuse_spend_limit, "QueuedSend.refuse_spend_limit")?;
        let bad = |at, why| DecodeError::new(at, DecodeErrorKind::BadValue(why));
        let selected = self.delivery.as_deref() == Some("selected_turn");
        let predecessor = match (selected, self.replaces_send_id.as_deref()) {
            (false, None) => return Ok(()),
            (true, Some(id)) if !id.is_empty() => id,
            (true, _) => {
                return Err(bad(
                    "QueuedSend.replaces_send_id",
                    "selected_turn requires a nonempty predecessor",
                ));
            }
            (false, Some(_)) => {
                return Err(bad(
                    "QueuedSend.delivery",
                    "replaces_send_id requires selected_turn",
                ));
            }
        };
        if self.submission_id.is_empty() {
            return Err(bad(
                "QueuedSend.submission_id",
                "required for selected_turn",
            ));
        }
        let send_id = self.send_id.as_deref().filter(|id| !id.is_empty());
        let Some(send_id) = send_id else {
            return Err(bad("QueuedSend.send_id", "required for selected_turn"));
        };
        if send_id == predecessor {
            return Err(bad(
                "QueuedSend.replaces_send_id",
                "must differ from send_id",
            ));
        }
        let Some(Value::Object(request)) = self.request.as_ref().map(|request| request.parse())
        else {
            return Err(bad(
                "QueuedSend.request",
                "selected_turn requires a request object",
            ));
        };
        // ModelHandle ignores unknown members. Check the stored shape before any reader uses it.
        let valid_model = request
            .get("model")
            .and_then(Value::as_object)
            .is_some_and(|model| {
                model.len() == 2
                    && ["provider_module_id", "model_id"]
                        .iter()
                        .all(|member| nonempty_string(model.get(*member)))
            });
        if !valid_model {
            return Err(bad(
                "QueuedSend.request.model",
                "expected exactly nonempty provider_module_id and model_id",
            ));
        }
        if request.contains_key("variant") && !nonempty_string(request.get("variant")) {
            return Err(bad(
                "QueuedSend.request.variant",
                "expected a nonempty string",
            ));
        }
        match request.get(SERVICE_TIER_LEVEL) {
            Some(Value::Null) => {}
            Some(Value::String(level)) if LogicalServiceTier::parse(level).is_some() => {}
            _ => {
                return Err(bad(
                    "QueuedSend.request.service_tier_level",
                    "expected a frozen service tier or null",
                ));
            }
        }
        if request.contains_key(IDLE_SERVICE_TIER_LEVEL) {
            return Err(bad(
                "QueuedSend.request.idle_service_tier_level",
                "must be absent for selected_turn",
            ));
        }
        Ok(())
    }
}

fn nonempty_string(value: Option<&Value>) -> bool {
    value
        .and_then(Value::as_str)
        .is_some_and(|id| !id.is_empty())
}

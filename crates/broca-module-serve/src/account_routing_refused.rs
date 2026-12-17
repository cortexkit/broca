//! The request routing refused at a spending limit, kept for the run's spending pause.
//!
//! When `route.account_for` refuses an ordinary admission at a spending limit, the exact params
//! broca sent, after the optional members the router didn't declare were removed, are what the
//! run must ask again once the person approves the spend. They are kept with the sign-in method
//! and conversation key source the request was built from, and the credential a caller pinned
//! when the candidates were that credential alone. Only a refusal at a spending limit keeps
//! anything; an admission routing answers keeps nothing.

use super::*;
use broca_records::record::ConversationKeySource;
use broca_session_store::record::{InvalidRoutingAdmission, RoutingAdmission};

/// A refused request's private evidence. It may name accounts, credentials and the conversation
/// key, so its `Debug` shows none of it.
pub struct RefusedAdmission {
    params: Value,
    auth_method: AuthMethod,
    conversation_key_source: ConversationKeySource,
    pinned_credential_id: Option<String>,
}

impl std::fmt::Debug for RefusedAdmission {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("RefusedAdmission([redacted])")
    }
}

impl RefusedAdmission {
    pub(super) fn new(
        params: Value,
        auth_method: AuthMethod,
        conversation_key_source: ConversationKeySource,
        pinned_credential_id: Option<String>,
    ) -> Self {
        Self {
            params,
            auth_method,
            conversation_key_source,
            pinned_credential_id,
        }
    }

    /// The pause's record of this request for run `run_id`. `base_wire_model_id` is the model id
    /// the run would send without the service mode its render config froze; it is kept only when
    /// that config has a mode (`wire_mode_present`). Evidence the record's validator refuses is
    /// an error, never a partial record.
    pub fn into_record(
        self,
        run_id: &str,
        base_wire_model_id: Option<String>,
        wire_mode_present: bool,
    ) -> Result<RoutingAdmission, InvalidRoutingAdmission> {
        let mut envelope = Map::new();
        envelope.insert("params".into(), self.params);
        envelope.insert("auth_method".into(), json!(self.auth_method.as_token()));
        envelope.insert(
            "conversation_key_source".into(),
            serde_json::to_value(&self.conversation_key_source)
                .map_err(|_| InvalidRoutingAdmission)?,
        );
        if let Some(pinned) = self.pinned_credential_id {
            envelope.insert("pinned_credential_id".into(), json!(pinned));
        }
        if let Some(base) = base_wire_model_id.filter(|_| wire_mode_present) {
            envelope.insert("base_wire_model_id".into(), json!(base));
        }
        RoutingAdmission::from_json(Value::Object(envelope), run_id, wire_mode_present)
    }
}

#[cfg(test)]
#[path = "account_routing_refused_tests.rs"]
mod tests;

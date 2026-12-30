//! Private, post-negotiation evidence of a `route.account_for` admit request.

use std::fmt;

use broca_protocol::{json::Json, AuthMethod, PauseReason};
use broca_records::record::ConversationKeySource;
use serde::{Deserialize, Deserializer, Serialize};

use super::{Pause, SpendLimitQuestion};
use crate::codec::{len_payload, DecodeError, DecodeErrorKind, Raw, Value, Wire};
use crate::held::HeldBytes;

/// Keeps the whole JSON value, even if an older build cannot validate it for replay.
#[derive(Clone, PartialEq, Eq)]
pub struct RoutingAdmission(Json);

impl fmt::Debug for RoutingAdmission {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("RoutingAdmission([redacted])")
    }
}

impl Value for RoutingAdmission {
    const WIRE: Wire = Wire::Len;
    const NAME: &'static str = "Pause.routing_admission";

    fn write(&self, out: &mut Vec<u8>) {
        self.0.write(out);
    }

    fn read(raw: Raw<'_>) -> Result<Self, DecodeError> {
        let bytes = len_payload(raw, Self::NAME)?;
        let bad_json =
            || DecodeError::new(Self::NAME, DecodeErrorKind::BadJson("invalid JSON".into()));
        let text = std::str::from_utf8(bytes).map_err(|_| bad_json())?;
        if let Some(json) = Json::from_canonical_text(text) {
            return Ok(Self(json));
        }
        // Using the shared compact encoding rejects duplicate JSON members instead of
        // normalizing them away. Neither syntax nor spelling errors include the input.
        serde_json::from_str::<serde_json::Value>(text).map_err(|_| bad_json())?;
        Err(DecodeError::new(
            Self::NAME,
            DecodeErrorKind::BadValue("JSON text other than its compact form"),
        ))
    }
}

impl HeldBytes for RoutingAdmission {
    fn heap_bytes(&self) -> usize {
        self.0.heap_bytes()
    }
}

/// A value-free error: even invalid evidence may contain private values.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InvalidRoutingAdmission;

impl fmt::Display for InvalidRoutingAdmission {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("invalid saved routing admission")
    }
}

impl std::error::Error for InvalidRoutingAdmission {}

/// A request whose admission id matches the run and request ids on its spending pause.
#[non_exhaustive]
pub struct ValidatedRoutingAdmission {
    pub params: AdmissionParams,
    pub auth_method: AuthMethod,
    pub conversation_key_source: ConversationKeySource,
    pub pinned_credential_id: Option<String>,
    pub base_wire_model_id: Option<String>,
}

impl ValidatedRoutingAdmission {
    /// The original `route.account_for` params as a JSON value, with no negotiated member added.
    pub fn params_json(&self) -> serde_json::Value {
        serde_json::to_value(&self.params).expect("validated admission params encode as JSON")
    }
}

impl RoutingAdmission {
    /// Validates the exact post-negotiation body and local metadata before recording them.
    /// `wire_mode_present` describes the run's frozen render config, not the routing body.
    pub fn from_json(
        value: serde_json::Value,
        run_id: &str,
        wire_mode_present: bool,
    ) -> Result<Self, InvalidRoutingAdmission> {
        let saved = Self::validate(&value, run_id, wire_mode_present)?;
        // Version 0.4.291 cannot resume Flex, Priority or Spot from a spending
        // pause. Accept these levels on replay only, not on a new pause.
        if saved
            .params
            .service_tier
            .as_deref()
            .and_then(broca_protocol::LogicalServiceTier::parse)
            .is_some_and(|level| level.is_exact_only())
        {
            return Err(InvalidRoutingAdmission);
        }
        Ok(Self(value.into()))
    }

    fn validate(
        value: &serde_json::Value,
        run_id: &str,
        wire_mode_present: bool,
    ) -> Result<ValidatedRoutingAdmission, InvalidRoutingAdmission> {
        let envelope = Envelope::deserialize(value).map_err(|_| InvalidRoutingAdmission)?;
        // Serde accepts sequences for structs and more than one spelling for enum variants.
        // Reject any shape that would change the request or its metadata when written back.
        if serde_json::to_value(&envelope).map_err(|_| InvalidRoutingAdmission)? != *value {
            return Err(InvalidRoutingAdmission);
        }
        let params = &envelope.params;
        // Every request that gets here was made under the run id: when a send asked under another
        // admission id and is refused at a spending limit, it starts no run that could pause.
        if run_id.is_empty()
            || params.admission_id != run_id
            || params.admission_id.chars().nth(128).is_some()
            || params.affinity_model != params.model
            || params.model.is_empty()
            || params.provider.is_empty()
            || params.conversation_key.is_empty()
            || params.conversation_key.chars().nth(256).is_some()
            || params
                .service_tier
                .as_deref()
                .is_some_and(|level| broca_protocol::LogicalServiceTier::parse(level).is_none())
            || params.candidates.view_digest.is_empty()
            || params
                .candidates
                .accounts
                .iter()
                .any(|a| a.account_id.is_empty() || a.credential_id.is_empty())
            || params.decision_id.as_deref() == Some("")
            || params.warm_credential.as_deref() == Some("")
            || params
                .requested_account
                .as_ref()
                .is_some_and(|a| a.credential_id.is_empty())
            || matches!(
                envelope.conversation_key_source,
                ConversationKeySource::Other(_)
            )
            || envelope.pinned_credential_id.as_ref().is_some_and(|id| {
                id.is_empty()
                    || params
                        .candidates
                        .accounts
                        .iter()
                        .any(|a| &a.credential_id != id)
            })
            || envelope
                .base_wire_model_id
                .as_ref()
                .is_some_and(|id| !wire_mode_present || id.is_empty())
        {
            return Err(InvalidRoutingAdmission);
        }
        Ok(ValidatedRoutingAdmission {
            params: envelope.params,
            auth_method: AuthMethod::from_token(&envelope.auth_method)
                .ok_or(InvalidRoutingAdmission)?,
            conversation_key_source: envelope.conversation_key_source,
            pinned_credential_id: envelope.pinned_credential_id,
            base_wire_model_id: envelope.base_wire_model_id,
        })
    }
}

impl Pause {
    pub(crate) fn validate_admission_boundary(&self) -> Result<(), InvalidRoutingAdmission> {
        match self.spend_limit.as_deref() {
            Some(spend)
                if self.reason == PauseReason::SpendLimit
                    && spend.question == SpendLimitQuestion::RoutingAdmission
                    && spend.request_id == self.run_id =>
            {
                Ok(())
            }
            _ => Err(InvalidRoutingAdmission),
        }
    }

    /// `Ok(None)` means legacy evidence was never stored. An error is not permission to
    /// reconstruct the request; keep the run on this pause, where it can still be cancelled.
    pub fn validated_routing_admission(
        &self,
        wire_mode_present: bool,
    ) -> Result<Option<ValidatedRoutingAdmission>, InvalidRoutingAdmission> {
        let Some(held) = &self.routing_admission else {
            return Ok(None);
        };
        let result = self.validate_admission_boundary().and_then(|()| {
            RoutingAdmission::validate(&held.0.parse(), &self.run_id, wire_mode_present)
        });
        if result.is_err() {
            tracing::warn!("saved routing admission could not be validated");
        }
        result.map(Some)
    }
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Envelope {
    params: AdmissionParams,
    auth_method: String,
    conversation_key_source: ConversationKeySource,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pinned_credential_id: Option<String>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    base_wire_model_id: Option<String>,
}

/// Validated shape of the `route.account_for` body, with candidates in their original order.
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct AdmissionParams {
    pub provider: String,
    pub model: String,
    affinity_model: String,
    pub conversation_key: String,
    pub admission_id: String,
    mode: AdmitMode,
    caller: Caller,
    pub initial_input_bytes: u64,
    initial_input_estimated: True,
    pub hold_wait_max_s: u64,
    pub candidates: AdmissionCandidates,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub decision_id: Option<String>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub service_tier: Option<String>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub pool: Option<String>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    requested_account: Option<RequestedAccount>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    head_turn: Option<True>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub warm_credential: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct AdmissionCandidates {
    pub view_digest: String,
    pub accounts: Vec<AdmissionCandidate>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct AdmissionCandidate {
    pub account_id: String,
    pub credential_id: String,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct RequestedAccount {
    credential_id: String,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Caller {
    runner: Runner,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum Runner {
    Broca,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum AdmitMode {
    Admit,
}

/// These members have only one legal value when present.
#[derive(Clone, Copy, Deserialize, Serialize)]
#[serde(try_from = "bool", into = "bool")]
struct True;

impl TryFrom<bool> for True {
    type Error = InvalidRoutingAdmission;

    fn try_from(value: bool) -> Result<Self, Self::Error> {
        value.then_some(Self).ok_or(InvalidRoutingAdmission)
    }
}

impl From<True> for bool {
    fn from(_: True) -> Self {
        true
    }
}

/// An optional member may be omitted, but explicit null is not its wire type.
fn present<'de, D: Deserializer<'de>, T: Deserialize<'de>>(de: D) -> Result<Option<T>, D::Error> {
    T::deserialize(de).map(Some)
}

//! Private, post-negotiation evidence of a `route.account_for` admit request.

use std::fmt;

use broca_protocol::{json::Json, AuthMethod, PauseReason};
use broca_records::record::ConversationKeySource;
use cortexkit_role_routing::account::{OtherKey, MAX_LIMITED_KEYS};
use serde::{Deserialize, Deserializer, Serialize};

use super::{Pause, Record, RunStart, SpendLimitQuestion};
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
        read_private_json(raw, Self::NAME).map(Self)
    }
}

pub(super) fn read_private_json(raw: Raw<'_>, at: &'static str) -> Result<Json, DecodeError> {
    let bytes = len_payload(raw, at)?;
    let bad_json = || DecodeError::new(at, DecodeErrorKind::BadJson("invalid JSON".into()));
    let text = std::str::from_utf8(bytes).map_err(|_| bad_json())?;
    if let Some(json) = Json::from_canonical_text(text) {
        return Ok(json);
    }
    // The compact encoding rejects duplicate members instead of normalizing them away.
    // Neither syntax nor spelling errors include the input.
    serde_json::from_str::<serde_json::Value>(text).map_err(|_| bad_json())?;
    Err(DecodeError::new(
        at,
        DecodeErrorKind::BadValue("JSON text other than its compact form"),
    ))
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

/// A checked view of saved routing request evidence. A queued check proves neither pause
/// identity nor permission to use the request; use the start-aware pause accessor for replay.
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

    fn require_wire_mode(self, wire_mode_present: bool) -> Result<Self, InvalidRoutingAdmission> {
        if self.base_wire_model_id.is_some() && !wire_mode_present {
            return Err(InvalidRoutingAdmission);
        }
        Ok(self)
    }
}

impl RoutingAdmission {
    pub(super) fn validate_key_search(&self) -> Result<(), InvalidRoutingAdmission> {
        let admission = Self::parse_saved(&self.0.parse())?;
        admission.params.other_key.ok_or(InvalidRoutingAdmission)?;
        Ok(())
    }

    /// Validates the exact post-negotiation body and local metadata before recording them.
    /// `wire_mode_present` describes the run's frozen render config, not the routing body.
    pub fn from_json(
        value: serde_json::Value,
        run_id: &str,
        wire_mode_present: bool,
    ) -> Result<Self, InvalidRoutingAdmission> {
        Self::validate_pause(&value, run_id, wire_mode_present)?;
        Ok(Self(value.into()))
    }

    fn validate_pause(
        value: &serde_json::Value,
        expected_id: &str,
        wire_mode_present: bool,
    ) -> Result<ValidatedRoutingAdmission, InvalidRoutingAdmission> {
        let admission = Self::parse_saved(value)?;
        let params = &admission.params;
        // The ordinary pause constructor supplies the run id. The marked reader supplies the
        // queued placement id only after checking the start and the pause's request id.
        if params.admission_id != expected_id || params.card.is_some() || params.other_key.is_some()
        {
            return Err(InvalidRoutingAdmission);
        }
        admission.require_wire_mode(wire_mode_present)
    }

    /// Validate saved queued evidence and return just the bound admission id. If the evidence
    /// includes the provider's base model id for a tier downgrade, access still requires a wire mode.
    pub(crate) fn validate_queued_shape(
        value: &serde_json::Value,
        submission_id: &str,
    ) -> Result<String, InvalidRoutingAdmission> {
        Self::parse_queued(value, submission_id).map(|admission| admission.params.admission_id)
    }

    pub(crate) fn validate_queued(
        value: &serde_json::Value,
        submission_id: &str,
        wire_mode_present: bool,
    ) -> Result<ValidatedRoutingAdmission, InvalidRoutingAdmission> {
        Self::parse_queued(value, submission_id)?.require_wire_mode(wire_mode_present)
    }

    fn parse_queued(
        value: &serde_json::Value,
        submission_id: &str,
    ) -> Result<ValidatedRoutingAdmission, InvalidRoutingAdmission> {
        let admission = Self::parse_saved(value)?;
        if !is_queued_admission_id(submission_id, &admission.params.admission_id)
            || admission.params.other_key.is_some()
        {
            return Err(InvalidRoutingAdmission);
        }
        Ok(admission)
    }

    /// A queued question and the pause that takes it must accept the same service levels.
    /// Their callers still check the enclosing IDs and whether a card is allowed.
    pub(super) fn parse_saved(
        value: &serde_json::Value,
    ) -> Result<ValidatedRoutingAdmission, InvalidRoutingAdmission> {
        let envelope = Envelope::deserialize(value).map_err(|_| InvalidRoutingAdmission)?;
        // Serde accepts sequences for structs and more than one spelling for enum variants.
        // Reject any shape that would change the request or its metadata when written back.
        if serde_json::to_value(&envelope).map_err(|_| InvalidRoutingAdmission)? != *value {
            return Err(InvalidRoutingAdmission);
        }
        let params = &envelope.params;
        if params.admission_id.is_empty()
            || params.admission_id.chars().nth(128).is_some()
            || params.service_tier.as_deref().is_some_and(|tier| {
                // A new service-tier value must not expand the saved format automatically.
                !matches!(
                    tier,
                    "standard" | "fast" | "ultrafast" | "priority" | "flex" | "spot"
                ) || broca_protocol::LogicalServiceTier::parse(tier).is_none()
            })
            || !params.first_request_fits()
            || params.caller.is_some() == params.other_key.is_some()
            || (params.other_key.is_some()
                && (params.request_input_tokens.is_some()
                    || params.expected_cache_read_tokens.is_some()
                    || params.run_id.is_some()))
            || params.affinity_model != params.model
            || params.model.is_empty()
            || params.provider.is_empty()
            || params.conversation_key.is_empty()
            || params.conversation_key.chars().nth(256).is_some()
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
            || envelope.base_wire_model_id.as_deref() == Some("")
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

pub(super) fn is_queued_admission_id(submission_id: &str, id: &str) -> bool {
    let Some(run_id) = submission_id
        .strip_prefix("sub-")
        .filter(|run| !run.is_empty())
    else {
        return false;
    };
    // The general ownership check also accepts uppercase. A second id must use lowercase.
    broca_records::admission_id::is_of_run(id, run_id)
        && (id == run_id
            || id
                .rsplit_once(':')
                .is_some_and(|(_, suffix)| !suffix.bytes().any(|byte| byte.is_ascii_uppercase())))
}

impl Pause {
    pub(crate) fn is_routing_admission_question(&self) -> bool {
        self.spend_limit
            .as_ref()
            .is_some_and(|spend| spend.question == SpendLimitQuestion::RoutingAdmission)
    }

    pub(crate) fn claims_second_admission(&self) -> bool {
        self.spend_limit.as_deref().is_some_and(|spend| {
            spend.question == SpendLimitQuestion::RoutingAdmission
                && (spend.request_id != self.run_id
                    || self.routing_admission.as_ref().is_some_and(|held| {
                        held.0.parse()["params"]["admission_id"]
                            .as_str()
                            .is_some_and(|id| id != self.run_id)
                    }))
        })
    }

    /// Validates replay evidence against the saved start. A replacement id only identifies
    /// a question within the full run id; different runs may share the same shortened prefix.
    /// For a replacement, compare the saved level with the level applied in `render`,
    /// not the one requested in `RunStart.service_tier`.
    /// Only unmarked routing pauses may lack saved evidence. Other spending questions keep
    /// their own ids and do not use routing admission evidence.
    pub fn validated_routing_admission_for_start(
        &self,
        start: &RunStart,
        render: &serde_json::Value,
    ) -> Result<Option<ValidatedRoutingAdmission>, InvalidRoutingAdmission> {
        let wire_mode_present = render
            .get("wire_mode")
            .is_some_and(serde_json::Value::is_string);
        let marker = start
            .queued_placement_id()
            .map_err(|_| InvalidRoutingAdmission)?;
        if self.run_id != start.run_id {
            return Err(InvalidRoutingAdmission);
        }
        let Some(marker) = marker.filter(|_| self.is_routing_admission_question()) else {
            if self.claims_second_admission() {
                return Err(InvalidRoutingAdmission);
            }
            return self.validated_routing_admission(wire_mode_present);
        };
        if self.reason != PauseReason::SpendLimit
            || self
                .spend_limit
                .as_deref()
                .is_none_or(|spend| spend.request_id != marker)
        {
            return Err(InvalidRoutingAdmission);
        }
        let held = self
            .routing_admission
            .as_ref()
            .ok_or(InvalidRoutingAdmission)?;
        let admission =
            RoutingAdmission::validate_pause(&held.0.parse(), marker, wire_mode_present)?;
        if admission
            .params
            .service_tier
            .as_deref()
            .is_some_and(|tier| tier != broca_protocol::frozen_service_tier(render))
        {
            return Err(InvalidRoutingAdmission);
        }
        Ok(Some(admission))
    }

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
            RoutingAdmission::validate_pause(&held.0.parse(), &self.run_id, wire_mode_present)
        });
        if result.is_err() {
            tracing::warn!("saved routing admission could not be validated");
        }
        result.map(Some)
    }
}

/// Whether the records show a run changing accounts at a quota wall. A resume writes its
/// `AuthRefrozen` between the sequence immediately before its append (`resumed_from_seq`)
/// and its `Resumed` record. A refreeze outside all such intervals is a move. A move not in
/// the supplied records (for example one already sealed away) does not count.
pub fn moved_at_a_wall<'a>(
    run_id: &str,
    mut records: impl Iterator<Item = (u64, &'a Record)> + Clone,
) -> bool {
    let resumes: Vec<(u64, u64)> = records
        .clone()
        .filter_map(|(seq, record)| match record {
            Record::Resumed(resumed) if resumed.run_id == run_id => {
                Some((resumed.resumed_from_seq, seq))
            }
            _ => None,
        })
        .collect();
    records.any(|(seq, record)| {
        matches!(record, Record::AuthRefrozen(refrozen) if refrozen.run_id == run_id)
            && !resumes
                .iter()
                .any(|(from, resumed)| *from < seq && seq < *resumed)
    })
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Envelope {
    pub(super) params: AdmissionParams,
    pub(super) auth_method: String,
    pub(super) conversation_key_source: ConversationKeySource,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub(super) pinned_credential_id: Option<String>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub(super) base_wire_model_id: Option<String>,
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
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    caller: Option<Caller>,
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
    card: Option<Card>,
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
    /// The size of the run's first model request, which the router prices its question with.
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub request_input_tokens: Option<u64>,
    /// How much of that size the provider is expected to read from its cache.
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub expected_cache_read_tokens: Option<u64>,
    /// The run's own id, as the budget owner hears it on every step.
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub run_id: Option<String>,
    /// The current admission and credentials that reached their own limit.
    #[serde(
        default,
        deserialize_with = "read_other_key",
        skip_serializing_if = "Option::is_none"
    )]
    pub other_key: Option<OtherKey>,
}

impl AdmissionParams {
    /// Whether the members about the first request fit together (routing contract, group
    /// `account_first_step`). This build doesn't send them yet. It reads them, so that a run a
    /// later build left waiting for an approval can repeat its question here word for word.
    fn first_request_fits(&self) -> bool {
        match self.request_input_tokens {
            None => self.expected_cache_read_tokens.is_none() && self.run_id.is_none(),
            Some(size) => {
                size > 0
                    && self
                        .expected_cache_read_tokens
                        .is_none_or(|cached| cached <= size)
                    && self.run_id.as_deref().is_none_or(|run_id| {
                        !run_id.trim().is_empty()
                            && !run_id.chars().any(char::is_control)
                            && run_id.chars().nth(512).is_none()
                            && broca_records::admission_id::is_of_run(&self.admission_id, run_id)
                    })
            }
        }
    }

    /// Whether the stored request explicitly carries `card: never`.
    pub fn card_never(&self) -> bool {
        matches!(self.card, Some(Card::Never))
    }

    /// The credential named in the stored request's `requested_account`, if any.
    pub fn requested_account_credential_id(&self) -> Option<&str> {
        self.requested_account
            .as_ref()
            .map(|account| account.credential_id.as_str())
    }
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
#[serde(rename_all = "snake_case")]
enum Card {
    Never,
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

fn read_other_key<'de, D: Deserializer<'de>>(de: D) -> Result<Option<OtherKey>, D::Error> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Members {
        admission_id: String,
        limited_keys: Vec<String>,
    }
    let members = Members::deserialize(de)?;
    if members.admission_id.is_empty()
        || members.admission_id.chars().nth(128).is_some()
        || !valid_limited_keys(members.limited_keys.iter().map(String::as_str), 1)
    {
        return Err(serde::de::Error::custom("invalid other_key members"));
    }
    Ok(Some(OtherKey::new(
        members.admission_id,
        members.limited_keys,
    )))
}

pub(super) fn valid_limited_keys<'a>(
    mut keys: impl ExactSizeIterator<Item = &'a str>,
    minimum: usize,
) -> bool {
    let mut seen = std::collections::BTreeSet::new();
    (minimum..=MAX_LIMITED_KEYS).contains(&keys.len())
        && keys.all(|key| !key.is_empty() && seen.insert(key))
}

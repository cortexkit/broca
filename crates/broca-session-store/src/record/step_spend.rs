use std::fmt;

use broca_protocol::spend_budget::{decode_verdict_ask, CardPolicy, Kind, UnpricedVerdictRequest};
use serde::{Deserialize, Serialize};

use super::routing_admission::read_private_json;
use crate::codec::{len_payload, put_varint, DecodeError, DecodeErrorKind, Raw, Value, Wire};
use crate::held::HeldBytes;

const MAX_TERMS_BYTES: usize = 16 * 1024;

/// Which question the saved terms describe, not whether the question was answered.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u64)]
pub enum StepSpendPhase {
    Lookup = 1,
    Extension = 2,
    Placement = 3,
}

impl Value for StepSpendPhase {
    const WIRE: Wire = Wire::Varint;
    const NAME: &'static str = "StepSpendQuestion.phase";

    fn write(&self, out: &mut Vec<u8>) {
        put_varint(out, *self as u64);
    }

    fn read(raw: Raw<'_>) -> Result<Self, DecodeError> {
        match raw {
            Raw::Varint(1) => Ok(Self::Lookup),
            Raw::Varint(2) => Ok(Self::Extension),
            Raw::Varint(3) => Ok(Self::Placement),
            _ => Err(bad(Self::NAME, "invalid step spend phase")),
        }
    }
}

impl HeldBytes for StepSpendPhase {
    fn heap_bytes(&self) -> usize {
        0
    }
}

crate::message! {
    private fields;
    @closed
    /// Private ledger evidence of an intended spending check for one provider step.
    /// It records neither an answer nor permission to spend.
    #[derive(Clone, PartialEq, Eq, Serialize)]
    pub struct StepSpendQuestion {
        #[serde(skip_serializing)]
        1 req run_id: String,
        #[serde(skip_serializing)]
        2 req step_id: u64,
        #[serde(skip_serializing)]
        3 req placement_id: String,
        #[serde(skip_serializing)]
        4 req issuer: String,
        #[serde(skip_serializing)]
        5 req started_at_ms: u64,
        #[serde(skip_serializing)]
        6 req credential_id: String,
        #[serde(skip_serializing)]
        7 req phase: StepSpendPhase,
        #[serde(skip_serializing)]
        8 req terms: StepSpendTerms,
    } => StepSpendQuestion::validate
}

/// Identifiers and timing that associate a spend question with a provider step and sign-in.
pub struct StepSpendQuestionInput {
    pub run_id: String,
    pub step_id: u64,
    pub placement_id: String,
    pub issuer: String,
    pub started_at_ms: u64,
    pub credential_id: String,
    pub phase: StepSpendPhase,
}

impl StepSpendQuestion {
    /// Build evidence from compact, canonical terms JSON. A lookup retains the target step price,
    /// not the zero sent to discover an existing hold.
    pub fn new(input: StepSpendQuestionInput, terms_json: &str) -> Result<Self, DecodeError> {
        let question = Self {
            run_id: input.run_id,
            step_id: input.step_id,
            placement_id: input.placement_id,
            issuer: input.issuer,
            started_at_ms: input.started_at_ms,
            credential_id: input.credential_id,
            phase: input.phase,
            terms: StepSpendTerms::read(Raw::Len(terms_json.as_bytes()))?,
        };
        question.validate()?;
        Ok(question)
    }

    pub fn run_id(&self) -> &str {
        &self.run_id
    }

    pub fn step_id(&self) -> u64 {
        self.step_id
    }

    pub fn placement_id(&self) -> &str {
        &self.placement_id
    }

    /// The module that was asked. Empty when nobody was there to ask.
    pub fn issuer(&self) -> &str {
        &self.issuer
    }

    pub fn started_at_ms(&self) -> u64 {
        self.started_at_ms
    }

    pub fn credential_id(&self) -> &str {
        &self.credential_id
    }

    pub fn phase(&self) -> StepSpendPhase {
        self.phase
    }

    pub fn terms(&self) -> &StepSpendTerms {
        &self.terms
    }

    pub fn wire_request_id(&self) -> &str {
        self.terms.request_id().unwrap_or(&self.placement_id)
    }

    /// Starting the search uses up the cardless precheck's answer, not an ordinary question.
    pub(crate) fn precheck_for(&self, search: &super::KeySearch) -> bool {
        self.run_id() == search.run_id
            && self.step_id() == search.step_id
            && self.terms().card() == Some(CardPolicy::Never)
    }

    fn validate(&self) -> Result<(), DecodeError> {
        if self.step_id == 0 {
            return Err(bad(Self::NAME, "expected a positive step number"));
        }
        if [self.run_id(), self.placement_id(), self.credential_id()]
            .into_iter()
            // A question that no Spending Tracker was there to hear has no issuer. An extension names
            // a hold, so somebody must have given it.
            .chain(
                Some(self.issuer())
                    .filter(|issuer| !issuer.is_empty() || self.phase == StepSpendPhase::Extension),
            )
            .chain(self.terms.agent_id())
            .chain(self.terms.project_id())
            .chain(self.terms.hold_id())
            .chain(self.terms.request_id())
            .any(|id| id.trim().is_empty() || id.chars().any(char::is_control))
        {
            return Err(bad(Self::NAME, "invalid identifier"));
        }

        match (self.phase, self.terms.hold_id(), self.terms.request_id()) {
            (StepSpendPhase::Extension, Some(_), Some(id)) if id != self.placement_id => {}
            (StepSpendPhase::Lookup | StepSpendPhase::Placement, None, None) => {}
            _ => return Err(bad(Self::NAME, "invalid terms for step spend phase")),
        }
        if self.terms.run_id().is_some_and(|id| id != self.run_id) {
            return Err(bad(Self::NAME, "wire run does not match question"));
        }

        // The extension uses a different wire ID, so validating it cannot validate placement.
        UnpricedVerdictRequest::new(self.placement_id(), Kind::Model)
            .validate()
            .map_err(|_| bad(Self::NAME, "invalid placement request identifier"))?;

        self.terms
            .validate_proposal(self.wire_request_id(), self.credential_id())
    }
}

impl fmt::Debug for StepSpendQuestion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("StepSpendQuestion([redacted])")
    }
}

fn bad(at: &'static str, why: &'static str) -> DecodeError {
    DecodeError::new(at, DecodeErrorKind::BadValue(why))
}

/// The closed set of terms kept for the target step. An absent estimate is unpriced.
#[derive(Clone, PartialEq, Eq)]
pub struct StepSpendTerms(Terms);

// Field order determines the compact ledger encoding. Keep it alphabetical.
#[derive(Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Terms {
    #[serde(skip_serializing_if = "Option::is_none")]
    agent_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    card: Option<CardPolicy>,
    #[serde(skip_serializing_if = "Option::is_none")]
    est_cost_nanos: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    hold_id: Option<String>,
    kind: Kind,
    #[serde(skip_serializing_if = "Option::is_none")]
    project_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    request_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    run_id: Option<String>,
}

impl StepSpendTerms {
    pub fn agent_id(&self) -> Option<&str> {
        self.0.agent_id.as_deref()
    }

    pub fn card(&self) -> Option<CardPolicy> {
        self.0.card
    }

    pub fn est_cost_nanos(&self) -> Option<u64> {
        self.0.est_cost_nanos
    }

    pub fn hold_id(&self) -> Option<&str> {
        self.0.hold_id.as_deref()
    }

    pub fn kind(&self) -> Kind {
        self.0.kind
    }

    pub fn project_id(&self) -> Option<&str> {
        self.0.project_id.as_deref()
    }

    pub fn request_id(&self) -> Option<&str> {
        self.0.request_id.as_deref()
    }

    pub fn run_id(&self) -> Option<&str> {
        self.0.run_id.as_deref()
    }

    fn validate_proposal(&self, request_id: &str, credential_id: &str) -> Result<(), DecodeError> {
        let invalid = || bad(Self::NAME, "invalid step spend proposal");
        let mut proposal = serde_json::to_value(&self.0).map_err(|_| invalid())?;
        let members = proposal.as_object_mut().ok_or_else(invalid)?;
        members.insert("request_id".into(), request_id.into());
        members.insert("credential_id".into(), credential_id.into());
        decode_verdict_ask(&proposal).map_err(|_| invalid())?;
        Ok(())
    }
}

impl Value for StepSpendTerms {
    const WIRE: Wire = Wire::Len;
    const NAME: &'static str = "StepSpendQuestion.terms";

    fn write(&self, out: &mut Vec<u8>) {
        assert!(
            serde_json::to_writer(out, &self.0).is_ok(),
            "step spend terms must serialize"
        );
    }

    fn read(raw: Raw<'_>) -> Result<Self, DecodeError> {
        if len_payload(raw, Self::NAME)?.len() > MAX_TERMS_BYTES {
            return Err(bad(
                Self::NAME,
                "step spend terms exceed the encoded size limit",
            ));
        }
        let json = read_private_json(raw, Self::NAME)?;
        let invalid = || bad(Self::NAME, "invalid step spend terms");
        let terms: Terms = serde_json::from_str(json.text()).map_err(|_| invalid())?;
        if terms.kind != Kind::Model || !matches!(terms.card, None | Some(CardPolicy::Never)) {
            return Err(invalid());
        }
        // Optional members must be absent rather than null. The exact roundtrip also prevents
        // any typed conversion from accepting a second representation of the same terms.
        if serde_json::to_string(&terms).map_err(|_| invalid())? != json.text() {
            return Err(invalid());
        }
        Ok(Self(terms))
    }
}

impl HeldBytes for StepSpendTerms {
    fn heap_bytes(&self) -> usize {
        let Terms {
            agent_id,
            card: _,
            est_cost_nanos: _,
            hold_id,
            kind: _,
            project_id,
            request_id,
            run_id,
        } = &self.0;
        agent_id.heap_bytes()
            + hold_id.heap_bytes()
            + project_id.heap_bytes()
            + request_id.heap_bytes()
            + run_id.heap_bytes()
    }
}

impl fmt::Debug for StepSpendTerms {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("StepSpendTerms([redacted])")
    }
}

#[cfg(test)]
mod tests;

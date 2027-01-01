//! Private evidence of a search for a different key for one provider step.

use std::fmt;

use broca_protocol::json::Json;
use serde::Serialize;

use super::routing_admission::valid_limited_keys;
use super::{RoutingAdmission, StepSpendTerms};
use crate::codec::{DecodeError, DecodeErrorKind};

#[cfg(test)]
pub(crate) mod tests;

crate::values! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
    pub enum KeySearchStage {
        1 Asking,
        2 Placing,
        3 Returning,
        4 Over,
    }
}

crate::message! {
    @closed
    #[derive(Clone, PartialEq, Eq, Serialize)]
    pub struct KeySearch {
        #[serde(skip_serializing)]
        1 req run_id: String,
        #[serde(skip_serializing)]
        2 req step_id: u64,
        #[serde(skip_serializing)]
        3 req round: u64,
        #[serde(skip_serializing)]
        4 req terms: StepSpendTerms,
        #[serde(skip_serializing)]
        5 rep limited: KeySearchLimit,
        #[serde(skip_serializing)]
        6 req stage: KeySearchStage,
        #[serde(skip_serializing)]
        7 opt question: Box<RoutingAdmission>,
        #[serde(skip_serializing)]
        8 opt grant: Box<KeySearchGrant>,
        #[serde(skip_serializing)]
        9 opt grant_terms: StepSpendTerms,
        /// While returning a grant, this is the outcome to keep after both releases succeed.
        #[serde(skip_serializing)]
        10 opt outcome: Box<KeySearchOutcome>,
    } => KeySearch::validate
}

impl KeySearch {
    fn validate(&self) -> Result<(), DecodeError> {
        use KeySearchStage::*;

        if self.round == 0 {
            return Err(bad("KeySearch.round", "expected a positive round"));
        }
        if !valid_limited_keys(
            self.limited
                .iter()
                .map(|limit| limit.credential_id.as_str()),
            0,
        ) {
            return Err(bad(
                "KeySearch.limited",
                "expected at most 64 distinct non-empty keys",
            ));
        }
        let valid_outcome = match self.stage {
            Asking | Placing => self.outcome.is_none(),
            Returning => self
                .outcome
                .as_ref()
                .is_none_or(|outcome| outcome.limit.is_some() && outcome.keys_exhausted.is_none()),
            Over => self.outcome.is_some(),
        };
        if self.question.is_some() != (self.stage == Asking)
            || self.grant.is_some() != matches!(self.stage, Placing | Returning)
            || self.grant_terms.is_some() != (self.stage == Placing)
            || !valid_outcome
        {
            return Err(bad("KeySearch", "invalid fields for key search stage"));
        }
        if let Some(question) = &self.question {
            question.validate_key_search().map_err(|_| {
                bad(
                    "KeySearch.question",
                    "expected a saved request for another key",
                )
            })?;
        }
        Ok(())
    }
}

crate::message! {
    @closed
    #[derive(Clone, PartialEq, Eq)]
    pub struct KeySearchLimit {
        1 req credential_id: String,
        /// The Tracker's compact JSON, including members this reader does not interpret.
        2 req limit: Json,
    } => KeySearchLimit::validate
}

impl KeySearchLimit {
    fn validate(&self) -> Result<(), DecodeError> {
        validate_limit(&self.limit, "KeySearchLimit.limit")
    }
}

crate::message! {
    @closed
    #[derive(Clone, PartialEq, Eq)]
    pub struct KeySearchGrant {
        1 req auth_selection: Json,
        2 req admission_id: String,
        3 opt hold_id: String,
        4 opt issuer: String,
    } => KeySearchGrant::validate
}

impl KeySearchGrant {
    fn validate(&self) -> Result<(), DecodeError> {
        let selection = self.auth_selection.parse();
        let invalid = || {
            bad(
                "KeySearchGrant.auth_selection",
                "invalid saved grant selection",
            )
        };
        let members = selection.as_object().ok_or_else(invalid)?;
        if members
            .get("credential_id")
            .and_then(non_empty_str)
            .is_none()
        {
            return Err(invalid());
        }
        // The current selection names its admission under account_decision. Check both
        // locations so two copies of a retained grant identifier cannot disagree.
        let decision = members
            .get("account_decision")
            .and_then(serde_json::Value::as_object);
        for (name, expected) in [
            ("admission_id", Some(self.admission_id.as_str())),
            ("hold_id", self.hold_id.as_deref()),
            ("issuer", self.issuer.as_deref()),
        ] {
            for value in [members.get(name), decision.and_then(|m| m.get(name))]
                .into_iter()
                .flatten()
            {
                if expected.is_none() || value.as_str() != expected {
                    return Err(invalid());
                }
            }
        }
        Ok(())
    }
}

crate::message! {
    @closed
    #[derive(Clone, PartialEq, Eq)]
    pub struct KeySearchOutcome {
        1 opt limit: Json,
        2 opt keys_exhausted: bool,
    } => KeySearchOutcome::validate
}

impl KeySearchOutcome {
    fn validate(&self) -> Result<(), DecodeError> {
        if self.keys_exhausted == Some(false) {
            return Err(bad(
                "KeySearchOutcome.keys_exhausted",
                "expected true or omission",
            ));
        }
        if let Some(limit) = &self.limit {
            validate_limit(limit, "KeySearchOutcome.limit")?;
        }
        Ok(())
    }
}

crate::message! {
    #[derive(Clone, PartialEq, Eq)]
    pub struct AuthReplaced {
        1 req admission_id: String,
        2 opt hold_id: String,
        3 opt issuer: String,
        4 req used: bool,
    } => AuthReplaced::validate
}

impl AuthReplaced {
    fn validate(&self) -> Result<(), DecodeError> {
        if self.hold_id.is_some() != self.issuer.is_some() {
            return Err(bad(
                "AuthRefrozen.replaces",
                "the hold and issuer must stand together",
            ));
        }
        Ok(())
    }
}

fn validate_limit(limit: &Json, at: &'static str) -> Result<(), DecodeError> {
    let value = limit.parse();
    let scope = value.get("scope").and_then(non_empty_str);
    if scope.is_none()
        || (scope == Some("sign_in") && value.get("id").and_then(non_empty_str).is_none())
    {
        return Err(bad(
            at,
            "expected a limit scope and an identifier for a sign-in limit",
        ));
    }
    Ok(())
}

fn non_empty_str(value: &serde_json::Value) -> Option<&str> {
    value.as_str().filter(|s| !s.is_empty())
}

fn bad(at: &'static str, why: &'static str) -> DecodeError {
    DecodeError::new(at, DecodeErrorKind::BadValue(why))
}

macro_rules! redacted_debug {
    ($($name:ident),+ $(,)?) => {
        $(impl fmt::Debug for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(concat!(stringify!($name), "([redacted])"))
            }
        })+
    };
}

redacted_debug!(
    KeySearch,
    KeySearchLimit,
    KeySearchGrant,
    KeySearchOutcome,
    AuthReplaced
);

use broca_protocol::json::Json;
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;

/// A routing estimate, not proof of what the provider charged. Only a positive choice
/// is evidence. A choice with no estimate and a historical record both omit this field.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "bool", into = "bool")]
pub struct PaidCredits;

impl From<PaidCredits> for bool {
    fn from(_: PaidCredits) -> bool {
        true
    }
}

impl TryFrom<bool> for PaidCredits {
    type Error = &'static str;

    fn try_from(value: bool) -> Result<Self, Self::Error> {
        value
            .then_some(Self)
            .ok_or("paid_credits must be true or absent")
    }
}

/// Independent credit facts read from an attempt's or refresh's stored billing details.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
pub struct PaidCreditDetails {
    /// Routing's estimate for the chosen account.
    #[serde(default, deserialize_with = "PaidCreditDetails::deserialize_member")]
    pub paid_credits: Option<PaidCredits>,
    /// The provider's statement for the send; `false` is an explicit statement.
    #[serde(default, deserialize_with = "PaidCreditDetails::deserialize_member")]
    pub provider_paid_credits: Option<bool>,
}

impl PaidCreditDetails {
    /// Read the two top-level credit members of `Attempt.billing` or `Warmed.billing`.
    /// A malformed member is ignored without losing its sibling or any other billing details.
    pub fn from_billing(billing: Option<&Json>) -> Self {
        billing
            .filter(|details| details.is_object())
            .and_then(|details| serde_json::from_str(details.text()).ok())
            .unwrap_or_default()
    }

    /// Decode one stored credit member, including those in a fork's spend. Ignore malformed
    /// members here so they cannot discard usage. Export types use strict deserialization instead.
    pub fn deserialize_member<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
    where
        D: Deserializer<'de>,
        T: TryFrom<bool>,
    {
        let value = Value::deserialize(deserializer)?;
        Ok(value.as_bool().and_then(|value| T::try_from(value).ok()))
    }
}

#[cfg(test)]
mod tests;

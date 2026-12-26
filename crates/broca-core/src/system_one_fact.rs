//! Sessionless provider measurements in the immutable usage export stream. Pricing belongs
//! to the consumer; batch estimates and frozen ceiling rates never become measurements.

use serde::{Deserialize, Serialize};

use crate::SpendSegment;

crate::billing::fact_wire::usage_fact! {
#[serde(tag = "kind", rename = "system_one")]
pub struct SystemOneFact (legacy_overrides = false) {
    pub fact_id: String,
    pub batch_id: String,
    pub item_index: u64,
    /// The provider id, such as `typesafe`.
    pub provider: String,
    /// The provider's own model id, never prefixed with the provider: `jev-1.13.0`, or
    /// `@cf/cloudflare/clef`, whose id carries slashes of its own.
    pub model: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth_selection: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account_ref: Option<String>,
    /// The agent from the batch's daemon-stamped run scope; absent for flow-scoped batches.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    /// A batch can have its own spending reservation. Keep its id on outbox replay even when
    /// the agent's turn above has a different reservation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub admission_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub flow_id: Option<String>,
    charge_basis_group,
    pub usage: SystemOneUsage,
    pub occurred_at_ms: u64,
}
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SystemOneUsage {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_tokens: Option<u64>,
}

/// The on-disk shape of session facts is unchanged: only sessionless facts and model attempts
/// carry `kind`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(untagged)]
pub enum UsageExportSegment {
    Session(Box<SpendSegment>),
    SystemOne(Box<SystemOneFact>),
    Attempt(Box<crate::billing::attempt::AttemptFact>),
}

impl UsageExportSegment {
    pub fn as_session(&self) -> Option<&SpendSegment> {
        match self {
            Self::Session(segment) => Some(segment),
            Self::SystemOne(_) | Self::Attempt(_) => None,
        }
    }
}

impl<'de> Deserialize<'de> for UsageExportSegment {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = serde_json::Value::deserialize(deserializer)?;
        match value.get("kind").and_then(serde_json::Value::as_str) {
            Some("system_one") => {
                serde_json::from_value(value).map(|fact| Self::SystemOne(Box::new(fact)))
            }
            Some("model_attempt") => {
                serde_json::from_value(value).map(|fact| Self::Attempt(Box::new(fact)))
            }
            None => serde_json::from_value(value).map(|segment| Self::Session(Box::new(segment))),
            Some(kind) => {
                return Err(serde::de::Error::custom(format!(
                    "unknown usage fact kind {kind}"
                )))
            }
        }
        .map_err(serde::de::Error::custom)
    }
}

#[cfg(test)]
mod tests;

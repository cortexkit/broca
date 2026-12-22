use broca_protocol::json::Json;
use serde::{Deserialize, Serialize};

/// A dispatched attempt's logical tiers, stored in telemetry when the session requires
/// `record-fields/v15`.
/// Readers keep unfamiliar strings; the writer checks the applied tier before sending.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AttemptServiceTiers {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requested: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub applied: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub served: Option<String>,
}

impl AttemptServiceTiers {
    /// Runner-owned key, never forwarded from provider telemetry.
    pub const TELEMETRY_KEY: &str = "service_tiers";

    pub fn from_telemetry(telemetry: &Json) -> Option<Self> {
        // Json holds canonical compact text. Most legacy attempts have no tier object.
        if !telemetry.text().contains("\"service_tiers\":") {
            return None;
        }
        #[derive(Deserialize)]
        struct Telemetry {
            service_tiers: Option<AttemptServiceTiers>,
        }
        serde_json::from_str::<Telemetry>(telemetry.text())
            .ok()?
            .service_tiers
    }
}

/// The logical facts together with the independent, raw provider observations. Neither
/// observation is reconstructed from the request or taken from a different attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttemptServiceTierEvidence {
    pub tiers: AttemptServiceTiers,
    pub raw_reported: Option<String>,
    pub speed: Option<String>,
}

impl AttemptServiceTierEvidence {
    pub fn from_record(telemetry: Option<&Json>, billing: Option<&Json>) -> Option<Self> {
        let tiers = AttemptServiceTiers::from_telemetry(telemetry?)?;
        #[derive(Deserialize)]
        struct Billing {
            envelope: Option<Report>,
        }
        #[derive(Default, Deserialize)]
        struct Report {
            service_tier_used: Option<String>,
            speed_used: Option<String>,
        }
        let report = billing
            .and_then(|billing| serde_json::from_str::<Billing>(billing.text()).ok())
            .and_then(|billing| billing.envelope)
            .unwrap_or_default();
        Some(Self {
            tiers,
            raw_reported: report.service_tier_used,
            speed: report.speed_used,
        })
    }
}

#[cfg(test)]
mod tests;

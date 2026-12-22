use broca_protocol::json::Json;
use broca_protocol::provider::AccountLimitDisposition;
use broca_protocol::request::ModelHandle;
use broca_protocol::{LogicalServiceTier, ModelAttempt};
use broca_provider::service_tier::levels::{project_reported_tier, TierRoute};
use broca_provider::spec::WireFamilyId;
use broca_provider::wire::FrozenRenderConfig;
use broca_records::record::AttemptServiceTiers;
use serde::Deserialize;
use serde_json::{Map, Value};

use super::Admission;

#[derive(Debug, Clone)]
pub(in crate::run) struct TierContext {
    account_provider: String,
    family: WireFamilyId,
    direct: bool,
    requested: Option<LogicalServiceTier>,
    applied: LogicalServiceTier,
}

impl TierContext {
    pub(in crate::run) fn of(admission: &Admission, target: Option<&ModelHandle>) -> Option<Self> {
        // Legacy renders named provider parameters or model IDs without declaring a logical
        // level. The same parameter or model ID need not mean the same level on a new run.
        broca_protocol::frozen_applied_service_tier(&admission.render_config)?;
        let frozen = FrozenRenderConfig::deserialize(admission.render_config.as_ref()).ok()?;
        let selected = match target {
            Some(model) => {
                &frozen
                    .refusal_fallback
                    .as_ref()
                    .filter(|target| &target.model == model)?
                    .frozen
            }
            None => &frozen,
        };
        let account_provider = admission.account_route.as_ref().map_or_else(
            || admission.model.provider_module_id.as_str(),
            |route| route.provider.as_str(),
        );
        let direct = admission
            .auth_selection
            .as_ref()
            .and_then(|auth| auth.auth_method.as_deref())
            != Some("gateway");
        Some(Self {
            account_provider: account_provider.to_owned(),
            family: selected.family_id,
            direct,
            requested: selected.service_tier_requested,
            applied: selected.service_tier_applied?,
        })
    }
}

pub(super) fn record(
    attempt: &ModelAttempt,
    tier: Option<&TierContext>,
    disposition: Option<AccountLimitDisposition>,
    telemetry: &mut Map<String, Value>,
) -> Result<Option<Json>, serde_json::Error> {
    // This key is runner-owned even when the attempt didn't dispatch or has a legacy render.
    telemetry.remove(AttemptServiceTiers::TELEMETRY_KEY);
    let mut billing = Map::new();
    if let Some(disposition) = disposition {
        billing.insert(
            "account_limit_disposition".into(),
            serde_json::to_value(disposition)?,
        );
    }
    if let Some(tier) = tier.filter(|_| attempt.sent_at_ms.is_some()) {
        let route = TierRoute::new(&tier.account_provider, None, tier.family, tier.direct);
        let observed = attempt.tier_observation.as_deref();
        let raw = observed.and_then(|report| report.service_tier_used.as_deref());
        let speed = observed.and_then(|report| report.speed_used.as_deref());
        let served = project_reported_tier(route, raw).or_else(|| {
            // A provider can report speed directly or by returning the exact mode-specific model
            // ID. Interpret it only on a route that supports the level; keep unknown speeds raw.
            speed.filter(|speed| {
                route
                    .mappings()
                    .iter()
                    .any(|row| row.level.as_str() == *speed)
            })
        });
        let logical = AttemptServiceTiers {
            requested: tier.requested.map(|level| level.as_str().to_owned()),
            applied: Some(tier.applied.as_str().to_owned()),
            served: served.map(str::to_owned),
        };
        telemetry.insert(
            AttemptServiceTiers::TELEMETRY_KEY.into(),
            serde_json::to_value(logical)?,
        );
        let mut envelope = Map::new();
        if let Some(raw) = raw {
            envelope.insert("service_tier_used".into(), Value::String(raw.into()));
        }
        if let Some(speed) = speed {
            envelope.insert("speed_used".into(), Value::String(speed.into()));
        }
        if !envelope.is_empty() {
            billing.insert("envelope".into(), Value::Object(envelope));
        }
    }
    Ok((!billing.is_empty()).then(|| Value::Object(billing).into()))
}

#[cfg(test)]
mod tests;

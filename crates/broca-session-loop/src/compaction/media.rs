//! Request-local media orchestration; reentering a step does not publish input again.

use broca_core::compaction_v2::request::MediaRide;
use broca_protocol::{
    media_limits::{Fit, MediaLimit, MediaLimits, MediaOver, MediaRefusal},
    ProviderError,
};

/// A refused physical request had no effect. If a crash loses this step's in-memory refusal,
/// the first request can be sent again, bounded by `RESTART_RESENDS`.
#[derive(Default)]
pub(crate) struct Step {
    pub fallback: bool,
    pub pending: Option<Vec<MediaOver>>,
    checked: Vec<MediaLimit>,
    last_resort: bool,
    no_view: bool,
    refused: Option<OriginalRefusal>,
    frozen: bool,
    reentering: bool,
}

pub(crate) struct OriginalRefusal {
    pub detail: MediaRefusal,
    pub error: Box<ProviderError>,
    pub provider: String,
}

impl Step {
    pub fn shape_ride_available(&self) -> bool {
        !self.last_resort && self.checked.is_empty() && self.refused.is_none()
    }

    pub fn prepared(&mut self, frozen: bool, ride: Option<MediaRide>) {
        self.pending = None;
        self.reentering = false;
        self.frozen = frozen;
        if let Some(ride) = ride {
            self.checked
                .extend(ride.checked.iter().map(|limit| limit.limit));
            self.no_view |= !ride.applied;
            if let Some(refused) = self.refused.as_mut() {
                refused.detail.view_applied = ride.applied;
            }
        }
    }

    /// The step's request breaks the limits `over`, so the compaction provider is asked to take
    /// media out before the runner does. The limits aren't stored in the session, so the log line is
    /// the only trace of what the provider was asked.
    pub fn exceeded(&mut self, session: &str, mut over: Vec<MediaOver>, fallback: bool) {
        if self.fallback == fallback {
            over.retain(|limit| !self.checked.contains(&limit.limit));
        }
        self.fallback = fallback;
        for over in &over {
            tracing::info!(
                target: "compaction",
                session,
                limit = ?over.limit,
                value = over.value,
                actual = over.actual,
                "a request's media are over a limit",
            );
        }
        self.pending = (!self.no_view && !over.is_empty()).then_some(over);
        self.last_resort = true;
        self.reentering = true;
    }

    pub fn refused(&mut self, refusal: OriginalRefusal, fallback: bool) {
        self.fallback = fallback;
        self.pending = (!self.no_view).then(|| refusal.detail.limits.clone());
        self.refused = Some(refusal);
        self.reentering = true;
    }

    pub fn take_refusal(&mut self) -> Option<OriginalRefusal> {
        self.refused.take()
    }

    pub fn already_retried(&self) -> bool {
        self.refused.is_some()
    }

    pub fn reentering(&self) -> bool {
        self.reentering
    }

    pub fn replaying(&self) -> bool {
        self.frozen
    }

    pub fn use_fallback(&mut self, fallback: bool) {
        if self.fallback != fallback {
            self.fallback = fallback;
            self.checked.clear();
            self.last_resort = false;
        }
    }

    pub fn fit(&self, managed: bool) -> Fit {
        if !managed {
            Fit::Legacy
        } else if let Some(refusal) = &self.refused {
            Fit::Retry {
                refusal: std::sync::Arc::new(refusal.detail.clone()),
            }
        } else if self.last_resort || self.no_view || self.frozen {
            Fit::LastResort
        } else {
            Fit::Check
        }
    }
}

pub(crate) fn serving_config(config: &serde_json::Value, fallback: bool) -> &serde_json::Value {
    if fallback {
        config.pointer("/refusal_fallback/frozen").unwrap_or(config)
    } else {
        config
    }
}

pub(crate) fn fallback_limits(config: &serde_json::Value) -> Option<MediaLimits> {
    // A one-step fallback does not change the session's model identity or cause a model-change
    // ride. Its request still uses the sending route's limits.
    broca_protocol::media_limits::from_frozen_config(serving_config(config, true))
}

/// Keep transport errors unchanged. RunEnd's existing JSON error object is the only place
/// that publishes the terminal media code and the contract's typed detail.
pub(crate) fn terminal_error_json(
    error: &broca_protocol::ProviderError,
    media: Option<&MediaRefusal>,
    provider: &str,
) -> Result<serde_json::Value, serde_json::Error> {
    use cortexkit_role_llm_runner::errors::{provider_codes, MediaLimitExceededDetail};
    let mut json = serde_json::to_value(error)?;
    if let Some(media) = media {
        let fields = json.as_object_mut().expect("provider error is an object");
        let detail_code = fields.remove("provider_subcode");
        let previous = fields.insert(
            "provider_code".into(),
            provider_codes::MEDIA_LIMIT_EXCEEDED.into(),
        );
        fields.entry("provider").or_insert_with(|| provider.into());
        if let Some(code) = media
            .provider_detail_code
            .clone()
            .map(Into::into)
            .or(detail_code)
            .or(previous)
            .filter(|code| {
                code.as_str()
                    .is_some_and(|code| code != provider_codes::MEDIA_LIMIT_EXCEEDED)
            })
        {
            fields.entry("provider_detail_code").or_insert(code);
        }
        if let Some(limit) = media.limits.first().map(|limit| limit.limit) {
            fields.insert(
                "detail".into(),
                serde_json::to_value(MediaLimitExceededDetail::new(limit))?,
            );
        }
    }
    Ok(json)
}

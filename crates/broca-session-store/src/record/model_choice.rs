use std::fmt;

use serde::Serialize;

use super::{RunStart, SessionRefresh};
use crate::codec::{DecodeError, DecodeErrorKind};

crate::message! {
    /// Evidence that the run follows its session's model selection.
    #[derive(Debug, Clone, PartialEq, Eq, Serialize)]
    pub struct ModelFollow {
        /// The service tier the caller explicitly requested, including `standard`.
        1 opt tier: String,
    }
}

impl RunStart {
    pub(crate) fn validate_model_follow(&self) -> Result<(), DecodeError> {
        let Some(follow) = &self.model_follow else {
            return Ok(());
        };
        let invalid = |at, reason| DecodeError::new(at, DecodeErrorKind::BadValue(reason));
        if follow.tier.as_deref().is_some_and(|tier| {
            // New service tiers must not widen the stored format automatically.
            !matches!(
                tier,
                "standard" | "fast" | "ultrafast" | "priority" | "flex" | "spot"
            ) || broca_protocol::LogicalServiceTier::parse(tier).is_none()
        }) {
            return Err(invalid("ModelFollow.tier", "invalid caller service tier"));
        }
        if self.seeded == Some(true) {
            return Err(invalid(
                "RunStart.model_follow",
                "not valid on a seeded run",
            ));
        }
        if self.route_decision_id.is_some() {
            return Err(invalid(
                "RunStart.model_follow",
                "not valid with a caller route decision",
            ));
        }
        Ok(())
    }
}

crate::values! {
    /// The boundary at which a model choice is requested or takes effect.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
    #[serde(rename_all = "snake_case")]
    pub enum ModelMoment {
        1 NextStep,
        2 NextRun,
    }
}

crate::message! {
    /// Private evidence of the original timing decision, kept for exact repeats.
    #[derive(Clone, PartialEq, Eq, Serialize)]
    pub struct ModelTiming {
        1 req requested: ModelMoment,
        /// The opaque basis supplied with a next-step request.
        #[serde(skip_serializing)]
        2 opt basis: String,
        3 req effective: ModelMoment,
    }
}

impl fmt::Debug for ModelTiming {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ModelTiming")
            .field("requested", &self.requested)
            .field("effective", &self.effective)
            .finish()
    }
}

impl SessionRefresh {
    pub(crate) fn validate_model_timing(&self) -> Result<(), DecodeError> {
        use ModelMoment::NextStep;

        let Some(timing) = &self.model_timing else {
            return Ok(());
        };
        let invalid = |at, reason| DecodeError::new(at, DecodeErrorKind::BadValue(reason));
        if let Some(basis) = &timing.basis {
            if basis.is_empty() || basis.chars().nth(200).is_some() {
                return Err(invalid("ModelTiming.basis", "expected 1 to 200 characters"));
            }
            if timing.requested != NextStep {
                return Err(invalid("ModelTiming.basis", "requires a next-step request"));
            }
        }
        if timing.effective == NextStep
            && (timing.requested != NextStep || timing.basis.is_none() || !self.run_in_progress)
        {
            return Err(invalid(
                "ModelTiming.effective",
                "next step requires a next-step request, a basis and a run in progress",
            ));
        }
        if self.accepted_at_ms.is_none() {
            return Err(invalid(
                "SessionRefresh.accepted_at_ms",
                "required with model timing",
            ));
        }
        if !self.selection.as_ref().is_some_and(|selection| {
            ["provider", "model"].into_iter().all(|member| {
                selection
                    .get(member)
                    .and_then(serde_json::Value::as_str)
                    .is_some_and(|value| !value.is_empty())
            })
        }) {
            return Err(invalid(
                "SessionRefresh.selection",
                "model timing requires nonempty provider and model strings",
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod follow_tests;
#[cfg(test)]
mod tests;

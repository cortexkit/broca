use std::fmt;

use cortexkit_role_llm_runner::{head_selection::PlanModel, service_tier::ServiceTier};
use sha2::{Digest, Sha256};

/// Facts from the starting send, before filling in an inherited model or route.
pub struct SendProvenance {
    pub model_was_omitted: bool,
    pub is_fork: bool,
    pub has_explicit_route: bool,
    pub has_route_decision: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TurnOrigin {
    FollowsSession,
    Pinned,
}

impl TurnOrigin {
    pub fn from_provenance(provenance: Option<SendProvenance>) -> Self {
        match provenance {
            Some(SendProvenance {
                model_was_omitted: true,
                is_fork: false,
                has_explicit_route: false,
                has_route_decision: false,
            }) => Self::FollowsSession,
            _ => Self::Pinned,
        }
    }
}

/// Apply the run's explicit tier only if the caller determined the new route supports it.
/// `resolved_model` already includes any effort substitution; its tier is replaced here.
pub fn effective_selection(
    mut resolved_model: PlanModel,
    plan_tier: Option<ServiceTier>,
    tier_override: Option<ServiceTier>,
    tier_override_supported: bool,
) -> PlanModel {
    resolved_model.service_tier = tier_override
        .filter(|_| tier_override_supported)
        .or(plan_tier);
    resolved_model
}

/// A snapshot of the selection currently in use, not the selection being tried.
pub struct RunningSelection<'a> {
    pub lineage_id: &'a str,
    /// The actual run ID, not an admission or step ID.
    pub run_id: &'a str,
    /// Durable position of the run's start or its latest committed model change, whichever is later.
    /// A grant, failure, drop, or choice that only waits does not advance this position. A commit
    /// back to the original selection does. Do not pass the latest record or step position: the
    /// library cannot detect an incorrect revision.
    pub committed_selection_revision: u64,
    pub origin: TurnOrigin,
    pub effective: &'a PlanModel,
}

/// An opaque basis for a specific running selection. Debug output omits its value.
#[derive(Clone, PartialEq, Eq)]
pub struct SelectionBasis(String);

impl SelectionBasis {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for SelectionBasis {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("SelectionBasis(..)")
    }
}

pub struct SelectionContext<'a> {
    supports_model_change: bool,
    eligible_run: Option<RunningSelection<'a>>,
}

impl<'a> SelectionContext<'a> {
    pub fn new(supports_model_change: bool, running: Option<RunningSelection<'a>>) -> Self {
        Self {
            supports_model_change,
            eligible_run: running
                .filter(|run| supports_model_change && run.origin == TurnOrigin::FollowsSession),
        }
    }

    pub fn eligible(&self) -> bool {
        self.eligible_run.is_some()
    }

    pub(super) fn eligible_run_id(&self) -> Option<&'a str> {
        self.eligible_run.as_ref().map(|run| run.run_id)
    }

    pub fn basis(&self) -> Option<SelectionBasis> {
        let run = self.eligible_run.as_ref()?;
        let selection = run.effective;
        let mut digest = Sha256::new();
        frame(&mut digest, b"broca.model-change.basis.v1");
        frame(&mut digest, run.lineage_id.as_bytes());
        frame(&mut digest, run.run_id.as_bytes());
        digest.update(run.committed_selection_revision.to_be_bytes());
        frame(&mut digest, selection.provider.as_bytes());
        frame(&mut digest, selection.model.as_bytes());
        match &selection.variant {
            Some(variant) => {
                digest.update([1]);
                frame(&mut digest, variant.as_bytes());
            }
            None => digest.update([0]),
        }
        frame(
            &mut digest,
            selection
                .service_tier
                .unwrap_or_default()
                .as_str()
                .as_bytes(),
        );
        Some(SelectionBasis(format!("{:x}", digest.finalize())))
    }

    pub(super) fn differs_from_running(&self, effective: &PlanModel) -> bool {
        self.eligible_run
            .as_ref()
            .is_some_and(|run| run.effective != effective)
    }

    pub(super) fn carry_timing(&self, previous: &AcceptedChoice) -> ModelTiming {
        if previous.timing == ModelTiming::NextStep
            && previous
                .bound_basis
                .as_ref()
                .is_some_and(|basis| self.basis().as_ref() == Some(basis))
        {
            ModelTiming::NextStep
        } else {
            ModelTiming::NextRun
        }
    }
}

fn frame(digest: &mut Sha256, bytes: &[u8]) {
    digest.update((bytes.len() as u64).to_be_bytes());
    digest.update(bytes);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ModelTiming {
    NextStep,
    NextRun,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AcceptedChoice {
    pub requested: PlanModel,
    pub timing: ModelTiming,
    pub accepted_at_ms: u64,
    /// The basis at the acceptance that set `NextStep`, retained even if a carry defers it.
    pub bound_basis: Option<SelectionBasis>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AcceptedSelection {
    pub choice: AcceptedChoice,
    pub effective: PlanModel,
    /// The choice's original acceptance time if it differs from an eligible running selection.
    pub waiting_since_ms: Option<u64>,
}

impl AcceptedSelection {
    pub fn is_waiting(&self) -> bool {
        self.waiting_since_ms.is_some()
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum AcceptanceDecision {
    Fresh(AcceptedSelection),
    Carried(AcceptedSelection),
    None,
}

pub enum RefreshSelection<'a> {
    Requested {
        requested: &'a PlanModel,
        effective: &'a PlanModel,
        previous: Option<&'a AcceptedChoice>,
    },
    OmittedWithPrevious {
        previous: &'a AcceptedChoice,
        effective: &'a PlanModel,
    },
    Omitted {
        /// A fallback can resolve a plan without a model, but cannot create a choice.
        resolved_fallback: Option<&'a PlanModel>,
    },
}

pub struct RefreshInput<'a> {
    pub selection: RefreshSelection<'a>,
    pub timing: Option<ModelTiming>,
    pub basis: Option<&'a str>,
    pub accepted_at_ms: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AcceptanceRefusal {
    TimingWithoutRequestedModel,
    BasisWithoutNextStep,
    UnsupportedNextStep,
}

impl AcceptanceRefusal {
    pub fn field(self) -> &'static str {
        match self {
            Self::TimingWithoutRequestedModel | Self::UnsupportedNextStep => "model_from",
            Self::BasisWithoutNextStep => "model_basis",
        }
    }
}

/// Decide a new refresh against the current context. The caller first checks the refresh's
/// sequence number (generation) against the stored request. The same number and parameters
/// replay the original decision, even if the running turn has changed. Only a new refresh
/// reaches this function, with the caller's effective selection already resolved.
pub fn accept_refresh(
    context: &SelectionContext<'_>,
    input: RefreshInput<'_>,
) -> Result<AcceptanceDecision, AcceptanceRefusal> {
    let RefreshInput {
        selection,
        timing,
        basis,
        accepted_at_ms,
    } = input;
    if timing.is_some() && !matches!(selection, RefreshSelection::Requested { .. }) {
        return Err(AcceptanceRefusal::TimingWithoutRequestedModel);
    }
    let next_step = timing == Some(ModelTiming::NextStep);
    if basis.is_some() && !next_step {
        return Err(AcceptanceRefusal::BasisWithoutNextStep);
    }
    if next_step && !context.supports_model_change {
        return Err(AcceptanceRefusal::UnsupportedNextStep);
    }

    let (requested, effective, previous) = match selection {
        RefreshSelection::Requested {
            requested,
            effective,
            previous,
        } => (
            requested,
            effective,
            previous.filter(|previous| timing.is_none() && &previous.requested == requested),
        ),
        RefreshSelection::OmittedWithPrevious {
            previous,
            effective,
        } => (&previous.requested, effective, Some(previous)),
        RefreshSelection::Omitted { .. } => return Ok(AcceptanceDecision::None),
    };

    let accepted = |choice: AcceptedChoice| AcceptedSelection {
        waiting_since_ms: context
            .differs_from_running(effective)
            .then_some(choice.accepted_at_ms),
        choice,
        effective: effective.clone(),
    };
    if let Some(previous) = previous {
        return Ok(AcceptanceDecision::Carried(accepted(AcceptedChoice {
            requested: requested.clone(),
            timing: context.carry_timing(previous),
            accepted_at_ms: previous.accepted_at_ms,
            bound_basis: previous.bound_basis.clone(),
        })));
    }

    let bound_basis = match basis {
        Some(basis) if next_step => context.basis().filter(|current| current.as_str() == basis),
        _ => None,
    };
    Ok(AcceptanceDecision::Fresh(accepted(AcceptedChoice {
        requested: requested.clone(),
        timing: if bound_basis.is_some() {
            ModelTiming::NextStep
        } else {
            ModelTiming::NextRun
        },
        accepted_at_ms,
        bound_basis,
    })))
}

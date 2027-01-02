use std::time::{Duration, SystemTime, UNIX_EPOCH};

use broca_protocol::{BindScope, ScopeKind, SessionScope};

use broca_core::payer_observation::ObservedPayer;

use super::super::{
    comparable_payer, plan_binding, scope_matches, BillingBinding, Instant, Observation,
    PayerObservation, PayerObservationKind, SessionError,
};
use super::PayerObservationStatus;

/// A checked input for planning a closed owner observation, not permission to write or publish.
#[doc(hidden)]
#[must_use]
pub struct ClosedPayerObservation {
    observed: Observation,
    expires_at_ms: Option<u64>,
}

impl ClosedPayerObservation {
    /// The observation's deadline alone is insufficient: expired stamps can yield Unverified
    /// with the original deadline, which would otherwise let a stored lock pass comparison.
    #[doc(hidden)]
    pub fn before_planning(
        observation: PayerObservation,
        expires_at_ms: Option<u64>,
    ) -> Option<Self> {
        let checked = Self {
            observed: observation.into_parts(),
            expires_at_ms,
        };
        checked.is_live().then_some(checked)
    }

    #[doc(hidden)]
    pub fn deadline(&self) -> Instant {
        self.observed.1
    }

    /// Recheck both clocks at acceptance. A plan does not extend either deadline.
    #[doc(hidden)]
    pub fn is_live(&self) -> bool {
        Instant::now() < self.deadline()
            && self.expires_at_ms.is_none_or(|expiry| {
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .is_ok_and(|now| now < Duration::from_millis(expiry))
            })
    }

    /// Compare only after the caller has checked ownership, identity and other vetoes.
    #[doc(hidden)]
    pub fn plan(
        &self,
        presented: &BindScope,
        recorded: Option<&SessionScope>,
        binding: Option<&BillingBinding>,
        episodes: u64,
    ) -> Result<PayerObservationDecision, PayerPlanFailure> {
        decide_observation(presented, &self.observed, recorded, binding, episodes)
    }
}

/// Planning is separate from durable confirmation. A planned status is not a reply.
#[doc(hidden)]
#[must_use]
pub enum PayerObservationDecision {
    Immediate(PayerObservationStatus),
    Planned {
        status: PayerObservationStatus,
        binding: Option<BillingBinding>,
    },
}

/// A binding could not be planned. Unlike an immediate refusal, the open path still sends
/// an empty append request. The closed path can refuse without a writer.
#[doc(hidden)]
pub struct PayerPlanFailure(SessionError);

impl PayerPlanFailure {
    pub(super) fn into_error(self) -> SessionError {
        self.0
    }
}

pub(super) fn decide_observation(
    presented: &BindScope,
    observed: &Observation,
    recorded: Option<&SessionScope>,
    stored: Option<&BillingBinding>,
    episodes: u64,
) -> Result<PayerObservationDecision, PayerPlanFailure> {
    use PayerObservationDecision::{Immediate, Planned};
    use PayerObservationStatus::{Locked, Matched, NothingToCompare, Refused};

    let Some(recorded) = recorded else {
        return Ok(Immediate(Refused));
    };
    let scope = &presented.scope;
    // A chat whose payer never came from a parent, bound by a stamp that names no such payer.
    // Nothing of it can go to somebody else, so the bind keeps the answer that it had before
    // payers were compared, and a send under another scope or an older epoch gets its own refusal.
    let ordinary = stored.is_none_or(|binding| !binding.changed() && !binding.billed_to_parent())
        && matches!(
            &observed.2,
            PayerObservationKind::Live {
                payer: ObservedPayer::Ordinary(_),
                ..
            }
        );
    if presented.kind == ScopeKind::Other
        || scope.flow_id.is_some()
        || scope.run_id.is_some()
        || scope.scope_epoch < recorded.scope_epoch
        || !scope_matches(scope, Some(recorded), observed)
        || matches!(&observed.2, PayerObservationKind::Live { epoch, .. }
            if *epoch != scope.scope_epoch)
    {
        crate::note_owner_bind!(
            "scope comparison",
            (
                presented.kind,
                scope.scope_epoch,
                recorded.scope_epoch,
                scope_matches(scope, Some(recorded), observed),
                matches!(&observed.2, PayerObservationKind::Live { epoch, .. } if *epoch != scope.scope_epoch),
            ),
        );
        let of_a_session =
            presented.kind != ScopeKind::Other && scope.flow_id.is_none() && scope.run_id.is_none();
        return Ok(Immediate(if ordinary && of_a_session {
            NothingToCompare
        } else {
            Refused
        }));
    }

    // Check scope before the lock, so a refusal does not disclose the lock. A valid lock does
    // not need a comparable observation. An unlocked chat does, even for an ordinary payer.
    if stored.is_some_and(BillingBinding::changed) {
        return Ok(Planned {
            status: Locked,
            binding: None,
        });
    }
    let payer = match comparable_payer(&observed.2) {
        Ok(payer) => payer,
        Err(_) if ordinary => return Ok(Immediate(NothingToCompare)),
        Err((issue, _)) => return Ok(Immediate(issue.into())),
    };
    let binding = plan_binding(stored, episodes, payer).map_err(PayerPlanFailure)?;
    let status = if binding.as_ref().is_some_and(BillingBinding::changed) {
        Locked
    } else {
        Matched
    };
    Ok(Planned { status, binding })
}

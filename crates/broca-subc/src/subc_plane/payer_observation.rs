//! Read payer evidence from a session's own service scope, never from send attribution.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use broca_core::ended_scope_clock::OwnerReadiness;
use broca_core::payer_observation::{
    ObservedPayer, OrdinaryPayer, PayerObservation, PayerObservationKind,
};
use broca_protocol::SessionScope;
use cortexkit_role_llm_runner::BillingOwner;
use subc_protocol::scope::{ParentState, ScopeStamp, ScopeStatus};
use subc_protocol::Principal;
use tokio::time::{timeout_at, Instant};

use super::owner_principal;
use super::scope_reading::{
    conflicts_with_frozen_identity, follows_frozen_identity, owner_twin, same_scope_owner,
};
use crate::scope_describe::{DescribedScope, ScopeDescriber};

/// Observe the service's current payer, leaving at least half the supplied time for spending.
/// `billing_fields_declared` must come from the registration that receives the answer: a missing
/// billing flag decodes as false whether the scope is ordinary or the service withheld the flag.
pub async fn describe_payer(
    describer: &dyn ScopeDescriber,
    scope: &SessionScope,
    billing_fields_declared: bool,
    deadline: Instant,
) -> PayerObservation {
    let now = Instant::now();
    let lookup_deadline = now + deadline.saturating_duration_since(now) / 2;
    let (outcome, readiness) = match owner_principal(scope) {
        Ok(owner) if billing_fields_declared => {
            describe_owners(describer, scope, &owner, lookup_deadline).await
        }
        _ => (PayerObservationKind::Unverified, None),
    };
    PayerObservation::from_service(scope.clone(), deadline, outcome).with_owner_readiness(readiness)
}

/// Observe a service stamp on an already authenticated session-owner bind. Authentication
/// does not attest `billing_fields_declared`; use the receiving registration for that check.
/// Pass no stamp for a bind whose stamp is absent or could not be decoded.
pub fn observe_owner_bind_payer(
    scope: &SessionScope,
    stamp: Option<&ScopeStamp>,
    billing_fields_declared: bool,
    deadline: Instant,
) -> PayerObservation {
    let verified = || {
        let stamp = stamp.filter(|_| billing_fields_declared)?;
        let owner = owner_principal(scope).ok()?;
        let deadline = match stamp.expires_at_ms {
            Some(expires_at_ms) => {
                let now = Instant::now();
                let wall_now = SystemTime::now().duration_since(UNIX_EPOCH).ok()?;
                bind_deadline(deadline, now, wall_now, expires_at_ms)?
            }
            None => deadline,
        };
        Some((classify_live(scope, &owner, None, stamp), deadline))
    };
    let (outcome, deadline) = verified().unwrap_or((PayerObservationKind::Unverified, deadline));
    PayerObservation::from_service(scope.clone(), deadline, outcome)
}

fn bind_deadline(
    deadline: Instant,
    now: Instant,
    wall_now: Duration,
    expires_at_ms: u64,
) -> Option<Instant> {
    let remaining = Duration::from_millis(expires_at_ms).checked_sub(wall_now)?;
    if remaining.is_zero() {
        return None;
    }
    // Compare durations first so even an expiry far outside the local clock range is bounded.
    if remaining < deadline.saturating_duration_since(now) {
        Some(now + remaining)
    } else {
        Some(deadline)
    }
}

async fn describe_owners(
    describer: &dyn ScopeDescriber,
    scope: &SessionScope,
    owner: &Principal,
    lookup_deadline: Instant,
) -> (PayerObservationKind, Option<OwnerReadiness>) {
    let twin = owner_twin(owner);
    let mut all_conclusive = true;
    let mut readiness = None;
    for candidate in std::iter::once(owner).chain(twin.as_ref()) {
        let Some(answer) = describe_until(describer, candidate, scope, lookup_deadline).await
        else {
            return (PayerObservationKind::Uncertain, None);
        };
        let current = OwnerReadiness {
            synced: answer.owner_synced,
            configured: answer.owner_configured,
        };
        readiness.get_or_insert(current);
        match (answer.status, answer.stamp.as_ref()) {
            (ScopeStatus::Live, Some(stamp)) => {
                return (
                    classify_live(scope, owner, answer.scope_epoch, stamp),
                    Some(current),
                );
            }
            (ScopeStatus::Live, None) | (_, Some(_)) => {
                return (PayerObservationKind::Unverified, Some(current))
            }
            (ScopeStatus::Ended | ScopeStatus::NotLive, None) => {
                all_conclusive &= current.confirms_end();
            }
        }
    }
    if all_conclusive {
        (PayerObservationKind::ScopeEnded, readiness)
    } else {
        (PayerObservationKind::Uncertain, readiness)
    }
}

async fn describe_until(
    describer: &dyn ScopeDescriber,
    owner: &Principal,
    scope: &SessionScope,
    deadline: Instant,
) -> Option<DescribedScope> {
    if Instant::now() >= deadline {
        return None;
    }
    let answer = timeout_at(deadline, describer.describe(owner, &scope.scope_ref))
        .await
        .ok()?
        .ok()?;
    (Instant::now() < deadline).then_some(answer)
}

fn classify_live(
    scope: &SessionScope,
    owner: &Principal,
    answer_epoch: Option<u64>,
    stamp: &ScopeStamp,
) -> PayerObservationKind {
    let epoch = stamp.scope_epoch;
    if stamp.scope_ref != scope.scope_ref
        || !same_scope_owner(owner, &stamp.owner)
        || answer_epoch.is_some_and(|answer| answer != epoch)
        || epoch < scope.scope_epoch
        || conflicts_with_frozen_identity(scope, stamp)
    {
        return PayerObservationKind::Unverified;
    }
    let live = |payer| PayerObservationKind::Live { epoch, payer };
    if stamp.billed_to_parent {
        match (stamp.parent.as_ref(), stamp.parent_state) {
            (None, _) | (_, None) => return PayerObservationKind::Unverified,
            (Some(_), Some(ParentState::Pending)) => return live(ObservedPayer::ParentPending),
            (Some(_), Some(ParentState::Ended)) => return live(ObservedPayer::ParentEnded),
            (Some(_), Some(ParentState::Linked)) => {}
        }
    }
    if !follows_frozen_identity(scope, stamp) {
        return PayerObservationKind::Unverified;
    }
    let payer = BillingOwner::from_stamp(
        stamp.attributes.agent_id.as_deref(),
        stamp.attributes.on_behalf_of_agent.as_deref(),
        stamp.project_id.as_deref(),
        stamp.billed_to_parent,
    );
    let blank_id = [payer.agent_id.as_deref(), payer.project_id.as_deref()]
        .into_iter()
        .flatten()
        .any(|id| id.trim().is_empty());
    if stamp.billed_to_parent {
        if blank_id {
            PayerObservationKind::Unverified
        } else {
            live(ObservedPayer::Linked(payer))
        }
    } else {
        let ordinary = match stamp.parent_state {
            Some(ParentState::Pending) => OrdinaryPayer::ParentPending,
            Some(ParentState::Ended) => OrdinaryPayer::ParentEnded,
            _ if blank_id => OrdinaryPayer::BlankId,
            _ => OrdinaryPayer::Comparable(payer),
        };
        live(ObservedPayer::Ordinary(ordinary))
    }
}

#[cfg(test)]
mod tests;

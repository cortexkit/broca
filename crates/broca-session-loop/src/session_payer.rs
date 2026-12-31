//! Commit a payer decision on the session's writer without asking the spending service.

use broca_core::payer_observation::{
    ObservedPayer, OrdinaryPayer, PayerObservation, PayerObservationKind,
};
use broca_protocol::SessionScope;
use broca_session_store::fold::operations::Owner;
use broca_session_store::record::{BillingBinding, Record};
use broca_session_store::session::SessionError;
use cortexkit_role_llm_runner::BillingOwner;
use serde::Deserialize;
use tokio::time::Instant;

use super::{billing_owner, PayerPermit, WriterSnapshot};
use crate::Writer;

#[path = "session_payer/observation.rs"]
mod observation;
pub use observation::{
    decide_accepted_observation, AcceptedPayerObservation, PayerObservationStatus,
};
#[doc(hidden)]
pub use observation::{ClosedPayerObservation, PayerObservationDecision, PayerPlanFailure};

/// A session-local outcome, never an authorization to dispatch or a budget-service outage.
#[must_use]
pub enum PayerDecision {
    Linked(PayerPermit),
    Ordinary,
    Changed,
    ParentPending,
    ParentEnded,
    ScopeEnded,
    ScopeMismatch,
    Uncertain,
    Unverified,
    Expired,
}

/// Decide one fresh observation against this session. The caller must already have checked
/// ownership, adoption and reservation and supplied the session's authorized scope, not the
/// scope on another sender's route. Pass `None` when no observation is available; a recorded
/// lock still applies. Storage errors are not evidence of publication: stop using that writer.
///
/// Call before the first run start of a new chat. Do not cancel the decision while it is
/// appending: dropping an append can poison the writer.
pub async fn decide_payer<W: Writer>(
    writer: &mut W,
    authorized: &SessionScope,
    observation: Option<PayerObservation>,
) -> Result<PayerDecision, SessionError> {
    decide(
        writer,
        authorized,
        observation.map(PayerObservation::into_parts),
        Mode::Admission,
        |_, _| {},
    )
    .await
}

/// Compare an observation accepted before its deadline, even if the actor serves it later.
/// This path can only lock an already bound session, never establish its first binding.
pub(crate) async fn decide_accepted_handoff<W: Writer>(
    writer: &mut W,
    authorized: &SessionScope,
    observation: PayerObservation,
    note_append: impl FnOnce(u64, &[Record]) + Send,
) -> Result<PayerDecision, SessionError> {
    let observed = observation.into_parts();
    // Even an empty append_with can store pending setup parts. Refuse a foreign scope before
    // entering the writer's append path at all.
    if !matches!(recorded_scope(&writer.operations().owner), Ok(Some(scope))
        if scope_matches(authorized, Some(&scope), &observed))
    {
        return Ok(PayerDecision::ScopeMismatch);
    }
    decide(
        writer,
        authorized,
        Some(observed),
        Mode::AcceptedHandoff,
        note_append,
    )
    .await
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    Admission,
    AcceptedHandoff,
}

type Observation = (SessionScope, Instant, PayerObservationKind);

async fn decide<W: Writer>(
    writer: &mut W,
    authorized: &SessionScope,
    observed: Option<Observation>,
    mode: Mode,
    note_append: impl FnOnce(u64, &[Record]) + Send,
) -> Result<PayerDecision, SessionError> {
    let expired = mode == Mode::Admission
        && observed
            .as_ref()
            .is_some_and(|(_, deadline, _)| Instant::now() >= *deadline);
    let ((outcome, recorded_scope), snapshot) = append_decision(
        writer,
        |owner| {
            let (outcome, binding) = plan(owner, authorized, observed.as_ref(), expired, mode)?;
            let scope = match outcome {
                Outcome::Linked(..) | Outcome::Ordinary(_) => owner.scope.clone(),
                _ => None,
            };
            Ok(((outcome, scope), binding))
        },
        note_append,
    )
    .await?;
    let finish = |deadline| {
        if Instant::now() >= deadline {
            Some(PayerDecision::Expired)
        } else if snapshot.recorded_scope != recorded_scope {
            Some(PayerDecision::ScopeMismatch)
        } else {
            None
        }
    };
    Ok(match outcome {
        Outcome::Refusal(refusal) => refusal,
        Outcome::Ordinary(deadline) => finish(deadline).unwrap_or(PayerDecision::Ordinary),
        Outcome::Linked(payer, deadline) => match finish(deadline) {
            Some(refusal) => refusal,
            None => PayerDecision::Linked(PayerPermit {
                triple: snapshot.triple,
                session_id: snapshot.session_id,
                recorded_scope,
                payer,
                deadline,
            }),
        },
    })
}

/// Verify the payer against the synced session, even when the binding already exists.
async fn append_decision<W: Writer, T: Send>(
    writer: &mut W,
    mut plan: impl FnMut(&Owner) -> Result<(T, Option<BillingBinding>), SessionError> + Send,
    note_append: impl FnOnce(u64, &[Record]) + Send,
) -> Result<(T, WriterSnapshot), SessionError> {
    let mut decided = None;
    let mut first = None;
    let appended = writer
        .append_with(
            &mut |_, operations, seq| {
                let owner = &operations.owner;
                let result = plan(owner);
                let records = match &result {
                    Ok((_, Some(binding))) => {
                        first = Some(seq);
                        vec![Record::BillingBinding(binding.clone())]
                    }
                    _ => vec![],
                };
                decided = Some(result.map(|(outcome, binding)| {
                    let binding = binding.or_else(|| owner.billing_binding().cloned());
                    (outcome, binding)
                }));
                records
            },
            true,
        )
        .await?;
    if let Some(first) = first {
        // The append has synced; a subsequent snapshot failure cannot undo it.
        note_append(first, &appended);
    }
    let (outcome, binding) = decided.ok_or(SessionError::OwnerGone)??;

    // An empty batch can succeed on a poisoned writer. Only the synchronized snapshot proves
    // the binding is durable, including one the callback found already locked.
    let snapshot = writer.writer_snapshot().await?;
    if snapshot.binding != binding {
        return Err(SessionError::BillingBindingRefused(
            "the session's durable billing binding differs from the payer decision",
        ));
    }
    Ok((outcome, snapshot))
}

enum Outcome {
    Refusal(PayerDecision),
    Ordinary(Instant),
    Linked(BillingOwner, Instant),
}

fn plan(
    owner: &Owner,
    authorized: &SessionScope,
    observed: Option<&Observation>,
    expired: bool,
    mode: Mode,
) -> Result<(Outcome, Option<BillingBinding>), SessionError> {
    let refusal = |reason| Ok((Outcome::Refusal(reason), None));
    let stored = owner.billing_binding();
    if stored.is_some_and(BillingBinding::changed) {
        return refusal(PayerDecision::Changed);
    }
    if expired {
        return refusal(PayerDecision::Expired);
    }
    let recorded = match recorded_scope(owner) {
        Ok(Some(scope)) => Some(scope),
        _ if mode == Mode::AcceptedHandoff => return refusal(PayerDecision::ScopeMismatch),
        Ok(None) => None,
        Err(error) => return Err(error),
    };
    if mode == Mode::AcceptedHandoff && stored.is_none() {
        return refusal(PayerDecision::Unverified);
    }
    let Some(observed @ (_, deadline, observation)) = observed else {
        return refusal(PayerDecision::Unverified);
    };
    if !scope_matches(authorized, recorded.as_ref(), observed) {
        return refusal(PayerDecision::ScopeMismatch);
    }
    let payer = match comparable_payer(observation) {
        Ok(payer) => payer,
        Err((_, true)) if !stored.is_some_and(BillingBinding::billed_to_parent) => {
            return Ok((Outcome::Ordinary(*deadline), None));
        }
        Err((issue, _)) => return refusal(issue.into()),
    };
    let binding = plan_binding(stored, owner.episodes, payer)?;
    let outcome = if binding.as_ref().is_some_and(BillingBinding::changed) {
        Outcome::Refusal(PayerDecision::Changed)
    } else if payer.billed_to_parent {
        Outcome::Linked(payer.clone(), *deadline)
    } else {
        Outcome::Ordinary(*deadline)
    };
    Ok((outcome, binding))
}

enum NoComparablePayer {
    ParentPending,
    ParentEnded,
    ScopeEnded,
    Uncertain,
    Unverified,
}

impl From<NoComparablePayer> for PayerDecision {
    fn from(issue: NoComparablePayer) -> Self {
        match issue {
            NoComparablePayer::ParentPending => Self::ParentPending,
            NoComparablePayer::ParentEnded => Self::ParentEnded,
            NoComparablePayer::ScopeEnded => Self::ScopeEnded,
            NoComparablePayer::Uncertain => Self::Uncertain,
            NoComparablePayer::Unverified => Self::Unverified,
        }
    }
}

/// The boolean marks explicitly ordinary answers that admission can use without a comparison.
fn comparable_payer(
    observation: &PayerObservationKind,
) -> Result<&BillingOwner, (NoComparablePayer, bool)> {
    use NoComparablePayer::{ParentEnded, ParentPending, ScopeEnded, Uncertain, Unverified};
    let payer = match observation {
        PayerObservationKind::ScopeEnded => return Err((ScopeEnded, false)),
        PayerObservationKind::Uncertain => return Err((Uncertain, false)),
        PayerObservationKind::Unverified => return Err((Unverified, false)),
        PayerObservationKind::Live { payer, .. } => payer,
    };
    match payer {
        ObservedPayer::Linked(payer)
        | ObservedPayer::Ordinary(OrdinaryPayer::Comparable(payer)) => Ok(payer),
        ObservedPayer::ParentPending => Err((ParentPending, false)),
        ObservedPayer::ParentEnded => Err((ParentEnded, false)),
        ObservedPayer::Ordinary(OrdinaryPayer::ParentPending) => Err((ParentPending, true)),
        ObservedPayer::Ordinary(OrdinaryPayer::ParentEnded) => Err((ParentEnded, true)),
        ObservedPayer::Ordinary(OrdinaryPayer::BlankId) => Err((Unverified, true)),
    }
}

/// Propose the only new record the comparison can require. Callers handle existing locks first.
fn plan_binding(
    stored: Option<&BillingBinding>,
    episodes: u64,
    payer: &BillingOwner,
) -> Result<Option<BillingBinding>, SessionError> {
    let prior = stored.map(billing_owner);
    if !BillingOwner::stays(prior.as_ref(), payer, episodes > 0) {
        let locked = match stored {
            Some(binding) => binding.locked_copy(),
            None => BillingBinding::legacy_lock(episodes),
        }
        .map_err(SessionError::BillingBindingRefused)?;
        return Ok(Some(locked));
    }
    Ok(if stored.is_none() {
        Some(
            BillingBinding::initial(
                payer.billed_to_parent,
                payer.agent_id.clone(),
                payer.project_id.clone(),
                episodes,
            )
            .map_err(SessionError::BillingBindingRefused)?,
        )
    } else {
        None
    })
}

fn recorded_scope(owner: &Owner) -> Result<Option<SessionScope>, SessionError> {
    owner
        .scope
        .as_ref()
        .map(SessionScope::deserialize)
        .transpose()
        .map_err(|_| {
            SessionError::BillingBindingRefused("the recorded session scope is unreadable")
        })
}

fn scope_matches(
    authorized: &SessionScope,
    recorded: Option<&SessionScope>,
    (queried, _, observation): &Observation,
) -> bool {
    if !same_identity(authorized, queried)
        || recorded.is_some_and(|scope| !same_identity(scope, authorized))
    {
        return false;
    }
    match observation {
        PayerObservationKind::Live { epoch, .. } => {
            *epoch >= queried.scope_epoch
                && *epoch >= authorized.scope_epoch
                && recorded.is_none_or(|scope| *epoch >= scope.scope_epoch)
        }
        _ => true,
    }
}

fn same_identity(frozen: &SessionScope, other: &SessionScope) -> bool {
    // BindPrincipal equality recognizes both spellings of a renamed module. Old flows did not
    // freeze their agent, but changing that policy would change what the service answer proves.
    frozen.owner == other.owner
        && frozen.scope_ref == other.scope_ref
        && frozen.run_id == other.run_id
        && frozen.flow_id == other.flow_id
        && frozen.sender == other.sender
        && frozen.agent_id_frozen == other.agent_id_frozen
        && ((frozen.flow_id.is_some() && frozen.run_id.is_none() && !frozen.agent_id_frozen)
            || frozen.agent_id == other.agent_id)
}

#[cfg(test)]
#[path = "session_payer/tests.rs"]
pub(crate) mod tests;

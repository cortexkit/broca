use broca_protocol::BindScope;

use super::{
    append_decision, recorded_scope, Instant, NoComparablePayer, PayerObservation, Record, Writer,
};

#[path = "observation/decision.rs"]
mod decision;
use decision::decide_observation;
#[doc(hidden)]
pub use decision::{ClosedPayerObservation, PayerObservationDecision, PayerPlanFailure};

/// A one-shot observation whose deadline was still live just before mailbox submission.
#[must_use]
pub struct AcceptedPayerObservation(PayerObservation);

impl AcceptedPayerObservation {
    /// Call immediately before the bounded mailbox's synchronous `try_send`. Discard the
    /// accepted observation if submission fails; do not hold it for a later attempt.
    pub fn before_submission(observation: PayerObservation) -> Option<Self> {
        if Instant::now() >= observation.deadline() {
            return None;
        }
        Some(Self(observation))
    }
}

/// The result of comparing one authenticated owner observation. It never grants spending authority.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use]
pub enum PayerObservationStatus {
    /// Two different ordinary payers can match without replacing the recorded payer.
    Matched,
    /// The session has a new or existing lock on spending.
    Locked,
    /// Neither the session nor the bind has a parent that pays, and the two can't be compared:
    /// the bind names another scope or an older epoch, or its parent isn't known. No payer can
    /// change by it. Nothing is stored.
    NothingToCompare,
    ParentPending,
    ParentEnded,
    ScopeEnded,
    Uncertain,
    Unverified,
    Refused,
    /// The write is unconfirmed. Stop the check and retire a poisoned writer.
    LocalFailure,
}

impl From<NoComparablePayer> for PayerObservationStatus {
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

/// Record what an authenticated owner bind says about its session, even after queue delay.
/// Use the actor's exclusive local writer, not a run's copy. The caller must check the actor's
/// ownership, session identity and scope owner's principal before entering this path. Do not
/// cancel an append in progress. `note_append` tells the run about a successful append before
/// the snapshot verifies it; it does not run for an existing binding or lock.
pub async fn decide_accepted_observation<W: Writer>(
    writer: &mut W,
    presented: &BindScope,
    accepted: AcceptedPayerObservation,
    note_append: impl FnOnce(u64, &[Record]) + Send,
) -> PayerObservationStatus {
    use PayerObservationDecision::{Immediate, Planned};
    use PayerObservationStatus::LocalFailure;

    let owner = &writer.operations().owner;
    let recorded = recorded_scope(owner);
    let mut plan = Some(
        match decide_observation(
            presented,
            &accepted.0.into_parts(),
            recorded.as_ref().ok().and_then(Option::as_ref),
            owner.billing_binding(),
            owner.episodes,
        ) {
            Ok(Immediate(status)) => return status,
            Ok(Planned { status, binding }) => Ok((status, binding)),
            Err(failure) => Err(failure.into_error()),
        },
    );
    // The exclusive writer's owner cannot change between planning and this one-shot append.
    // Keep the append request even on a plan error, but with no records and no snapshot.
    append_decision(
        writer,
        |_| plan.take().ok_or(super::SessionError::OwnerGone)?,
        note_append,
    )
    .await
    .map_or(LocalFailure, |(status, _)| status)
}

#[cfg(test)]
#[path = "observation_tests.rs"]
mod tests;

//! One observation of the billing identity on a session's own service scope.

use broca_protocol::SessionScope;
use cortexkit_role_llm_runner::BillingOwner;
use tokio::time::Instant;

/// A service answer for one payer decision. This is not authorization to use the scope or pay.
/// The queried scope retains its frozen fields, including its epoch; a checked live answer
/// carries its epoch separately. The old and new IDs of a module in broca's rename table name
/// the same owner for this check.
#[must_use]
pub struct PayerObservation {
    scope: SessionScope,
    deadline: Instant,
    outcome: PayerObservationKind,
}

impl PayerObservation {
    /// Only broca-subc's conversions from a scope describe or an authenticated owner bind are
    /// trusted production callers. Cross-crate visibility does not make arbitrary inputs proof.
    pub fn from_service(
        scope: SessionScope,
        deadline: Instant,
        outcome: PayerObservationKind,
    ) -> Self {
        Self {
            scope,
            deadline,
            outcome,
        }
    }

    pub fn deadline(&self) -> Instant {
        self.deadline
    }

    /// Take the answer by value for a single decision on the session's writer.
    pub fn into_parts(self) -> (SessionScope, Instant, PayerObservationKind) {
        (self.scope, self.deadline, self.outcome)
    }
}

pub enum PayerObservationKind {
    Live { epoch: u64, payer: ObservedPayer },
    ScopeEnded,
    Uncertain,
    Unverified,
}

pub enum ObservedPayer {
    Linked(BillingOwner),
    ParentPending,
    ParentEnded,
    Ordinary(OrdinaryPayer),
}

/// An unbilled scope is always ordinary, but only a comparable one can set or be compared
/// against a binding. The other cases retain why a previously linked session must not pay.
pub enum OrdinaryPayer {
    Comparable(BillingOwner),
    ParentPending,
    ParentEnded,
    BlankId,
}

//! One observation of the billing identity on a session's own service scope.

use crate::ended_scope_clock::OwnerReadiness;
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
    readiness: Option<OwnerReadiness>,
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
            readiness: None,
        }
    }

    pub fn with_owner_readiness(mut self, readiness: Option<OwnerReadiness>) -> Self {
        self.readiness = readiness;
        self
    }

    pub fn owner_readiness(&self) -> Option<OwnerReadiness> {
        self.readiness
    }

    pub fn kind(&self) -> &PayerObservationKind {
        &self.outcome
    }

    pub fn scope(&self) -> &SessionScope {
        &self.scope
    }

    pub fn deadline(&self) -> Instant {
        self.deadline
    }

    /// A creating send may save its first payer only from an answer confirming a live link.
    pub fn confirms_link(&self) -> bool {
        matches!(
            self.outcome,
            PayerObservationKind::Live {
                payer: ObservedPayer::Linked(_),
                ..
            }
        ) && Instant::now() < self.deadline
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

/// A session-local refusal, distinct from a decision by Routing or the Spending Tracker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PayerFailure {
    Changed,
    Pending,
    Ended,
}

impl PayerFailure {
    pub fn code(self) -> &'static str {
        match self {
            Self::Changed => "billing_owner_changed",
            Self::Pending => "scope_parent_pending",
            Self::Ended => cortexkit_role_llm_runner::errors::provider_codes::SCOPE_ENDED,
        }
    }

    pub fn class(self) -> broca_protocol::ErrorClass {
        match self {
            Self::Pending => broca_protocol::ErrorClass::Transient,
            Self::Changed | Self::Ended => broca_protocol::ErrorClass::Permanent,
        }
    }

    pub fn message(self) -> &'static str {
        match self {
            Self::Changed => "The session's billing owner changed. Start a new session.",
            Self::Pending => "The session's billing owner could not be confirmed.",
            Self::Ended => "The session's scope ended.",
        }
    }

    pub fn provider_error(self) -> broca_protocol::ProviderError {
        broca_protocol::ProviderError {
            class: self.class(),
            message: self.message().into(),
            provider_code: Some(self.code().into()),
            status: None,
            retry_after_secs: None,
            cause: None,
            provider_subcode: None,
            refusal: None,
            resets_at_ms: None,
            resets_at_source: None,
            limit_window: None,
            account_ref: None,
            credential_id: None,
            affordable_max_tokens: None,
            provider_details: None,
            account_continue: None,
            pool_reset: None,
            media_failure: None,
        }
    }
}

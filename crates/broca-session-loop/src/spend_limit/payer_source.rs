use broca_core::payer_observation::{PayerObservation, PayerObservationKind};

use super::{BudgetOwner, PayerObservationSource, SessionScope};
use std::sync::Arc;
use tokio::time::{timeout_at, Instant};

/// A budget adapter also knows how to ask the service about the session's own scope. An old
/// adapter that supplies no evidence must not authorize linked work.
pub struct BudgetPayerSource(pub Arc<dyn BudgetOwner>);

impl PayerObservationSource for BudgetPayerSource {
    async fn observe(&self, scope: &SessionScope, deadline: Instant) -> PayerObservation {
        timeout_at(deadline, self.0.observe_payer(scope, deadline))
            .await
            .ok()
            .flatten()
            .unwrap_or_else(|| {
                PayerObservation::from_service(
                    scope.clone(),
                    deadline,
                    PayerObservationKind::Uncertain,
                )
            })
    }
}

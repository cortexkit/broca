//! A spending check independent of a chat's own reservation: a refresh, fork or batch.

use super::{BindIdentity, BudgetOwner, RunBudget};
use std::sync::Arc;

/// Keep the request id even for an allowance without a hold. Its usage must never reduce the
/// reservation for the turn that requested it.
pub struct Reservation {
    pub request_id: String,
    hold: Option<Arc<RunBudget>>,
}

impl std::fmt::Debug for Reservation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Reservation")
            .field("request_id", &self.request_id)
            .finish_non_exhaustive()
    }
}

impl Reservation {
    /// An allowance that carries no hold still has its own identity in the usage export.
    pub fn without_hold(request_id: String) -> Self {
        Self {
            request_id,
            hold: None,
        }
    }

    pub fn new(
        owner: Arc<dyn BudgetOwner>,
        session: BindIdentity,
        request_id: String,
        hold: Option<String>,
    ) -> Self {
        let hold = hold.map(|id| {
            let budget = RunBudget::new(owner, session);
            budget.learn_hold(id);
            Arc::new(budget)
        });
        Self { request_id, hold }
    }

    /// Only release a hold that this check actually got. Looking up an unanswered question
    /// could create a reservation for a call that's already over.
    pub async fn release(mut self) {
        if let Some(budget) = &self.hold {
            budget
                .release(&self.request_id, || async { Ok(None) })
                .await;
            self.hold = None;
        }
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        // Cancellation and early returns have no caller to await the release. On shutdown the
        // tracker's own expiry still bounds the lifetime of a reservation left behind.
        if let (Some(budget), Ok(runtime)) =
            (self.hold.take(), tokio::runtime::Handle::try_current())
        {
            let id = std::mem::take(&mut self.request_id);
            runtime.spawn(async move {
                budget.release(&id, || async { Ok(None) }).await;
            });
        }
    }
}

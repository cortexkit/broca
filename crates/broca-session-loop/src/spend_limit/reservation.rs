//! A spending check independent of a chat's own reservation: a refresh, fork or batch.

use super::{BindIdentity, BudgetOwner, ModelDispatch, RunBudget};
use std::sync::Arc;

#[cfg(test)]
mod tests;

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
        Self::at(owner, session, request_id, hold, None)
    }

    pub fn at(
        owner: Arc<dyn BudgetOwner>,
        session: BindIdentity,
        request_id: String,
        hold: Option<String>,
        issuer: Option<&str>,
    ) -> Self {
        let hold = hold.map(|id| {
            let budget = RunBudget::new(owner, session).from_recovery(false);
            if let Some(issuer) = issuer {
                budget.exact_hold_answer(issuer, Some(id), None);
            } else {
                budget.learn_hold(id);
            }
            Arc::new(budget)
        });
        Self { request_id, hold }
    }

    /// The hold of a run. When the run has `ended`, its release says so to a service that counts
    /// by run.
    pub(super) fn for_run(self, ended: bool, dispatch: ModelDispatch) -> Self {
        if let Some(budget) = &self.hold {
            let mut state = budget.state.lock().unwrap();
            state.ended = ended;
            state.dispatch = dispatch;
        }
        self
    }

    pub fn mark_model_sent(&self) {
        if let Some(budget) = &self.hold {
            budget.mark_model_sent();
        }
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

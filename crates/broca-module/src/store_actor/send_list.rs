//! Whether a new send may be admitted under the model list this process holds now.

use super::*;
use crate::send_list::{SendListWait, Turn};

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    /// Asks [`crate::executor::SendListCheck`] about the send that would start `run_id`, and
    /// returns the answer that keeps it from being admitted: a refusal, or
    /// [`SendOutcome::WaitsForList`]. Nothing is waited for here, so the actor goes on serving a
    /// cancel or a status, and it decides about the send from the records as they are once the
    /// wait is over.
    ///
    /// One that joins the unfinished run, or can start none, sends no request of its own: the run
    /// it is delivered into asks before its next request. Such a send only waits for the ones that
    /// came before it.
    pub(super) fn check_send_list(
        &mut self,
        run_id: &RunId,
        steering: bool,
        order: Option<&broca_protocol::DeliveryOrder>,
        wait: &SendListWait,
    ) -> Result<(), SendOutcome> {
        let Some(check) = self.executor.send_list_check() else {
            return Ok(());
        };
        // A send still in the queue is answered by the queue's own comparison.
        let repeats =
            self.session.operations().queue.iter().any(|pending| {
                pending.submission_id.strip_prefix("sub-") == Some(run_id.0.as_str())
            });
        if repeats {
            return Ok(());
        }
        let joins = order.map_or(steering, ordered::joins_a_run) && self.running().is_some();
        let starts = order.is_none_or(broca_protocol::DeliveryOrder::starts_runs);
        match wait.turn(&*check, starts && !joins) {
            Turn::Now => Ok(()),
            Turn::AfterWait => Err(SendOutcome::WaitsForList),
            Turn::Refused(error) => {
                // A session opened only for this send goes away with it.
                self.close_when_idle |= self.created_and_untouched();
                Err(crate::actor::admission_refusal_outcome(
                    error, &self.key, run_id,
                ))
            }
        }
    }
}

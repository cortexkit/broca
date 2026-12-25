//! Whether a new send may be admitted under the model list this process holds now.

use super::*;
use crate::actor::pre_user::PreparedInput;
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
    ///
    /// For a send that may be admitted under the list, returns `wait`, with which the list is
    /// checked once more before the send is written.
    pub(super) fn check_send_list(
        &mut self,
        run_id: &RunId,
        steering: bool,
        order: Option<&broca_protocol::DeliveryOrder>,
        wait: SendListWait,
    ) -> Result<Option<SendListWait>, SendOutcome> {
        let Some(check) = self.executor.send_list_check() else {
            return Ok(None);
        };
        // A send still in the queue is answered by the queue's own comparison.
        let repeats =
            self.session.operations().queue.iter().any(|pending| {
                pending.submission_id.strip_prefix("sub-") == Some(run_id.0.as_str())
            });
        if repeats {
            return Ok(None);
        }
        let joins = order.map_or(steering, ordered::joins_a_run) && self.running().is_some();
        let starts = order.is_none_or(broca_protocol::DeliveryOrder::starts_runs);
        let needs_list = starts && !joins;
        match wait.turn(&*check, needs_list) {
            Turn::Now => Ok(needs_list.then_some(wait)),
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

    /// Asked right before a send's queued record is written: its input hooks can have outlasted
    /// the check above. A send that has to be decided again is given back with nothing written.
    pub(super) fn recheck_send_list(&self, wait: Option<&SendListWait>) -> Result<(), SendOutcome> {
        match (self.executor.send_list_check(), wait) {
            (Some(check), Some(wait)) if !wait.is_still_permitted(&*check) => {
                Err(SendOutcome::WaitsForList)
            }
            _ => Ok(()),
        }
    }

    /// [`Self::transform_input`], once for each send, however often its list has to be checked.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn transform_send(
        &mut self,
        wait: Option<&SendListWait>,
        input: &[broca_protocol::Message],
        delivery: broca_protocol::Delivery,
        starting: Option<&broca_records::record::PlanManifest>,
        scope: Option<&broca_protocol::SessionScope>,
        at_ms: Option<u64>,
        sender: (
            &mut oneshot::Sender<SendOutcome>,
            Option<&mut Commands>,
            &mut send_preview::SendPhases,
        ),
    ) -> Result<PreparedInput, SendOutcome> {
        if let Some(kept) = wait.and_then(|wait| wait.kept_input(input, delivery)) {
            return Ok(kept);
        }
        let prepared = self
            .transform_input(input.to_vec(), delivery, starting, scope, at_ms, sender)
            .await?;
        if let Some(wait) = wait {
            wait.keep_input(input, delivery, &prepared);
        }
        Ok(prepared)
    }
}

//! Asking whether a new send may be admitted under the model list this process holds now.

use super::*;

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    /// Whether the send that would start `run_id` has to be asked about. A send still in the
    /// queue is answered by the queue's own comparison, and one that joins the unfinished run, or
    /// can start none, sends no request of its own: the run it is delivered into asks before its
    /// next request.
    pub(super) fn needs_send_list(
        &self,
        run_id: &RunId,
        steering: bool,
        order: Option<&broca_protocol::DeliveryOrder>,
    ) -> bool {
        let joins = order.map_or(steering, ordered::joins_a_run);
        let starts = order.is_none_or(broca_protocol::DeliveryOrder::starts_runs);
        self.executor.send_list_check().is_some()
            && starts
            && !(joins && self.running().is_some())
            && !self.session.operations().queue.iter().any(|pending| {
                pending.submission_id.strip_prefix("sub-") == Some(run_id.0.as_str())
            })
    }

    /// Asks [`crate::executor::SendListCheck`], and returns its refusal as the send's answer.
    ///
    /// This waits inside the send's command, as the input transforms do: the running run goes on
    /// writing meanwhile, but a cancel or a status waits behind it. The check itself bounds that
    /// wait to a few seconds, and it ends at once when the module stops or the sender goes away.
    pub(super) async fn check_send_list(
        &mut self,
        run_id: &RunId,
        reply: &mut oneshot::Sender<SendOutcome>,
        mailbox: Option<&mut Commands>,
        phases: &mut send_preview::SendPhases,
    ) -> Result<(), SendOutcome> {
        let Some(check) = self.executor.send_list_check() else {
            return Ok(());
        };
        let (seal, key, run_id) = (self.seal.clone(), self.key.clone(), run_id.clone());
        let asked = async move {
            tokio::select! {
                biased;
                _ = seal.cancelled() => {
                    Err(SendOutcome::ModuleStopping(crate::serve::StoppingAt::Admission))
                }
                _ = reply.closed() => Err(SendOutcome::Transient(
                    "Sending your message was canceled. Try again.".into(),
                )),
                answer = check.may_admit() => answer.map_err(|error| {
                    crate::actor::admission_refusal_outcome(error, &key, &run_id)
                }),
            }
        };
        self.while_serving_run(asked, mailbox, phases).await
    }
}

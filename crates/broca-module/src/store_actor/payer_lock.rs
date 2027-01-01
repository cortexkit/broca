//! A synced payer lock survives a crash before the actor has ended the old work.

use super::*;
use broca_core::payer_observation::PayerFailure;

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    pub(super) fn payer_warm_refusal(&self) -> Option<crate::actor::WarmOutcome> {
        use crate::actor::WarmOutcome;
        if self.payer_locked() {
            return Some(WarmOutcome::BillingOwner(PayerFailure::Changed));
        }
        self.linked_payer().then(|| {
            WarmOutcome::Refused(broca_wire::WarmRefusal::new(
                broca_wire::WarmRefusalDetail::WarmUnsupported {
                    reason: "a parent-billed session cannot refresh its model cache".into(),
                },
            ))
        })
    }

    pub(super) fn payer_locked(&self) -> bool {
        self.payer_fence.is_some()
            && self
                .session
                .operations
                .owner
                .billing_binding()
                .is_some_and(|binding| binding.changed())
    }

    pub(super) async fn settle_billing_lock(&mut self) {
        if !self.payer_locked() || self.session.poisoned() {
            return;
        }
        if let Some(fence) = &self.payer_fence {
            fence.publish();
        }
        if let Some(registry) = &self.registry {
            registry.stop_idle_warm(&self.key, "billing owner changed");
        }
        let failure = PayerFailure::Changed;
        if self.run.is_none() {
            if let Some(run_id) = self.unfinished_run().map(|run| RunId(run.run_id.clone())) {
                if self.had_linked_payer() {
                    self.budget_for(&run_id, StoreRunMode::Resume).await;
                }
                self.record_terminal_error(&run_id, &failure.provider_error())
                    .await;
                if self.ended(&run_id) && !self.session.poisoned() {
                    self.release_finished_budget(&run_id).await;
                    self.bill_owed().await;
                }
            }
        }
        let in_flight = self.run.as_ref().and_then(|run| run.submission.as_ref());
        let waiting: Vec<_> = self
            .session
            .operations
            .queue
            .iter()
            .map(|send| broca_protocol::SubmissionId(send.submission_id.clone()))
            .filter(|submission| in_flight != Some(submission))
            .collect();
        for submission in waiting {
            let run = crate::actor::run_id_of_queued(&submission);
            if let Err(error) = self.settle_payer_refusal(&submission, &run, failure).await {
                tracing::error!(%error, "a locked session's queued send could not be ended");
                return;
            }
        }
    }
}

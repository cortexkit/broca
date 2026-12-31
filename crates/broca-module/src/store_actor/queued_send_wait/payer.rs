//! Wait for payer evidence without holding the actor or spending an account reservation.

use super::*;
use broca_core::payer_observation::PayerFailure;
use broca_protocol::SubmissionId;
use broca_records::record::SendEndReason;

const WINDOW_MS: u64 = 60_000;

pub(super) struct Wait {
    ends_ms: u64,
    delay_ms: u64,
}

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    pub(in crate::store_actor) async fn settle_payer_refusal(
        &mut self,
        submission: &SubmissionId,
        run_id: &RunId,
        refusal: PayerFailure,
    ) -> Result<(), String> {
        if self.pending(submission).is_none() {
            return Ok(());
        }
        if refusal == PayerFailure::Pending {
            let now = (self.now_ms)();
            let earlier = self
                .queued_send_wait
                .as_ref()
                .filter(|w| w.submission == *submission);
            let prior = earlier.and_then(|w| match &w.reason {
                Reason::Payer(wait) => Some((w.began_ms, wait)),
                _ => None,
            });
            let (began_ms, ends_ms, delay_ms) = prior.map_or(
                (now, now.saturating_add(WINDOW_MS), 1_000),
                |(began, prior)| (began, prior.ends_ms, (prior.delay_ms * 2).min(15_000)),
            );
            if now < ends_ms {
                self.queued_send_wait = Some(QueuedSendWait {
                    submission: submission.clone(),
                    began_ms,
                    ask_again_ms: Some(now.saturating_add(delay_ms).min(ends_ms)),
                    reason: Reason::Payer(Wait { ends_ms, delay_ms }),
                    account_step_ms: FIRST_DELAY_MS,
                });
                return Ok(());
            }
        }
        self.end_payer_send(submission, run_id, refusal).await
    }

    async fn end_payer_send(
        &mut self,
        submission: &SubmissionId,
        run_id: &RunId,
        refusal: PayerFailure,
    ) -> Result<(), String> {
        // The established start-refused record includes the precise provider code in its
        // admission failure. Receipts read it there without a new stored reason variant.
        self.end_unstarted(
            submission,
            run_id,
            refusal.provider_error(),
            None,
            Some(&SendEndReason::StartRefused),
        )
        .await
    }

    pub(super) async fn finish_payer_wait(&mut self) -> bool {
        let Some(wait) = self.queued_send_wait.as_ref().filter(|w| {
            !self.queued_account_expired(&w.submission.0)
                && matches!(&w.reason, Reason::Payer(payer) if (self.now_ms)() >= payer.ends_ms)
        }) else {
            return false;
        };
        let submission = wait.submission.clone();
        self.end_queued_send_wait("the billing owner was not confirmed in time");
        if self.pending(&submission).is_some() {
            let run_id = crate::actor::run_id_of_queued(&submission);
            if let Err(error) = self
                .end_payer_send(&submission, &run_id, PayerFailure::Pending)
                .await
            {
                tracing::error!(%error, "a queued payer refusal could not be stored");
                return false;
            }
        }
        true
    }
}

use super::{read_failed, warn_refusal, SendOutcome, StoreActor, SEND_RECORD};
use crate::store_send_waits::{self, PendingWaits, WaitContext};
use broca_protocol::{DeliveryOrder, SubmissionId};
use broca_session_loop::parts::PartReadError;
use broca_session_loop::Writer as _;
use broca_session_store::backend::SessionBackend;
use broca_session_store::idindex::IdKind;
use cortexkit_role_llm_runner::awaits::RunAwaits;

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    /// What a pending reply can say about the send at the current queue position. A reply to
    /// admission can still say `pending` after a drain settled the send; it carries no wait then.
    pub(super) async fn pending_reply(
        &self,
        submission_id: SubmissionId,
        restart: Option<&RunAwaits>,
        recorded_order: Option<&DeliveryOrder>,
    ) -> SendOutcome {
        let operations = self.session.operations();
        let pending = operations
            .queue
            .iter()
            .find(|pending| pending.submission_id == submission_id.0);
        let send_awaits = if let Some(pending) = pending {
            let context = WaitContext::from(operations);
            let facts = PendingWaits::from(pending);
            let joins = if context.needs_order(&facts) {
                match recorded_order {
                    Some(order) => store_send_waits::joins_a_run(order),
                    None => match self.read_wait_order(&submission_id).await {
                        Ok(joins) => joins,
                        Err(error) => {
                            warn_refusal(&self.key, None, "read a queued send's order", &error);
                            return read_failed(&error, SEND_RECORD);
                        }
                    },
                }
            } else {
                false
            };
            context
                .active_wait(&facts, joins, restart)
                .map(|wait| Box::new(wait.into_awaits((self.now_ms)())))
        } else {
            None
        };
        SendOutcome::Pending {
            submission_id,
            send_awaits,
        }
    }

    async fn read_wait_order(&self, submission_id: &SubmissionId) -> Result<bool, PartReadError> {
        let records = self
            .session
            .find_id(IdKind::SubmissionId, &submission_id.0)
            .await
            .map_err(|error| PartReadError::session(&error))?;
        store_send_waits::recorded_order_can_join(&records, &submission_id.0)
            .map_err(PartReadError::Damaged)
    }
}

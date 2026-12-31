use super::{queued::QueueDelivery, send_media::SendMedia, *};

/// Input already prepared for an otherwise immediate start. If Routing cannot check
/// spending, the actor still owns the original and transformed words and the staged
/// attachments, so a delayed start does not repeat hooks or need the upload again.
pub(super) struct Deferred {
    pub(super) start: Start,
    pub(super) prepared: crate::actor::pre_user::PreparedInput,
    pub(super) tier: Option<String>,
    pub(super) staged: Vec<SendMedia>,
    pub(super) delivery: broca_protocol::Delivery,
}

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    pub(super) async fn queue_if_spending_refused(
        &mut self,
        deferred: Option<Box<Deferred>>,
        result: &Result<broca_session_loop::run::Finished, StoreRunError>,
    ) -> Option<SendOutcome> {
        let deferred = *deferred?;
        let Err(StoreRunError::Admission(error)) = result else {
            return None;
        };
        let refused =
            queued_send_wait::SpendingRefusal::from_run(error, self.waits_for_spending_checks())?;
        let now = (self.now_ms)();
        let mut phases = send_preview::SendPhases::default();
        Some(
            self.queue_transformed(
                deferred.start,
                QueueDelivery::Spending(deferred.delivery, refused, now),
                deferred.prepared,
                deferred.tier.as_deref(),
                &deferred.staged,
                &mut phases,
            )
            .await,
        )
    }
}

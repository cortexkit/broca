//! Where a send stands now, for a request to move it into the running turn.

use super::*;

pub(crate) enum SendPlace {
    /// It waits in the queue as this submission.
    Queued(String),
    /// It started a run or joined one. A steer that joined a run at once was never queued and has
    /// no submission.
    Delivered(Option<String>),
    /// The caller has no such send, or it ended without being delivered.
    Gone(Option<String>),
}

impl Reader<'_> {
    /// Where the send `send_id` of `principal` stands. The send is found as `session.send_status`
    /// finds it, so another sender's send reads as a missing one.
    pub(crate) async fn send_place<B: SessionBackend>(
        &self,
        session: &Session<B>,
        send_id: &str,
        principal: Option<&broca_protocol::BindPrincipal>,
        deletion_generation: u64,
    ) -> Result<SendPlace, crate::serve::ServeError> {
        use broca_core::delivery_order::QueuedSendFate;
        let source = StatusSource::session(session).with_deletion_generation(deletion_generation);
        let lookup = SendLookup { source: &source };
        let own_run = match self.own_run_of(&lookup, None, send_id, principal).await {
            Ok(own_run) => own_run,
            Err(crate::serve::ServeError::UnknownSend) => return Ok(SendPlace::Gone(None)),
            Err(error) => return Err(error),
        };
        let refused = |error: StatusError| error.serve(&session.head().triple, Some(&own_run.0));
        if lookup
            .legacy_steers_allowed(&own_run)
            .await
            .map_err(refused)?
            && lookup.steer(send_id).await.map_err(refused)?.is_some()
        {
            return Ok(SendPlace::Delivered(None));
        }
        let submission = format!("sub-{}", own_run.0);
        let fate = queued_send_fate_from(&source, &own_run.0)
            .await
            .map_err(refused)?;
        Ok(match fate {
            None => SendPlace::Gone(None),
            Some(QueuedSendFate::Pending) => SendPlace::Queued(submission),
            Some(QueuedSendFate::Delivered { .. } | QueuedSendFate::Started) => {
                SendPlace::Delivered(Some(submission))
            }
            Some(QueuedSendFate::Ended(_) | QueuedSendFate::Retracted) => {
                SendPlace::Gone(Some(submission))
            }
        })
    }
}

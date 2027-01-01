//! A graceful stop of the session's actor: the running run is stopped where it is and sealed.

use super::*;

/// How long a graceful stop waits for the transport of a model attempt in flight to hand over
/// that attempt's record before the run task is aborted. A transport that hands it over in time
/// leaves a `sealed_in_flight` attempt record; one that doesn't leaves none. Kept short: the
/// whole stop shares `SHUTDOWN_SEAL_BOUND`, and the hand-over only builds a record from what the
/// transport already measured.
pub(super) const CUT_ATTEMPT_HAND_OVER_BOUND: std::time::Duration =
    std::time::Duration::from_millis(300);

/// Withdraws what a stopped run showed: first everything the run left in its display channel is
/// published, so none of it lands after the withdrawal, then both display lanes are reset.
pub(crate) async fn withdraw_stopped_display<B: SessionBackend + Send + Sync + 'static>(
    fanout: Option<&crate::store_fanout::StoreFanout<B>>,
    link: &broca_session_loop::shared::RunLink,
) {
    link.flush_all_display().await;
    if let Some(fanout) = fanout {
        fanout.display().1.lock().unwrap().reset_display();
    }
}

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    /// Stops the session for a module stop, or for a close with nobody left to send commands.
    /// A running run is stopped where it is and sealed (`broca_core::seal::SealCause::Shutdown`):
    /// it pauses for the restart, which sends its cut model step again, or, with a call of its
    /// step dispatched, ends `Interrupted` (`broca_session_loop::seal`). A recorded stop that
    /// applies now instead ends `Cancelled`. Shutdown does not cancel a run that nobody stopped.
    /// Otherwise a run paused or held by a provider is left as it is. Nothing queued starts.
    ///
    /// Before the run task is aborted, the run's shutdown seal is tripped, and the transport of
    /// a model attempt in flight hands that attempt's record over within
    /// [`CUT_ATTEMPT_HAND_OVER_BOUND`]; the close-out writes it ahead of the pause or end.
    /// A crash records no such attempt: that would need a durable write before every send.
    pub(super) async fn stop_for_shutdown(&mut self) {
        use broca_session_store::fold::operations::Resolution;
        self.stopping = true;
        self.terminal_retry = None;
        self.close_run_payer_lane(false).await;
        let Some(active) = self.run.take() else {
            return;
        };
        if active.terminal_retry.is_some() {
            // Only the actor can append. Dropping this task cannot publish a batch or replace
            // the refused terminal, and a provider may still be handling its held-call cleanup.
            active.done.abort();
            return;
        }
        active.seal.seal_and_wait(CUT_ATTEMPT_HAND_OVER_BOUND).await;
        active.done.abort();
        let _ = active.done.await;
        // Whatever the stopped step streamed never becomes a message: subscribers drop it.
        withdraw_stopped_display(self.fanout.as_ref(), &active.link).await;
        if let Some(reply) = active.admitting {
            let _ = reply.send(SendOutcome::Transient(
                "the module stopped before the run's start was written".into(),
            ));
        }
        if self.terminal_held() {
            return;
        }
        let operations = self.session.operations();
        let Some(run) = operations.run.as_ref().filter(|run| run.finished.is_none()) else {
            return;
        };
        let cancelled = super::harness_freeze::recovery_stops_now(run);
        if !cancelled
            && (self.inert_run()
                || super::held::has_saved_held_result(run)
                || matches!(
                    run.resolution(),
                    Resolution::Paused(_) | Resolution::ProviderHeld(_)
                ))
        {
            return;
        }
        let start = match self.recovery_start(run) {
            Ok(start) => start,
            Err(error) => {
                tracing::error!(
                    target: "broca.store_actor",
                    session = %self.key.session,
                    error = %error,
                    "the stopped run's start could not be read back to seal it; the next open seals it",
                );
                return;
            }
        };
        // The close-out reads the attempt its transport handed over from here.
        self.stopped_seal = Some(active.seal);
        if cancelled {
            let cancel = CancellationToken::new();
            cancel.cancel();
            self.start_run_under(start, None, None, StoreRunMode::Resume, cancel)
                .await;
        } else {
            self.start_run(
                start,
                None,
                None,
                StoreRunMode::Seal(broca_core::seal::SealCause::Shutdown),
            )
            .await;
        }
        if tokio::time::timeout(crate::actor::SHUTDOWN_SEAL_BOUND, self.run_to_end())
            .await
            .is_err()
        {
            tracing::warn!(
                target: "broca.store_actor",
                session = %self.key.session,
                "the shutdown close-out did not finish in time; the next open honors the recorded stop or seals the run",
            );
        }
    }
}

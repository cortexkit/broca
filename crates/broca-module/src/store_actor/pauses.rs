//! Sends that reach a session kept in the session store while its latest run is paused: an
//! interrupt ends the paused run and starts after it, while a steer into a run paused for a
//! restart waits for that run to resume.

use broca_protocol::{Delivery, ErrorClass, PauseReason, RunId};
use broca_session_loop::queue;
use broca_session_store::backend::SessionBackend;
use broca_session_store::fold::operations::Run;
use broca_session_store::record::Record;
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

use super::{
    frozen_media, queued::unsaved, read_failed, send_preview::SendPhases, unserved, warn_refusal,
    Commands, Start, StoreActor, READ_RUN_FAILED, RUN_SETTINGS, SAVE_SEND_FAILED,
};
use crate::actor::pre_user::SentWords;
use crate::actor::SendOutcome;
use crate::executor::{StoreRunError, StoreRunMode};

pub(super) fn resume_failure_ends_run(run: &Run, error: &StoreRunError) -> bool {
    if super::held::has_saved_held_result(run) {
        // A generic config error, ambiguous credentials or an unclassified loop failure
        // does not prove that the original request cannot continue with its saved answer.
        matches!(error, StoreRunError::Admission(error)
            if !matches!(error, broca_core::RunError::Config(_)
                | broca_core::RunError::CredentialAmbiguous { .. })
                && error.admission_error_class() == ErrorClass::Permanent)
    } else {
        run.paused.is_none()
            || matches!(error, StoreRunError::Admission(error)
                if error.admission_error_class() == ErrorClass::Permanent)
    }
}

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    /// An interrupt on a session whose latest run is paused for anything but held calls (calls
    /// whose provider answers later) is queued first, ahead of every plain send, and durably before
    /// the `pending` reply. The paused run then ends `Cancelled`, and its end drains the interrupt.
    /// If the process stops in between, the interrupt remains queued behind the paused run; the
    /// session's next open ends the paused run (`recover`).
    pub(super) async fn interrupt_paused(
        &mut self,
        start: Start,
        reply: &mut oneshot::Sender<SendOutcome>,
        mut mailbox: Option<&mut Commands>,
        phases: &mut SendPhases,
    ) -> SendOutcome {
        let outcome = self
            .queue(
                start,
                Delivery::Interrupt,
                reply,
                mailbox.as_deref_mut(),
                phases,
            )
            .await;
        // A stop that came while the interrupt was prepared already ends the paused run, and that
        // end drains the interrupt.
        if matches!(outcome, SendOutcome::Pending { .. }) && self.run.is_none() {
            self.end_paused_for_send(mailbox, phases).await;
        }
        outcome
    }

    /// Whether the queue's first send is an interrupt while the session's latest run is paused
    /// for anything but held calls: that run has to end before the interrupt runs.
    /// Interrupts drain ahead of every other send, so one waiting is first in the queue.
    pub(super) fn interrupt_waits_on_pause(&self) -> bool {
        super::pause_interrupt_waits(&self.session.operations)
    }

    /// Ends the session's paused run `Cancelled`: the run is resumed with cancellation already
    /// tripped, so the loop ends the turn (settling any held calls) without calling the model.
    /// The end drains the queue (`finish_run`). A run that can't be read back stays paused, and
    /// the session's next open tries again.
    pub(super) async fn end_paused(&mut self) {
        self.end_paused_for_send(None, &mut SendPhases::default())
            .await;
    }

    async fn end_paused_for_send(
        &mut self,
        mailbox: Option<&mut Commands>,
        phases: &mut SendPhases,
    ) {
        let Some(run) = self
            .session
            .operations
            .run
            .as_ref()
            .filter(|run| run.finished.is_none() && run.paused.is_some())
        else {
            return;
        };
        match send_phase!(phases, FrozenSettings, self.recovery_start(run)) {
            Ok(start) => {
                let cancel = CancellationToken::new();
                send_phase!(phases, InterruptSignal, cancel.cancel());
                self.start_run_under_timed(
                    start,
                    None,
                    None,
                    StoreRunMode::Resume,
                    cancel,
                    (mailbox, phases),
                )
                .await;
            }
            Err(error) => tracing::error!(
                target: "broca.store_actor",
                session = %self.key.session,
                run_id = %run.run_id,
                error = %error,
                "the paused run could not be cancelled yet: its start could not be read back",
            ),
        }
    }

    /// A steer into the session's run `paused` for a restart: its attachments are checked against
    /// the media the run's start froze, its input goes through the session's `pre_user`
    /// transforms, and its record is written durably before the reply, which names the paused
    /// run. The run places its messages at its resume's first boundary. The steer's settings
    /// aren't compared with the run's: the run resumes with the settings it froze.
    ///
    /// A run on the session store takes no input-token budget, so a steer naming one is refused
    /// by name.
    pub(super) async fn steer_restart_paused(
        &mut self,
        mut start: Start,
        paused: RunId,
        reply: &mut oneshot::Sender<SendOutcome>,
        mailbox: Option<&mut Commands>,
        phases: &mut SendPhases,
    ) -> SendOutcome {
        if let Err(outcome) = send_phase!(
            phases,
            FrozenSettings,
            self.check_join_service_tier(&start.request)
        ) {
            return outcome;
        }
        if start
            .request
            .budget
            .as_ref()
            .is_some_and(|budget| budget.max_input_tokens.is_some())
        {
            return SendOutcome::Error(unserved(
                "a steer naming an input-token cap into a run paused for a restart",
            ));
        }
        let frozen = match send_phase!(phases, FrozenSettings, self.latest_admission()) {
            Ok(Some(frozen)) => frozen,
            Ok(None) => {
                warn_refusal(
                    &self.key,
                    Some(&paused.0),
                    "read settings for a paused steer",
                    "the paused run has no start yet",
                );
                return SendOutcome::Error(READ_RUN_FAILED.into());
            }
            Err(error) => {
                warn_refusal(
                    &self.key,
                    Some(&paused.0),
                    "read settings for a paused steer",
                    &error,
                );
                return read_failed(&error, RUN_SETTINGS);
            }
        };
        let staged = match send_phase!(
            phases,
            Media,
            self.stage_media(&mut start.request, Some(frozen_media(&frozen)))
                .await
        ) {
            Ok(staged) => staged,
            Err(outcome) => return outcome,
        };
        let prepared = match self
            .transform_input(
                // The paused run already has its system prompt; a steer adds conversation only.
                SentWords::joining(&mut start.request.input, &mut start.title),
                Delivery::Steer,
                None,
                start.scope.as_ref(),
                self.retention_timestamp()
                    .or_else(broca_core::clock::epoch_millis),
                (reply, mailbox, phases),
            )
            .await
        {
            Ok(prepared) => prepared,
            Err(outcome) => return outcome,
        };
        if let Some(provider) = prepared.refused.clone() {
            return SendOutcome::PreUserUnavailable { provider };
        }
        // The paused run may have been stopped while the transforms ran. It then takes no message
        // any more, also while its end is still being written.
        let still_paused = self.unfinished_run().is_some_and(|run| {
            run.run_id == paused.0
                && run.paused == Some(PauseReason::Restart)
                && run.cancel.is_none()
        });
        if !still_paused {
            return self
                .queue_late_steer(start, prepared, &staged, phases)
                .await;
        }
        let receipt = queue::SteerReceipt {
            ts_ms: self.retention_timestamp(),
            sent_by: start.sent_by,
            send_id: start.send_id,
            request_identity_digest: start.identity,
            title: start.title,
            delivery: Some(Delivery::Steer),
            hooks: prepared.hooks,
            ..queue::SteerReceipt::default()
        };
        let record = match queue::steer(
            prepared.input,
            prepared.at_ms,
            &receipt,
            start.message_marks.as_ref(),
        ) {
            Ok(steer) => Record::Steer(steer),
            Err(error) => {
                warn_refusal(
                    &self.key,
                    Some(&paused.0),
                    "create the paused steer record",
                    error,
                );
                return SendOutcome::Error(SAVE_SEND_FAILED.into());
            }
        };
        // The storage policy the send freezes is written with its steer, as every other record
        // that takes a send writes it, so the two are durable together or not at all.
        let batch = self.with_retention_set(record, start.prepared.retention_policy);
        if let Err(error) = send_phase!(
            phases,
            SteerWrite,
            self.append_own_batch_with_media(&batch, &staged).await
        ) {
            warn_refusal(
                &self.key,
                Some(&paused.0),
                "write the paused steer record",
                &error,
            );
            return unsaved(&error);
        }
        SendOutcome::Paused {
            run_id: paused,
            reason: PauseReason::Restart,
            delivered: None,
        }
    }
}

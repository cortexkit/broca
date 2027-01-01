//! Sends that reach a session kept in the session store while its latest run is paused: an
//! interrupt ends the paused run and starts after it, while a steer into a run paused for a
//! restart waits for that run to resume.

use broca_protocol::{BindPrincipal, Delivery, ErrorClass, PauseReason, RunId};
use broca_session_loop::inert::held_run;
use broca_session_loop::queue;
use broca_session_store::backend::SessionBackend;
use broca_session_store::fold::operations::{Resolution, Run};
use broca_session_store::record::{CancelPoint, CancelRequest, Record};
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
    if held_run(run) {
        false
    } else if super::held::has_saved_held_result(run) {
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
    /// An interrupt on a parked run is queued ahead of plain sends, durably before the `pending`
    /// reply. A run the interrupt can end then closes as `Cancelled` and drains the queue. An
    /// interrupt left by a crash is handled by `recover` instead.
    pub(super) async fn interrupt_parked(
        &mut self,
        start: Start,
        reply: &mut oneshot::Sender<SendOutcome>,
        mut mailbox: Option<&mut Commands>,
        phases: &mut SendPhases,
    ) -> SendOutcome {
        if self.current_terminal_quarantined() {
            return SendOutcome::Error(crate::spend_card::terminal::REFUSAL.to_owned());
        }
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
        if self.run.is_none()
            && self.interrupt_waits_on_pause()
            && (self.interrupt_for_pending(&outcome).await
                || self.spending_interrupt_for_pending(&outcome).await)
        {
            if self.terminal_waits_for_retry() {
                self.try_retained_terminal().await;
            } else {
                self.end_paused_for_send(mailbox, phases).await;
            }
        }
        outcome
    }

    async fn spending_interrupt_for_pending(&mut self, outcome: &SendOutcome) -> bool {
        if !self.explicit_spending_terminal_interrupt()
            || !self.verified_ordinary_pending(outcome).await
        {
            return false;
        }
        let SendOutcome::Pending { submission_id, .. } = outcome else {
            return false;
        };
        let person = self
            .pending(submission_id)
            .is_some_and(|pending| self.person_in_pending(pending));
        self.record_person_pause_stop(person).await
    }

    fn person_in_pending(&self, pending: &broca_session_store::fold::operations::Pending) -> bool {
        let sender = pending
            .sender
            .as_ref()
            .map(|module_id| BindPrincipal::Reserved {
                module_id: module_id.clone(),
            });
        self.is_person_queued_sender(sender.as_ref(), pending.message_marks.as_ref())
    }

    async fn record_person_pause_stop(&mut self, person: bool) -> bool {
        let Some(run) = self
            .unfinished_run()
            .filter(|run| person && !held_run(run) && run.cancel_reason.is_none())
        else {
            return true;
        };
        self.append_own(Record::CancelRequest(CancelRequest {
            run_id: run.run_id.clone(),
            at: CancelPoint::Now,
            reason: Some(cortexkit_role_llm_runner::run::cancel_reason::PERSON_STOPPED.into()),
        }))
        .await
        .is_ok()
    }

    /// An explicit interrupt can request an end after a permanent refusal or while a spending
    /// pause still has held tools. Background wakes must leave those runs paused.
    fn explicit_spending_terminal_interrupt(&self) -> bool {
        use crate::spend_card::terminal::{Class, Outcome};
        !self.stopping
            && !self.harness_frozen()
            && !self.freeze_keeps_run()
            && self.executor.spending_cards().is_some()
            && self.unfinished_run().is_some_and(|run| {
                !held_run(run)
                    && run.paused != Some(PauseReason::ToolHeld)
                    && if run.cancel.is_some() {
                        matches!(
                            self.terminal_spending.outcome(&run.run_id),
                            Some(Outcome::Refused(Class::Permanent)
                                | Outcome::NotWritten(Class::Permanent))
                        )
                    } else {
                        run.paused == Some(PauseReason::SpendLimit)
                            && matches!(run.resolution(), Resolution::ProviderHeld(calls) if !calls.is_empty())
                    }
            })
    }

    /// An interrupt can remain queued behind a refused terminal without being eligible to end
    /// the paused run automatically.
    pub(super) fn interrupt_waits_on_pause(&self) -> bool {
        self.automatic_pause_interrupt_waits()
            || (self.explicit_spending_terminal_interrupt()
                && self.session.operations.queue.iter().any(|pending| {
                    pending.interrupt && !broca_session_loop::inert::guarded_send(pending)
                }))
    }

    pub(super) fn automatic_pause_interrupt_waits(&self) -> bool {
        super::pause_interrupt_waits(&self.session.operations)
    }

    pub(super) async fn interrupt_for_pending(&mut self, answer: &SendOutcome) -> bool {
        let SendOutcome::Pending { submission_id, .. } = answer else {
            return false;
        };
        self.classify_pause_interrupt(Some(&submission_id.0)).await
    }

    /// An ordinary interrupt can end the run even when an earlier held interrupt bars its start.
    pub(super) async fn runnable_pause_interrupt(&mut self) -> bool {
        self.classify_pause_interrupt(None).await
    }

    pub(super) async fn classify_pause_interrupt(&mut self, only: Option<&str>) -> bool {
        use super::selected_turn::PendingOriginal;
        self.verified_pause_interrupt = false;
        if self.run.is_some() || self.stopping || !self.automatic_pause_interrupt_waits() {
            self.clear_interrupt_original_retry(only);
            return false;
        }
        let mut transient = None;
        for pending in self.session.operations.queue.iter().filter(|pending| {
            pending.interrupt && only.is_none_or(|id| pending.submission_id == id)
        }) {
            if self.interrupt_original_waits(&pending.submission_id) {
                transient.get_or_insert_with(|| pending.submission_id.clone());
                continue;
            }
            match self.pending_original(pending).await {
                original if original.allows_action() => {
                    let person = self.person_in_pending(pending);
                    if !self.record_person_pause_stop(person).await {
                        return false;
                    }
                    self.verified_pause_interrupt = true;
                    self.clear_original_retry();
                    return true;
                }
                PendingOriginal::Retry
                | PendingOriginal::Unreadable(super::PartReadError::Transient(_))
                    if self.reads_refusal_mode() =>
                {
                    transient.get_or_insert_with(|| pending.submission_id.clone());
                }
                _ => {}
            }
        }
        if let Some(id) = transient {
            self.retry_interrupt_original(id);
        } else {
            self.clear_interrupt_original_retry(only);
        }
        false
    }

    /// Ends the session's paused run `Cancelled`: the run is resumed with cancellation already
    /// tripped, so the loop ends the turn (settling any held calls) without calling the model.
    /// The end drains the queue (`finish_run`). A run that can't be read back stays paused, and
    /// the session's next open tries again.
    pub(super) async fn end_paused(&mut self) {
        if self.terminal_held() {
            return;
        }
        self.end_paused_for_send(None, &mut SendPhases::default())
            .await;
    }

    pub(super) async fn end_paused_for_send(
        &mut self,
        mailbox: Option<&mut Commands>,
        phases: &mut SendPhases,
    ) {
        let Some(run) = self.unfinished_run() else {
            return;
        };
        let cancel = CancellationToken::new();
        send_phase!(phases, InterruptSignal, cancel.cancel());
        match send_phase!(
            phases,
            FrozenSettings,
            self.cancelled_recovery_start(run, &cancel)
        ) {
            Ok(start) => {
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
            Err(_) if self.terminal_held() => tracing::error!(
                target: "broca.store_actor",
                "the start of the paused spending terminal could not be read",
            ),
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

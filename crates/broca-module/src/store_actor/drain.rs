//! Draining the idle queue and preparing the next runnable send.

use super::*;

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    /// Starts the first queued send that starts a run when the session is idle and its latest
    /// run has ended. Queued ordered sends whose expiry has passed end first; an ordered send
    /// that can only join a running turn is passed over. A held send blocks the sends behind it.
    /// A paused run holds the queue. The run's end returns through `finish_run`,
    /// which drains again.
    pub(super) async fn drain(&mut self) {
        self.drain_for(None, None, &mut send_preview::SendPhases::default())
            .await;
    }

    /// [`Self::drain`], with the sender of the queued send `waiting` waiting on it: that sender
    /// hears `active` once the run its send starts is durable, and `pending` when the drain
    /// starts no run for it.
    pub(super) async fn drain_for(
        &mut self,
        mut waiting: Option<(broca_protocol::SubmissionId, oneshot::Sender<SendOutcome>)>,
        mailbox: Option<&mut Commands>,
        phases: &mut send_preview::SendPhases,
    ) {
        Box::pin(self.drain_once(&mut waiting, mailbox, phases)).await;
        if let Some((submission_id, reply)) = waiting {
            let _ = reply.send(self.pending_reply(submission_id, None, None).await);
        }
    }

    pub(super) async fn drain_once(
        &mut self,
        waiting: &mut Option<(broca_protocol::SubmissionId, oneshot::Sender<SendOutcome>)>,
        mailbox: Option<&mut Commands>,
        phases: &mut send_preview::SendPhases,
    ) {
        self.drain_once_for(waiting, mailbox, phases, None).await;
    }

    pub(super) async fn drain_once_for(
        &mut self,
        waiting: &mut Option<(broca_protocol::SubmissionId, oneshot::Sender<SendOutcome>)>,
        mut mailbox: Option<&mut Commands>,
        phases: &mut send_preview::SendPhases,
        account_wake: Option<&str>,
    ) {
        if !self.queue_ready_to_drain(phases).await {
            return;
        }
        self.held_queued_send = None;
        let (first, original) = match send_phase!(phases, DrainSelect, self.first_to_drain().await)
        {
            Ok(FirstToDrain::Ready(first, original)) => {
                self.clear_original_retry();
                (first, original)
            }
            Ok(FirstToDrain::Empty) => {
                self.clear_original_retry();
                return self.retract_undeliverable().await;
            }
            Ok(FirstToDrain::Held(_)) => {
                self.due_turn = None;
                self.end_wait_at_held_turn();
                return;
            }
            Ok(FirstToDrain::Retry(first)) => {
                self.due_turn = None;
                if self.session.operations().bound_send(&first).is_some()
                    && !self.reads_selected_turns()
                {
                    self.end_wait_at_held_turn();
                    return;
                }
                self.retry_queued_original(first);
                return;
            }
            Err((first, error)) => {
                self.clear_original_retry();
                if self.hold_guarded_queued_send(&first)
                    || !self.account_send_can_drain(&first, account_wake)
                {
                    return;
                }
                self.begin_queued_account_attempt(&first);
                return self
                    .settle_unreadable_drain(first, error, waiting, mailbox, phases)
                    .await;
            }
        };
        if self.hold_guarded_queued_send(&first)
            || !self.account_send_can_drain(&first, account_wake)
            || self.queued_send_waits(&first)
        {
            return;
        }
        let submission = broca_protocol::SubmissionId(first.clone());
        // The persisted timer belongs to the queue occurrence, whether the executor reads the
        // original in the drain or reads it later in start preparation.
        if self
            .spending_start_limit(&submission)
            .is_some_and(|at| (self.now_ms)() >= at)
        {
            let run_id = crate::actor::run_id_of_queued(&submission);
            if self
                .end_spending_wait(&submission, &run_id, None)
                .await
                .is_ok()
            {
                Box::pin(self.drain_once(waiting, mailbox, phases)).await;
            }
            return;
        }
        if original.is_some() {
            // The original may have become readable after the expiry scan. Do not prepare its
            // run if its stored vault wait has already run out.
            if self.vault_wait_is_over(&submission, false, (self.now_ms)()) {
                match self.end_vault_wait(&submission).await {
                    Ok(()) => Box::pin(self.drain_once(waiting, mailbox, phases)).await,
                    Err(error) => tracing::error!(
                        target: "broca.store_actor",
                        session = %self.key.session,
                        %error,
                        "a queued send that waited too long for the credential vault could not be ended",
                    ),
                }
                return;
            }
        }
        self.begin_queued_account_attempt(&first);
        let list_wait = match self.due_list(&first) {
            due_turn::DueList::Usable(wait) => wait,
            due_turn::DueList::Waits => return,
            due_turn::DueList::Refused(error) => {
                let submission = broca_protocol::SubmissionId(first);
                let run_id = crate::actor::run_id_of_queued(&submission);
                let start_by = self.vault_start_limit(&submission);
                match send_phase!(
                    phases,
                    DrainEnd,
                    self.settle_refused_send(&submission, &run_id, error, start_by, None)
                        .await
                ) {
                    Ok(()) => Box::pin(self.drain_once(waiting, mailbox, phases)).await,
                    // The send stays queued, and the queue waits for the next drain.
                    Err(error) => tracing::error!(
                        target: "broca.store_actor",
                        session = %self.key.session,
                        submission_id = %submission.0,
                        %error,
                        "a queued send without a usable model list could not be ended",
                    ),
                }
                return;
            }
        };
        // An interrupt is first in the queue (`Operations::queue` keeps interrupts ahead of every
        // plain send), so it drains first.
        let own_admission = waiting.as_ref().is_some_and(|(id, _)| id.0 == first);
        if !own_admission {
            phases.ordered_history = send_preview::OrderedHistory::Off;
        }
        match send_phase!(
            phases,
            DrainLoad,
            self.drained_start(&first, own_admission, original).await
        ) {
            Ok((mut start, mut drained)) => {
                if let Some(model) = &drained.selected_model {
                    match self.check_selected_turn_choice(model) {
                        Ok(true) => {}
                        Ok(false) => {
                            self.due_turn = None;
                            match self
                                .end_selected_turn(&drained.submission, &start.run_id)
                                .await
                            {
                                Ok(()) => Box::pin(self.drain_once(waiting, mailbox, phases)).await,
                                Err(error) => warn_refusal(
                                    &self.key,
                                    Some(&start.run_id.0),
                                    "end a selected turn whose choice changed",
                                    error,
                                ),
                            }
                            return;
                        }
                        Err(error) => {
                            warn_refusal(
                                &self.key,
                                Some(&start.run_id.0),
                                "read the selected turn's current choice",
                                error,
                            );
                            self.retry_queued_original(first);
                            return;
                        }
                    }
                }
                start.prepared.list_wait = list_wait;
                let admitted = match self.session_class(start.session_class.as_deref()) {
                    Ok(class) => {
                        start.session_class = class;
                        let started = std::time::Instant::now();
                        let result = match self.take_session_model(&mut start).and_then(|()| {
                            self.resolve_queued_tier(&mut start, drained.frozen_tier)
                        }) {
                            Ok(()) => {
                                self.freeze_plan(&mut start, mailbox.as_deref_mut(), phases)
                                    .await
                            }
                            Err(outcome) => Err(outcome),
                        };
                        phases.ordered_history = send_preview::OrderedHistory::Off;
                        phases.plan += started.elapsed();
                        result
                    }
                    Err(refusal) => Err(refusal),
                };
                match admitted {
                    Ok(()) => {
                        if !self.account_send_can_drain(&first, account_wake)
                            || self.is_accepting_drain()
                        {
                            return;
                        }
                        start.prepared.hooks = crate::actor::pre_user::drained_hooks(
                            drained.hooks.take(),
                            &start.request.input,
                        );
                        let reply = waiting
                            .take_if(|(id, _)| *id == drained.submission)
                            .map(|(_, reply)| reply);
                        // The run's input points at the media the queued record stored.
                        self.held = std::mem::take(&mut drained.media);
                        #[cfg(all(debug_assertions, feature = "test-hooks"))]
                        if self.folder_kernel.is_some() && start.scope.is_some() {
                            super::folder_test_hooks::hold(
                                &self.key.session,
                                super::folder_test_hooks::Hold::BeforeDequeue,
                            )
                            .await;
                        }
                        self.start_run_with_preview(
                            start,
                            Some(drained),
                            reply,
                            StoreRunMode::Fresh,
                            mailbox.as_deref_mut(),
                            phases,
                        )
                        .await;
                        // Preparation can end this send before spawning a run. Keep draining
                        // only when the refusal was durable; a failed write leaves it queued.
                        if self.run.is_none()
                            && !self
                                .session
                                .operations()
                                .queue
                                .iter()
                                .any(|pending| pending.submission_id == first)
                        {
                            Box::pin(self.drain_once(waiting, mailbox, phases)).await;
                        }
                    }
                    Err(outcome) => {
                        // The send can't start under the session's class or plan now. It waits, or
                        // it ends as a drained send refused at admission ends and the next one is
                        // tried.
                        match send_phase!(
                            phases,
                            DrainEnd,
                            self.settle_unprepared_send(&drained, &start.run_id, outcome)
                                .await
                        ) {
                            Ok(()) if self.is_queued(&drained.submission.0) => {}
                            Ok(()) => Box::pin(self.drain_once(waiting, mailbox, phases)).await,
                            Err(error) => tracing::error!(
                                target: "broca.store_actor",
                                session = %self.key.session,
                                submission_id = %drained.submission.0,
                                error = %error,
                                "a queued send refused by the session's plan could not be ended",
                            ),
                        }
                    }
                }
            }
            Err(error) => {
                self.settle_unreadable_drain(first, error, waiting, mailbox, phases)
                    .await
            }
        }
    }
}

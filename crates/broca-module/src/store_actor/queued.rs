//! Sends that wait in the queue behind the latest run: writing their queued record, and
//! answering a retry of one still queued.

use super::*;
use cortexkit_role_llm_runner::awaits::RunAwaits;

// An end-to-end estimate after the drain deadline, covering the daemon's forwarding grace,
// the old process's final seal, and the replacement's settings handshake and queue recovery.
const RESTART_START_MARGIN_MS: u64 = 90_000;

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    /// Attribute the wait to the restart only when no run is active or unfinished and
    /// no earlier queued send would start first.
    pub(super) fn restart_send_wait(
        &self,
        interrupt: bool,
        superseded: Option<&str>,
    ) -> Option<RunAwaits> {
        let deadline = self.registry.as_ref()?.accepting_drain_deadline_ms()?;
        if self.run.is_some() || self.unfinished_run().is_some() {
            return None;
        }
        let since_ms = broca_core::clock::epoch_millis()?;
        let ahead = self.session.operations().queue.iter().any(|pending| {
            (!interrupt || pending.interrupts())
                && Some(pending.submission_id.as_str()) != superseded
                && pending.waits_for_run != Some(true)
                && !pending.expired_at(since_ms)
        });
        (!ahead).then(|| {
            RunAwaits::runner_restart(since_ms, deadline.saturating_add(RESTART_START_MARGIN_MS))
        })
    }

    /// An otherwise immediate send can be awaiting its input transforms when the drain starts.
    /// Keep the original request and the prepared input separate so it can still queue without
    /// repeating the transforms or losing its media.
    pub(super) async fn start_or_defer_send(
        &mut self,
        mut start: Start,
        delivery: broca_protocol::Delivery,
        mut reply: oneshot::Sender<SendOutcome>,
        mut mailbox: Option<&mut Commands>,
        phases: &mut send_preview::SendPhases,
    ) {
        let selected_tier = match send_phase!(
            phases,
            FrozenSettings,
            self.fresh_service_tier(&start.request, start.manifest.as_deref())
        ) {
            Ok(tier) => tier,
            Err(outcome) => {
                let _ = reply.send(outcome);
                return;
            }
        };
        let outcome = async {
            let plan_started = std::time::Instant::now();
            let frozen = self.freeze_plan(&mut start, mailbox.as_deref_mut(), phases).await;
            phases.plan += plan_started.elapsed();
            frozen?;
            let staged = send_phase!(phases, Media, self.stage_media(&mut start.request, None).await)?;
            for item in &staged {
                self.held.hold(&item.reference, Arc::clone(&item.bytes));
            }
            let at_ms = start
                .prepared
                .retention
                .map(|_| (self.now_ms)())
                .or_else(broca_core::clock::epoch_millis);
            let prepared = self
                .transform_input(
                    start.request.input.clone(),
                    delivery,
                    start.manifest.as_deref(),
                    start.scope.as_ref(),
                    at_ms,
                    (&mut reply, mailbox.as_deref_mut(), phases),
                )
                .await;
            let prepared = prepared
                .map_err(|outcome| {
                    warn_refusal(&self.key, Some(&start.run_id.0), "input preparation failed", &outcome);
                    match outcome {
                        SendOutcome::Error(_) => outcome,
                        SendOutcome::ModuleStopping(_) => SendOutcome::Error("broca is stopping and could not accept your message. Try again after it restarts.".into()),
                        SendOutcome::Transient(message) => SendOutcome::Error(message),
                        _ => SendOutcome::Error("broca could not accept your message. Retrying won't help.".into()),
                    }
                })?;
            Ok((staged, at_ms, prepared))
        }
        .await;
        let (staged, at_ms, prepared) = match outcome {
            Ok(value) => value,
            Err(outcome) => {
                self.held.clear();
                let _ = reply.send(outcome);
                return;
            }
        };
        if self.is_accepting_drain() {
            phases.details.branch = Some("start_to_drain_queue");
            self.held.clear();
            let outcome = if let Some(provider) = prepared.refused.clone() {
                SendOutcome::PreUserUnavailable { provider }
            } else {
                self.queue_transformed(
                    start,
                    delivery,
                    prepared,
                    selected_tier.as_deref(),
                    &staged,
                    phases,
                )
                .await
            };
            let _ = reply.send(outcome);
            return;
        }
        // A fresh run still starts if a transform refused its input, then ends with that
        // refusal before any model call.
        start.request.service_tier_level = selected_tier;
        start.prepared.at_ms = at_ms;
        start.prepared.pre_model_error = prepared
            .refused
            .as_ref()
            .map(|_| crate::actor::pre_user::refusal_error());
        start.request.input = prepared.input;
        start.prepared.hooks = prepared.hooks;
        self.start_run_with_preview(
            start,
            None,
            Some(reply),
            StoreRunMode::Fresh,
            mailbox,
            phases,
        )
        .await;
    }

    /// The submission id of the first queued send that starts a run on an idle session: a plain
    /// send, an ordered one whose list names `idle_start`, or a promoted one, which keeps its place.
    /// An ordered send whose order can't
    /// be read back is returned as the error, with why.
    pub(super) async fn first_to_drain(&self) -> Result<Option<String>, (String, String)> {
        // By position, without copying the queue: nothing here writes, so it doesn't change.
        for index in 0..self.session.operations().queue.len() {
            let pending = &self.session.operations().queue[index];
            let starts = !pending.ordered
                || pending.was_promoted()
                || self
                    .order_starts_runs(&pending.submission_id)
                    .await
                    .map_err(|error| (pending.submission_id.clone(), error))?;
            if starts {
                return Ok(Some(pending.submission_id.clone()));
            }
        }
        Ok(None)
    }

    /// Ends the queued send `submission_id`, whose record or order can't be read back into a
    /// run, with a retraction carrying `error`, then drains the next send. Left queued it would
    /// never run, and every later send would queue behind it, again at every open.
    pub(super) async fn end_unreadable_drain(
        &mut self,
        submission_id: String,
        error: String,
        waiting: &mut Option<(broca_protocol::SubmissionId, oneshot::Sender<SendOutcome>)>,
        mailbox: Option<&mut Commands>,
        phases: &mut send_preview::SendPhases,
    ) {
        let submission = broca_protocol::SubmissionId(submission_id);
        let run_id = crate::actor::run_id_of_queued(&submission);
        let refusal = broca_core::RunError::Config(format!(
            "the queued send could not be read back to start its run: {error}"
        ));
        match send_phase!(
            phases,
            DrainEnd,
            self.end_refused_drain(&submission, &run_id, refusal).await
        ) {
            Ok(()) => Box::pin(self.drain_once(waiting, mailbox, phases)).await,
            // The send stays queued, and the queue waits for the next drain.
            Err(ended) => tracing::error!(
                target: "broca.store_actor",
                session = %self.key.session,
                submission_id = %submission.0,
                %error,
                %ended,
                "a queued send that could not be read back could not be ended",
            ),
        }
    }

    /// Queues `start` behind the latest run, whether running or paused: the queue entry is
    /// durable before the reply, which is `pending`. A retry of a send still queued is compared
    /// with its record. A steer is queued with its mode, which the queued record keeps; a plain
    /// send's record names none. A new send's input goes through the session's `pre_user`
    /// transforms first; the record keeps the request as sent and what the transforms did,
    /// with their final input, in its receipt. `reply` is the sender's; the transforms stop for
    /// it when the sender stops waiting.
    pub(super) async fn queue(
        &mut self,
        mut start: Start,
        delivery: broca_protocol::Delivery,
        reply: &mut oneshot::Sender<SendOutcome>,
        mailbox: Option<&mut Commands>,
        phases: &mut send_preview::SendPhases,
    ) -> SendOutcome {
        if let Some(retry) = send_phase!(
            phases,
            QueueLookup,
            self.retry_of_queued_send(&start, delivery).await
        ) {
            return retry;
        }
        let selected_tier = match send_phase!(
            phases,
            FrozenSettings,
            self.fresh_service_tier(&start.request, start.manifest.as_deref())
        ) {
            Ok(tier) => tier,
            Err(outcome) => return outcome,
        };
        // A send's attachments are staged into its input and checked before its input
        // transforms; the queued record keeps them.
        let staged = match send_phase!(
            phases,
            Media,
            self.stage_media(&mut start.request, None).await
        ) {
            Ok(staged) => staged,
            Err(outcome) => return outcome,
        };
        let manifest = match self.frozen_manifest() {
            Ok(manifest) => manifest,
            Err(error) => {
                warn_refusal(
                    &self.key,
                    Some(&start.run_id.0),
                    "read the session's plan for a queued send",
                    error,
                );
                return SendOutcome::Error(
                    "broca could not read this session's plan. Retrying won't help.".into(),
                );
            }
        };
        let first_deferred =
            self.is_accepting_drain() && self.session.operations().owner.needs_admission();
        let prepared = match self
            .transform_input(
                start.request.input.clone(),
                delivery,
                if first_deferred {
                    start.manifest.as_deref()
                } else {
                    manifest.as_deref()
                },
                if first_deferred {
                    start.scope.as_ref()
                } else {
                    None
                },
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
        self.queue_transformed(
            start,
            delivery,
            prepared,
            selected_tier.as_deref(),
            &staged,
            phases,
        )
        .await
    }

    /// The answer to a send that repeats one still queued under the same id, compared with its
    /// record; `None` for a new send.
    pub(super) async fn retry_of_queued_send(
        &self,
        start: &Start,
        delivery: broca_protocol::Delivery,
    ) -> Option<SendOutcome> {
        let submission_id = broca_protocol::SubmissionId(format!("sub-{}", start.run_id.0));
        let existing = match self.queued(&submission_id.0).await {
            Err(error) => {
                warn_refusal(
                    &self.key,
                    Some(&start.run_id.0),
                    "look up a queued send",
                    error,
                );
                return Some(SendOutcome::Error(READ_SEND_FAILED.into()));
            }
            Ok(existing) => existing?,
        };
        // A plain retry of an ordered send asks for another delivery.
        match self.queued_order(&submission_id.0).await {
            Err(error) => {
                warn_refusal(
                    &self.key,
                    Some(&start.run_id.0),
                    "read a queued send's order",
                    error,
                );
                return Some(SendOutcome::Error(READ_SEND_FAILED.into()));
            }
            Ok(Some(_)) => {
                return Some(SendOutcome::SendIdReuse {
                    differing: "delivery",
                })
            }
            Ok(None) => {}
        }
        Some(self.naming_vault_wait(retry_of_queued(
            &existing,
            start.request.clone(),
            start.message_marks.as_ref(),
            start.identity.as_deref(),
            start.conversation_key.as_deref(),
            delivery,
            &self.parts,
            submission_id,
        )))
    }

    /// Writes the queued record of `start`, whose input its transforms left as `prepared` and
    /// whose attachments are `staged`, with the storage policy it freezes in the same batch.
    pub(super) async fn queue_transformed(
        &mut self,
        start: Start,
        delivery: broca_protocol::Delivery,
        prepared: crate::actor::pre_user::PreparedInput,
        selected_tier: Option<&str>,
        staged: &[crate::person_media::StagedMedia],
        phases: &mut send_preview::SendPhases,
    ) -> SendOutcome {
        let Start {
            run_id,
            one_shot,
            mut request,
            title,
            send_id,
            identity,
            conversation_key,
            sent_by,
            scope,
            manifest,
            session_class,
            prepared: start_prepared,
            message_marks,
        } = start;
        let submission_id = broca_protocol::SubmissionId(format!("sub-{}", run_id.0));
        request.staged_uploads = None;
        // A send accepted during the drain can be the session's first or reopen its scope.
        // Save the new scope so the replacement opens tool routes under the admitted epoch.
        let accepting_drain = self.is_accepting_drain();
        let first_deferred = accepting_drain && self.session.operations().owner.needs_admission();
        let saves_plan_tier = first_deferred
            && manifest
                .as_deref()
                .is_some_and(service_tier::manifest_has_tier);
        let planless_creating = first_deferred && manifest.is_none();
        if planless_creating && start_prepared.tools_were_omitted {
            // An immediate send can cross into the drain after freeze_plan filled in empty
            // tools. Keep their omission so replay does not treat them as explicitly disabled.
            request.tools = None;
        }
        let scope = match scope {
            scope if first_deferred => scope,
            Some(scope) if accepting_drain => match self.ownership() {
                Ok(ownership) => ownership
                    .scope
                    .is_some_and(|frozen| frozen != scope)
                    .then_some(scope),
                Err(error) => {
                    warn_refusal(
                        &self.key,
                        Some(&run_id.0),
                        "read ownership for a deferred send",
                        error,
                    );
                    return SendOutcome::Transient(
                        "broca could not check who owns this session. Try again.".into(),
                    );
                }
            },
            _ => None,
        };
        let manifest = if first_deferred {
            match manifest
                .as_deref()
                .map(|manifest| queue::receipt_manifest(manifest, &mut self.parts))
                .transpose()
            {
                Ok(manifest) => manifest,
                Err(error) => {
                    warn_refusal(
                        &self.key,
                        Some(&run_id.0),
                        "save a deferred send's plan",
                        error,
                    );
                    return SendOutcome::Error(SAVE_SEND_FAILED.into());
                }
            }
        } else {
            None
        };
        let send_awaits =
            self.restart_send_wait(delivery == broca_protocol::Delivery::Interrupt, None);
        let receipt = queue::Receipt {
            session_class: session_class.filter(|_| self.frozen_session_class().is_none()),
            conversation_key,
            sent_by,
            principal: request.principal.clone(),
            request_identity_digest: identity,
            title,
            hooks: prepared.queued_hooks(),
            retention: start_prepared.retention,
            scope,
            manifest,
            send_awaits: send_awaits.clone(),
            ..queue::Receipt::default()
        };
        let at = queue::Queued {
            written_at_ms: prepared.at_ms,
            ts_ms: self.retention_timestamp(),
            delivery: (delivery != broca_protocol::Delivery::Queue).then_some(delivery),
            keep_creating_cache: planless_creating,
        };
        let mut queued = match queue::queued_send(
            &submission_id.0,
            send_id.as_deref(),
            &request,
            &receipt,
            at,
            message_marks.as_ref(),
            &mut self.parts,
        ) {
            Ok(send) => send,
            Err(error) => {
                warn_refusal(
                    &self.key,
                    Some(&run_id.0),
                    "create the queued send record",
                    error,
                );
                return SendOutcome::Error(SAVE_SEND_FAILED.into());
            }
        };
        if request.service_tier.is_none() {
            if let Err(error) = queue::freeze_queued_tier(&mut queued, selected_tier) {
                warn_refusal(
                    &self.key,
                    Some(&run_id.0),
                    "freeze the queued service tier",
                    error,
                );
                return SendOutcome::Error(SAVE_SEND_FAILED.into());
            }
        }
        if request.service_tier.is_none() || saves_plan_tier {
            if let Err(error) = self.require_tier_floor().await {
                return SendOutcome::Error(error);
            }
        }
        // Register for boot recovery before acknowledging the queue write, even if no run has
        // registered this session yet.
        if accepting_drain {
            if let Err(error) = self.track_recovery() {
                warn_refusal(
                    &self.key,
                    Some(&run_id.0),
                    "register a queued send for recovery",
                    error,
                );
                return SendOutcome::Transient(
                    "broca could not queue your message. Try again.".into(),
                );
            }
        }
        let record = Record::QueuedSend(queued);
        let mut batch = self.with_retention_set(record, start_prepared.retention_policy);
        // An interrupt accepted while a provider holds one of the running run's calls owes that
        // run's cancellation. The run may already have decided to pause for the call, before its
        // pause is written or while its task hands the written pause back, and then it no longer
        // looks at its cancel token. Record the cancellation with the queued send: the pause's
        // write reads it and ends the run instead, and on reopen, where a queue entry alone still
        // waits for held calls, it ends the run too. Every other pause ends for the queued
        // interrupt itself (`pause_interrupt_waits`).
        if delivery == broca_protocol::Delivery::Interrupt {
            if let Some(run) = self.unfinished_run().filter(|run| {
                (run.paused == Some(broca_protocol::PauseReason::ToolHeld)
                    || held_release::open_holds(run).next().is_some())
                    && run.cancel != Some(CancelPoint::Now)
                    && self
                        .run
                        .as_ref()
                        .is_some_and(|active| active.run_id.0 == run.run_id)
            }) {
                batch.push(Record::CancelRequest(CancelRequest {
                    run_id: run.run_id.clone(),
                    at: CancelPoint::Now,
                }));
            }
        }
        if let Err(error) = send_phase!(
            phases,
            QueueWrite,
            self.append_own_batch_with_media(&batch, staged).await
        ) {
            warn_refusal(
                &self.key,
                Some(&run_id.0),
                "write the queued send record",
                error,
            );
            return SendOutcome::Error(SAVE_SEND_FAILED.into());
        }
        if one_shot {
            self.one_shot_submissions.insert(submission_id.clone());
        }
        SendOutcome::Pending {
            submission_id,
            send_awaits: send_awaits.map(Box::new),
        }
    }
}

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    /// The record of `submission_id` while it waits in the queue.
    pub(super) async fn queued(&self, submission_id: &str) -> Result<Option<QueuedSend>, String> {
        if !self
            .session
            .operations()
            .queue
            .iter()
            .any(|pending| pending.submission_id == submission_id)
        {
            return Ok(None);
        }
        let records = self
            .session
            .find_id(IdKind::SubmissionId, submission_id)
            .await
            .map_err(|error| format!("{error:?}"))?;
        Ok(records
            .into_iter()
            .rev()
            .find_map(|(_, record)| match record {
                Record::QueuedSend(send) => Some(send),
                _ => None,
            }))
    }

    /// Withdraws a queued send before it runs according to `broca_core::retract_decision`: a
    /// send already named by a run's start is too late; a send still queued gets a
    /// `Retraction`, durable before the reply; anything else is not pending.
    pub(super) async fn retract(
        &mut self,
        submission_id: broca_protocol::SubmissionId,
    ) -> RetractOutcome {
        let records = match self
            .session
            .find_id(IdKind::SubmissionId, &submission_id.0)
            .await
        {
            Ok(records) => records,
            Err(error) => return RetractOutcome::Error(format!("{error:?}")),
        };
        if records
            .iter()
            .any(|(_, record)| matches!(record, Record::RunStart(_)))
        {
            return RetractOutcome::AlreadyStarted;
        }
        if !self
            .session
            .operations()
            .queue
            .iter()
            .any(|pending| pending.submission_id == submission_id.0)
        {
            return RetractOutcome::NotPending;
        }
        // An ordered send a running run may deliver at its next boundary is withdrawn the same
        // way. The run builds each boundary's batch from the session's queue as the batch is
        // appended, and this actor appends nothing while it does: either the run delivered the
        // send first, which took it out of the queue and leaves it not pending here, or the run
        // reads the retraction and leaves the send undelivered.
        let record = Record::Retraction(Retraction {
            submission_id: submission_id.0,
            failure: None,
            ended: None,
        });
        match Writer::append(&mut self.durable(), std::slice::from_ref(&record), true).await {
            Ok(seq) => {
                if let Some(active) = self.run.as_mut() {
                    active.link.note_own(seq, &[record]);
                }
                RetractOutcome::Retracted
            }
            Err(error) => RetractOutcome::Error(format!("{error:?}")),
        }
    }
}

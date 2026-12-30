//! Sends that wait in the queue behind the latest run: writing their queued record, and
//! answering a retry of one still queued.

use super::*;
use crate::actor::pre_user::SentWords;
use cortexkit_role_llm_runner::awaits::RunAwaits;

// An end-to-end estimate after the drain deadline, covering the daemon's forwarding grace,
// the old process's final seal, and the replacement's settings handshake and queue recovery.
const RESTART_START_MARGIN_MS: u64 = 90_000;

/// The cause that a refusal names when the disk has no room for a message.
pub(crate) const DISK_FULL: &str = "disk_full";

pub(super) fn disk_is_full(error: &std::io::Error) -> bool {
    use std::io::ErrorKind::{QuotaExceeded, StorageFull};
    matches!(error.kind(), StorageFull | QuotaExceeded)
}

/// What a sender hears when the disk has no room for its message.
pub(super) fn no_room() -> String {
    format!(
        "{DISK_FULL}: there is no room left on this computer's disk to save your message. Free \
         some space, then send it again."
    )
}

/// What a sender hears when `error` kept what its message needs from being read or saved.
pub(super) fn unprepared(error: &PartReadError) -> SendOutcome {
    match error {
        PartReadError::Transient(text) => SendOutcome::Transient(text.clone()),
        PartReadError::Damaged(_) => SendOutcome::Error(error.to_string()),
    }
}

/// What a sender hears whose run stopped with `error` before its start was written.
pub(super) fn not_started(
    error: broca_session_loop::run::LoopError,
    session: &BindIdentity,
    run_id: &RunId,
) -> SendOutcome {
    use broca_session_loop::run::LoopError;
    let passes = match error {
        LoopError::Refused(refusal) => {
            return crate::actor::admission_refusal_outcome(refusal, session, run_id)
        }
        LoopError::FloorRead(_) => Some(crate::serve::RUN_ADMISSION_RETRY.into()),
        LoopError::Session(error) => match unsaved(&error) {
            SendOutcome::Transient(text) => Some(text),
            _ => None,
        },
        _ => None,
    };
    passes.map_or_else(
        || {
            SendOutcome::Error(
                "broca could not start a run for your message. Retrying won't help.".into(),
            )
        },
        SendOutcome::Transient,
    )
}

/// What a sender hears when its message could not be written. A full disk, a lost lease or a
/// session that must be opened anew passes, so the same message can be sent again. A record that
/// the session can't take would be refused again.
pub(crate) fn unsaved(error: &SessionError) -> SendOutcome {
    use broca_session_store::backend::BackendError;
    match error {
        SessionError::Backend(BackendError::Io(error)) if disk_is_full(error) => {
            SendOutcome::Transient(no_room())
        }
        SessionError::Backend(
            BackendError::Io(_) | BackendError::Fenced | BackendError::NoSuchLog,
        )
        | SessionError::Poisoned
        | SessionError::OwnerGone
        | SessionError::NeedsRecovery
        | SessionError::Moved
        | SessionError::ChangeOpen
        | SessionError::SessionMoving { .. } => {
            SendOutcome::Transient("broca could not save your message. Try again.".into())
        }
        _ => SendOutcome::Error(SAVE_SEND_FAILED.into()),
    }
}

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
            let frozen = self
                .freeze_plan(&mut start, mailbox.as_deref_mut(), phases)
                .await;
            phases.plan += plan_started.elapsed();
            frozen?;
            let staged = send_phase!(
                phases,
                Media,
                self.stage_media(&mut start.request, None).await
            )?;
            for item in &staged {
                item.hold(&mut self.held);
            }
            let at_ms = start
                .prepared
                .retention
                .map(|_| (self.now_ms)())
                .or_else(broca_core::clock::epoch_millis);
            let prepared = self
                .transform_send(
                    start.prepared.list_wait.as_ref(),
                    SentWords::of(&mut start.request.input, &mut start.title),
                    delivery,
                    start.manifest.as_deref(),
                    start.scope.as_ref(),
                    at_ms,
                    (&mut reply, mailbox.as_deref_mut(), phases),
                )
                .await;
            let prepared = prepared.map_err(|outcome| {
                warn_refusal(
                    &self.key,
                    Some(&start.run_id.0),
                    "input preparation failed",
                    &outcome,
                );
                match outcome {
                    // A stop and a "try again" keep their kind, which tells the sender that
                    // the same send may be repeated.
                    SendOutcome::Error(_)
                    | SendOutcome::PreUserUnavailable { .. }
                    | SendOutcome::ModuleStopping(_)
                    | SendOutcome::Transient(_) => outcome,
                    _ => SendOutcome::Error(
                        "broca could not accept your message. Retrying won't help.".into(),
                    ),
                }
            })?;
            Ok((staged, prepared))
        }
        .await;
        let (staged, prepared) = match outcome {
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
        start.prepared.at_ms = prepared.at_ms;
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
    pub(super) async fn first_to_drain(&self) -> Result<Option<String>, (String, PartReadError)> {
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

    /// Settles the queued send `submission_id`, whose record, order or setup can't be read back
    /// into a run. When that can pass, such as for a part under a storage key that hasn't loaded or
    /// after a failed read, the send stays first and waits as for any helper of its run that isn't
    /// there (see [`queued_send_wait`]). Otherwise it ends with a retraction carrying `error`, and
    /// the next send drains: left queued it would never run, and every later send would queue
    /// behind it, again at every open.
    pub(super) async fn settle_unreadable_drain(
        &mut self,
        submission_id: String,
        error: PartReadError,
        waiting: &mut Option<(broca_protocol::SubmissionId, oneshot::Sender<SendOutcome>)>,
        mailbox: Option<&mut Commands>,
        phases: &mut send_preview::SendPhases,
    ) {
        if matches!(error, PartReadError::Transient(_)) && self.queued_send_waits(&submission_id) {
            // It was asked for before its time, by a drain for something else.
            return;
        }
        let submission = broca_protocol::SubmissionId(submission_id);
        let run_id = crate::actor::run_id_of_queued(&submission);
        let text = format!("the queued send could not be read back to start its run: {error}");
        let refusal = match error {
            PartReadError::Transient(_) => broca_core::RunError::Transient(text),
            PartReadError::Damaged(_) => broca_core::RunError::Config(text),
        };
        let start_by = self.vault_start_limit(&submission);
        match send_phase!(
            phases,
            DrainEnd,
            self.settle_refused_send(&submission, &run_id, refusal, start_by)
                .await
        ) {
            Ok(()) if self.is_queued(&submission.0) => {}
            Ok(()) => Box::pin(self.drain_once(waiting, mailbox, phases)).await,
            // The send stays queued, and the queue waits for the next drain.
            Err(ended) => tracing::error!(
                target: "broca.store_actor",
                session = %self.key.session,
                submission_id = %submission.0,
                %ended,
                "a queued send that could not be read back could not be ended",
            ),
        }
    }

    /// Settles the drained send `submission`, whose run could not be prepared because of
    /// `outcome`, the answer that a direct send in its place would get. One that says to try again
    /// is followed: the send waits (see [`queued_send_wait`]), unless what couldn't be read is
    /// damaged. Any other ends the send with the code, class and words of that answer.
    pub(super) async fn settle_unprepared_send(
        &mut self,
        submission: &broca_protocol::SubmissionId,
        run_id: &RunId,
        outcome: SendOutcome,
    ) -> Result<(), String> {
        if let SendOutcome::Transient(text) = &outcome {
            // The answer doesn't say why the plan couldn't be read, so the store is asked again.
            if !matches!(self.plan_reads(), Err(PartReadError::Damaged(_))) {
                let refusal = broca_core::RunError::Transient(text.clone());
                let start_by = self.vault_start_limit(submission);
                return self
                    .settle_refused_send(submission, run_id, refusal, start_by)
                    .await;
            }
        }
        warn_refusal(
            &self.key,
            Some(&run_id.0),
            "prepare a queued send",
            &outcome,
        );
        let error = crate::serve::admission_refusal::queued_outcome_error(outcome);
        self.end_unstarted(submission, run_id, error, None, None)
            .await
    }

    /// Why a queued send's run that stopped with `error` before its start was written is refused. The
    /// loop refuses a run by itself when a stored part of its setup can't be read for the moment.
    pub(super) fn unstarted_run_refusal(
        &self,
        error: &broca_session_loop::run::LoopError,
    ) -> broca_core::RunError {
        use broca_session_loop::run::LoopError;
        let passes = match error {
            LoopError::Refused(refusal) => return refusal.clone(),
            LoopError::FloorRead(_) => true,
            // After a failed write nothing more can be written, so the send can't end either and
            // stays queued for the next open.
            LoopError::Session(error) => {
                !self.session.poisoned()
                    && matches!(PartReadError::session(error), PartReadError::Transient(_))
            }
            _ => false,
        };
        let text = format!("{error:?}");
        if passes {
            broca_core::RunError::Transient(text)
        } else {
            broca_core::RunError::Config(text)
        }
    }

    /// Reads all that a new run takes from the session's plan, or from its latest run when it has
    /// no plan.
    fn plan_reads(&self) -> Result<(), PartReadError> {
        let operations = self.session.operations();
        read_checked(&self.parts, |parts| {
            let mut planned =
                broca_session_loop::plan::first_manifest(operations, parts)?.is_some();
            if let Some(plan) = &operations.plan {
                let pending = plan.pending.as_ref().map(|pending| &pending.manifest);
                for manifest in [plan.current.as_ref(), pending, plan.accepted.as_ref()]
                    .into_iter()
                    .flatten()
                {
                    broca_session_loop::run::stored_manifest(manifest, parts)
                        .map_err(|error| format!("{error:?}"))?;
                    planned = true;
                }
            }
            let latest = operations.run.as_ref().and_then(|run| run.start.as_ref());
            if let Some(start) = latest.filter(|_| !planned) {
                broca_session_loop::run::admission_of_start(start, parts)
                    .map_err(|error| format!("{error:?}"))?;
            }
            Ok::<_, String>(())
        })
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
            self.retry_of_queued_send(Repeat {
                run_id: &start.run_id,
                request: &start.request,
                message_marks: start.message_marks.as_ref(),
                identity: start.identity.as_deref(),
                conversation_key: start.conversation_key.as_deref(),
                delivery,
                order: None,
            })
            .await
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
        let first_deferred =
            self.is_accepting_drain() && self.session.operations().owner.needs_admission();
        let prepared = match self
            .transform_send(
                start.prepared.list_wait.as_ref(),
                SentWords::of(&mut start.request.input, &mut start.title),
                delivery,
                start.manifest.as_deref().filter(|_| first_deferred),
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
    pub(super) async fn retry_of_queued_send(&self, repeat: Repeat<'_>) -> Option<SendOutcome> {
        let submission_id = broca_protocol::SubmissionId(format!("sub-{}", repeat.run_id.0));
        let unread = |what: &str, error: PartReadError| {
            warn_refusal(&self.key, Some(&repeat.run_id.0), what, &error);
            Some(read_failed(&error, SEND_RECORD))
        };
        let existing = match self.queued(&submission_id.0).await {
            Err(error) => return unread("look up a queued send", error),
            Ok(existing) => existing?,
        };
        // The delivery order is part of a send's identity: a repeat asks for the same one.
        let earlier = match self.queued_order(&submission_id.0).await {
            Err(error) => return unread("read a queued send's order", error),
            Ok(earlier) => earlier,
        };
        let same_order = match (repeat.order, &earlier) {
            (None, None) => true,
            (Some(order), Some(earlier)) => crate::actor::same_order(order, &earlier.order),
            _ => false,
        };
        if !same_order {
            return Some(SendOutcome::SendIdReuse {
                differing: "delivery",
            });
        }
        Some(self.naming_vault_wait(retry_of_queued(
            &existing,
            &repeat,
            &self.parts,
            submission_id,
        )))
    }

    /// Tells the sender of a repeat what became of it, `answer`. When its send waits in the queue
    /// of an idle session, that queue drains now.
    pub(super) async fn answer_repeat(
        &mut self,
        answer: SendOutcome,
        reply: oneshot::Sender<SendOutcome>,
        mailbox: Option<&mut Commands>,
        phases: &mut send_preview::SendPhases,
    ) {
        phases.details.branch = Some("queued_reply");
        let waits = is_pending(&answer);
        let _ = reply.send(answer);
        if waits {
            self.drain_for(None, mailbox, phases).await;
        }
    }

    /// Writes the queued record of `start`, whose input its transforms left as `prepared` and
    /// whose attachments are `staged`, with the storage policy it freezes in the same batch.
    pub(super) async fn queue_transformed(
        &mut self,
        start: Start,
        delivery: broca_protocol::Delivery,
        prepared: crate::actor::pre_user::PreparedInput,
        selected_tier: Option<&str>,
        staged: &[send_media::SendMedia],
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
        // A send accepted during the drain can be the session's first, or adopt or reopen its
        // scope. Its record keeps the new scope, so the replacement opens tool routes under it.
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
        let scope = match self.scope_to_record(scope) {
            Ok(scope) => scope,
            Err(error) => {
                warn_refusal(
                    &self.key,
                    Some(&run_id.0),
                    "read ownership for a queued send",
                    error,
                );
                return SendOutcome::Transient(
                    "broca could not check who owns this session. Try again.".into(),
                );
            }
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
        // A send that left its model to the session takes the default tier with it, at its turn.
        if request.service_tier.is_none() && !session_model::leaves_model(&request) {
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
                return unprepared(&error);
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
                    &error,
                );
                return unsaved(&SessionError::Backend(error.into()));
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
        if let Err(outcome) = self.recheck_send_list(start_prepared.list_wait.as_ref()) {
            return outcome;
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
                &error,
            );
            return unsaved(&error);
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

/// A send as it arrived, to be compared with one that waits in the queue under its id.
pub(super) struct Repeat<'a> {
    pub(super) run_id: &'a RunId,
    pub(super) request: &'a SubmissionRequest,
    pub(super) message_marks: Option<&'a broca_protocol::MessageMarks>,
    pub(super) identity: Option<&'a str>,
    pub(super) conversation_key: Option<&'a str>,
    /// How a send without an `order` asks to be delivered.
    pub(super) delivery: broca_protocol::Delivery,
    pub(super) order: Option<&'a broca_protocol::DeliveryOrder>,
}

pub(super) fn is_pending(answer: &SendOutcome) -> bool {
    matches!(answer, SendOutcome::Pending { .. })
}

/// Whether `answer`, to a repeat as it arrived, says that it differs in something that the session
/// fills in when a send leaves it out. The send in the queue was filled in already, so the two can
/// only be compared in that once the repeat is filled in, too.
pub(super) fn can_be_filled_in(answer: &SendOutcome) -> bool {
    use broca_protocol::request::InheritedParam;
    let SendOutcome::SendIdReuse { differing } = answer else {
        return false;
    };
    // The session's model comes with its effort, the request's `variant`.
    *differing == "variant"
        || InheritedParam::ALL
            .iter()
            .any(|(_, name)| name == differing)
}

/// A retry of a send still queued, compared with its record: the same payload is `pending`,
/// and anything else is refused naming what differs. Its display marks, as admission
/// normalized them, must be the ones the record kept; they are left out of the request's
/// identity digest, so they're compared here.
fn retry_of_queued(
    existing: &QueuedSend,
    repeat: &Repeat<'_>,
    parts: &dyn Parts,
    submission_id: broca_protocol::SubmissionId,
) -> SendOutcome {
    let Repeat {
        message_marks,
        identity,
        conversation_key,
        delivery,
        order,
        ..
    } = *repeat;
    let reuse = |differing| SendOutcome::SendIdReuse { differing };
    let kept: Option<broca_protocol::MessageMarks> = match existing
        .message_marks
        .as_ref()
        .map(|marks| serde_json::from_value(marks.clone()))
        .transpose()
    {
        Ok(kept) => kept,
        Err(error) => return SendOutcome::Error(format!("the queued send's marks: {error}")),
    };
    if kept.as_ref().and_then(|marks| marks.speaks_for.as_ref())
        != message_marks.and_then(|marks| marks.speaks_for.as_ref())
    {
        return reuse("speaks_for");
    }
    if kept.as_ref().is_some_and(|marks| marks.notice)
        != message_marks.is_some_and(|marks| marks.notice)
    {
        return reuse("notice");
    }
    if kept.as_ref().is_some_and(|marks| marks.keep)
        != message_marks.is_some_and(|marks| marks.keep)
    {
        return reuse("keep");
    }
    if queue::receipt_field(existing, "conversation_key")
        .as_ref()
        .and_then(serde_json::Value::as_str)
        != conversation_key
    {
        return reuse("conversation_key");
    }
    // A plain send's record names no mode, as `queue` writes it. Neither does an ordered one's,
    // whose order was compared already: its repeat can come as the mode that stands for the order.
    let mode = (order.is_none() && delivery != broca_protocol::Delivery::Queue)
        .then(|| serde_json::to_value(delivery).ok())
        .flatten()
        .and_then(|mode| mode.as_str().map(str::to_owned));
    if existing.delivery != mode {
        return reuse("delivery");
    }
    let stored = queue::receipt_field(existing, "request_identity_digest");
    let stored = stored.as_ref().and_then(serde_json::Value::as_str);
    // The queued request keeps neither the client message id nor `yield`; the digest does.
    if stored.and_then(broca_core::digest_client_message_id) != repeat.request.client_message_id {
        return reuse("client_message_id");
    }
    if stored.is_some_and(broca_core::admission::digest_yields) != repeat.request.urgent_yield {
        return reuse("yield");
    }
    let pending = SendOutcome::Pending {
        submission_id,
        send_awaits: queue::send_awaits(existing).map(Box::new),
    };
    // The digests are of both sends as they came. What broca filled in for the first one, such as
    // the model it left to the session, can be another by now and makes it no other send.
    if identity.is_some() && stored == identity {
        return pending;
    }
    let mut request = repeat.request.clone();
    let queued = match queue::request_of(existing, parts) {
        Ok(queued) => queued,
        Err(error) => return read_failed(&error, SEND_RECORD),
    };
    if session_model::leaves_model(&request) && session_model::leaves_model(&queued) {
        request.model.clone_from(&queued.model);
        request.variant.clone_from(&queued.variant);
    }
    // A module may have changed the words before they were recorded, so the digest decides.
    let same_input =
        stored.and_then(|stored| broca_core::admission::digest_has_input(stored, &request));
    if same_input == Some(true) {
        request.input.clone_from(&queued.input);
    }
    match broca_core::submission_difference(&queued, &request) {
        None if same_input == Some(false) => reuse("input"),
        None => pending,
        Some(differing) => reuse(differing),
    }
}

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    /// The run a queued send drains into is built from its queued entry: the request it was
    /// queued with, under the principal, sender, title and key its record kept. `own_admission`
    /// says the send is drained by its own admission (an ordered send starting its run at
    /// once), while the request is still as sent.
    pub(super) async fn drained_start(
        &self,
        submission_id: &str,
        own_admission: bool,
    ) -> Result<(Start, Drained), PartReadError> {
        let send = self.queued(submission_id).await?.ok_or_else(|| {
            PartReadError::Damaged(format!("the queued send {submission_id} has no record"))
        })?;
        // Read already, so what doesn't decode in it never will.
        let damaged = |name: &str, error: serde_json::Error| {
            PartReadError::Damaged(format!("the queued send's {name}: {error}"))
        };
        let principal = |name: &str| {
            queue::receipt_field(&send, name)
                .map(|value| serde_json::from_value(value.clone()))
                .transpose()
                .map_err(|error| damaged(name, error))
        };
        let mut frozen_tier = queue::has_frozen_tier(&send);
        let mut request = queue::request_of_for_idle(&send, &self.parts)?;
        if session_model::leaves_model(&request) {
            // An older build recorded the default tier of its time with such a send. Only a level
            // that the sender named goes with it to the model it gets now.
            request.service_tier_level =
                queue::service_tier_level(&send).map_err(PartReadError::Damaged)?;
            frozen_tier = request.service_tier_level.is_some();
        }
        request.principal = principal("principal")?;
        // The send's marks, as its queued record kept them.
        let message_marks: Option<broca_protocol::MessageMarks> = send
            .message_marks
            .as_ref()
            .map(|marks| serde_json::from_value(marks.clone()))
            .transpose()
            .map_err(|error| damaged("marks", error))?;
        // A request's marks are left out of its stored bytes, so a queued request read back
        // from the session store has no marks and a missing digest is computed without them.
        // A send drained by its own admission still has the request as sent, including marks,
        // and its digest is computed over them too.
        if own_admission {
            if let Some(serde_json::Value::Object(marks)) = &send.message_marks {
                request.message_marks = marks.clone();
            }
        }
        let identity = match queue::receipt_field(&send, "request_identity_digest") {
            Some(serde_json::Value::String(digest)) => digest.clone(),
            // A frozen idle selection is admission state, not part of the caller's identity.
            _ if frozen_tier => {
                let mut original = request.clone();
                original.service_tier_level =
                    queue::service_tier_level(&send).map_err(PartReadError::Damaged)?;
                broca_core::submission_identity_digest(&original)
            }
            // A send queued without a digest gets one computed from its request, as today.
            _ => broca_core::submission_identity_digest(&request),
        };
        let submission = broca_protocol::SubmissionId(submission_id.to_owned());
        let start = Start {
            run_id: crate::actor::run_id_of_queued(&submission),
            one_shot: self.one_shot_submissions.contains(&submission),
            conversation_key: queue::receipt_field(&send, "conversation_key")
                .as_ref()
                .and_then(serde_json::Value::as_str)
                .map(str::to_owned),
            title: queue::receipt_field(&send, "title")
                .as_ref()
                .and_then(serde_json::Value::as_str)
                .map(str::to_owned),
            send_id: send.send_id.clone(),
            identity: Some(identity),
            sent_by: principal("sent_by")?,
            request,
            // A drained send is broca's own, so it carries the scope the session already
            // froze (`SendScope::Internal`), or the one its admission froze or reopened, which
            // its queued receipt keeps for ordered sends and sends deferred during a drain.
            scope: match queue::receipt_field(&send, "scope") {
                Some(scope) => {
                    Some(serde_json::from_value(scope).map_err(|error| damaged("scope", error))?)
                }
                None => self.ownership().map_err(PartReadError::Damaged)?.scope,
            },
            // The manifest an ordered send was admitted with before any run froze one.
            manifest: match queue::queued_manifest(&send, &self.parts)? {
                Some(manifest) => Some(manifest),
                None => read_checked(&self.parts, |parts| {
                    broca_session_loop::plan::first_manifest(self.session.operations(), parts)
                })?,
            },
            session_class: queue::receipt_field(&send, "session_class")
                .as_ref()
                .and_then(serde_json::Value::as_str)
                .map(str::to_owned),
            prepared: Prepared {
                retention: queue::receipt_field(&send, "retention")
                    .as_ref()
                    .and_then(serde_json::Value::as_u64),
                ..Prepared::default()
            },
            // The drained run's start records the queued send's message marks.
            message_marks,
        };
        // The send's transforms ran when it was queued; its record keeps what they did, and
        // their final value is the input the run sends.
        let hooks = queue::receipt_field(&send, "hooks")
            .map(|hooks| serde_json::from_value(hooks.clone()))
            .transpose()
            .map_err(|error| damaged("hooks", error))?;
        let written_at_ms = send.written_at_ms;
        let mut media = broca_session_loop::HeldInputMedia::default();
        media.hold_stored(&Record::QueuedSend(send));
        Ok((
            start,
            Drained {
                submission,
                frozen_tier,
                written_at_ms,
                hooks,
                media,
            },
        ))
    }

    /// The record of `submission_id` while it waits in the queue.
    pub(super) async fn queued(
        &self,
        submission_id: &str,
    ) -> Result<Option<QueuedSend>, PartReadError> {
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
            .map_err(|error| PartReadError::session(&error))?;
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

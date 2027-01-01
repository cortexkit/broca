//! Sends that wait in the queue behind the latest run: writing their queued record, and
//! answering a retry of one still queued.

use super::selected_turn::{current_send, PendingOriginal};
use super::*;
use crate::actor::pre_user::SentWords;
use crate::session_cmd::{SendKey, SendPlan};
use crate::store_status::outgoing::{requires_opening_name, Selected, SenderList};
use broca_protocol::BindPrincipal;
use broca_session_store::OpeningAgentId;
use cortexkit_role_llm_runner::awaits::RunAwaits;
use cortexkit_role_llm_runner::delivery_order::PlanSender;

#[cfg(test)]
mod outgoing_tests;

#[derive(Clone, Copy)]
pub(super) enum QueueDelivery<'a> {
    Ordinary(broca_protocol::Delivery),
    Spending(
        broca_protocol::Delivery,
        queued_send_wait::SpendingRefusal,
        u64,
    ),
    Selected(
        &'a cortexkit_role_llm_runner::selected_turn::Request,
        &'a SubmissionRequest,
    ),
}

impl QueueDelivery<'_> {
    fn behavior(self) -> broca_protocol::Delivery {
        match self {
            Self::Ordinary(delivery) | Self::Spending(delivery, _, _) => delivery,
            Self::Selected(..) => broca_protocol::Delivery::Queue,
        }
    }
}

fn guard_fresh_send(
    selected: &Selected,
    key: &SendKey,
    sender: Option<&BindPrincipal>,
    senders: SenderList<'_>,
) -> Result<(), SendOutcome> {
    match selected.matches_send(key, sender, senders) {
        Ok(false) => Ok(()),
        Ok(true) | Err(_) => Err(SendOutcome::ReplacedChatOutcomeUnknown),
    }
}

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
        if self.is_accepting_drain() || self.linked_payer() {
            phases.details.branch = Some("start_to_drain_queue");
            self.held.clear();
            let outcome = if let Some(provider) = prepared.refused.clone() {
                SendOutcome::PreUserUnavailable { provider }
            } else {
                self.queue_transformed(
                    start,
                    QueueDelivery::Ordinary(delivery),
                    prepared,
                    selected_tier.as_deref(),
                    &staged,
                    phases,
                )
                .await
            };
            if self.linked_payer() && !self.is_accepting_drain() {
                if let SendOutcome::Pending { submission_id, .. } = outcome {
                    self.drain_for(Some((submission_id, reply)), mailbox, phases)
                        .await;
                    return;
                }
            }
            let _ = reply.send(outcome);
            return;
        }
        // A fresh run still starts if a transform refused its input, then ends with that
        // refusal before any model call.
        let deferred =
            (self.waits_for_spending_checks() && prepared.refused.is_none()).then(|| {
                Box::new(super::immediate_spending::Deferred {
                    start: start.clone(),
                    prepared: prepared.clone(),
                    tier: selected_tier.clone(),
                    staged,
                    delivery,
                })
            });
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
        if let Some(active) = &mut self.run {
            active.deferred_spending = deferred;
        }
    }

    /// Picks the first send that starts a run, or that must keep its place without starting one.
    pub(super) async fn first_to_drain(&self) -> Result<FirstToDrain, (String, PartReadError)> {
        let operations = self.session.operations();
        let ambiguous = self.ambiguous_queued_ids();
        for pending in &operations.queue {
            let id_is_ambiguous = ambiguous.contains(pending.submission_id.as_str());
            if operations.released_at_ms.is_some()
                && (id_is_ambiguous || super::queue_identity::opted_in(pending))
            {
                continue;
            }
            if id_is_ambiguous {
                // The caller must fence the shared ID before reading a particular occurrence.
                return Ok(FirstToDrain::Ready(pending.submission_id.clone(), None));
            }
            if pending.selected_turn == Some(true) && self.runs_selected_turns() {
                return Ok(self.selected_turn_to_drain(&pending.submission_id).await);
            }
            let original = self.pending_original(pending).await;
            if (matches!(original, PendingOriginal::Marked)
                || (pending.spend_retry.is_some()
                    && matches!(original, PendingOriginal::Unreadable(_))))
                && !broca_session_loop::inert::starts_a_run(pending)
            {
                continue;
            }
            if let PendingOriginal::Unreadable(error) = original {
                return if pending.spend_retry.is_some() {
                    Ok(FirstToDrain::Held(pending.submission_id.clone()))
                } else {
                    Err((pending.submission_id.clone(), error))
                };
            }
            let records = match &original {
                PendingOriginal::Held | PendingOriginal::Marked => {
                    return Ok(FirstToDrain::Held(pending.submission_id.clone()));
                }
                PendingOriginal::Retry => {
                    return Ok(FirstToDrain::Retry(pending.submission_id.clone()));
                }
                PendingOriginal::Ordinary(records) => Some(records.as_slice()),
                PendingOriginal::Legacy => None,
                PendingOriginal::Unreadable(_) => unreachable!(),
            };
            let starts = self
                .pending_starts_runs(pending, records)
                .await
                .map_err(|error| (pending.submission_id.clone(), error))?;
            if starts {
                let send = records
                    .and_then(|records| current_send(records, pending.spend_retry.is_some()))
                    .map(|(seq, send)| Box::new((seq, send.clone())));
                return Ok(FirstToDrain::Ready(pending.submission_id.clone(), send));
            }
        }
        Ok(FirstToDrain::Empty)
    }

    pub(super) async fn queue_ready_to_drain(
        &mut self,
        phases: &mut send_preview::SendPhases,
    ) -> bool {
        if self.stopping
            || self.run.is_some()
            || self.unfinished_run().is_some()
            || self.session.poisoned()
        {
            return false;
        }
        if self.holds_queue() {
            // A restart drain or Stop everything can hold the queue as it opens. Rebuild the
            // first saved account alarm without ending sends or asking for admission.
            if self.executor.admits_replay_aware_sends()
                && self
                    .session
                    .operations()
                    .queue
                    .iter()
                    .any(super::queue_identity::opted_in)
            {
                if let Ok(FirstToDrain::Ready(first, _)) | Err((first, _)) =
                    self.first_to_drain().await
                {
                    if !self.hold_guarded_queued_send(&first) {
                        self.account_send_can_drain(&first, None);
                    }
                }
            }
            return false;
        }
        if let Err(error) = send_phase!(phases, DrainExpire, self.expire_ordered().await) {
            // The sends stay queued, and the queue waits for the next drain.
            tracing::error!(
                target: "broca.store_actor",
                session = %self.key.session,
                error = %error,
                "expired ordered sends could not be ended",
            );
            return false;
        }
        if let Err(error) = self.end_vault_waits().await {
            tracing::error!(
                target: "broca.store_actor",
                session = %self.key.session,
                %error,
                "a queued send that waited too long for the credential vault could not be ended",
            );
            return false;
        }
        true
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
            self.settle_refused_send(&submission, &run_id, refusal, start_by, None)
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
        drained: &Drained,
        run_id: &RunId,
        outcome: SendOutcome,
    ) -> Result<(), String> {
        let submission = &drained.submission;
        if let SendOutcome::Transient(text) = &outcome {
            // The answer doesn't say why the plan couldn't be read, so the store is asked again.
            if !matches!(self.plan_reads(), Err(PartReadError::Damaged(_))) {
                let refusal = broca_core::RunError::Transient(text.clone());
                let start_by = self.vault_start_limit(submission);
                return self
                    .settle_refused_send(
                        submission,
                        run_id,
                        refusal,
                        start_by,
                        drained.account_attempt,
                    )
                    .await;
            }
        }
        if self.is_account_refusal(submission, drained.account_attempt) {
            return self
                .settle_account_refusal(
                    submission,
                    run_id,
                    account_refusal::Refusal::Preparation(outcome),
                    drained.account_attempt,
                )
                .await;
        }
        self.end_unprepared_send(submission, run_id, outcome).await
    }

    pub(super) async fn end_unprepared_send(
        &mut self,
        submission: &broca_protocol::SubmissionId,
        run_id: &RunId,
        outcome: SendOutcome,
    ) -> Result<(), String> {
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
        start: Start,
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
        self.prepare_queued_send(
            start,
            QueueDelivery::Ordinary(delivery),
            reply,
            mailbox,
            phases,
        )
        .await
    }

    pub(super) async fn prepare_queued_send(
        &mut self,
        mut start: Start,
        delivery: QueueDelivery<'_>,
        reply: &mut oneshot::Sender<SendOutcome>,
        mailbox: Option<&mut Commands>,
        phases: &mut send_preview::SendPhases,
    ) -> SendOutcome {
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
            if matches!(delivery, QueueDelivery::Selected(..)) {
                self.stage_selected_turn_media(&mut start.request).await
            } else {
                self.stage_media(&mut start.request, None).await
            }
        ) {
            Ok(staged) => staged,
            Err(outcome) => return outcome,
        };
        let first_deferred =
            self.leaves_runs_for_later() && self.session.operations().owner.needs_admission();
        let prepared = match self
            .transform_send(
                start.prepared.list_wait.as_ref(),
                SentWords::of(&mut start.request.input, &mut start.title),
                delivery.behavior(),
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

    /// Refuses a repeat of a held send before an earlier use of its submission ID can answer.
    pub(super) async fn held_queued_repeat(&self, run_id: &RunId) -> Option<SendOutcome> {
        if !self.reads_selected_turns() {
            return None;
        }
        self.queued_for_repeat(run_id, &format!("sub-{}", run_id.0))
            .await
            .err()
    }

    async fn queued_for_repeat(
        &self,
        run_id: &RunId,
        submission_id: &str,
    ) -> Result<Option<QueuedSend>, SendOutcome> {
        let selected_turn_reuse = || SendOutcome::SendIdReuse {
            differing: "delivery",
        };
        let selected = self.reads_selected_turns();
        // A marked send cannot be repeated in an ordinary mode, even if its record is unreadable.
        if selected
            && self.session.operations().queue.iter().any(|pending| {
                pending.submission_id == submission_id && pending.selected_turn == Some(true)
            })
        {
            return Err(selected_turn_reuse());
        }
        let existing = self.queued(submission_id).await.map_err(|error| {
            warn_refusal(&self.key, Some(&run_id.0), "look up a queued send", &error);
            read_failed(&error, SEND_RECORD)
        })?;
        if selected && existing.as_ref().is_some_and(QueuedSend::is_selected_turn) {
            return Err(selected_turn_reuse());
        }
        Ok(existing)
    }

    /// Only a queue miss can proceed as a fresh send. A repeat that needs more comparison or
    /// still has to end a pause already has a live entry, so it also skips the displaced batch.
    pub(super) async fn retry_before_new_send(
        &self,
        repeat: Repeat<'_>,
        key: &SendKey,
        sender: Option<&BindPrincipal>,
        senders: Option<&[PlanSender]>,
        first_plan: Option<&SendPlan>,
        opening_agent_id: Option<&OpeningAgentId>,
    ) -> Result<Option<SendOutcome>, SendOutcome> {
        let answer = self.retry_of_queued_send(repeat).await;
        if let Some((snapshot, base)) = self
            .outgoing_receipts
            .as_ref()
            .filter(|_| answer.is_none() && key.send_id().is_some())
        {
            let senders = if self.session.operations().owner.needs_admission() {
                SenderList::FirstSend(first_plan)
            } else {
                senders.map_or(SenderList::Unavailable, SenderList::Accepted)
            };
            let head = self.session.head();
            let stored = self.session.operations().owner.opening_agent_id.as_ref();
            let augmented = snapshot.with_incoming(base, stored, opening_agent_id);
            guard_fresh_send(augmented.as_ref().unwrap_or(base), key, sender, senders)?;
            if stored.is_none() && requires_opening_name(head) {
                return Err(SendOutcome::ReplacedChatOutcomeUnknown);
            }
        }
        Ok(answer)
    }

    /// The answer to a send that repeats one still queued under the same id, compared with its
    /// record; `None` for a new send.
    pub(super) async fn retry_of_queued_send(&self, repeat: Repeat<'_>) -> Option<SendOutcome> {
        let submission_id = broca_protocol::SubmissionId(format!("sub-{}", repeat.run_id.0));
        let unread = |what: &str, error: PartReadError| {
            warn_refusal(&self.key, Some(&repeat.run_id.0), what, &error);
            Some(read_failed(&error, SEND_RECORD))
        };
        let existing = match self
            .queued_for_repeat(repeat.run_id, &submission_id.0)
            .await
        {
            Err(outcome) => return Some(outcome),
            Ok(existing) => existing?,
        };
        // The delivery order is part of a send's identity: a repeat asks for the same one.
        let earlier = match self.queued_order(&submission_id.0).await {
            Err(error) => return unread("read a queued send's order", error),
            Ok(earlier) => earlier,
        };
        let same_order = match (repeat.order, &earlier) {
            (None, None) => !self
                .session
                .operations()
                .bound_send(&submission_id.0)
                .is_some_and(|entry| entry.ordered),
            (Some(order), Some(earlier)) => crate::actor::same_order(order, &earlier.order),
            _ => false,
        };
        if !same_order {
            return Some(SendOutcome::SendIdReuse {
                differing: "delivery",
            });
        }
        if let Some(refusal) = queued_retry_refusal(&existing, &repeat, &self.parts) {
            return Some(refusal);
        }
        let restart = queue::send_awaits(&existing);
        Some(
            self.pending_reply(
                submission_id,
                restart.as_ref(),
                earlier.as_ref().map(|earlier| &earlier.order),
            )
            .await,
        )
    }

    /// A retry can nudge an idle queue, but never an account or spending wait. Even a repeat
    /// of a later message would drain the queue from the front. Only new work
    /// or a wake from the runner can ask for the account again.
    pub(super) async fn answer_repeat(
        &mut self,
        answer: SendOutcome,
        reply: oneshot::Sender<SendOutcome>,
        mailbox: Option<&mut Commands>,
        phases: &mut send_preview::SendPhases,
    ) {
        phases.details.branch = Some("queued_reply");
        let drain = self.ordinary_pending(&answer)
            && self.run.is_none()
            && !self.session.operations().queue.iter().any(|pending| {
                pending.account_wait.is_some() || pending.spend_check_wait().is_some()
            });
        let _ = reply.send(answer);
        if drain {
            self.drain_for(None, mailbox, phases).await;
        }
    }

    /// Writes the queued record of `start`, whose input its transforms left as `prepared` and
    /// whose attachments are `staged`, with the storage policy it freezes in the same batch.
    pub(super) async fn queue_transformed(
        &mut self,
        start: Start,
        delivery_mode: QueueDelivery<'_>,
        prepared: crate::actor::pre_user::PreparedInput,
        selected_tier: Option<&str>,
        staged: &[send_media::SendMedia],
        phases: &mut send_preview::SendPhases,
    ) -> SendOutcome {
        let delivery = delivery_mode.behavior();
        let Start {
            mut run_id,
            one_shot,
            mut request,
            title,
            send_id,
            identity,
            conversation_key,
            sent_by,
            mut scope,
            manifest,
            session_class,
            prepared: start_prepared,
            message_marks,
        } = start;
        if let QueueDelivery::Selected(selected, original) = delivery_mode {
            let owner = match self.selected_turn_sender(original) {
                Ok(owner) => owner,
                Err(outcome) => return outcome,
            };
            let run_principal = owner.as_ref().or(original.principal.as_ref());
            if run_principal != request.principal.as_ref() {
                return SendOutcome::Transient(super::READ_PLAN_RETRY.into());
            }
            scope = match self.authorize_scope(run_principal, &request.scope).await {
                Ok((_, decision)) => decision.scope().cloned(),
                Err(outcome) => return outcome,
            };
            if self.harness_frozen() {
                return SendOutcome::HarnessFrozen;
            }
            let sender = original
                .principal
                .as_ref()
                .expect("selected turn has an attested sender");
            // Input hooks can yield the actor to other commands. Repeat the durable decision
            // now, and keep the actor until the queue record and its media are synced.
            if let Err(outcome) = self.selected_identity(selected, sender).await {
                return outcome;
            }
            let key = crate::session_cmd::SendKey::SendId(selected.send_id().into());
            let base_run = match self.send_run_id(None, &key, phases).await {
                Ok(run_id) => run_id,
                Err(outcome) => return outcome,
            };
            run_id = match self
                .sender_run_id(None, &base_run, &key, Some(sender))
                .await
            {
                Ok((run_id, _)) => run_id,
                Err(error) => return super::read_failed(&error, super::SEND_RECORD),
            };
        }
        let submission_id = broca_protocol::SubmissionId(format!("sub-{}", run_id.0));
        request.staged_uploads = None;
        // A send accepted while no run may start can be the session's first, or adopt or reopen its
        // scope. Its record keeps the new scope, so the run that starts later opens tool routes
        // under it, also when that is after a restart.
        let left_for_later = self.leaves_runs_for_later()
            || self.linked_payer()
            || matches!(delivery_mode, QueueDelivery::Spending(..));
        let first_deferred = left_for_later && self.session.operations().owner.needs_admission();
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
        if let QueueDelivery::Selected(selected, _) = delivery_mode {
            queued.delivery = Some("selected_turn".into());
            queued.replaces_send_id = Some(selected.replaces().send_id.clone());
        }
        // A send that left its model to the session takes the default tier with it, at its turn.
        if request.service_tier.is_none() && !session_model::leaves_model(&request) {
            let selected_tier = match delivery_mode {
                QueueDelivery::Selected(selected, _) => {
                    selected.model().service_tier.map(|tier| tier.as_str())
                }
                QueueDelivery::Ordinary(_) | QueueDelivery::Spending(..) => selected_tier,
            };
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
        if left_for_later || matches!(delivery_mode, QueueDelivery::Selected(..)) {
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
        let person_stop = self.is_person_interrupt(&queued);
        let record = Record::QueuedSend(queued);
        let mut batch = self.with_retention_set(record, start_prepared.retention_policy);
        // An interrupt accepted while a provider holds one of the running run's calls owes that
        // run's cancellation. The run may already have decided to pause for the call, before its
        // pause is written or while its task hands the written pause back, and then it no longer
        // looks at its cancel token. Record the cancellation with the queued send: the pause's
        // write reads it and ends the run instead, and on reopen, where a queue entry alone still
        // waits for held calls, it ends the run too. For a person's own interrupt, keep the
        // reason with the queued send so recovery knows why to withdraw the run's calls.
        // Every other pause ends for the queued
        // interrupt itself (`pause_interrupt_waits`). A marked run waiting on a provider is
        // not interrupted, even if a close-out task is already working on a Stop.
        if delivery == broca_protocol::Delivery::Interrupt {
            if let Some(run) = self.unfinished_run().filter(|run| {
                !broca_session_loop::inert::held_run(run)
                    && (person_stop
                        || run.paused == Some(broca_protocol::PauseReason::ToolHeld)
                        || held_release::open_holds(run).next().is_some())
                    && (run.cancel != Some(CancelPoint::Now)
                        || (person_stop && run.cancel_reason.is_none()))
                    && self.run.as_ref().is_some_and(|active| {
                        active.run_id.0 == run.run_id
                            && (!person_stop || active.terminal_retry.is_none())
                    })
            }) {
                batch.push(Record::CancelRequest(CancelRequest {
                    run_id: run.run_id.clone(),
                    at: CancelPoint::Now,
                    reason: person_stop.then(|| {
                        cortexkit_role_llm_runner::run::cancel_reason::PERSON_STOPPED.into()
                    }),
                }));
            }
        }
        if let Err(outcome) = self
            .recheck_send_list(start_prepared.list_wait.as_ref())
            .await
        {
            return outcome;
        }
        let spending = if let QueueDelivery::Spending(_, refused, since) = delivery_mode {
            match self.initial_spending_wait(&submission_id, &run_id, refused, since) {
                Ok((record, ending)) => {
                    batch.push(record);
                    Some((refused, since, ending))
                }
                Err(_) => return SendOutcome::Error(SAVE_SEND_FAILED.into()),
            }
        } else {
            None
        };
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
        self.bring_account_check_forward();
        if one_shot {
            self.one_shot_submissions.insert(submission_id.clone());
        }
        if let Some((refused, since, ending)) = spending {
            if let Some(ending) = ending {
                self.one_shot_submissions.remove(&submission_id);
                return ending;
            }
            if let queued_send_wait::SpendingRefusal::Unanswered { delay_ms } = refused {
                self.arm_spending_wait(&submission_id, since, since, delay_ms);
            }
        }
        self.pending_reply(submission_id, send_awaits.as_ref(), None)
            .await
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

/// A retry of a send still queued is refused if its request differs. Its display marks, as
/// admission normalized them, must be the ones the record kept; they are left out of the request's
/// identity digest, so they're compared here.
fn queued_retry_refusal(
    existing: &QueuedSend,
    repeat: &Repeat<'_>,
    parts: &dyn Parts,
) -> Option<SendOutcome> {
    let Repeat {
        message_marks,
        identity,
        conversation_key,
        delivery,
        order,
        ..
    } = *repeat;
    let reuse = |differing| Some(SendOutcome::SendIdReuse { differing });
    let kept: Option<broca_protocol::MessageMarks> = match existing
        .message_marks
        .as_ref()
        .map(|marks| serde_json::from_value(marks.clone()))
        .transpose()
    {
        Ok(kept) => kept,
        Err(error) => {
            return Some(SendOutcome::Error(format!(
                "the queued send's marks: {error}"
            )))
        }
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
    // The digests are of both sends as they came. What broca filled in for the first one, such as
    // the model it left to the session, can be another by now and makes it no other send.
    if identity.is_some() && stored == identity {
        return None;
    }
    let mut request = repeat.request.clone();
    let queued = match queue::request_of(existing, parts) {
        Ok(queued) => queued,
        Err(error) => return Some(read_failed(&error, SEND_RECORD)),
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
        None => None,
        Some(differing) => reuse(differing),
    }
}

#[cfg(all(test, feature = "test-clock"))]
thread_local! {
    pub(super) static DRAIN_REQUEST_LOADS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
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
        original: Option<Box<(u64, QueuedSend)>>,
    ) -> Result<(Start, Drained), PartReadError> {
        #[cfg(all(test, feature = "test-clock"))]
        DRAIN_REQUEST_LOADS.set(DRAIN_REQUEST_LOADS.get() + 1);
        let (seq, send) = match original {
            Some(record) => *record,
            None => self.queued_record(submission_id).await?.ok_or_else(|| {
                PartReadError::Damaged(format!("the queued send {submission_id} has no record"))
            })?,
        };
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
        let selected_model = send.is_selected_turn().then(|| {
            let mut selected = cortexkit_role_llm_runner::head_selection::PlanModel::new(
                request.model.provider_module_id.as_str(),
                &request.model.model_id,
            );
            selected.variant.clone_from(&request.variant);
            selected.service_tier = request
                .service_tier_level
                .as_deref()
                .and_then(cortexkit_role_llm_runner::service_tier::ServiceTier::parse);
            selected
        });
        if session_model::leaves_model(&request) {
            // An older build recorded the default tier of its time with such a send. Only a level
            // that the sender named goes with it to the model it gets now.
            request.service_tier_level =
                queue::service_tier_level(&send).map_err(PartReadError::Damaged)?;
            frozen_tier = request.service_tier_level.is_some();
        }
        let model_follow = super::model_choice::model_follow(&request);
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
                model_follow,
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
        let account_attempt = (send.wait_for_account == Some(true))
            .then(|| account_refusal::AccountAttempt::new(seq));
        let mut media = broca_session_loop::HeldInputMedia::default();
        media.hold_stored(&Record::QueuedSend(send));
        Ok((
            start,
            Drained {
                submission,
                account_attempt,
                selected_model,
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
        Ok(self
            .queued_record(submission_id)
            .await?
            .map(|(_, send)| send))
    }

    pub(super) async fn queued_record(
        &self,
        submission_id: &str,
    ) -> Result<Option<(u64, QueuedSend)>, PartReadError> {
        if !self
            .session
            .operations()
            .queue
            .iter()
            .any(|pending| pending.submission_id == submission_id)
        {
            return Ok(None);
        }
        if self.reads_selected_turns() {
            let records = Box::pin(self.current_queued_records(submission_id)).await?;
            let bound = self
                .session
                .operations()
                .bound_send(submission_id)
                .is_some();
            return current_send(&records, bound)
                .map(|(seq, send)| (seq, send.clone()))
                .map(Some)
                .ok_or_else(|| missing_queued_record(submission_id));
        }
        let records = self
            .session
            .find_id(IdKind::SubmissionId, submission_id)
            .await
            .map_err(|error| PartReadError::session(&error))?;
        if self.reads_refusal_mode() {
            let current = Record::current_queued_records(&records, submission_id);
            match current_send(current, false) {
                None => return Err(missing_queued_record(submission_id)),
                Some((seq, send))
                    if send.is_selected_turn() || send.refuse_spend_limit == Some(true) =>
                {
                    return Ok(Some((seq, send.clone())));
                }
                _ => {}
            }
        }
        if let Some(current) = self
            .session
            .operations()
            .exact_queued_records(&records, submission_id)
        {
            return current
                .iter()
                .find_map(|(seq, record)| match record {
                    Record::QueuedSend(send) => Some((*seq, send.clone())),
                    _ => None,
                })
                .map(Some)
                .ok_or_else(|| missing_queued_record(submission_id));
        }
        Ok(records
            .into_iter()
            .rev()
            .find_map(|(seq, record)| match record {
                Record::QueuedSend(send) => Some((seq, send)),
                _ => None,
            }))
    }

    /// Withdraws a queued send before it runs. A start for a previous use of the ID does
    /// not prevent withdrawal of a held or bound entry still in the queue.
    pub(super) async fn retract(
        &mut self,
        submission_id: broca_protocol::SubmissionId,
    ) -> RetractOutcome {
        let bound = self
            .session
            .operations()
            .bound_send(&submission_id.0)
            .is_some();
        let pending = self
            .session
            .operations()
            .queue
            .iter()
            .find(|pending| pending.submission_id == submission_id.0);
        let held = match pending.filter(|_| !bound) {
            Some(pending) => matches!(
                self.pending_original(pending).await,
                PendingOriginal::Held | PendingOriginal::Marked
            ),
            None => false,
        };
        // A start would remove a held or bound entry, so any earlier start is for another use.
        if !bound && !held {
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
        }
        if pending.is_none() {
            return RetractOutcome::NotPending;
        }
        let held_front = held
            && self.run.is_none()
            && self.unfinished_run().is_none()
            && matches!(self.first_to_drain().await, Ok(FirstToDrain::Held(id)) if id == submission_id.0);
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
                } else if bound || held_front {
                    self.drain().await;
                }
                RetractOutcome::Retracted
            }
            Err(error) => RetractOutcome::Error(format!("{error:?}")),
        }
    }
}

pub(super) fn missing_queued_record(submission_id: &str) -> PartReadError {
    PartReadError::Damaged(format!(
        "the queued send {submission_id} has no request record"
    ))
}

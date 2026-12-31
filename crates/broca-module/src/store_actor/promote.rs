//! Moving a queued send into the running turn (`session.promote`).
//!
//! One record moves the send into the active run, which takes it at its next step boundary as a
//! steer. If the run ends before one, the next drain of the queue starts the send's own turn. The run
//! builds each boundary's batch from this session's queue while the actor writes nothing, so a
//! boundary either comes before the decision here, which then finds the send delivered, or after it,
//! and takes the send.

use broca_protocol::{BindPrincipal, Delivery, MessageMarks, PauseReason};
use broca_session_store::idindex::{promote_request_key, IdKind};
use broca_session_store::record::{PromoteOutcome, SendPromoted};
use cortexkit_role_llm_runner::promote::{PromoteReason, PromoteReply};

use super::selected_turn::current_send;
use super::*;
use crate::promote::{Answer, Ask, PromoteError};
use crate::serve::ServeError;
use crate::store_status::{Reader, SendPlace};

const SELECTED_TURN_REASON: &str = "selected_turn";

/// The answer `record` keeps.
fn reply_of(record: &SendPromoted) -> PromoteReply {
    match record.outcome {
        PromoteOutcome::Promoted => PromoteReply::Promoted,
        PromoteOutcome::Delivered => PromoteReply::Delivered,
        PromoteOutcome::NotPromoted => PromoteReply::NotPromoted {
            reason: PromoteReason::from(record.reason.clone().unwrap_or_default()),
        },
        PromoteOutcome::NotQueued => PromoteReply::NotQueued,
    }
}

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    /// Answers `ask`. The caller's right is checked first, also for a repeat: a plan can take it
    /// back. The first answer is durable before it is given, whatever it says, and a repeat gets
    /// it again without a new decision. A session frozen for a move to another harness decides
    /// nothing, because its messages are being taken elsewhere.
    pub(super) async fn promote(&mut self, ask: Ask) -> Answer {
        self.authorize_promotion(&ask).await?;
        if self.harness_frozen() {
            return Err(ServeError::HarnessFrozen.into());
        }
        let caller = ask.principal.as_ref().map_or_else(
            || "unattested".to_owned(),
            BindPrincipal::canonical_owner_string,
        );
        let key = promote_request_key(&caller, &ask.request.request_id);
        let earlier = self
            .session
            .find_id(IdKind::PromoteRequestId, &key)
            .await
            .map_err(|error| self.promote_failed("look up an earlier answer", &error))?;
        let earlier = earlier.iter().find_map(|(_, record)| match record {
            Record::SendPromoted(earlier) => Some(earlier),
            _ => None,
        });
        if let Some(earlier) = earlier {
            if earlier.send_id != ask.request.send_id {
                return Err(PromoteError::RequestIdReuse);
            }
            return Ok(reply_of(earlier));
        }
        let run_id = self.unfinished_run().map(|run| run.run_id.clone());
        let (outcome, submission_id, reason) = self.promotion_decision(&ask).await?;
        let record = SendPromoted {
            request_id: ask.request.request_id,
            caller,
            send_id: ask.request.send_id,
            submission_id,
            outcome,
            reason,
            run_id,
            at_ms: (self.now_ms)(),
        };
        let reply = reply_of(&record);
        self.record_promotion(record).await?;
        Ok(reply)
    }

    /// Writes the first answer, and asks the running run's waiting tool calls to hand back as a
    /// steer of the same sender does. A promoted send can start a run now, so a session in an
    /// accepting drain is registered for the next process first.
    async fn record_promotion(&mut self, record: SendPromoted) -> Result<(), PromoteError> {
        let promoted = (record.outcome == PromoteOutcome::Promoted)
            .then_some(record.submission_id.as_ref())
            .flatten()
            .and_then(|id| {
                let queue = &self.session.operations().queue;
                queue.iter().find(|pending| &pending.submission_id == id)
            })
            .cloned();
        if promoted.is_some() && self.is_accepting_drain() {
            self.track_recovery()
                .map_err(|error| self.promote_failed("register a promoted send", &error))?;
        }
        let records = [Record::SendPromoted(record)];
        let seq = match Writer::append(&mut self.durable(), &records, true).await {
            Ok(seq) => seq,
            Err(SessionError::SessionMoving { cut_id }) => {
                return Err(ServeError::SessionMoving { cut_id }.into())
            }
            Err(error) => return Err(self.promote_failed("record the answer", &error)),
        };
        if let Some(active) = self.run.as_mut() {
            active.link.note_own(seq, &records);
        }
        // The calls are asked once: not again for a send that this run was to take already.
        let run_id = self.unfinished_run().map(|run| run.run_id.as_str());
        if let Some(pending) =
            promoted.filter(|pending| !run_id.is_some_and(|run_id| pending.joins_run(run_id)))
        {
            if !self.takes_queued_steer(&pending.submission_id).await {
                return Ok(());
            }
            let sender = pending
                .sender
                .map(|module_id| BindPrincipal::Reserved { module_id });
            // Marks that can't be read could be a notice's, which hands nothing back.
            let marks = pending
                .message_marks
                .map(serde_json::from_value::<MessageMarks>)
                .transpose();
            let reason = marks
                .ok()
                .and_then(|marks| self.steer_yield(false, sender.as_ref(), marks.as_ref()));
            self.admitted_steer_for_yield(reason);
        }
        Ok(())
    }

    /// Whether a steer sent now would join the session's run: it is running here, also while it is
    /// being stopped, or it waits for a restart or a held call. A run in any other pause refuses
    /// steers, and one whose end is written takes nothing any more.
    fn takes_steers(&self) -> bool {
        let Some(run) = self.unfinished_run() else {
            return false;
        };
        if self.run.is_some() && !self.sign_in_probing() {
            return true;
        }
        matches!(
            run.paused,
            Some(PauseReason::Restart | PauseReason::ToolHeld)
        )
    }

    /// Whether the session's current plan lets the caller of `ask` send with `delivery: "steer"`.
    async fn authorize_promotion(&self, ask: &Ask) -> Result<(), PromoteError> {
        let (principal, scope) = (ask.principal.as_ref(), &ask.scope);
        let refused = |outcome: SendOutcome| match outcome {
            SendOutcome::ScopeRefused(refusal @ broca_core::ScopeRefusal::OwnerMismatch(_)) => {
                ServeError::ScopeRefused(refusal).into()
            }
            SendOutcome::ScopeRefused(_) | SendOutcome::DeliveryRefused { .. } => {
                PromoteError::NotPermitted
            }
            other => self.promote_failed("check who may steer", &other),
        };
        match self
            .string_sender(principal, scope, Delivery::Steer)
            .map_err(refused)?
        {
            crate::actor::StringSender::AsOrder(_) => return Ok(()),
            crate::actor::StringSender::Interrupt(_) => return Err(PromoteError::NotPermitted),
            // The owner, or a caller that the owner check has yet to refuse.
            crate::actor::StringSender::Owner => {}
        }
        let (ownership, decision) = self
            .authorize_scope(principal, scope)
            .await
            .map_err(refused)?;
        // An unfinished run's tool routes belong to the epoch it started under, so a steer of a
        // later epoch can't join it.
        if let (broca_core::ScopeDecision::Reopen(_), Some(frozen), Some(_)) =
            (&decision, &ownership.scope, self.unfinished_run())
        {
            return Err(refused(SendOutcome::ScopeRefused(
                broca_core::scope_admission::reopen_refused(frozen, principal, scope),
            )));
        }
        Ok(())
    }

    async fn promotion_decision(
        &self,
        ask: &Ask,
    ) -> Result<(PromoteOutcome, Option<String>, Option<String>), PromoteError> {
        let reader = Reader {
            labels: Default::default(),
            parts: &self.parts,
            live: true,
            settled: None,
            session_name: &self.key.session,
            live_step: None,
        };
        let send_id = &ask.request.send_id;
        let own_run = reader
            .own_send_run(
                &self.session,
                send_id,
                ask.principal.as_ref(),
                self.deletion_generation,
            )
            .await
            .map_err(|error| match error {
                ServeError::Open(..) if self.reads_selected_turns() => {
                    self.promote_failed("look up the caller's send", &error)
                }
                _ => error.into(),
            })?;
        let Some(own_run) = own_run else {
            return Ok((PromoteOutcome::NotQueued, None, None));
        };

        // A settled use of the same submission ID says nothing about the waiting occurrence.
        if self.reads_selected_turns() {
            let submission_id = format!("sub-{}", own_run.0);
            if self
                .selected_turn_refuses_promotion(&submission_id, send_id)
                .await?
            {
                return Ok((
                    PromoteOutcome::NotPromoted,
                    Some(submission_id),
                    Some(SELECTED_TURN_REASON.into()),
                ));
            }
        }
        Ok(
            match Reader::send_place(&self.session, &own_run, send_id).await? {
                SendPlace::Queued(id) => {
                    let pending = self
                        .session
                        .operations()
                        .queue
                        .iter()
                        .find(|p| p.submission_id == id);
                    if self.inert_run()
                        || match pending {
                            Some(pending) => !self.pending_original(pending).await.allows_action(),
                            None => false,
                        }
                    {
                        return Err(
                            self.promote_failed("move a queued send", &"the run or send is held")
                        );
                    }
                    if self.session.operations().bound_send(&id).is_some() {
                        return Err(self.promote_failed(
                            "move a queued send",
                            &"the send has a pending spending retry",
                        ));
                    }
                    if self.takes_steers() {
                        (PromoteOutcome::Promoted, Some(id), None)
                    } else {
                        (
                            PromoteOutcome::NotPromoted,
                            Some(id),
                            Some(PromoteReason::NoActiveRun.into()),
                        )
                    }
                }
                SendPlace::Delivered(id) => (PromoteOutcome::Delivered, id, None),
                SendPlace::Gone(id) => (PromoteOutcome::NotQueued, id, None),
            },
        )
    }

    /// Only agreeing queue and ledger evidence can answer why a selected turn cannot be moved.
    async fn selected_turn_refuses_promotion(
        &self,
        submission_id: &str,
        send_id: &str,
    ) -> Result<bool, PromoteError> {
        let Some(pending) = self
            .session
            .operations()
            .queue
            .iter()
            .find(|pending| pending.submission_id == submission_id)
        else {
            return Ok(false);
        };
        let records = Box::pin(self.current_queued_records(submission_id))
            .await
            .map_err(|error| self.promote_failed("read the waiting send", &error))?;
        let Some((_, original)) = current_send(&records, pending.spend_retry.is_some()) else {
            return Err(self.promote_failed(
                "read the waiting send",
                &"the current queued record is missing",
            ));
        };
        match (
            pending.selected_turn == Some(true),
            original.is_selected_turn(),
        ) {
            (false, false) => Ok(false),
            (true, true)
                if pending.send_id == original.send_id
                    && pending.send_id.as_deref() == Some(send_id) =>
            {
                Ok(true)
            }
            _ => Err(self.promote_failed(
                "read the waiting send",
                &"the selected-turn marker or send ID disagrees with the current queued record",
            )),
        }
    }

    fn promote_failed(&self, doing: &str, error: &dyn std::fmt::Debug) -> PromoteError {
        let run = self.session.operations().run.as_ref();
        warn_refusal(&self.key, run.map(|run| run.run_id.as_str()), doing, error);
        ServeError::Transient("broca could not move your message. Try again.".into()).into()
    }
}

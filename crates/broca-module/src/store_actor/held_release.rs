//! Find holds in the actor's durable run, even before late-results recovery has registered them.

use super::*;
use broca_core::tool_plane::{HeldRelease, LateResultRegistration, SteerYield};
use broca_protocol::{BindPrincipal, DeliveryMode, MessageMarks, PauseReason};
use broca_session_store::fold::operations::{CallState, Run};

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    /// Whether `run` is ending: its end is written, a cancel is recorded, or its live task was
    /// told to cancel. Its held calls are about to be withdrawn or closed, so a release would
    /// only detach a command nobody will read. A sibling call's own outcome doesn't decide it:
    /// an outcome-unknown reply or an expired late entry closes that one call while the batch
    /// stays parked on its other holds, and a sign-in pause closes a never-sent sequential
    /// successor as interrupted and later resumes the same batch.
    fn run_closing(&self, run: &Run) -> bool {
        run.finished.is_some()
            || run.cancel.is_some()
            || self
                .run
                .as_ref()
                .is_some_and(|active| active.cancel.is_cancelled())
    }

    pub(super) fn unfinished_run(&self) -> Option<&Run> {
        self.session
            .operations()
            .run
            .as_ref()
            .filter(|run| run.finished.is_none())
    }

    pub(super) fn waiting_on_hold(&self) -> bool {
        self.unfinished_run()
            .is_some_and(|run| run.paused == Some(PauseReason::ToolHeld))
    }

    /// The run a send joins or queues behind: the one running here, or the session's unfinished
    /// run while it is paused, for a hold, a restart, sign-in or an account limit. Such a run's
    /// model is frozen, so a send joining it keeps that model and its retries match.
    pub(super) fn joining_run_id(&self) -> Option<&str> {
        self.run
            .as_ref()
            .map(|active| active.run_id.0.as_str())
            .or_else(|| self.running().map(|run| run.run_id.as_str()))
    }

    /// Call only after the send is durable. Wake the live waiter now; look up the
    /// held calls after replying to the sender so a ledger read cannot delay admission.
    pub(super) fn request_call_yield(&mut self, reason: SteerYield) {
        if let Some(active) = &self.run {
            active
                .steer_yields
                .send_modify(|state| state.record(reason));
        }
        self.held_release_pending.get_or_insert(reason);
    }

    pub(super) async fn release_held_after_steer(&mut self) {
        let Some(reason) = self.held_release_pending.take() else {
            return;
        };
        if let Err(error) = self.release_open_holds(reason).await {
            warn_refusal(&self.key, None, "read open tool holds for a steer", error);
        }
    }

    pub(super) fn close_releases_of_closing_run(&self) {
        if let Some(run) = self
            .session
            .operations()
            .run
            .as_ref()
            .filter(|run| self.run_closing(run))
        {
            if let Some(lifecycle) = self.executor.provider_held_lifecycle() {
                lifecycle.close_held_releases(&self.key, &run.run_id);
            }
        }
    }

    /// A session leaving this process, by shutdown, expiry, release or a move, takes its
    /// releases with it: none may detach one of its calls once it is gone from here.
    pub(super) fn close_session_releases(&self) {
        if let Some(lifecycle) = self.executor.provider_held_lifecycle() {
            lifecycle.close_session_releases(&self.key);
        }
    }

    /// A run task that ended parked on a hold again, when a resumed batch waits on another held
    /// call (a sequential successor, for one), asks for that call too while a person's steer
    /// still waits. The task's own steer count started at zero and never saw that steer.
    pub(super) async fn rearm_after_park(&mut self) {
        if self.run.is_none() && !self.held_resume_owed && self.waiting_on_hold() {
            self.rearm_held_release().await;
        }
    }

    pub(super) async fn rearm_held_release(&mut self) {
        if self.pending_person_steer().await {
            self.held_release_pending
                .get_or_insert(SteerYield::PersonMessage);
            self.release_held_after_steer().await;
        }
    }

    async fn pending_person_steer(&self) -> bool {
        let Some(run) = self.unfinished_run().filter(|run| !self.run_closing(run)) else {
            return false;
        };
        let is_person = |sender: Option<&BindPrincipal>, marks: Option<&serde_json::Value>| {
            let marks = match marks
                .cloned()
                .map(serde_json::from_value::<MessageMarks>)
                .transpose()
            {
                Ok(marks) => marks,
                Err(_) => return false,
            };
            // Neither send receipt records urgency. Don't infer it from the sender: an ordinary
            // notice from a sender with urgent-yield authority still must not release a hold.
            self.steer_yield(false, sender, marks.as_ref()) == Some(SteerYield::PersonMessage)
        };
        if run.pending_steers.iter().any(|steer| {
            let sender = steer
                .sender
                .as_ref()
                .map(|module_id| BindPrincipal::Reserved {
                    module_id: module_id.clone(),
                });
            is_person(sender.as_ref(), steer.message_marks.as_ref())
        }) {
            return true;
        }
        let now = broca_core::clock::epoch_millis().unwrap_or(0);
        for send in self
            .session
            .operations()
            .queue
            .iter()
            .filter(|send| send.ordered)
        {
            if let Ok(Some(queued)) = self.queued_order(&send.submission_id).await {
                if queued.order.modes.first() == Some(&DeliveryMode::Steer)
                    && !queued.order.expired_at(now)
                    && is_person(queued.principal.as_ref(), queued.message_marks.as_ref())
                {
                    return true;
                }
            }
        }
        false
    }

    async fn release_open_holds(&self, reason: SteerYield) -> Result<(), String> {
        let Some(lifecycle) = self.executor.provider_held_lifecycle() else {
            return Ok(());
        };
        let Some(run) = self.unfinished_run().filter(|run| !self.run_closing(run)) else {
            return Ok(());
        };
        let Some(batch) = run.open_batch.as_ref() else {
            return Ok(());
        };
        // A live hand-back answers the call instead of recording a hold. Its later entry is
        // handled as a notice, so it is absent from these open holds.
        let holds = (0..batch.calls.len())
            .filter(|&position| batch.state(position) == CallState::ProviderHeld)
            .filter_map(|position| batch.held_reply(position));
        let mut holds = holds.peekable();
        let Some(start) = run.start.as_ref().filter(|_| holds.peek().is_some()) else {
            return Ok(());
        };
        let admission = broca_session_loop::run::admission_of_start(start, &self.parts)
            .map_err(|error| format!("{error:?}"))?;
        let manifest =
            broca_session_loop::run::plan_notes::dispatch_manifest(&self.session, &admission)
                .map_err(|error| format!("{error:?}"))?;
        let scope = start
            .scope
            .clone()
            .map(serde_json::from_value)
            .transpose()
            .map_err(|error| format!("invalid frozen run scope: {error}"))?;
        for held in holds {
            let Some(intent) = self
                .session
                .tool_intent(&held.call_key)
                .await
                .map_err(|error| format!("{error:?}"))?
            else {
                continue;
            };
            if intent.run_id != run.run_id
                || intent.batch_id != batch.batch_id
                || intent.tool_call_id != held.tool_call_id
            {
                continue;
            }
            let Some(tool) = intent.tool_name.as_deref() else {
                continue;
            };
            let module = intent.module_id.as_deref().unwrap_or(&held.module);
            if !broca_protocol::same_module(module, &held.module) {
                continue;
            }
            let default = manifest.get(tool).and_then(|tool| tool.module.as_deref());
            if !manifest.tool_releases_hold(default.unwrap_or(module), tool) {
                continue;
            }
            let Some((lineage, _)) = held.call_key.rsplit_once(':') else {
                continue;
            };
            lifecycle.release_held(HeldRelease {
                run_id: RunId(run.run_id.clone()),
                tool_call_id: held.tool_call_id.clone(),
                call: LateResultRegistration {
                    lineage: lineage.into(),
                    call_key: held.call_key.clone(),
                    module: module.into(),
                    bind: self.key.clone(),
                    scope: scope.clone(),
                    routed: intent.tool_route.is_some(),
                },
                session_identity: manifest.uses_session_identity(module),
                reason,
            });
        }
        Ok(())
    }
}

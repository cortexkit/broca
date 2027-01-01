//! Find holds in the actor's durable run, even before late-results recovery has registered them.

use super::*;
use broca_core::tool_plane::{CallYieldLog, HeldRelease, LateResultRegistration, SteerYield};
use broca_protocol::{BindPrincipal, DeliveryMode, MessageMarks, PauseReason};
use broca_session_store::fold::operations::{CallState, Run};
use broca_session_store::record::ToolHeld;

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
            || self.pending_terminal(&run.run_id)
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
    pub(super) fn admitted_steer_for_yield(&mut self, reason: Option<SteerYield>) {
        let Some(reason) = reason else {
            if let Some(active) = &self.run {
                active.steer_yields.borrow().log_non_person_steer();
            }
            if let Some(run) = self.unfinished_run() {
                for held in open_holds(run) {
                    self.log_held_skip(run, held, "steer", "not_person_steer");
                }
            }
            return;
        };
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
        if self.inert_run() {
            return;
        }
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

    /// A provider already answered each of these calls. Stop previously queued release retries
    /// as well as excluding the calls from the next release scan.
    pub(super) fn close_saved_held_releases(&self) {
        let Some(batch) = self
            .unfinished_run()
            .and_then(|run| run.open_batch.as_ref())
        else {
            return;
        };
        let mut saved = (0..batch.calls.len())
            .filter_map(|position| batch.saved_held_result(position))
            .peekable();
        if saved.peek().is_some() {
            if let Some(lifecycle) = self.executor.provider_held_lifecycle() {
                for result in saved {
                    lifecycle.close_call_release(&result.module, &result.call_key);
                }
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
        if self.run.is_none()
            && !self.restart_stopping()
            && self.session.operations().run.as_ref().is_some_and(|run| {
                crate::paid_key::recovering(run)
                    && run
                        .paused
                        .is_none_or(|reason| reason == broca_protocol::PauseReason::Restart)
            })
        {
            self.restart_retry.later();
        }
        if self.run.is_none() && !self.held_resume_owed && self.waiting_on_hold() {
            self.rearm_held_release().await;
        }
    }

    pub(super) async fn rearm_held_release(&mut self) {
        if !self.inert_run() && !self.freeze_keeps_run() && self.pending_person_steer().await {
            self.held_release_pending
                .get_or_insert(SteerYield::PersonMessage);
            self.release_held_after_steer().await;
        }
    }

    pub(super) async fn takes_queued_steer(&self, id: &str) -> bool {
        if self.inert_run() || self.inert_send(id) {
            return false;
        }
        if self.session.operations().has_spend_retries() {
            return self.guarded_step_steers().await.contains(id);
        }
        match self
            .session
            .operations()
            .queue
            .iter()
            .find(|send| send.submission_id == id)
        {
            Some(send) => self.pending_original(send).await.allows_action(),
            None => !self.checks_queued_originals(),
        }
    }

    async fn guarded_step_steers(&self) -> std::collections::HashSet<String> {
        let config = self.latest_run_config().ok().flatten();
        let frozen = if let Some(config) = &config {
            let value = &config.frozen_render_config;
            if value["refusal_fallback"].is_null()
                && value[broca_provider::wire::FrozenRenderConfig::REFUSAL_FALLBACK_PLAN_MEMBER]
                    .is_null()
            {
                super::plan_prefix::render_config(value, None).ok()
            } else if let Some((run, batch)) = self
                .unfinished_run()
                .and_then(|run| Some((run, run.open_batch.as_ref()?)))
                .filter(|_| self.run.is_some())
            {
                // The live tool batch follows the request on its recorded route. A parked
                // run or an attempt that did not record its route cannot establish that route.
                match self.last_send().await.ok().flatten() {
                    Some(sent)
                        if sent.attempt.run_id == run.run_id
                            && sent.attempt.step_id == batch.step_id =>
                    {
                        match super::plan_prefix::routed_model(&sent.attempt) {
                            Ok(Some(model)) => {
                                super::plan_prefix::render_config(value, Some(&model)).ok()
                            }
                            Ok(None)
                                if sent.attempt.telemetry.as_ref().is_some_and(|telemetry| {
                                    telemetry.parse()["sent_on_primary"] == true
                                }) =>
                            {
                                super::plan_prefix::render_config(value, None).ok()
                            }
                            _ => None,
                        }
                    }
                    _ => None,
                }
            } else {
                None
            }
        } else {
            None
        };
        let tier = config
            .as_ref()
            .map(|config| broca_protocol::frozen_service_tier(&config.frozen_render_config));
        broca_session_loop::run::guarded_step_steers(
            &self.session,
            frozen.as_ref(),
            tier,
            (self.now_ms)(),
        )
        .await
    }

    pub(super) async fn pending_person_steer(&self) -> bool {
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
            // An urgent notice asked for the release itself, right after it was stored, so only a
            // person's message asks again. Nor does its sender say that a notice was urgent: an
            // ordinary one from a sender with that authority must not release a hold.
            self.steer_yield(false, sender, marks.as_ref()) == Some(SteerYield::PersonMessage)
        };
        let from_person = |sender: &Option<String>, marks: &Option<serde_json::Value>| {
            let sender = sender.as_ref().map(|module_id| BindPrincipal::Reserved {
                module_id: module_id.clone(),
            });
            is_person(sender.as_ref(), marks.as_ref())
        };
        if run
            .pending_steers
            .iter()
            .any(|steer| from_person(&steer.sender, &steer.message_marks))
        {
            return true;
        }
        let queue = &self.session.operations().queue;
        let guarded = if self.session.operations().has_spend_retries() {
            Some(self.guarded_step_steers().await)
        } else {
            None
        };
        let boundary_takes = |id| guarded.as_ref().is_none_or(|steers| steers.contains(id));
        // A send promoted into this run joins it whatever its own order, expiry and service tier
        // say. One promoted into an earlier run waits for a turn of its own.
        for send in queue.iter().filter(|send| {
            send.joins_run(&run.run_id)
                && boundary_takes(&send.submission_id)
                && from_person(&send.sender, &send.message_marks)
        }) {
            if self.pending_original(send).await.allows_action() {
                return true;
            }
        }
        let now = broca_core::clock::epoch_millis().unwrap_or(0);
        // Only a steer that can join this run may release its held call. Read the
        // frozen tier once, and only if a waiting person named a tier explicitly.
        let tier = std::cell::LazyCell::new(|| {
            self.latest_run_config().ok().flatten().map(|config| {
                broca_protocol::frozen_service_tier(&config.frozen_render_config).to_owned()
            })
        });
        for send in queue.iter().filter(|send| {
            send.ordered && !send.was_promoted() && boundary_takes(&send.submission_id)
        }) {
            let id = &send.submission_id;
            let order = match self.pending_original(send).await {
                super::selected_turn::PendingOriginal::Legacy => self.queued_order(id).await,
                super::selected_turn::PendingOriginal::Ordinary(records) => {
                    Self::queued_order_from(id, &records)
                }
                _ => continue,
            };
            if let Ok(Some(queued)) = order {
                if queued.order.modes.first() == Some(&DeliveryMode::Steer)
                    && !queued.order.expired_at(now)
                    && is_person(queued.principal.as_ref(), queued.message_marks.as_ref())
                    && queued
                        .service_tier_level
                        .as_deref()
                        .is_none_or(|level| tier.as_deref() == Some(level))
                {
                    return true;
                }
            }
        }
        false
    }

    async fn release_open_holds(&self, reason: SteerYield) -> Result<(), String> {
        let Some(run) = self.unfinished_run() else {
            return Ok(());
        };
        let Some(batch) = run.open_batch.as_ref() else {
            return Ok(());
        };
        let mut holds = open_holds(run).peekable();
        if holds.peek().is_none() {
            return Ok(());
        }
        let log_skip = |held, cause| self.log_held_skip(run, held, reason.as_str(), cause);
        let Some(lifecycle) = self.executor.provider_held_lifecycle() else {
            holds.for_each(|held| log_skip(held, "held_lifecycle_unavailable"));
            return Ok(());
        };
        if self.run_closing(run) {
            holds.for_each(|held| log_skip(held, "run_closing"));
            return Ok(());
        }
        let Some(start) = run.start.as_ref() else {
            holds.for_each(|held| log_skip(held, "missing_run_start"));
            return Ok(());
        };
        let log_hold_scan_error = |cause| {
            for held in open_holds(run) {
                log_skip(held, cause);
            }
        };
        let admission =
            broca_session_loop::run::admission_of_start(start, &self.parts).map_err(|error| {
                log_hold_scan_error("invalid_run_admission");
                format!("{error:?}")
            })?;
        let manifest =
            broca_session_loop::run::plan_notes::dispatch_manifest(&self.session, &admission)
                .map_err(|error| {
                    log_hold_scan_error("frozen_manifest_unreadable");
                    format!("{error:?}")
                })?;
        let scope = start
            .scope
            .clone()
            .map(serde_json::from_value)
            .transpose()
            .map_err(|error| {
                log_hold_scan_error("invalid_frozen_scope");
                format!("invalid frozen run scope: {error}")
            })?;
        while let Some(held) = holds.next() {
            let Some(intent) = self
                .session
                .tool_intent(&held.call_key)
                .await
                .map_err(|error| {
                    log_skip(held, "tool_intent_unreadable");
                    holds
                        .by_ref()
                        .for_each(|held| log_skip(held, "tool_intent_scan_failed"));
                    format!("{error:?}")
                })?
            else {
                log_skip(held, "missing_tool_intent");
                continue;
            };
            if intent.run_id != run.run_id
                || intent.batch_id != batch.batch_id
                || intent.tool_call_id != held.tool_call_id
            {
                log_skip(held, "mismatched_tool_intent");
                continue;
            }
            let Some(tool) = intent.tool_name.as_deref() else {
                log_skip(held, "missing_intent_tool");
                continue;
            };
            let module = intent.module_id.as_deref().unwrap_or(&held.module);
            if !broca_protocol::same_module(module, &held.module) {
                log_skip(held, "mismatched_provider");
                continue;
            }
            let default = manifest.get(tool).and_then(|tool| tool.module.as_deref());
            if let Some(cause) = manifest.tool_hold_release_blocked(default.unwrap_or(module), tool)
            {
                log_skip(held, cause);
                continue;
            }
            let Some((lineage, _)) = held.call_key.rsplit_once(':') else {
                log_skip(held, "invalid_call_key");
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

    fn log_held_skip(&self, run: &Run, held: &ToolHeld, reason: &str, cause: &str) {
        CallYieldLog::new(&self.key, &run.run_id, &held.tool_call_id.0, &held.module).skipped(
            "held_release",
            reason,
            cause,
        );
    }
}

pub(super) fn open_holds(run: &Run) -> impl Iterator<Item = &ToolHeld> {
    // A live hand-back answers the call instead of recording a hold. Its eventual late result
    // becomes a notice instead of resuming a held run.
    run.open_batch.iter().flat_map(|batch| {
        (0..batch.calls.len())
            .filter(move |&position| {
                batch.state(position) == CallState::ProviderHeld
                    && batch.saved_held_result(position).is_none()
            })
            .filter_map(move |position| batch.held_reply(position))
    })
}
